// This file is part of Astarte.
//
// Copyright 2023-2026 SECO Mind Srl
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

use std::io::{IsTerminal, stdout};

use astarte_device_sdk::DeviceClient;
use astarte_device_sdk::store::SqliteStore;
use astarte_device_sdk::transport::mqtt::{Credential, Mqtt, MqttArgs};
use clap::Parser;
use eyre::eyre;
use tokio::task::JoinSet;
use tracing::{error, info, trace};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use astarte_device_sdk::builder::DeviceBuilder;
use astarte_device_sdk::prelude::*;

use self::api::ApiClient;
use self::channel::Channel;
use self::cli::{Cli, Command, Config};
use self::utils::retry;

pub(crate) mod api;
pub mod channel;
pub(crate) mod cli;
pub(crate) mod data;
pub(crate) mod device;
pub(crate) mod server;
pub(crate) mod tls;
pub(crate) mod utils;

pub(crate) type AstarteClient = DeviceClient<Mqtt, SqliteStore>;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let cli = Cli::parse();

    color_eyre::install()?;

    init_tracing()?;

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| eyre!("couldn't install default crypto provider"))?;

    let config = match cli.command {
        Command::Run(run) => Config::new(cli.url, run),
        Command::Healthy { wait: true } => {
            let tls: rustls::ClientConfig = crate::tls::client_config()?;
            let client = reqwest::Client::builder()
                .use_preconfigured_tls(tls)
                .build()?;

            retry(20, || async {
                ApiClient::cluster_healthy(&client, &cli.url.api_url()?).await
            })
            .await?;

            info!("cluster is healthy");

            return Ok(());
        }
        Command::Healthy { wait: false } => {
            let tls = crate::tls::client_config()?;

            let client = reqwest::Client::builder()
                .use_preconfigured_tls(tls)
                .build()?;

            ApiClient::cluster_healthy(&client, &cli.url.api_url()?).await?;

            info!("cluster is healthy");

            return Ok(());
        }
    };

    let mqtt_config = Mqtt::new(MqttArgs {
        realm: config.run.realm.to_string(),
        device_id: config.run.device_id.to_string(),
        credential: Credential::paring_token(config.run.pairing_token.clone()),
        pairing_url: config.url.pairing_url()?,
    });

    let api = config.api_client()?;

    retry(20, || async { api.is_healthy().await }).await?;

    let (tx_cancel, cancel) = tokio::sync::broadcast::channel::<()>(2);
    let mut tasks = JoinSet::<eyre::Result<()>>::new();

    let appengine = config.url.appengine_websocket()?;
    let mut channel = Channel::connect(
        appengine,
        &config.run.realm,
        &config.run.token,
        &config.run.device_id,
        &mut tasks,
        cancel,
    )
    .await?;

    let store = SqliteStore::options()
        .with_writable_dir(&config.run.store_dir)
        .await?;

    let mut builder = DeviceBuilder::new();

    // Ignore SSL for local testing
    if config.url.ignore_ssl {
        builder = builder.insecure_tls()?;
    }

    let (mut client, connection) = builder
        .writable_dir(&config.run.store_dir)
        .store(store)
        .interface(device::individual::DeviceDatastream::interface())?
        .interface(device::individual::CustomDeviceDatastream::interface())?
        .interface(device::object::DeviceAggregate::interface())?
        .interface(device::update::ForUpdateDeviceDatastreamV0::interface())?
        .interface(device::update::ForUpdateDevicePropertyV0::interface())?
        .interface(server::object::ServerAggregate::interface())?
        .interface(device::encrypted::EncryptedDeviceAggregate::interface())?
        .interface(device::encrypted::EncryptedDeviceDatastream::interface())?
        .interface(server::encrypted::EncryptedServerAggregate::interface())?
        .interface(server::encrypted::EncryptedServerDatastream::interface())?
        .connection(mqtt_config)
        .build()
        .await?;

    tasks.spawn(async move {
        connection.handle_events().await?;

        Ok(())
    });

    tasks.spawn(async move {
        retry(10, || channel::register_triggers(&channel)).await?;

        // NOTE: the event is lost since the device is already registered
        // channel.next_device_connected().await?;

        device::interfaces::check_add(&api, &mut client).await?;

        // Device
        device::individual::check(&mut channel, &mut client).await?;
        device::property::check(&mut channel, &mut client).await?;
        device::object::check(&mut channel, &mut client).await?;
        device::encrypted::check(&mut channel, &mut client).await?;
        device::update::check(&api, &mut channel, &mut client).await?;

        // Server
        server::individual::check(&api, &client).await?;
        server::property::check(&api, &client).await?;
        server::object::check(&api, &client).await?;
        server::encrypted::check(&api, &client).await?;

        device::interfaces::check_remove(&api, &mut client).await?;

        client.disconnect().await?;

        channel.next_device_disconnected().await?;

        info!("e2e completed successfully");

        tx_cancel.send(())?;

        Ok(())
    });

    let mut ret_res = Ok(());

    while let Some(res) = tasks.join_next().await {
        match res {
            Ok(Ok(())) => {
                trace!("task exited")
            }
            Err(err) if err.is_cancelled() => {
                trace!("task cancelled")
            }
            Err(err) => {
                error!(error = %err, "task panicked");

                tasks.abort_all();

                if ret_res.is_ok() {
                    ret_res = Err(err.into());
                }
            }
            Ok(Err(err)) => {
                error!(error = %err, "task returned an error");

                tasks.abort_all();

                if ret_res.is_ok() {
                    ret_res = Err(err);
                }
            }
        }
    }

    ret_res
}

fn init_tracing() -> eyre::Result<()> {
    let fmt = tracing_subscriber::fmt::layer().with_ansi(stdout().is_terminal());

    let env = EnvFilter::builder()
        .with_default_directive(tracing::Level::DEBUG.into())
        .from_env()?;

    tracing_subscriber::registry()
        .with(fmt)
        .with(env)
        .try_init()?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use astarte_device_sdk::aggregate::AstarteObject;
    use astarte_device_sdk::types::AstarteData;
    use astarte_device_sdk::{DeviceEvent, FromEvent, Value};
    use jiff::Timestamp;
    use pretty_assertions::assert_eq;

    use crate::data::AllTypesData;
    use crate::device::{
        encrypted::{EncryptedDeviceAggregate, EncryptedDeviceDatastream},
        individual::{CustomDeviceDatastream, DeviceDatastream},
        object::DeviceAggregate,
        property::DeviceProperty,
        update::{ForUpdateDeviceDatastreamV0, ForUpdateDevicePropertyV0},
    };
    use crate::server::{
        encrypted::{EncryptedServerAggregate, EncryptedServerDatastream},
        individual::ServerDatastream,
        object::ServerAggregate,
        property::ServerProperty,
    };

    #[test]
    fn e2e_derived_interfaces_and_conversions() {
        let interfaces = [
            DeviceDatastream::interface(),
            CustomDeviceDatastream::interface(),
            DeviceAggregate::interface(),
            DeviceProperty::interface(),
            ForUpdateDeviceDatastreamV0::interface(),
            ForUpdateDevicePropertyV0::interface(),
            EncryptedDeviceAggregate::interface(),
            EncryptedDeviceDatastream::interface(),
            ServerDatastream::interface(),
            ServerAggregate::interface(),
            ServerProperty::interface(),
            EncryptedServerAggregate::interface(),
            EncryptedServerDatastream::interface(),
        ];
        assert_eq!(interfaces.len(), 13);

        let sample = AllTypesData::sample();
        let dev_obj = DeviceAggregate::from(sample.clone());
        let astarte_obj = AstarteObject::from(dev_obj);
        assert_eq!(astarte_obj.len(), 14);

        let ts = Timestamp::now();
        let server_event = DeviceEvent {
            interface: ServerAggregate::INTERFACE_NAME.to_string(),
            path: "/sensor_1".to_string(),
            data: Value::Object {
                data: astarte_obj.clone(),
                timestamp: ts,
            },
        };
        assert_eq!(
            ServerAggregate::from_event(server_event).unwrap(),
            ServerAggregate::from(("sensor_1", sample.clone()))
        );

        let enc_event = DeviceEvent {
            interface: EncryptedServerAggregate::INTERFACE_NAME.to_string(),
            path: "/sensor_1".to_string(),
            data: Value::Object {
                data: astarte_obj,
                timestamp: ts,
            },
        };
        assert_eq!(
            EncryptedServerAggregate::from_event(enc_event).unwrap(),
            EncryptedServerAggregate::from(("sensor_1", sample.clone()))
        );

        let ind_event = DeviceEvent {
            interface: ServerDatastream::INTERFACE_NAME.to_string(),
            path: "/double_endpoint".to_string(),
            data: Value::Individual {
                data: AstarteData::from(sample.double_endpoint),
                timestamp: ts,
            },
        };
        assert_eq!(
            ServerDatastream::from_event(ind_event).unwrap(),
            ServerDatastream::Double(sample.double_endpoint)
        );

        let enc_ind_event = DeviceEvent {
            interface: EncryptedServerDatastream::INTERFACE_NAME.to_string(),
            path: "/boolean_endpoint".to_string(),
            data: Value::Individual {
                data: AstarteData::from(sample.boolean_endpoint),
                timestamp: ts,
            },
        };
        assert_eq!(
            EncryptedServerDatastream::from_event(enc_ind_event).unwrap(),
            EncryptedServerDatastream::Boolean(sample.boolean_endpoint)
        );

        let prop_event = DeviceEvent {
            interface: ServerProperty::INTERFACE_NAME.to_string(),
            path: "/sensor_1/string_endpoint".to_string(),
            data: Value::Property(Some(AstarteData::from(sample.string_endpoint.clone()))),
        };
        assert_eq!(
            ServerProperty::from_event(prop_event).unwrap(),
            ServerProperty::String {
                sensor_id: "sensor_1".to_string(),
                value: Some(sample.string_endpoint),
            }
        );
    }
}
