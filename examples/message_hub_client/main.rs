// This file is part of Astarte.
//
// Copyright 2025, 2026 SECO Mind Srl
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

//! Example on connecting to the Astarte MessageHub.

use std::time::Duration;

use astarte_device_sdk::builder::DeviceBuilder;
use astarte_device_sdk::prelude::*;
use astarte_device_sdk::store::{SqliteStore, StoreCapabilities};
use astarte_device_sdk::transport::grpc::Grpc;
use astarte_device_sdk::transport::grpc::store::GrpcStore;
use astarte_device_sdk::transport::grpc::tonic::transport::Endpoint;
use astarte_device_sdk::types::Double;
use astarte_device_sdk::{DeviceClient, DeviceConnection};
use tokio::task::JoinSet;
use tracing::{error, info, level_filters::LevelFilter, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};
use uuid::Uuid;

/// Unique ID for the current application to identify to the message hub with.
const NODE_UUID: Uuid = uuid::uuid!("0444d8c3-f3f1-4b89-9e68-6ffb50ec1839");
/// URL the MessageHub is listening on
const MESSAGE_HUB_URL: &str = "http://127.0.0.1:50051";
/// Writable directory to store the persistent state of the device
const STORE_DIRECTORY: &str = "./store-dir";

/// Used to receive the IndividualServer data.
///
/// This need to be an enum because we deserialize each endpoint in it's own variables
#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../docs/interfaces/org.astarte-platform.rust.get-started.IndividualServer.json"
)]
enum ServerIndividual {
    #[mapping(endpoint = "/%{id}/data")]
    Double {
        #[mapping(param)]
        id: String,
        value: f64,
    },
}

/// Individual device interface
#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../../docs/interfaces/org.astarte-platform.rust.get-started.IndividualDevice.json"
)]
struct IndividualDevice;

/// Device property interface
#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../../docs/interfaces/org.astarte-platform.rust.get-started.Property.json"
)]
struct PropertyDevice;

async fn init() -> eyre::Result<(
    DeviceClient<Grpc, GrpcStore<SqliteStore>>,
    DeviceConnection<Grpc, GrpcStore<SqliteStore>>,
)> {
    tokio::fs::create_dir_all(&STORE_DIRECTORY).await?;

    let endpoint = Endpoint::from_static(MESSAGE_HUB_URL);
    let grpc_config = Grpc::new(NODE_UUID, endpoint);

    let store = SqliteStore::options()
        .with_writable_dir(STORE_DIRECTORY)
        .await?;

    let (client, connection) = DeviceBuilder::new()
        .writable_dir(STORE_DIRECTORY)
        .store(store)
        .interface(AggregatedDevice::interface())?
        .interface(IndividualDevice::interface())?
        .interface(ServerIndividual::interface())?
        .interface(PropertyDevice::interface())?
        .interface(StoredObjectDatastream::interface())?
        .connection(grpc_config)
        .build()
        .await?;

    Ok((client, connection))
}

async fn receive_data<S>(mut client: DeviceClient<Grpc, S>) -> eyre::Result<()>
where
    S: PropertyStore + StoreCapabilities,
{
    while let Some(event) = client.recv().await {
        let event = match event {
            astarte_device_sdk::Event::Connection(event) => {
                info!(%event, "connection event");
                continue;
            }
            astarte_device_sdk::Event::Data(event) => event,
        };

        match event.interface.as_str() {
            ServerIndividual::INTERFACE_NAME => {
                let ServerIndividual::Double { id, value } = ServerIndividual::from_event(event)?;

                info!(id, value, "received new datastream on IndividualServer");
            }
            interface => {
                warn!(interface, "unhandled interface event received");
            }
        }
    }

    Ok(())
}

/// Aggregated object
#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../docs/interfaces/org.astarte-platform.rust.get-started.Aggregated.json"
)]
struct AggregatedDevice {
    double_endpoint: Double,
    string_endpoint: String,
}

/// Stored object datastream
#[derive(Debug, Clone, AstarteInterface)]
#[astarte_interface(
    path = "../retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.StoredUniqDeviceObject.json"
)]
struct StoredObjectDatastream {
    longinteger: i64,
    boolean: bool,
}

impl StoredObjectDatastream {
    fn new(longinteger: i64, boolean: bool) -> Self {
        Self {
            longinteger,
            boolean,
        }
    }
}

/// Send data after an interval to every interface
async fn send_data<S>(client: DeviceClient<Grpc, S>) -> eyre::Result<()>
where
    S: PropertyStore + StoreCapabilities,
{
    // Every 2 seconds send the data
    let mut interval = tokio::time::interval(Duration::from_secs(2));

    loop {
        // Publish on the IndividualDevice
        // NOTE errors are inspected but not bubbled up to handle a sudden disconnection of the message hub
        let _ = IndividualDevice::send_double_endpoint(&client, Double::try_from(42.6)?)
            .await
            .inspect_err(|e| error!(error = e.to_string(), "error while sending individual"));

        let stored_object = StoredObjectDatastream::new(2i64.pow(32), false);
        // NOTE errors are inspected but not bubbled up to handle a sudden disconnection of the message hub
        let _ = stored_object
            .send(&client)
            .await
            .inspect_err(|e| error!(error = e.to_string(), "error while sending object"));
        // Publish on the Aggregated
        let obj_data = AggregatedDevice {
            double_endpoint: Double::try_from(42.0)?,
            string_endpoint: "Sensor 1".to_string(),
        };
        // NOTE errors are inspected but not bubbled up to handle a sudden disconnection of the message hub
        let _ = obj_data
            .send(&client)
            .await
            .inspect_err(|e| error!(error = e.to_string(), "error while sending object"));
        // Set the Property
        // NOTE errors are inspected but not bubbled up to handle a sudden disconnection of the message hub
        let _ = PropertyDevice::set_double_endpoint(&client, Double::try_from(42.0)?)
            .await
            .inspect_err(|e| error!(error = e.to_string(), "error while setting property"));

        interval.tick().await;
    }
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    color_eyre::install()?;
    init_tracing()?;
    let (client, connection) = init().await?;

    info!("connected to the MessageHub");

    let mut tasks = JoinSet::<eyre::Result<()>>::new();

    // task to poll updates from the connection
    tasks.spawn(async move {
        connection.handle_events().await?;

        Ok(())
    });

    // receive events from the MessageHub
    tasks.spawn(receive_data(client.clone()));

    // send data to the MessageHub
    tasks.spawn(send_data(client));

    // cleanly close all the other tasks
    tasks.spawn(async move {
        tokio::signal::ctrl_c().await?;

        info!("SIGINT received, exiting");

        Ok(())
    });

    // handle tasks termination
    while let Some(res) = tasks.join_next().await {
        match res {
            Ok(Ok(())) => {
                // Close all the other tasks
                tasks.abort_all();
            }
            Ok(Err(err)) => {
                error!("task returned an error");

                return Err(err);
            }
            Err(err) if err.is_cancelled() => {}
            Err(err) => {
                error!("task panicked");

                return Err(err.into());
            }
        }
    }

    info!("device disconnected");

    Ok(())
}

fn init_tracing() -> eyre::Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive("astarte_device_sdk=debug".parse()?)
                .from_env_lossy()
                .add_directive(LevelFilter::INFO.into()),
        )
        .try_init()?;

    Ok(())
}
