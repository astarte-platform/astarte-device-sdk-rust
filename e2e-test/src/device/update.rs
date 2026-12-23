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

//! Updates an interface major version

use std::collections::HashSet;

use astarte_device_sdk::AstarteInterface;
use astarte_device_sdk::prelude::DeviceIntrospection;
use astarte_device_sdk::types::{AstarteData, Double};
use eyre::ensure;
use jiff::Timestamp;
use tracing::{debug, info, instrument};

use crate::api::ApiClient;
use crate::channel::IncomingData;
use crate::utils::check_astarte_value;
use crate::{AstarteClient, Channel, retry};

use super::individual::assert_channel_individual;

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/org.astarte-platform.rust.e2etest.ForUpdateDeviceProperty.json"
)]
pub(crate) struct ForUpdateDevicePropertyV0;

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/update/org.astarte-platform.rust.e2etest.ForUpdateDeviceProperty.json"
)]
struct ForUpdateDevicePropertyV1;

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/org.astarte-platform.rust.e2etest.ForUpdateDeviceDatastream.json"
)]
pub(crate) struct ForUpdateDeviceDatastreamV0;

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/update/org.astarte-platform.rust.e2etest.ForUpdateDeviceDatastream.json"
)]
struct ForUpdateDeviceDatastreamV1;

#[instrument(skip_all)]
pub(crate) async fn check(
    api: &ApiClient,
    channel: &mut Channel,
    client: &mut AstarteClient,
) -> eyre::Result<()> {
    // v0.1 Property (allow_unset: false)
    let val_v0 = Double::try_from(42.1)?;
    ForUpdateDevicePropertyV0::set_endpoint(client, "sensor_1", val_v0).await?;

    let IncomingData {
        interface,
        path,
        value,
    } = channel.next_data_event().await?;
    ensure!(interface == ForUpdateDevicePropertyV0::INTERFACE_NAME);
    ensure!(path == "/sensor_1/endpoint");
    check_astarte_value(&AstarteData::Double(val_v0), &value)?;

    let prop = ForUpdateDevicePropertyV0::get_endpoint(client, "sensor_1").await?;
    ensure!(prop == Some(val_v0));
    info!(interface, path, "validated");

    // v0.1 Datastream
    ForUpdateDeviceDatastreamV0::send_stored(client, "sensor_1", val_v0, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        ForUpdateDeviceDatastreamV0::INTERFACE_NAME,
        "/sensor_1/stored",
        &AstarteData::Double(val_v0),
    )
    .await?;

    ForUpdateDeviceDatastreamV0::send_volatile(client, "sensor_1", val_v0, Timestamp::now())
        .await?;
    assert_channel_individual(
        channel,
        ForUpdateDeviceDatastreamV0::INTERFACE_NAME,
        "/sensor_1/volatile",
        &AstarteData::Double(val_v0),
    )
    .await?;

    // Extend with v1.0 interfaces
    client
        .extend_interfaces([
            ForUpdateDevicePropertyV1::interface(),
            ForUpdateDeviceDatastreamV1::interface(),
        ])
        .await?;

    retry(20, || async {
        let interfaces = api.interfaces().await?;
        let set = HashSet::<String>::from_iter(interfaces);

        debug!(interfaces = ?set);

        ensure!(
            set.contains(ForUpdateDevicePropertyV1::INTERFACE_NAME),
            "missing interface"
        );
        ensure!(
            set.contains(ForUpdateDeviceDatastreamV1::INTERFACE_NAME),
            "missing interface"
        );

        Ok(())
    })
    .await?;

    // v1.0 Property (allow_unset: true)
    if ForUpdateDevicePropertyV1::get_endpoint(client, "sensor_1")
        .await?
        .is_some()
    {
        ForUpdateDevicePropertyV1::unset_endpoint(client, "sensor_1").await?;
        let IncomingData {
            interface, path, ..
        } = channel.next_data_event().await?;
        ensure!(interface == ForUpdateDevicePropertyV1::INTERFACE_NAME);
        ensure!(path == "/sensor_1/endpoint");
    }

    ForUpdateDevicePropertyV1::set_endpoint(client, "sensor_1", 21).await?;
    let IncomingData {
        interface,
        path,
        value,
    } = channel.next_data_event().await?;
    ensure!(interface == ForUpdateDevicePropertyV1::INTERFACE_NAME);
    ensure!(path == "/sensor_1/endpoint");
    check_astarte_value(&AstarteData::LongInteger(21), &value)?;

    let prop = ForUpdateDevicePropertyV1::get_endpoint(client, "sensor_1").await?;
    ensure!(prop == Some(21));

    ForUpdateDevicePropertyV1::unset_endpoint(client, "sensor_1").await?;
    let IncomingData {
        interface, path, ..
    } = channel.next_data_event().await?;
    ensure!(interface == ForUpdateDevicePropertyV1::INTERFACE_NAME);
    ensure!(path == "/sensor_1/endpoint");

    let prop = ForUpdateDevicePropertyV1::get_endpoint(client, "sensor_1").await?;
    ensure!(prop.is_none());
    info!(interface, path, "validated");

    // v1.0 Datastream
    ForUpdateDeviceDatastreamV1::send_stored(client, "sensor_1", 21, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        ForUpdateDeviceDatastreamV1::INTERFACE_NAME,
        "/sensor_1/stored",
        &AstarteData::LongInteger(21),
    )
    .await?;

    ForUpdateDeviceDatastreamV1::send_volatile(client, "sensor_1", 21, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        ForUpdateDeviceDatastreamV1::INTERFACE_NAME,
        "/sensor_1/volatile",
        &AstarteData::LongInteger(21),
    )
    .await?;

    Ok(())
}
