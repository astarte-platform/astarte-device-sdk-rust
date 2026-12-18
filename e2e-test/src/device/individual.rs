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

use std::collections::HashMap;

use astarte_device_sdk::error::ErrorKind;
use astarte_device_sdk::{AstarteData, Client};
use eyre::ensure;
use jiff::Timestamp;
use tracing::{info, instrument};

use crate::channel::IncomingData;
use crate::data::InterfaceData;
use crate::utils::check_astarte_value;
use crate::{AstarteClient, Channel};

#[derive(Debug)]
struct DeviceDatastream {}

impl InterfaceData for DeviceDatastream {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.DeviceDatastream".to_string()
    }
}

/// Send a value with a long integer > 2^53 + 1
#[derive(Debug)]
struct DeviceDatastreamOverflow {}

impl InterfaceData for DeviceDatastreamOverflow {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.DeviceDatastream".to_string()
    }

    fn data() -> eyre::Result<HashMap<String, AstarteData>> {
        let mut data = HashMap::with_capacity(2);

        data.insert(
            "/longinteger_endpoint".to_string(),
            AstarteData::LongInteger(2i64.pow(55)),
        );
        data.insert(
            "/longintegerarray_endpoint".to_string(),
            AstarteData::LongIntegerArray(vec![2i64.pow(55); 4]),
        );

        Ok(data)
    }
}

/// Test retention and reliability combinations
#[derive(Debug)]
struct CustomDeviceDatastream {}

impl InterfaceData for CustomDeviceDatastream {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.CustomDeviceDatastream".to_string()
    }

    fn data() -> eyre::Result<HashMap<String, AstarteData>> {
        let data = HashMap::from_iter(
            [
                ("/volatileUnreliable", AstarteData::LongInteger(42)),
                ("/volatileGuaranteed", AstarteData::Boolean(false)),
                ("/volatileUnique", AstarteData::try_from(35.2)?),
                ("/storedUnreliable", AstarteData::LongInteger(42)),
                ("/storedGuaranteed", AstarteData::Boolean(false)),
                ("/storedUnique", AstarteData::try_from(35.2)?),
            ]
            .map(|(k, v)| (k.to_string(), v)),
        );

        Ok(data)
    }
}

/// Send a stored binary blob over the default maximum payload size (1 MiB).
///
/// The size is checked before the payload is stored, so the endpoint must have retention stored.
/// Afterwards a small payload must be the next event received, so the rejected one was never
/// stored nor sent.
async fn check_payload_too_large(
    channel: &mut Channel,
    client: &mut AstarteClient,
) -> eyre::Result<()> {
    let interface_name = CustomDeviceDatastream::interface();
    let path = "/storedBinaryblob";
    let data = AstarteData::BinaryBlob(vec![0; 1024 * 1024 + 1]);

    let err = client
        .send_individual_with_timestamp(&interface_name, path, data, Timestamp::now())
        .await
        .err()
        .ok_or_else(|| eyre::eyre!("payload over the maximum was accepted"))?;

    ensure!(
        *err.kind() == ErrorKind::PayloadTooLarge,
        "expected a payload too large error, got: {err}"
    );

    let data = AstarteData::BinaryBlob(vec![0]);
    client
        .send_individual_with_timestamp(&interface_name, path, data.clone(), Timestamp::now())
        .await?;

    let event = channel.next_data_event().await?;
    ensure!(event.interface == interface_name);
    ensure!(event.path == path);
    check_astarte_value(&data, &event.value)?;

    Ok(())
}

pub(crate) async fn validate_individual<T>(
    channel: &mut Channel,
    client: &mut AstarteClient,
) -> eyre::Result<()>
where
    T: InterfaceData,
{
    let data = T::data()?;
    let interface_name = T::interface();

    for (data_path, data) in data {
        client
            .send_individual_with_timestamp(
                &interface_name,
                &data_path,
                data.clone(),
                Timestamp::now(),
            )
            .await?;

        let IncomingData {
            interface,
            path,
            value,
        } = channel.next_data_event().await?;

        ensure!(interface == interface_name);
        ensure!(path == data_path);
        check_astarte_value(&data, &value)?;

        info!(interface, path, "validated")
    }

    Ok(())
}

#[instrument(skip_all)]
pub(crate) async fn check(channel: &mut Channel, client: &mut AstarteClient) -> eyre::Result<()> {
    validate_individual::<DeviceDatastream>(channel, client).await?;
    validate_individual::<DeviceDatastreamOverflow>(channel, client).await?;
    validate_individual::<CustomDeviceDatastream>(channel, client).await?;
    check_payload_too_large(channel, client).await?;

    Ok(())
}
