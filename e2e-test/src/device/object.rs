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

use astarte_device_sdk::AstarteInterface;
use astarte_device_sdk::aggregate::AstarteObject;
use astarte_device_sdk::types::Double;
use eyre::{bail, ensure, eyre};
use jiff::Timestamp;
use tracing::{info, instrument};

use crate::channel::IncomingData;
use crate::data::AllTypesData;
use crate::utils::check_astarte_value;
use crate::{AstarteClient, Channel};

#[derive(Debug, Clone, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/org.astarte-platform.rust.e2etest.DeviceAggregate.json"
)]
pub(crate) struct DeviceAggregate {
    pub(crate) double_endpoint: Double,
    pub(crate) integer_endpoint: i32,
    pub(crate) boolean_endpoint: bool,
    pub(crate) longinteger_endpoint: i64,
    pub(crate) string_endpoint: String,
    pub(crate) binaryblob_endpoint: Vec<u8>,
    pub(crate) datetime_endpoint: Timestamp,
    pub(crate) doublearray_endpoint: Vec<Double>,
    pub(crate) integerarray_endpoint: Vec<i32>,
    pub(crate) booleanarray_endpoint: Vec<bool>,
    pub(crate) longintegerarray_endpoint: Vec<i64>,
    pub(crate) stringarray_endpoint: Vec<String>,
    pub(crate) binaryblobarray_endpoint: Vec<Vec<u8>>,
    pub(crate) datetimearray_endpoint: Vec<Timestamp>,
}

impl From<AllTypesData> for DeviceAggregate {
    fn from(value: AllTypesData) -> Self {
        Self {
            double_endpoint: value.double_endpoint,
            integer_endpoint: value.integer_endpoint,
            boolean_endpoint: value.boolean_endpoint,
            longinteger_endpoint: value.longinteger_endpoint,
            string_endpoint: value.string_endpoint,
            binaryblob_endpoint: value.binaryblob_endpoint,
            datetime_endpoint: value.datetime_endpoint,
            doublearray_endpoint: value.doublearray_endpoint,
            integerarray_endpoint: value.integerarray_endpoint,
            booleanarray_endpoint: value.booleanarray_endpoint,
            longintegerarray_endpoint: value.longintegerarray_endpoint,
            stringarray_endpoint: value.stringarray_endpoint,
            binaryblobarray_endpoint: value.binaryblobarray_endpoint,
            datetimearray_endpoint: value.datetimearray_endpoint,
        }
    }
}

pub(crate) async fn assert_channel_object(
    channel: &Channel,
    exp_interface: &str,
    exp_path: &str,
    exp_data: AstarteObject,
) -> eyre::Result<()> {
    let IncomingData {
        interface,
        path,
        value,
    } = channel.next_data_event().await?;

    ensure!(interface == exp_interface);
    ensure!(path == exp_path);

    let serde_json::Value::Object(map) = value else {
        bail!("received value that is not a map {value}")
    };

    ensure!(exp_data.len() == map.len());

    for (key, data) in exp_data.into_key_values() {
        let v = map
            .get(&key)
            .ok_or_else(|| eyre!("missing key in object {key}"))?;

        check_astarte_value(&data, v)?;
    }

    info!(interface, path, "validated");

    Ok(())
}

#[instrument(skip_all)]
pub(crate) async fn check(channel: &mut Channel, client: &mut AstarteClient) -> eyre::Result<()> {
    let obj = DeviceAggregate::from(AllTypesData::sample());
    let exp = AstarteObject::from(obj.clone());

    obj.send(client, "sensor_1", Timestamp::now()).await?;
    assert_channel_object(channel, DeviceAggregate::INTERFACE_NAME, "/sensor_1", exp).await?;

    Ok(())
}
