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

use astarte_device_sdk::types::AstarteData;
use astarte_device_sdk::{AstarteInterface, types::Double};
use eyre::ensure;
use jiff::Timestamp;
use tracing::{info, instrument};

use crate::channel::IncomingData;
use crate::data::OVERFLOW_LONG;
use crate::utils::check_astarte_value;
use crate::{AstarteClient, Channel};

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/org.astarte-platform.rust.e2etest.DeviceDatastream.json"
)]
pub(crate) struct DeviceDatastream;

/// Test retention and reliability combinations
#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/org.astarte-platform.rust.e2etest.CustomDeviceDatastream.json"
)]
pub(crate) struct CustomDeviceDatastream;

pub(crate) async fn assert_channel_individual(
    channel: &Channel,
    exp_interface: &str,
    exp_path: &str,
    exp_data: &AstarteData,
) -> eyre::Result<()> {
    let IncomingData {
        interface,
        path,
        value,
    } = channel.next_data_event().await?;

    ensure!(interface == exp_interface);
    ensure!(path == exp_path);
    check_astarte_value(exp_data, &value)?;

    info!(interface, path, "validated");

    Ok(())
}

macro_rules! check_all_14_individual {
    ($iface:ty, $channel:expr, $client:expr) => {{
        let sample = $crate::data::AllTypesData::sample();

        macro_rules! send_and_check {
            ($method:ident, $ep:literal, $val:expr) => {{
                let val = $val;
                <$iface>::$method($client, val.clone(), jiff::Timestamp::now()).await?;
                $crate::device::individual::assert_channel_individual(
                    $channel,
                    <$iface>::INTERFACE_NAME,
                    $ep,
                    &astarte_device_sdk::types::AstarteData::from(val),
                )
                .await?;
            }};
        }

        send_and_check!(
            send_double_endpoint,
            "/double_endpoint",
            sample.double_endpoint
        );
        send_and_check!(
            send_integer_endpoint,
            "/integer_endpoint",
            sample.integer_endpoint
        );
        send_and_check!(
            send_boolean_endpoint,
            "/boolean_endpoint",
            sample.boolean_endpoint
        );
        send_and_check!(
            send_longinteger_endpoint,
            "/longinteger_endpoint",
            sample.longinteger_endpoint
        );
        send_and_check!(
            send_string_endpoint,
            "/string_endpoint",
            sample.string_endpoint
        );
        send_and_check!(
            send_binaryblob_endpoint,
            "/binaryblob_endpoint",
            sample.binaryblob_endpoint
        );
        send_and_check!(
            send_datetime_endpoint,
            "/datetime_endpoint",
            sample.datetime_endpoint
        );
        send_and_check!(
            send_doublearray_endpoint,
            "/doublearray_endpoint",
            sample.doublearray_endpoint
        );
        send_and_check!(
            send_integerarray_endpoint,
            "/integerarray_endpoint",
            sample.integerarray_endpoint
        );
        send_and_check!(
            send_booleanarray_endpoint,
            "/booleanarray_endpoint",
            sample.booleanarray_endpoint
        );
        send_and_check!(
            send_longintegerarray_endpoint,
            "/longintegerarray_endpoint",
            sample.longintegerarray_endpoint
        );
        send_and_check!(
            send_stringarray_endpoint,
            "/stringarray_endpoint",
            sample.stringarray_endpoint
        );
        send_and_check!(
            send_binaryblobarray_endpoint,
            "/binaryblobarray_endpoint",
            sample.binaryblobarray_endpoint
        );
        send_and_check!(
            send_datetimearray_endpoint,
            "/datetimearray_endpoint",
            sample.datetimearray_endpoint
        );
    }};
}

pub(crate) use check_all_14_individual;

#[instrument(skip_all)]
pub(crate) async fn check(channel: &mut Channel, client: &mut AstarteClient) -> eyre::Result<()> {
    check_all_14_individual!(DeviceDatastream, channel, client);

    // Overflow (> 2^53 + 1)
    DeviceDatastream::send_longinteger_endpoint(client, OVERFLOW_LONG, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        DeviceDatastream::INTERFACE_NAME,
        "/longinteger_endpoint",
        &AstarteData::LongInteger(OVERFLOW_LONG),
    )
    .await?;

    let overflow_arr = vec![OVERFLOW_LONG; 4];
    DeviceDatastream::send_longintegerarray_endpoint(
        client,
        overflow_arr.clone(),
        Timestamp::now(),
    )
    .await?;
    assert_channel_individual(
        channel,
        DeviceDatastream::INTERFACE_NAME,
        "/longintegerarray_endpoint",
        &AstarteData::LongIntegerArray(overflow_arr),
    )
    .await?;

    // Custom retention and reliability combinations
    let d_val = Double::try_from(35.2)?;
    CustomDeviceDatastream::send_volatile_unreliable(client, 42, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/volatileUnreliable",
        &AstarteData::LongInteger(42),
    )
    .await?;

    CustomDeviceDatastream::send_volatile_guaranteed(client, false, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/volatileGuaranteed",
        &AstarteData::Boolean(false),
    )
    .await?;

    CustomDeviceDatastream::send_volatile_unique(client, d_val, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/volatileUnique",
        &AstarteData::Double(d_val),
    )
    .await?;

    CustomDeviceDatastream::send_stored_unreliable(client, 42, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/storedUnreliable",
        &AstarteData::LongInteger(42),
    )
    .await?;

    CustomDeviceDatastream::send_stored_guaranteed(client, false, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/storedGuaranteed",
        &AstarteData::Boolean(false),
    )
    .await?;

    CustomDeviceDatastream::send_stored_unique(client, d_val, Timestamp::now()).await?;
    assert_channel_individual(
        channel,
        CustomDeviceDatastream::INTERFACE_NAME,
        "/storedUnique",
        &AstarteData::Double(d_val),
    )
    .await?;

    Ok(())
}
