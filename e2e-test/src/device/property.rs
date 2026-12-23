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
use astarte_device_sdk::types::AstarteData;
use eyre::ensure;
use tracing::{info, instrument};

use crate::channel::IncomingData;
use crate::data::{AllTypesData, OVERFLOW_LONG};
use crate::utils::check_astarte_value;
use crate::{AstarteClient, Channel};

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/additional/org.astarte-platform.rust.e2etest.DeviceProperty.json"
)]
pub(crate) struct DeviceProperty;

macro_rules! check_prop_endpoint {
    (
        $channel:expr,
        $client:expr,
        $sensor:literal,
        $endpoint_name:literal,
        $set_fn:ident,
        $get_fn:ident,
        $unset_fn:ident,
        $val:expr
    ) => {{
        let val = $val;
        let expected_path = concat!("/", $sensor, "/", $endpoint_name);

        // Ensure consistent state if the device already existed
        if DeviceProperty::$get_fn($client, $sensor).await?.is_some() {
            DeviceProperty::$unset_fn($client, $sensor).await?;

            let IncomingData {
                interface, path, ..
            } = $channel.next_data_event().await?;

            ensure!(interface == DeviceProperty::INTERFACE_NAME);
            ensure!(path == expected_path);
        }

        // Set property
        DeviceProperty::$set_fn($client, $sensor, val.clone()).await?;

        let IncomingData {
            interface,
            path,
            value,
        } = $channel.next_data_event().await?;

        ensure!(interface == DeviceProperty::INTERFACE_NAME);
        ensure!(path == expected_path);
        check_astarte_value(&AstarteData::from(val.clone()), &value)?;

        let prop = DeviceProperty::$get_fn($client, $sensor).await?;
        ensure!(prop == Some(val));

        // Unset property
        DeviceProperty::$unset_fn($client, $sensor).await?;

        let IncomingData {
            interface, path, ..
        } = $channel.next_data_event().await?;

        ensure!(interface == DeviceProperty::INTERFACE_NAME);
        ensure!(path == expected_path);

        let prop = DeviceProperty::$get_fn($client, $sensor).await?;
        ensure!(prop.is_none());

        info!(interface, path, "validated");
    }};
}

#[instrument(skip_all)]
pub(crate) async fn check(channel: &mut Channel, client: &mut AstarteClient) -> eyre::Result<()> {
    let sample = AllTypesData::sample();

    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "double_endpoint",
        set_double_endpoint,
        get_double_endpoint,
        unset_double_endpoint,
        sample.double_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "integer_endpoint",
        set_integer_endpoint,
        get_integer_endpoint,
        unset_integer_endpoint,
        sample.integer_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "boolean_endpoint",
        set_boolean_endpoint,
        get_boolean_endpoint,
        unset_boolean_endpoint,
        sample.boolean_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "longinteger_endpoint",
        set_longinteger_endpoint,
        get_longinteger_endpoint,
        unset_longinteger_endpoint,
        sample.longinteger_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "string_endpoint",
        set_string_endpoint,
        get_string_endpoint,
        unset_string_endpoint,
        sample.string_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "binaryblob_endpoint",
        set_binaryblob_endpoint,
        get_binaryblob_endpoint,
        unset_binaryblob_endpoint,
        sample.binaryblob_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "datetime_endpoint",
        set_datetime_endpoint,
        get_datetime_endpoint,
        unset_datetime_endpoint,
        sample.datetime_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "doublearray_endpoint",
        set_doublearray_endpoint,
        get_doublearray_endpoint,
        unset_doublearray_endpoint,
        sample.doublearray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "integerarray_endpoint",
        set_integerarray_endpoint,
        get_integerarray_endpoint,
        unset_integerarray_endpoint,
        sample.integerarray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "booleanarray_endpoint",
        set_booleanarray_endpoint,
        get_booleanarray_endpoint,
        unset_booleanarray_endpoint,
        sample.booleanarray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "longintegerarray_endpoint",
        set_longintegerarray_endpoint,
        get_longintegerarray_endpoint,
        unset_longintegerarray_endpoint,
        sample.longintegerarray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "stringarray_endpoint",
        set_stringarray_endpoint,
        get_stringarray_endpoint,
        unset_stringarray_endpoint,
        sample.stringarray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "binaryblobarray_endpoint",
        set_binaryblobarray_endpoint,
        get_binaryblobarray_endpoint,
        unset_binaryblobarray_endpoint,
        sample.binaryblobarray_endpoint
    );
    check_prop_endpoint!(
        channel,
        client,
        "sensor_1",
        "datetimearray_endpoint",
        set_datetimearray_endpoint,
        get_datetimearray_endpoint,
        unset_datetimearray_endpoint,
        sample.datetimearray_endpoint
    );

    // Overflow (> 2^53 + 1)
    check_prop_endpoint!(
        channel,
        client,
        "overflow",
        "longinteger_endpoint",
        set_longinteger_endpoint,
        get_longinteger_endpoint,
        unset_longinteger_endpoint,
        OVERFLOW_LONG
    );
    check_prop_endpoint!(
        channel,
        client,
        "overflow",
        "longintegerarray_endpoint",
        set_longintegerarray_endpoint,
        get_longintegerarray_endpoint,
        unset_longintegerarray_endpoint,
        vec![OVERFLOW_LONG; 4]
    );

    Ok(())
}
