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

use std::time::Duration;

use astarte_device_sdk::types::{AstarteData, Double};
use astarte_device_sdk::{AstarteInterface, Client, FromEvent};
use eyre::{OptionExt, ensure};
use jiff::Timestamp;
use tracing::{info, instrument};

use crate::AstarteClient;
use crate::api::ApiClient;
use crate::data::{AllTypesData, OVERFLOW_LONG};

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/additional/org.astarte-platform.rust.e2etest.ServerProperty.json"
)]
pub(crate) enum ServerProperty {
    #[mapping(endpoint = "/%{sensor_id}/double_endpoint")]
    Double {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Double>,
    },
    #[mapping(endpoint = "/%{sensor_id}/integer_endpoint")]
    Integer {
        #[mapping(param)]
        sensor_id: String,
        value: Option<i32>,
    },
    #[mapping(endpoint = "/%{sensor_id}/boolean_endpoint")]
    Boolean {
        #[mapping(param)]
        sensor_id: String,
        value: Option<bool>,
    },
    #[mapping(endpoint = "/%{sensor_id}/longinteger_endpoint")]
    LongInteger {
        #[mapping(param)]
        sensor_id: String,
        value: Option<i64>,
    },
    #[mapping(endpoint = "/%{sensor_id}/string_endpoint")]
    String {
        #[mapping(param)]
        sensor_id: String,
        value: Option<String>,
    },
    #[mapping(endpoint = "/%{sensor_id}/binaryblob_endpoint")]
    BinaryBlob {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<u8>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/datetime_endpoint")]
    DateTime {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Timestamp>,
    },
    #[mapping(endpoint = "/%{sensor_id}/doublearray_endpoint")]
    DoubleArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<Double>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/integerarray_endpoint")]
    IntegerArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<i32>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/booleanarray_endpoint")]
    BooleanArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<bool>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/longintegerarray_endpoint")]
    LongIntegerArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<i64>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/stringarray_endpoint")]
    StringArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<String>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/binaryblobarray_endpoint")]
    BinaryBlobArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<Vec<u8>>>,
    },
    #[mapping(endpoint = "/%{sensor_id}/datetimearray_endpoint")]
    DateTimeArray {
        #[mapping(param)]
        sensor_id: String,
        value: Option<Vec<Timestamp>>,
    },
}

macro_rules! check_server_prop_endpoint {
    (
        $api:expr,
        $client:expr,
        $sensor:literal,
        $endpoint_name:literal,
        $variant:ident,
        $get_fn:ident,
        $val:expr
    ) => {{
        let val = $val;
        let expected_path = concat!("/", $sensor, "/", $endpoint_name);
        let astarte_val = AstarteData::from(val.clone());

        $api.send_individual(ServerProperty::INTERFACE_NAME, expected_path, &astarte_val)
            .await?;

        let event = tokio::time::timeout(Duration::from_secs(2), $client.recv_data())
            .await?
            .ok_or_eyre("disconnected")?;
        ensure!(event.interface == ServerProperty::INTERFACE_NAME);
        ensure!(event.path == expected_path);

        let parsed = ServerProperty::from_event(event)?;
        ensure!(
            parsed
                == ServerProperty::$variant {
                    sensor_id: $sensor.to_string(),
                    value: Some(val.clone()),
                }
        );

        let prop = ServerProperty::$get_fn($client, $sensor).await?;
        ensure!(prop == Some(val));

        $api.unset(ServerProperty::INTERFACE_NAME, expected_path)
            .await?;

        let event = tokio::time::timeout(Duration::from_secs(2), $client.recv_data())
            .await?
            .ok_or_eyre("disconnected")?;
        ensure!(event.interface == ServerProperty::INTERFACE_NAME);
        ensure!(event.path == expected_path);

        let parsed = ServerProperty::from_event(event)?;
        ensure!(
            parsed
                == ServerProperty::$variant {
                    sensor_id: $sensor.to_string(),
                    value: None,
                }
        );

        let prop = ServerProperty::$get_fn($client, $sensor).await?;
        ensure!(prop.is_none());

        info!(
            interface = ServerProperty::INTERFACE_NAME,
            path = expected_path,
            "validated"
        );
    }};
}

#[instrument(skip_all)]
pub(crate) async fn check(api: &ApiClient, client: &AstarteClient) -> eyre::Result<()> {
    let sample = AllTypesData::sample();

    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "double_endpoint",
        Double,
        get_double_endpoint,
        sample.double_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "integer_endpoint",
        Integer,
        get_integer_endpoint,
        sample.integer_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "boolean_endpoint",
        Boolean,
        get_boolean_endpoint,
        sample.boolean_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "longinteger_endpoint",
        LongInteger,
        get_longinteger_endpoint,
        sample.longinteger_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "string_endpoint",
        String,
        get_string_endpoint,
        sample.string_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "binaryblob_endpoint",
        BinaryBlob,
        get_binaryblob_endpoint,
        sample.binaryblob_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "datetime_endpoint",
        DateTime,
        get_datetime_endpoint,
        sample.datetime_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "doublearray_endpoint",
        DoubleArray,
        get_doublearray_endpoint,
        sample.doublearray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "integerarray_endpoint",
        IntegerArray,
        get_integerarray_endpoint,
        sample.integerarray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "booleanarray_endpoint",
        BooleanArray,
        get_booleanarray_endpoint,
        sample.booleanarray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "longintegerarray_endpoint",
        LongIntegerArray,
        get_longintegerarray_endpoint,
        sample.longintegerarray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "stringarray_endpoint",
        StringArray,
        get_stringarray_endpoint,
        sample.stringarray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "binaryblobarray_endpoint",
        BinaryBlobArray,
        get_binaryblobarray_endpoint,
        sample.binaryblobarray_endpoint
    );
    check_server_prop_endpoint!(
        api,
        client,
        "sensor_1",
        "datetimearray_endpoint",
        DateTimeArray,
        get_datetimearray_endpoint,
        sample.datetimearray_endpoint
    );

    // Overflow (> 2^53 + 1)
    check_server_prop_endpoint!(
        api,
        client,
        "overflow",
        "longinteger_endpoint",
        LongInteger,
        get_longinteger_endpoint,
        OVERFLOW_LONG
    );
    check_server_prop_endpoint!(
        api,
        client,
        "overflow",
        "longintegerarray_endpoint",
        LongIntegerArray,
        get_longintegerarray_endpoint,
        vec![OVERFLOW_LONG; 4]
    );

    Ok(())
}
