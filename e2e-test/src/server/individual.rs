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

use std::fmt::Debug;
use std::time::Duration;

use astarte_device_sdk::types::{AstarteData, Double};
use astarte_device_sdk::{AstarteInterface, Client, FromEvent};
use eyre::{OptionExt, ensure};
use jiff::Timestamp;
use tracing::{error, info, instrument};

use crate::AstarteClient;
use crate::api::ApiClient;
use crate::data::OVERFLOW_LONG;

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/additional/org.astarte-platform.rust.e2etest.ServerDatastream.json"
)]
pub(crate) enum ServerDatastream {
    #[mapping(endpoint = "/double_endpoint")]
    Double(Double),
    #[mapping(endpoint = "/integer_endpoint")]
    Integer(i32),
    #[mapping(endpoint = "/boolean_endpoint")]
    Boolean(bool),
    #[mapping(endpoint = "/longinteger_endpoint")]
    LongInteger(i64),
    #[mapping(endpoint = "/string_endpoint")]
    String(String),
    #[mapping(endpoint = "/binaryblob_endpoint")]
    BinaryBlob(Vec<u8>),
    #[mapping(endpoint = "/datetime_endpoint")]
    DateTime(Timestamp),
    #[mapping(endpoint = "/doublearray_endpoint")]
    DoubleArray(Vec<Double>),
    #[mapping(endpoint = "/integerarray_endpoint")]
    IntegerArray(Vec<i32>),
    #[mapping(endpoint = "/booleanarray_endpoint")]
    BooleanArray(Vec<bool>),
    #[mapping(endpoint = "/longintegerarray_endpoint")]
    LongIntegerArray(Vec<i64>),
    #[mapping(endpoint = "/stringarray_endpoint")]
    StringArray(Vec<String>),
    #[mapping(endpoint = "/binaryblobarray_endpoint")]
    BinaryBlobArray(Vec<Vec<u8>>),
    #[mapping(endpoint = "/datetimearray_endpoint")]
    DateTimeArray(Vec<Timestamp>),
}

pub(crate) async fn validate_server_individual_event<T>(
    api: &ApiClient,
    client: &AstarteClient,
    interface_name: &str,
    path: &str,
    payload: &AstarteData,
    expected: T,
) -> eyre::Result<()>
where
    T: FromEvent + PartialEq + Debug,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    api.send_individual(interface_name, path, payload).await?;

    let event = tokio::time::timeout(Duration::from_secs(2), client.recv_data())
        .await
        .inspect_err(|_| {
            error!(interface = interface_name, path, "timeout reached");
        })?
        .ok_or_eyre("disconnected")?;

    ensure!(event.interface == interface_name);
    ensure!(event.path == path);

    let parsed = T::from_event(event)?;
    ensure!(parsed == expected);

    info!(interface = interface_name, path, "validated");

    Ok(())
}

macro_rules! check_all_14_server_individual {
    ($enum_ty:ident, $api:expr, $client:expr) => {{
        let sample = $crate::data::AllTypesData::sample();

        macro_rules! send_and_check {
            ($ep:literal, $variant:ident, $val:expr) => {{
                let val = $val;
                $crate::server::individual::validate_server_individual_event(
                    $api,
                    $client,
                    $enum_ty::INTERFACE_NAME,
                    $ep,
                    &astarte_device_sdk::types::AstarteData::from(val.clone()),
                    $enum_ty::$variant(val),
                )
                .await?;
            }};
        }

        send_and_check!("/double_endpoint", Double, sample.double_endpoint);
        send_and_check!("/integer_endpoint", Integer, sample.integer_endpoint);
        send_and_check!("/boolean_endpoint", Boolean, sample.boolean_endpoint);
        send_and_check!(
            "/longinteger_endpoint",
            LongInteger,
            sample.longinteger_endpoint
        );
        send_and_check!("/string_endpoint", String, sample.string_endpoint);
        send_and_check!(
            "/binaryblob_endpoint",
            BinaryBlob,
            sample.binaryblob_endpoint
        );
        send_and_check!("/datetime_endpoint", DateTime, sample.datetime_endpoint);
        send_and_check!(
            "/doublearray_endpoint",
            DoubleArray,
            sample.doublearray_endpoint
        );
        send_and_check!(
            "/integerarray_endpoint",
            IntegerArray,
            sample.integerarray_endpoint
        );
        send_and_check!(
            "/booleanarray_endpoint",
            BooleanArray,
            sample.booleanarray_endpoint
        );
        send_and_check!(
            "/longintegerarray_endpoint",
            LongIntegerArray,
            sample.longintegerarray_endpoint
        );
        send_and_check!(
            "/stringarray_endpoint",
            StringArray,
            sample.stringarray_endpoint
        );
        send_and_check!(
            "/binaryblobarray_endpoint",
            BinaryBlobArray,
            sample.binaryblobarray_endpoint
        );
        send_and_check!(
            "/datetimearray_endpoint",
            DateTimeArray,
            sample.datetimearray_endpoint
        );
    }};
}

pub(crate) use check_all_14_server_individual;

#[instrument(skip_all)]
pub(crate) async fn check(api: &ApiClient, client: &AstarteClient) -> eyre::Result<()> {
    check_all_14_server_individual!(ServerDatastream, api, client);

    // Overflow (> 2^53 + 1)
    validate_server_individual_event(
        api,
        client,
        ServerDatastream::INTERFACE_NAME,
        "/longinteger_endpoint",
        &AstarteData::LongInteger(OVERFLOW_LONG),
        ServerDatastream::LongInteger(OVERFLOW_LONG),
    )
    .await?;

    let overflow_arr = vec![OVERFLOW_LONG; 4];
    validate_server_individual_event(
        api,
        client,
        ServerDatastream::INTERFACE_NAME,
        "/longintegerarray_endpoint",
        &AstarteData::LongIntegerArray(overflow_arr.clone()),
        ServerDatastream::LongIntegerArray(overflow_arr),
    )
    .await?;

    Ok(())
}
