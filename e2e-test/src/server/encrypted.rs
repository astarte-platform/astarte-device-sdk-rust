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
use astarte_device_sdk::types::Double;
use jiff::Timestamp;
use tracing::instrument;

use crate::AstarteClient;
use crate::api::ApiClient;
use crate::data::AllTypesData;

use super::individual::check_all_14_server_individual;
use super::object::validate_server_object_event;

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/encrypted/org.astarte-platform.rust.e2etest.EncryptedServerDatastream.json"
)]
pub(crate) enum EncryptedServerDatastream {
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

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../../interfaces/encrypted/org.astarte-platform.rust.e2etest.EncryptedServerAggregate.json"
)]
pub(crate) struct EncryptedServerAggregate {
    #[mapping(param)]
    pub(crate) sensor_id: String,
    pub(crate) double_endpoint: Option<Double>,
    pub(crate) integer_endpoint: Option<i32>,
    pub(crate) boolean_endpoint: Option<bool>,
    pub(crate) longinteger_endpoint: Option<i64>,
    pub(crate) string_endpoint: Option<String>,
    pub(crate) binaryblob_endpoint: Option<Vec<u8>>,
    pub(crate) datetime_endpoint: Option<Timestamp>,
    pub(crate) doublearray_endpoint: Option<Vec<Double>>,
    pub(crate) integerarray_endpoint: Option<Vec<i32>>,
    pub(crate) booleanarray_endpoint: Option<Vec<bool>>,
    pub(crate) longintegerarray_endpoint: Option<Vec<i64>>,
    pub(crate) stringarray_endpoint: Option<Vec<String>>,
    pub(crate) binaryblobarray_endpoint: Option<Vec<Vec<u8>>>,
    pub(crate) datetimearray_endpoint: Option<Vec<Timestamp>>,
}

impl From<(&str, AllTypesData)> for EncryptedServerAggregate {
    fn from((sensor_id, value): (&str, AllTypesData)) -> Self {
        Self {
            sensor_id: sensor_id.to_string(),
            double_endpoint: Some(value.double_endpoint),
            integer_endpoint: Some(value.integer_endpoint),
            boolean_endpoint: Some(value.boolean_endpoint),
            longinteger_endpoint: Some(value.longinteger_endpoint),
            string_endpoint: Some(value.string_endpoint),
            binaryblob_endpoint: Some(value.binaryblob_endpoint),
            datetime_endpoint: Some(value.datetime_endpoint),
            doublearray_endpoint: Some(value.doublearray_endpoint),
            integerarray_endpoint: Some(value.integerarray_endpoint),
            booleanarray_endpoint: Some(value.booleanarray_endpoint),
            longintegerarray_endpoint: Some(value.longintegerarray_endpoint),
            stringarray_endpoint: Some(value.stringarray_endpoint),
            binaryblobarray_endpoint: Some(value.binaryblobarray_endpoint),
            datetimearray_endpoint: Some(value.datetimearray_endpoint),
        }
    }
}

#[instrument(skip_all)]
pub(crate) async fn check(api: &ApiClient, client: &AstarteClient) -> eyre::Result<()> {
    check_all_14_server_individual!(EncryptedServerDatastream, api, client);

    let sample = AllTypesData::sample();
    let expected = EncryptedServerAggregate::from(("sensor_1", sample.clone()));

    validate_server_object_event(
        api,
        client,
        EncryptedServerAggregate::INTERFACE_NAME,
        "/sensor_1",
        &sample,
        expected,
    )
    .await?;

    Ok(())
}
