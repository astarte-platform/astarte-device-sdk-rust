// This file is part of Astarte.
//
// Copyright 2024-2026 SECO Mind Srl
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

use astarte_device_sdk::types::{AstarteData, Double};
use jiff::Timestamp;

use crate::utils::{base64_decode, convert_type_to_json, timestamp_from_rfc3339};

pub(crate) const OVERFLOW_LONG: i64 = 2i64.pow(55);

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AllTypesData {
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

impl AllTypesData {
    pub(crate) fn sample() -> Self {
        Self {
            double_endpoint: Double::try_from(4.35).unwrap(),
            integer_endpoint: 1,
            boolean_endpoint: true,
            longinteger_endpoint: 45_543_543_534,
            string_endpoint: "Hello".to_string(),
            binaryblob_endpoint: base64_decode("aGVsbG8=").unwrap(),
            datetime_endpoint: timestamp_from_rfc3339("2021-09-29T17:46:48.000Z").unwrap(),
            doublearray_endpoint: [43.5, 10.5, 11.9]
                .into_iter()
                .map(|v| Double::try_from(v).unwrap())
                .collect(),
            integerarray_endpoint: vec![-4, 123, -2222, 30],
            booleanarray_endpoint: vec![true, false],
            longintegerarray_endpoint: vec![53_267_895_478, 53_267_895_428, 53_267_895_118],
            stringarray_endpoint: vec!["Test ".to_string(), "String".to_string()],
            binaryblobarray_endpoint: ["aGVsbG8=", "aGVsbG8="]
                .into_iter()
                .map(|s| base64_decode(s).unwrap())
                .collect(),
            datetimearray_endpoint: ["2021-10-23T17:46:48.000Z", "2021-11-11T17:46:48.000Z"]
                .into_iter()
                .map(|s| timestamp_from_rfc3339(s).unwrap())
                .collect(),
        }
    }

    pub(crate) fn to_json_map(&self) -> HashMap<String, serde_json::Value> {
        HashMap::from([
            (
                "double_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.double_endpoint)),
            ),
            (
                "integer_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.integer_endpoint)),
            ),
            (
                "boolean_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.boolean_endpoint)),
            ),
            (
                "longinteger_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.longinteger_endpoint)),
            ),
            (
                "string_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.string_endpoint.clone())),
            ),
            (
                "binaryblob_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.binaryblob_endpoint.clone())),
            ),
            (
                "datetime_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.datetime_endpoint)),
            ),
            (
                "doublearray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.doublearray_endpoint.clone())),
            ),
            (
                "integerarray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.integerarray_endpoint.clone())),
            ),
            (
                "booleanarray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.booleanarray_endpoint.clone())),
            ),
            (
                "longintegerarray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.longintegerarray_endpoint.clone())),
            ),
            (
                "stringarray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.stringarray_endpoint.clone())),
            ),
            (
                "binaryblobarray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.binaryblobarray_endpoint.clone())),
            ),
            (
                "datetimearray_endpoint".to_string(),
                convert_type_to_json(&AstarteData::from(self.datetimearray_endpoint.clone())),
            ),
        ])
    }
}
