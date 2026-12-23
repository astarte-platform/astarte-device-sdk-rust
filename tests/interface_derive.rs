// This file is part of Astarte.
//
// Copyright 2026 SECO Mind Srl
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

#![cfg(feature = "derive")]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use astarte_device_sdk::aggregate::AstarteObject;
use astarte_device_sdk::astarte_interfaces::Interface;
use astarte_device_sdk::builder::DeviceBuilder;
use astarte_device_sdk::error::{AstarteError, ErrorKind, InterfaceError};
use astarte_device_sdk::event::{ConnectionEvent, DeviceStatus, Event, FromEventError};
use astarte_device_sdk::properties::PropAccess;
use astarte_device_sdk::store::StoredProp;
use astarte_device_sdk::store::memory::MemoryStore;
use astarte_device_sdk::transport::mqtt::{Credential, Mqtt, MqttArgs};
use astarte_device_sdk::types::Double;
use astarte_device_sdk::{
    AstarteData, AstarteInterface, Client, DeviceEvent, FromEvent, Timestamp, Value,
};
use pretty_assertions::assert_eq;

#[derive(Debug, Clone, PartialEq)]
enum RecordedCall {
    Individual {
        interface: String,
        path: String,
        data: AstarteData,
        timestamp: Option<Timestamp>,
    },
    Object {
        interface: String,
        base_path: String,
        data: AstarteObject,
        timestamp: Option<Timestamp>,
    },
    SetProperty {
        interface: String,
        path: String,
        data: AstarteData,
    },
    UnsetProperty {
        interface: String,
        path: String,
    },
}

#[derive(Clone, Default)]
struct RecordingClient {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    props: Arc<Mutex<HashMap<(String, String), AstarteData>>>,
}

impl RecordingClient {
    fn take_calls(&self) -> Vec<RecordedCall> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn insert_prop(&self, interface: &str, path: &str, data: AstarteData) {
        self.props
            .lock()
            .unwrap()
            .insert((interface.to_string(), path.to_string()), data);
    }
}

impl Client for RecordingClient {
    async fn send_individual(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> Result<(), AstarteError> {
        self.calls.lock().unwrap().push(RecordedCall::Individual {
            interface: interface_name.to_string(),
            path: mapping_path.to_string(),
            data,
            timestamp: None,
        });
        Ok(())
    }

    async fn send_individual_with_timestamp(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
        timestamp: Timestamp,
    ) -> Result<(), AstarteError> {
        self.calls.lock().unwrap().push(RecordedCall::Individual {
            interface: interface_name.to_string(),
            path: mapping_path.to_string(),
            data,
            timestamp: Some(timestamp),
        });
        Ok(())
    }

    async fn send_object(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
    ) -> Result<(), AstarteError> {
        self.calls.lock().unwrap().push(RecordedCall::Object {
            interface: interface_name.to_string(),
            base_path: base_path.to_string(),
            data,
            timestamp: None,
        });
        Ok(())
    }

    async fn send_object_with_timestamp(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
        timestamp: Timestamp,
    ) -> Result<(), AstarteError> {
        self.calls.lock().unwrap().push(RecordedCall::Object {
            interface: interface_name.to_string(),
            base_path: base_path.to_string(),
            data,
            timestamp: Some(timestamp),
        });
        Ok(())
    }

    async fn set_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> Result<(), AstarteError> {
        self.props.lock().unwrap().insert(
            (interface_name.to_string(), mapping_path.to_string()),
            data.clone(),
        );
        self.calls.lock().unwrap().push(RecordedCall::SetProperty {
            interface: interface_name.to_string(),
            path: mapping_path.to_string(),
            data,
        });
        Ok(())
    }

    async fn unset_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
    ) -> Result<(), AstarteError> {
        self.props
            .lock()
            .unwrap()
            .remove(&(interface_name.to_string(), mapping_path.to_string()));
        self.calls
            .lock()
            .unwrap()
            .push(RecordedCall::UnsetProperty {
                interface: interface_name.to_string(),
                path: mapping_path.to_string(),
            });
        Ok(())
    }

    async fn recv(&mut self) -> Option<Event> {
        None
    }

    async fn recv_connection(&mut self) -> Option<ConnectionEvent> {
        None
    }

    async fn recv_data(&self) -> Option<DeviceEvent> {
        None
    }

    async fn get_cert_expiry(&self) -> Option<Timestamp> {
        None
    }

    async fn disconnect(&self) -> Result<(), AstarteError> {
        Ok(())
    }

    fn is_registered(&self) -> bool {
        true
    }

    fn is_connected(&self) -> bool {
        true
    }

    fn is_online(&self) -> bool {
        true
    }

    fn get_status(&self) -> ConnectionEvent {
        ConnectionEvent::new(DeviceStatus::Online)
    }

    async fn wait_for_status<F>(&self, _f: F) -> Result<(), AstarteError>
    where
        F: FnMut(&ConnectionEvent) -> bool + Send + Sync + 'static,
    {
        Ok(())
    }
}

impl PropAccess for RecordingClient {
    async fn property(
        &self,
        interface: &str,
        path: &str,
    ) -> Result<Option<AstarteData>, AstarteError> {
        Ok(self
            .props
            .lock()
            .unwrap()
            .get(&(interface.to_string(), path.to_string()))
            .cloned())
    }

    async fn interface_props(&self, _interface: &str) -> Result<Vec<StoredProp>, AstarteError> {
        Ok(Vec::new())
    }

    async fn all_props(&self) -> Result<Vec<StoredProp>, AstarteError> {
        Ok(Vec::new())
    }

    async fn device_props(&self) -> Result<Vec<StoredProp>, AstarteError> {
        Ok(Vec::new())
    }

    async fn server_props(&self) -> Result<Vec<StoredProp>, AstarteError> {
        Ok(Vec::new())
    }
}

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../examples/object_datastream/interfaces/org.astarte-platform.rust.examples.object-datastream.DeviceDatastream.json"
)]
struct ExampleDeviceObject {
    endpoint1: Double,
    endpoint2: Option<String>,
    endpoint3: Vec<bool>,
}

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceObject.json"
)]
struct StaticDeviceObject {
    longinteger: i64,
    boolean: bool,
}

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    path = "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceAggregate.json"
)]
struct AllTypesDeviceObject {
    double_endpoint: Double,
    integer_endpoint: i32,
    boolean_endpoint: bool,
    longinteger_endpoint: i64,
    string_endpoint: String,
    binaryblob_endpoint: Vec<u8>,
    datetime_endpoint: Timestamp,
    doublearray_endpoint: Vec<Double>,
    integerarray_endpoint: Vec<i32>,
    booleanarray_endpoint: Vec<bool>,
    longintegerarray_endpoint: Vec<i64>,
    stringarray_endpoint: Vec<String>,
    binaryblobarray_endpoint: Vec<Vec<u8>>,
    datetimearray_endpoint: Vec<Timestamp>,
}

#[derive(Debug, AstarteInterface)]
#[astarte_interface(
    rename_all = "camelCase",
    json = r#"{
        "interface_name": "com.example.DeviceObjectReq",
        "version_major": 1,
        "version_minor": 2,
        "type": "datastream",
        "aggregation": "object",
        "ownership": "device",
        "mappings": [
            { "endpoint": "/%{zone}/%{id}/sensorValue", "type": "integer", "required": true },
            { "endpoint": "/%{zone}/%{id}/customLabel", "type": "string", "required": false },
            { "endpoint": "/%{zone}/%{id}/optBytes", "type": "binaryblob" }
        ]
    }"#
)]
struct RenamedRequiredDeviceObject<'a> {
    sensor_value: i32,
    #[mapping(rename = "customLabel")]
    label: Option<&'a str>,
    opt_bytes: Option<&'a [u8]>,
}

#[tokio::test]
async fn device_object_send_and_introspection() {
    let client = RecordingClient::default();
    let ts = Timestamp::from_second(1_700_000_000).unwrap();

    assert_eq!(
        ExampleDeviceObject::INTERFACE_NAME,
        "org.astarte-platform.rust.examples.object-datastream.DeviceDatastream"
    );
    assert_eq!(ExampleDeviceObject::VERSION_MAJOR, 0);
    assert_eq!(ExampleDeviceObject::VERSION_MINOR, 1);
    assert_eq!(
        ExampleDeviceObject::interface().interface_name(),
        ExampleDeviceObject::INTERFACE_NAME
    );

    // Verify the generated Interface works directly with DeviceBuilder introspection.
    let mqtt = Mqtt::new(MqttArgs {
        realm: "realm".to_string(),
        device_id: "device_id".to_string(),
        credential: Credential::secret("secret"),
        pairing_url: "http://api.astarte.localhost/pairing".parse().unwrap(),
    });
    DeviceBuilder::new()
        .store(MemoryStore::new())
        .interface(ExampleDeviceObject::interface())
        .unwrap()
        .interface(StaticDeviceObject::interface())
        .unwrap()
        .connection(mqtt);

    let obj = ExampleDeviceObject {
        endpoint1: Double::try_from(12.5).unwrap(),
        endpoint2: None,
        endpoint3: vec![true, false],
    };
    obj.send(&client, 23, ts).await.unwrap();

    let calls = client.take_calls();
    assert_eq!(
        calls,
        vec![RecordedCall::Object {
            interface: ExampleDeviceObject::INTERFACE_NAME.to_string(),
            base_path: "/23".to_string(),
            data: AstarteObject::from_iter([
                (
                    "endpoint1".to_string(),
                    AstarteData::Double(Double::try_from(12.5).unwrap())
                ),
                (
                    "endpoint3".to_string(),
                    AstarteData::BooleanArray(vec![true, false])
                ),
            ]),
            timestamp: Some(ts),
        }]
    );

    let static_obj = StaticDeviceObject {
        longinteger: 99,
        boolean: true,
    };
    static_obj.send(&client).await.unwrap();
    assert_eq!(
        client.take_calls(),
        vec![RecordedCall::Object {
            interface: StaticDeviceObject::INTERFACE_NAME.to_string(),
            base_path: "/endpoint".to_string(),
            data: AstarteObject::from_iter([
                ("longinteger".to_string(), AstarteData::LongInteger(99)),
                ("boolean".to_string(), AstarteData::Boolean(true)),
            ]),
            timestamp: None,
        }]
    );

    let renamed = RenamedRequiredDeviceObject {
        sensor_value: 7,
        label: Some("ok"),
        opt_bytes: Some(&[1, 2, 3]),
    };
    renamed.send(&client, "north", 4).await.unwrap();
    assert_eq!(
        client.take_calls(),
        vec![RecordedCall::Object {
            interface: "com.example.DeviceObjectReq".to_string(),
            base_path: "/north/4".to_string(),
            data: AstarteObject::from_iter([
                ("sensorValue".to_string(), AstarteData::Integer(7)),
                (
                    "customLabel".to_string(),
                    AstarteData::String("ok".to_string())
                ),
                (
                    "optBytes".to_string(),
                    AstarteData::BinaryBlob(vec![1, 2, 3])
                ),
            ]),
            timestamp: None,
        }]
    );
}

#[tokio::test]
async fn device_object_all_14_types() {
    let client = RecordingClient::default();
    let ts = Timestamp::from_second(1_700_000_123).unwrap();
    let d1 = Double::try_from(1.5).unwrap();
    let d2 = Double::try_from(2.5).unwrap();

    let obj = AllTypesDeviceObject {
        double_endpoint: d1,
        integer_endpoint: 42,
        boolean_endpoint: true,
        longinteger_endpoint: 9_000_000_000,
        string_endpoint: "hello".to_string(),
        binaryblob_endpoint: vec![0xde, 0xad],
        datetime_endpoint: ts,
        doublearray_endpoint: vec![d1, d2],
        integerarray_endpoint: vec![1, 2],
        booleanarray_endpoint: vec![true, false],
        longintegerarray_endpoint: vec![10, 20],
        stringarray_endpoint: vec!["a".to_string(), "b".to_string()],
        binaryblobarray_endpoint: vec![vec![1], vec![2]],
        datetimearray_endpoint: vec![ts],
    };

    obj.send(&client, "s1", ts).await.unwrap();
    let calls = client.take_calls();
    assert_eq!(calls.len(), 1);
}

#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceDatastream.json"
)]
struct E2eDeviceDatastream;

#[derive(AstarteInterface)]
#[astarte_interface(json = r#"{
        "interface_name": "com.example.DeviceIndividualComplex",
        "version_major": 0,
        "version_minor": 1,
        "type": "datastream",
        "ownership": "device",
        "mappings": [
            { "endpoint": "/%{type}/value", "type": "integer", "explicit_timestamp": false },
            { "endpoint": "/%{client}/status", "type": "boolean", "explicit_timestamp": false },
            { "endpoint": "/status", "type": "string", "explicit_timestamp": true },
            { "endpoint": "/%{id}/%{id}/dupParam", "type": "longinteger", "explicit_timestamp": false }
        ]
    }"#)]
struct ComplexDeviceIndividual {}

#[tokio::test]
async fn device_individual_methods() {
    let client = RecordingClient::default();
    let ts = Timestamp::from_second(1_700_000_200).unwrap();

    E2eDeviceDatastream::send_integer_endpoint(&client, 42, ts)
        .await
        .unwrap();
    E2eDeviceDatastream::send_string_endpoint(&client, "hi", ts)
        .await
        .unwrap();
    E2eDeviceDatastream::send_binaryblob_endpoint(&client, b"raw".as_slice(), ts)
        .await
        .unwrap();
    E2eDeviceDatastream::send_double_endpoint(&client, Double::try_from(3.25).unwrap(), ts)
        .await
        .unwrap();

    let calls = client.take_calls();
    assert_eq!(calls.len(), 4);
    assert_eq!(
        calls[0],
        RecordedCall::Individual {
            interface: E2eDeviceDatastream::INTERFACE_NAME.to_string(),
            path: "/integer_endpoint".to_string(),
            data: AstarteData::Integer(42),
            timestamp: Some(ts),
        }
    );
    assert_eq!(
        calls[1],
        RecordedCall::Individual {
            interface: E2eDeviceDatastream::INTERFACE_NAME.to_string(),
            path: "/string_endpoint".to_string(),
            data: AstarteData::String("hi".to_string()),
            timestamp: Some(ts),
        }
    );

    // Colliding stripped names, keyword param (%{type}), reserved param (%{client}), duplicate param (%{id}/%{id})
    ComplexDeviceIndividual::send_value(&client, "fast", 9)
        .await
        .unwrap();
    ComplexDeviceIndividual::send_client_status(&client, "c1", true)
        .await
        .unwrap();
    ComplexDeviceIndividual::send_status(&client, "ready", ts)
        .await
        .unwrap();
    ComplexDeviceIndividual::send_dup_param(&client, "a", "b", 123)
        .await
        .unwrap();

    assert_eq!(
        client.take_calls(),
        vec![
            RecordedCall::Individual {
                interface: "com.example.DeviceIndividualComplex".to_string(),
                path: "/fast/value".to_string(),
                data: AstarteData::Integer(9),
                timestamp: None,
            },
            RecordedCall::Individual {
                interface: "com.example.DeviceIndividualComplex".to_string(),
                path: "/c1/status".to_string(),
                data: AstarteData::Boolean(true),
                timestamp: None,
            },
            RecordedCall::Individual {
                interface: "com.example.DeviceIndividualComplex".to_string(),
                path: "/status".to_string(),
                data: AstarteData::String("ready".to_string()),
                timestamp: Some(ts),
            },
            RecordedCall::Individual {
                interface: "com.example.DeviceIndividualComplex".to_string(),
                path: "/a/b/dupParam".to_string(),
                data: AstarteData::LongInteger(123),
                timestamp: None,
            },
        ]
    );
}

#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.DeviceProperties.json"
)]
struct ExampleDeviceProps;

#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../e2e-test/interfaces/additional/org.astarte-platform.rust.e2etest.DeviceProperty.json"
)]
struct E2eDeviceProps;

#[tokio::test]
async fn device_properties_set_get_unset() {
    let client = RecordingClient::default();

    assert_eq!(
        ExampleDeviceProps::get_name(&client, 1).await.unwrap(),
        None
    );

    ExampleDeviceProps::set_name(&client, 1, "sensor-one")
        .await
        .unwrap();
    assert_eq!(
        ExampleDeviceProps::get_name(&client, 1).await.unwrap(),
        Some("sensor-one".to_string())
    );

    ExampleDeviceProps::unset_name(&client, 1).await.unwrap();
    assert_eq!(
        ExampleDeviceProps::get_name(&client, 1).await.unwrap(),
        None
    );

    assert_eq!(
        client.take_calls(),
        vec![
            RecordedCall::SetProperty {
                interface: ExampleDeviceProps::INTERFACE_NAME.to_string(),
                path: "/1/name".to_string(),
                data: AstarteData::String("sensor-one".to_string()),
            },
            RecordedCall::UnsetProperty {
                interface: ExampleDeviceProps::INTERFACE_NAME.to_string(),
                path: "/1/name".to_string(),
            },
        ]
    );

    // Verify type mismatch on PropAccess getter maps to InterfaceError::MappingType
    client.insert_prop(
        ExampleDeviceProps::INTERFACE_NAME,
        "/2/name",
        AstarteData::Integer(42),
    );
    let err = ExampleDeviceProps::get_name(&client, 2).await.unwrap_err();
    assert_eq!(
        *err.kind(),
        ErrorKind::Interface(InterfaceError::MappingType)
    );

    // Spot-check E2eDeviceProps Double/Vec<Double>
    let d = Double::try_from(4.5).unwrap();
    E2eDeviceProps::set_double_endpoint(&client, "s1", d)
        .await
        .unwrap();
    assert_eq!(
        E2eDeviceProps::get_double_endpoint(&client, "s1")
            .await
            .unwrap(),
        Some(d)
    );
}

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.ServerAggregate.json"
)]
struct ServerAggregateEvent {
    #[mapping(param)]
    sensor_id: String,
    double_endpoint: Option<f64>,
    integer_endpoint: Option<i32>,
    boolean_endpoint: Option<bool>,
    longinteger_endpoint: Option<i64>,
    string_endpoint: Option<String>,
    binaryblob_endpoint: Option<Vec<u8>>,
    datetime_endpoint: Option<Timestamp>,
    doublearray_endpoint: Option<Vec<f64>>,
    integerarray_endpoint: Option<Vec<i32>>,
    booleanarray_endpoint: Option<Vec<bool>>,
    longintegerarray_endpoint: Option<Vec<i64>>,
    stringarray_endpoint: Option<Vec<String>>,
    binaryblobarray_endpoint: Option<Vec<Vec<u8>>>,
    datetimearray_endpoint: Option<Vec<Timestamp>>,
}

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(json = r#"{
        "interface_name": "com.example.ServerObjectTyped",
        "version_major": 0,
        "version_minor": 1,
        "type": "datastream",
        "aggregation": "object",
        "ownership": "server",
        "mappings": [
            { "endpoint": "/%{sensor_id}/value", "type": "double", "required": true },
            { "endpoint": "/%{sensor_id}/samples", "type": "doublearray" },
            { "endpoint": "/%{sensor_id}/flag", "type": "boolean" }
        ]
    }"#)]
struct ServerObjectTyped {
    #[mapping(param = "sensor_id")]
    id: u16,
    value: Double,
    samples: Option<Vec<Double>>,
    #[mapping(required)]
    flag: bool,
}

#[test]
fn server_object_from_event() {
    let ts = Timestamp::from_second(1_700_000_300).unwrap();
    let event = DeviceEvent {
        interface: ServerAggregateEvent::INTERFACE_NAME.to_string(),
        path: "/sensor_42".to_string(),
        data: Value::Object {
            data: AstarteObject::from_iter([
                (
                    "double_endpoint".to_string(),
                    AstarteData::try_from(1.25).unwrap(),
                ),
                ("integer_endpoint".to_string(), AstarteData::Integer(7)),
            ]),
            timestamp: ts,
        },
    };

    let parsed = ServerAggregateEvent::from_event(event).unwrap();
    assert_eq!(parsed.sensor_id, "sensor_42");
    assert_eq!(parsed.double_endpoint, Some(1.25));
    assert_eq!(parsed.integer_endpoint, Some(7));
    assert_eq!(parsed.boolean_endpoint, None);

    // Typed param parsing (u16) + Double/Vec<Double> + #[mapping(required)] opt-in
    let typed_event = DeviceEvent {
        interface: ServerObjectTyped::INTERFACE_NAME.to_string(),
        path: "/12".to_string(),
        data: Value::Object {
            data: AstarteObject::from_iter([
                ("value".to_string(), AstarteData::try_from(9.5).unwrap()),
                (
                    "samples".to_string(),
                    AstarteData::try_from(vec![1.0, 2.0]).unwrap(),
                ),
                ("flag".to_string(), AstarteData::Boolean(true)),
            ]),
            timestamp: ts,
        },
    };
    let parsed_typed = ServerObjectTyped::from_event(typed_event).unwrap();
    assert_eq!(
        parsed_typed,
        ServerObjectTyped {
            id: 12,
            value: Double::try_from(9.5).unwrap(),
            samples: Some(vec![
                Double::try_from(1.0).unwrap(),
                Double::try_from(2.0).unwrap(),
            ]),
            flag: true,
        }
    );

    // Invalid param parse -> InterfaceError::Path
    let bad_param_event = DeviceEvent {
        interface: ServerObjectTyped::INTERFACE_NAME.to_string(),
        path: "/not_a_number".to_string(),
        data: Value::Object {
            data: AstarteObject::from_iter([
                ("value".to_string(), AstarteData::try_from(9.5).unwrap()),
                ("flag".to_string(), AstarteData::Boolean(true)),
            ]),
            timestamp: ts,
        },
    };
    let err = ServerObjectTyped::from_event(bad_param_event).unwrap_err();
    assert_eq!(*err.kind(), FromEventError::Interface(InterfaceError::Path));
}

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../examples/individual_datastream/interfaces/org.astarte-platform.rust.examples.individual-datastream.ServerDatastream.json"
)]
enum ExampleServerIndividual {
    #[mapping(endpoint = "/%{led_id}/enable")]
    Enable {
        #[mapping(param)]
        led_id: u16,
        enabled: bool,
    },
    #[mapping(endpoint = "/%{led_id}/intensity")]
    Intensity(f64),
}

#[test]
fn server_individual_from_event() {
    let ts = Timestamp::from_second(1_700_000_400).unwrap();

    let ev1 = DeviceEvent {
        interface: ExampleServerIndividual::INTERFACE_NAME.to_string(),
        path: "/5/enable".to_string(),
        data: Value::Individual {
            data: AstarteData::Boolean(true),
            timestamp: ts,
        },
    };
    assert_eq!(
        ExampleServerIndividual::from_event(ev1).unwrap(),
        ExampleServerIndividual::Enable {
            led_id: 5,
            enabled: true
        }
    );

    let ev2 = DeviceEvent {
        interface: ExampleServerIndividual::INTERFACE_NAME.to_string(),
        path: "/5/intensity".to_string(),
        data: Value::Individual {
            data: AstarteData::try_from(0.75).unwrap(),
            timestamp: ts,
        },
    };
    assert_eq!(
        ExampleServerIndividual::from_event(ev2).unwrap(),
        ExampleServerIndividual::Intensity(0.75)
    );

    // Wrong interface error
    let wrong_iface = DeviceEvent {
        interface: "com.other.Interface".to_string(),
        path: "/5/enable".to_string(),
        data: Value::Individual {
            data: AstarteData::Boolean(true),
            timestamp: ts,
        },
    };
    let err = ExampleServerIndividual::from_event(wrong_iface).unwrap_err();
    assert_eq!(
        *err.kind(),
        FromEventError::Interface(InterfaceError::Invalid)
    );

    // Unknown mapping path error
    let wrong_path = DeviceEvent {
        interface: ExampleServerIndividual::INTERFACE_NAME.to_string(),
        path: "/5/unknown".to_string(),
        data: Value::Individual {
            data: AstarteData::Boolean(true),
            timestamp: ts,
        },
    };
    let err = ExampleServerIndividual::from_event(wrong_path).unwrap_err();
    assert_eq!(
        *err.kind(),
        FromEventError::Interface(InterfaceError::MappingNotFound)
    );
}

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(
    path = "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.ServerProperties.json"
)]
enum ExampleServerProps {
    #[mapping(endpoint = "/%{sensor_id}/enable")]
    Enable {
        #[mapping(param)]
        sensor_id: u16,
        value: Option<bool>,
    },
    #[mapping(endpoint = "/%{sensor_id}/samplingPeriod")]
    SamplingPeriod(Option<i32>),
}

#[derive(Debug, PartialEq, AstarteInterface)]
#[astarte_interface(json = r#"{
        "interface_name": "com.example.ServerPropNoUnset",
        "version_major": 0,
        "version_minor": 1,
        "type": "properties",
        "ownership": "server",
        "mappings": [
            { "endpoint": "/%{sensor_id}/enable", "type": "boolean", "allow_unset": false }
        ]
    }"#)]
enum ServerPropNoUnset {
    #[mapping(endpoint = "/%{sensor_id}/enable")]
    Enable {
        #[mapping(param = "sensor_id")]
        id: String,
        value: bool,
    },
}

#[tokio::test]
async fn server_properties_from_event_and_getters() {
    let ev_set = DeviceEvent {
        interface: ExampleServerProps::INTERFACE_NAME.to_string(),
        path: "/3/enable".to_string(),
        data: Value::Property(Some(AstarteData::Boolean(true))),
    };
    assert_eq!(
        ExampleServerProps::from_event(ev_set).unwrap(),
        ExampleServerProps::Enable {
            sensor_id: 3,
            value: Some(true),
        }
    );

    let ev_unset = DeviceEvent {
        interface: ExampleServerProps::INTERFACE_NAME.to_string(),
        path: "/3/samplingPeriod".to_string(),
        data: Value::Property(None),
    };
    assert_eq!(
        ExampleServerProps::from_event(ev_unset).unwrap(),
        ExampleServerProps::SamplingPeriod(None)
    );

    // Generated PropAccess getters on server-owned Properties enum
    let client = RecordingClient::default();
    client.insert_prop(
        ExampleServerProps::INTERFACE_NAME,
        "/3/samplingPeriod",
        AstarteData::Integer(500),
    );
    assert_eq!(
        ExampleServerProps::get_sampling_period(&client, 3)
            .await
            .unwrap(),
        Some(500)
    );

    // Non-unsettable property
    let ev_req = DeviceEvent {
        interface: ServerPropNoUnset::INTERFACE_NAME.to_string(),
        path: "/s9/enable".to_string(),
        data: Value::Property(Some(AstarteData::Boolean(false))),
    };
    assert_eq!(
        ServerPropNoUnset::from_event(ev_req).unwrap(),
        ServerPropNoUnset::Enable {
            id: "s9".to_string(),
            value: false,
        }
    );

    let ev_forbidden_unset = DeviceEvent {
        interface: ServerPropNoUnset::INTERFACE_NAME.to_string(),
        path: "/s9/enable".to_string(),
        data: Value::Property(None),
    };
    let err = ServerPropNoUnset::from_event(ev_forbidden_unset).unwrap_err();
    assert_eq!(
        *err.kind(),
        FromEventError::Interface(InterfaceError::Unset)
    );
}

#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.StoredDeviceDatastream.json"
)]
struct StoredIndividualDevice;

#[derive(AstarteInterface)]
#[astarte_interface(
    path = "../e2e-test/interfaces/encrypted/org.astarte-platform.rust.e2etest.EncryptedDeviceAggregate.json"
)]
struct EncryptedAggregateDevice {
    double_endpoint: Double,
    integer_endpoint: i32,
    boolean_endpoint: bool,
    longinteger_endpoint: i64,
    string_endpoint: String,
    binaryblob_endpoint: Vec<u8>,
    datetime_endpoint: Timestamp,
    doublearray_endpoint: Vec<Double>,
    integerarray_endpoint: Vec<i32>,
    booleanarray_endpoint: Vec<bool>,
    longintegerarray_endpoint: Vec<i64>,
    stringarray_endpoint: Vec<String>,
    binaryblobarray_endpoint: Vec<Vec<u8>>,
    datetimearray_endpoint: Vec<Timestamp>,
}

const ENCRYPTED_PROP_JSON: &str = r#"{
    "interface_name": "com.example.EncryptedProps",
    "version_major": 1,
    "version_minor": 0,
    "type": "properties",
    "ownership": "device",
    "mappings": [
        { "endpoint": "/secret", "type": "string", "encrypted": true, "allow_unset": false },
        { "endpoint": "/plain", "type": "boolean", "encrypted": false, "allow_unset": true }
    ]
}"#;

#[derive(AstarteInterface)]
#[astarte_interface(json = r#"{
    "interface_name": "com.example.EncryptedProps",
    "version_major": 1,
    "version_minor": 0,
    "type": "properties",
    "ownership": "device",
    "mappings": [
        { "endpoint": "/secret", "type": "string", "encrypted": true, "allow_unset": false },
        { "endpoint": "/plain", "type": "boolean", "encrypted": false, "allow_unset": true }
    ]
}"#)]
struct EncryptedPropsDevice;

#[test]
fn schema_interface_roundtrip() {
    assert_eq!(
        ExampleDeviceObject::interface(),
        Interface::from_str(include_str!(
            "../examples/object_datastream/interfaces/org.astarte-platform.rust.examples.object-datastream.DeviceDatastream.json"
        ))
        .unwrap()
    );
    assert_eq!(
        StaticDeviceObject::interface(),
        Interface::from_str(include_str!(
            "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceObject.json"
        ))
        .unwrap()
    );
    assert_eq!(
        AllTypesDeviceObject::interface(),
        Interface::from_str(include_str!(
            "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceAggregate.json"
        ))
        .unwrap()
    );
    assert_eq!(
        E2eDeviceDatastream::interface(),
        Interface::from_str(include_str!(
            "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceDatastream.json"
        ))
        .unwrap()
    );
    assert_eq!(
        ExampleDeviceProps::interface(),
        Interface::from_str(include_str!(
            "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.DeviceProperties.json"
        ))
        .unwrap()
    );
    assert_eq!(
        E2eDeviceProps::interface(),
        Interface::from_str(include_str!(
            "../e2e-test/interfaces/additional/org.astarte-platform.rust.e2etest.DeviceProperty.json"
        ))
        .unwrap()
    );
    assert_eq!(
        ServerAggregateEvent::interface(),
        Interface::from_str(include_str!(
            "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.ServerAggregate.json"
        ))
        .unwrap()
    );
    assert_eq!(
        ExampleServerIndividual::interface(),
        Interface::from_str(include_str!(
            "../examples/individual_datastream/interfaces/org.astarte-platform.rust.examples.individual-datastream.ServerDatastream.json"
        ))
        .unwrap()
    );
    assert_eq!(
        ExampleServerProps::interface(),
        Interface::from_str(include_str!(
            "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.ServerProperties.json"
        ))
        .unwrap()
    );
    assert_eq!(
        StoredIndividualDevice::interface(),
        Interface::from_str(include_str!(
            "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.StoredDeviceDatastream.json"
        ))
        .unwrap()
    );
    assert_eq!(
        EncryptedAggregateDevice::interface(),
        Interface::from_str(include_str!(
            "../e2e-test/interfaces/encrypted/org.astarte-platform.rust.e2etest.EncryptedDeviceAggregate.json"
        ))
        .unwrap()
    );
    assert_eq!(
        EncryptedPropsDevice::interface(),
        Interface::from_str(ENCRYPTED_PROP_JSON).unwrap()
    );
}
