// This file is part of Astarte.
//
// Copyright 2021-2026 SECO Mind Srl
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

#![doc = include_str!("../README.md")]
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/astarte-platform/astarte-device-sdk-rust/refs/heads/master/assets/logos/clea-24.svg"
)]
#![doc(
    html_favicon_url = "https://raw.githubusercontent.com/astarte-platform/astarte-device-sdk-rust/refs/heads/master/assets/logos/clea-24.ico"
)]
#![warn(
    clippy::dbg_macro,
    clippy::todo,
    missing_docs,
    rustdoc::missing_crate_level_docs
)]
#![cfg_attr(astarte_device_sdk_docsrs, feature(doc_cfg))]
#![cfg_attr(__coverage, feature(coverage_attribute))]

pub mod _docs;

#[doc(hidden)]
#[path = "macro_support.rs"]
pub mod __macro_support;
pub mod aggregate;
pub mod builder;
pub mod client;
pub mod connection;
pub mod error;
pub mod event;
mod interfaces;
pub mod introspection;
pub(crate) mod logging;
pub mod prelude;
pub mod properties;
pub mod retention;
mod retry;
pub mod session;
pub(crate) mod state;
pub mod store;
pub mod transport;
pub mod types;
mod validate;

/// Re-exported internal structs
pub use crate::client::{Client, DeviceClient};
pub use crate::connection::{Connection, DeviceConnection};
pub use crate::event::Value;
pub use crate::event::{ConnectionEvent, DeviceEvent, DeviceStatus, Event, FromEvent};
pub use crate::types::AstarteData;

// Re-export for returned types in some methods
pub use astarte_device_error;
#[cfg(feature = "fdo")]
pub use astarte_device_fdo;
pub use astarte_interfaces;
pub use jiff;
pub use rumqttc;

/// Timestamp returned in the astarte payload
pub type Timestamp = jiff::Timestamp;

#[cfg(feature = "derive")]
#[cfg_attr(astarte_device_sdk_docsrs, doc(cfg(feature = "derive")))]
pub use astarte_device_sdk_derive::{FromEvent, IntoAstarteObject};

/// Derives type-checked Astarte interface bindings directly from an interface JSON definition.
///
/// See [`astarte_device_sdk_derive::AstarteInterface`] for full attribute documentation.
///
/// # Compile-time Validation Guarantees
///
/// Missing mapping field on a device-owned object struct:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "device",
///     "mappings": [
///         { "endpoint": "/%{id}/a", "type": "integer" },
///         { "endpoint": "/%{id}/b", "type": "boolean" }
///     ]
/// }"#)]
/// struct Obj { a: i32 }
/// ```
///
/// Extra/unknown field on a device-owned object struct:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "device",
///     "mappings": [{ "endpoint": "/%{id}/a", "type": "integer" }]
/// }"#)]
/// struct Obj { a: i32, extra: bool }
/// ```
///
/// Wrong field type on a device-owned object struct (`String` instead of `i32`):
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "device",
///     "mappings": [{ "endpoint": "/%{id}/a", "type": "integer" }]
/// }"#)]
/// struct Obj { a: String }
/// ```
///
/// Using raw `f64` instead of [`Double`](crate::types::Double) on a device-owned object struct:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "device",
///     "mappings": [{ "endpoint": "/%{id}/a", "type": "double" }]
/// }"#)]
/// struct Obj { a: f64 }
/// ```
///
/// Using `Option<T>` for a `required: true` mapping on a device-owned object struct:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "device",
///     "mappings": [{ "endpoint": "/%{id}/a", "type": "integer", "required": true }]
/// }"#)]
/// struct Obj { a: Option<i32> }
/// ```
///
/// Using bare `T` for a `required: false` mapping on a server-owned object without `#[mapping(required)]`:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Obj",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "aggregation": "object", "ownership": "server",
///     "mappings": [{ "endpoint": "/%{id}/a", "type": "integer" }]
/// }"#)]
/// struct Obj { a: i32 }
/// ```
///
/// Non-exhaustive enum on a server-owned individual datastream:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Ind",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "ownership": "server",
///     "mappings": [
///         { "endpoint": "/a", "type": "integer" },
///         { "endpoint": "/b", "type": "boolean" }
///     ]
/// }"#)]
/// enum Ind {
///     #[mapping(endpoint = "/a")]
///     A(i32),
/// }
/// ```
///
/// Bare `T` on an `allow_unset: true` server-owned property variant:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Props",
///     "version_major": 0, "version_minor": 1,
///     "type": "properties", "ownership": "server",
///     "mappings": [{ "endpoint": "/a", "type": "integer", "allow_unset": true }]
/// }"#)]
/// enum Props {
///     #[mapping(endpoint = "/a")]
///     A(i32),
/// }
/// ```
///
/// `Option<T>` on an `allow_unset: false` server-owned property variant:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Props",
///     "version_major": 0, "version_minor": 1,
///     "type": "properties", "ownership": "server",
///     "mappings": [{ "endpoint": "/a", "type": "integer", "allow_unset": false }]
/// }"#)]
/// enum Props {
///     #[mapping(endpoint = "/a")]
///     A(Option<i32>),
/// }
/// ```
///
/// Unknown `#[mapping(param = "...")]`:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Ind",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "ownership": "server",
///     "mappings": [{ "endpoint": "/%{sensor_id}/a", "type": "integer" }]
/// }"#)]
/// enum Ind {
///     #[mapping(endpoint = "/%{sensor_id}/a")]
///     A {
///         #[mapping(param = "nonexistent")]
///         id: String,
///         val: i32,
///     },
/// }
/// ```
///
/// Non-empty struct for device-owned individual datastream:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Ind",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "ownership": "device",
///     "mappings": [{ "endpoint": "/a", "type": "integer" }]
/// }"#)]
/// struct Ind { field: i32 }
/// ```
///
/// Calling `unset_*` on a `allow_unset: false` device property:
/// ```compile_fail
/// use astarte_device_sdk::{AstarteInterface, Client};
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Props",
///     "version_major": 0, "version_minor": 1,
///     "type": "properties", "ownership": "device",
///     "mappings": [{ "endpoint": "/a", "type": "integer", "allow_unset": false }]
/// }"#)]
/// struct Props;
///
/// async fn call_unset(client: &impl Client) {
///     let _ = Props::unset_a(client).await;
/// }
/// ```
///
/// Mismatched `timestamp` argument when `explicit_timestamp` is `false`:
/// ```compile_fail
/// use astarte_device_sdk::{AstarteInterface, Client, Timestamp};
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(json = r#"{
///     "interface_name": "com.example.Ind",
///     "version_major": 0, "version_minor": 1,
///     "type": "datastream", "ownership": "device",
///     "mappings": [{ "endpoint": "/a", "type": "integer", "explicit_timestamp": false }]
/// }"#)]
/// struct Ind;
///
/// async fn call_send(client: &impl Client) {
///     let _ = Ind::send_a(client, 1, Timestamp::now()).await;
/// }
/// ```
///
/// Invalid JSON or nonexistent interface file path:
/// ```compile_fail
/// use astarte_device_sdk::AstarteInterface;
///
/// #[derive(AstarteInterface)]
/// #[astarte_interface(path = "does/not/exist.json")]
/// struct Missing;
/// ```
#[cfg(feature = "derive")]
#[cfg_attr(astarte_device_sdk_docsrs, doc(cfg(feature = "derive")))]
pub use astarte_device_sdk_derive::AstarteInterface;

#[cfg(test)]
mod test {
    // Interfaces
    pub(crate) const DEVICE_OBJECT: &str = include_str!(
        "../examples/object_datastream/interfaces/org.astarte-platform.rust.examples.object-datastream.DeviceDatastream.json"
    );
    pub(crate) const DEVICE_PROPERTIES: &str = include_str!(
        "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.DeviceProperties.json"
    );
    pub(crate) const SERVER_OBJECT: &str = include_str!(
        "../examples/object_datastream/interfaces/org.astarte-platform.rust.examples.object-datastream.ServerDatastream.json"
    );
    pub(crate) const SERVER_OBJECT_NAME: &str =
        "org.astarte-platform.rust.examples.object-datastream.ServerDatastream";
    pub(crate) const SERVER_PROPERTIES: &str = include_str!(
        "../examples/individual_properties/interfaces/org.astarte-platform.rust.examples.individual-properties.ServerProperties.json"
    );
    #[cfg(feature = "message-hub")]
    pub(crate) const SERVER_PROPERTIES_NAME: &str =
        "org.astarte-platform.rust.examples.individual-properties.ServerProperties";
    pub(crate) const SERVER_INDIVIDUAL: &str = include_str!(
        "../examples/individual_datastream/interfaces/org.astarte-platform.rust.examples.individual-datastream.ServerDatastream.json"
    );

    // E2E Interfaces
    pub(crate) const E2E_DEVICE_DATASTREAM: &str = include_str!(
        "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceDatastream.json"
    );
    pub(crate) const E2E_DEVICE_DATASTREAM_NAME: &str =
        "org.astarte-platform.rust.e2etest.DeviceDatastream";

    pub(crate) const E2E_SERVER_DATASTREAM: &str = include_str!(
        "../e2e-test/interfaces/additional/org.astarte-platform.rust.e2etest.ServerDatastream.json"
    );
    pub(crate) const E2E_SERVER_DATASTREAM_NAME: &str =
        "org.astarte-platform.rust.e2etest.ServerDatastream";
    pub(crate) const E2E_DEVICE_AGGREGATE: &str = include_str!(
        "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.DeviceAggregate.json"
    );
    pub(crate) const E2E_DEVICE_AGGREGATE_NAME: &str =
        "org.astarte-platform.rust.e2etest.DeviceAggregate";
    pub(crate) const E2E_SERVER_AGGREGATE_NAME: &str =
        "org.astarte-platform.rust.e2etest.ServerAggregate";
    pub(crate) const E2E_SERVER_AGGREGATE: &str = include_str!(
        "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.ServerAggregate.json"
    );
    pub(crate) const E2E_DEVICE_PROPERTY: &str = include_str!(
        "../e2e-test/interfaces/additional/org.astarte-platform.rust.e2etest.DeviceProperty.json"
    );
    pub(crate) const E2E_DEVICE_PROPERTY_NAME: &str =
        "org.astarte-platform.rust.e2etest.DeviceProperty";
    pub(crate) const E2E_SERVER_PROPERTY: &str = include_str!(
        "../e2e-test/interfaces/additional/org.astarte-platform.rust.e2etest.ServerProperty.json"
    );
    pub(crate) const E2E_SERVER_PROPERTY_NAME: &str =
        "org.astarte-platform.rust.e2etest.ServerProperty";

    pub(crate) mod for_update {
        pub(crate) const E2E_DEVICE_DATASTREAM_NAME: &str =
            "org.astarte-platform.rust.e2etest.ForUpdateDeviceDatastream";
        pub(crate) const E2E_DEVICE_DATASTREAM_0_1: &str = include_str!(
            "../e2e-test/interfaces/org.astarte-platform.rust.e2etest.ForUpdateDeviceDatastream.json"
        );
        pub(crate) const E2E_DEVICE_DATASTREAM_1_0: &str = include_str!(
            "../e2e-test/interfaces/update/org.astarte-platform.rust.e2etest.ForUpdateDeviceDatastream.json"
        );
    }

    // Interfaces with retention
    pub(crate) const VOLATILE_DEVICE_DATASTREAM: &str = include_str!(
        "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceDatastream.json"
    );
    pub(crate) const VOLATILE_DEVICE_DATASTREAM_NAME: &str =
        "org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceDatastream";
    pub(crate) const STORED_DEVICE_DATASTREAM: &str = include_str!(
        "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.StoredDeviceDatastream.json"
    );
    pub(crate) const STORED_DEVICE_DATASTREAM_NAME: &str =
        "org.astarte-platform.rust.examples.individual-datastream.StoredDeviceDatastream";
    pub(crate) const VOLATILE_DEVICE_OBJECT: &str = include_str!(
        "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceObject.json"
    );
    pub(crate) const VOLATILE_DEVICE_OBJECT_NAME: &str =
        "org.astarte-platform.rust.examples.individual-datastream.VolatileDeviceObject";
    pub(crate) const STORED_DEVICE_OBJECT: &str = include_str!(
        "../examples/retention/interfaces/org.astarte-platform.rust.examples.individual-datastream.StoredDeviceObject.json"
    );
    pub(crate) const STORED_DEVICE_OBJECT_NAME: &str =
        "org.astarte-platform.rust.examples.individual-datastream.StoredDeviceObject";

    pub(crate) const DEVICE_PROPERTIES_NO_UNSET: &str = r#"{
    "interface_name": "org.astarte-platform.rust.examples.individual-properties.DevicePropertyNoUnset",
    "version_major": 0,
    "version_minor": 1,
    "type": "properties",
    "ownership": "device",
    "mappings": [{
        "endpoint": "/%{sensor_id}/enable",
        "type": "boolean",
        "allow_unset": false
    }]
}"#;

    pub(crate) const SERVER_PROPERTIES_NO_UNSET: &str = r#"{
    "interface_name": "org.astarte-platform.rust.examples.individual-properties.ServerPropertyNoUnset",
    "version_major": 0,
    "version_minor": 1,
    "type": "properties",
    "ownership": "server",
    "mappings": [{
        "endpoint": "/%{sensor_id}/enable",
        "type": "boolean",
        "allow_unset": false
    }]
}"#;
    pub(crate) const SERVER_PROPERTIES_NO_UNSET_NAME: &str =
        "org.astarte-platform.rust.examples.individual-properties.ServerPropertyNoUnset";
}
