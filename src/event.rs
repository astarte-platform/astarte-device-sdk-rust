// This file is part of Astarte.
//
// Copyright 2023-2026 SECO Mind Srl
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

//! Event returned form the loop.

use jiff::Timestamp;
use std::fmt::Display;

use crate::AstarteData;
use crate::aggregate::AstarteObject;
use crate::error::InterfaceError;
use crate::types::TypeError;

/// Astarte device event data structure.
///
/// Data structure received from the [`Client`](crate::DeviceClient) when the
/// [`Connection`](crate::DeviceConnection) polls a valid event.
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceEvent {
    /// Interface on which the event has been triggered
    pub interface: String,
    /// Path to the endpoint for which the event has been triggered
    pub path: String,
    /// Payload of the event
    pub data: Value,
}

/// Conversion error from an [`DeviceEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FromEventError {
    /// couldn't parse request from interface
    Interface(InterfaceError),
    /// couldn't convert from [`AstarteData`]
    Conversion(TypeError),
}

impl Display for FromEventError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FromEventError::Interface(interface_error) => {
                write!(f, "interface error {interface_error}")
            }
            FromEventError::Conversion(type_error) => write!(f, "conversion error {type_error}"),
        }
    }
}

/// Converts a struct form an [`DeviceEvent`].
///
/// You can use the derive macro to implement the trait for a struct (object DataStream) or an enum
/// (individual DataStream and Properties).
///
/// See [`astarte_device_sdk_derive`].
pub trait FromEvent: Sized {
    /// Reason why the conversion failed.
    type Err;

    /// Perform the conversion from the event.
    fn from_event(event: DeviceEvent) -> Result<Self, Self::Err>;
}

/// Data for an [`Astarte data event`](DeviceEvent).
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// Data from an Individual Datastream interface.
    Individual {
        ///  The data publish on the endpoint.
        data: AstarteData,
        /// The timestamp of the data.
        ///
        /// If the interface has `explicit_timestamp` set to true, then this is the value we
        /// received from Astarte, otherwise it's the reception timestamp.
        timestamp: Timestamp,
    },
    /// Data from an Object Datastream interface.
    Object {
        /// The object data received.
        data: AstarteObject,
        /// The timestamp of the data.
        ///
        /// If the interface has `explicit_timestamp` set to true, then this is the value we
        /// received from Astarte, otherwise it's the reception timestamp.
        timestamp: Timestamp,
    },
    /// Property data, can also be an unset ,
    Property(Option<AstarteData>),
}

impl Value {
    /// Returns `true` if the aggregation is [`Individual`].
    ///
    /// [`Individual`]: Value::Individual
    #[must_use]
    pub fn is_individual(&self) -> bool {
        matches!(self, Self::Individual { .. })
    }

    /// Get a reference to the [`AstarteData`] if the aggregate is
    /// [`Individual`](Value::Individual).
    #[must_use]
    pub fn as_individual(&self) -> Option<(&AstarteData, &Timestamp)> {
        if let Self::Individual { data, timestamp } = self {
            Some((data, timestamp))
        } else {
            None
        }
    }

    /// Take out of the enum an [`AstarteData`] if the aggregate is
    /// [`Individual`](Value::Individual).
    pub fn try_into_individual(self) -> Result<(AstarteData, Timestamp), Self> {
        if let Self::Individual { data, timestamp } = self {
            Ok((data, timestamp))
        } else {
            Err(self)
        }
    }

    /// Returns `true` if the aggregation is [`Object`].
    ///
    /// [`Object`]: Value::Object
    #[must_use]
    pub fn is_object(&self) -> bool {
        matches!(self, Self::Object { .. })
    }

    /// Get a reference to the [`AstarteObject`] if the aggregate is [`Object`](Value::Object).
    #[must_use]
    pub fn as_object(&self) -> Option<(&AstarteObject, &Timestamp)> {
        if let Self::Object { data, timestamp } = self {
            Some((data, timestamp))
        } else {
            None
        }
    }

    /// Take out of the enum an [`AstarteObject`] if the aggregate is [`Object`](Value::Object).
    pub fn try_into_object(self) -> Result<(AstarteObject, Timestamp), Self> {
        if let Self::Object { data, timestamp } = self {
            Ok((data, timestamp))
        } else {
            Err(self)
        }
    }

    /// Returns `true` if the aggregation is [`Property`].
    ///
    /// [`Property`]: Value::Property
    #[must_use]
    pub fn is_property(&self) -> bool {
        matches!(self, Self::Property(_))
    }

    /// Get a reference to the [`AstarteData`] if the type is [`Property`](Value::Property).
    #[must_use]
    pub fn as_property(&self) -> Option<&Option<AstarteData>> {
        if let Self::Property(v) = self {
            Some(v)
        } else {
            None
        }
    }

    /// Take out of the enum an [`AstarteData`] if the type is [`Property`](Value::Property).
    pub fn try_into_property(self) -> Result<Option<AstarteData>, Self> {
        if let Self::Property(v) = self {
            Ok(v)
        } else {
            Err(self)
        }
    }
}

/// Event returned by [`Client::recv`](crate::Client::recv).
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// Device connection status changed.
    Connection(ConnectionEvent),
    /// Data received from Astarte.
    Data(DeviceEvent),
}

impl Event {
    /// Returns `true` if the event is [`Connection`](Event::Connection).
    #[must_use]
    pub fn is_connection(&self) -> bool {
        matches!(self, Self::Connection(..))
    }

    /// Get a reference to the [`ConnectionEvent`] if the event is [`Connection`](Event::Connection).
    #[must_use]
    pub fn as_connection(&self) -> Option<&ConnectionEvent> {
        if let Self::Connection(v) = self {
            Some(v)
        } else {
            None
        }
    }

    /// Take out of the enum a [`ConnectionEvent`] if the event is [`Connection`](Event::Connection).
    pub fn try_into_connection(self) -> Result<ConnectionEvent, Self> {
        if let Self::Connection(v) = self {
            Ok(v)
        } else {
            Err(self)
        }
    }

    /// Returns `true` if the event is [`Data`](Event::Data).
    #[must_use]
    pub fn is_data(&self) -> bool {
        matches!(self, Self::Data(..))
    }

    /// Get a reference to the [`DeviceEvent`] if the event is [`Data`](Event::Data).
    #[must_use]
    pub fn as_data(&self) -> Option<&DeviceEvent> {
        if let Self::Data(v) = self {
            Some(v)
        } else {
            None
        }
    }

    /// Take out of the enum a [`DeviceEvent`] if the event is [`Data`](Event::Data).
    pub fn try_into_data(self) -> Result<DeviceEvent, Self> {
        if let Self::Data(v) = self {
            Ok(v)
        } else {
            Err(self)
        }
    }
}

impl From<ConnectionEvent> for Event {
    fn from(v: ConnectionEvent) -> Self {
        Self::Connection(v)
    }
}

impl From<DeviceEvent> for Event {
    fn from(v: DeviceEvent) -> Self {
        Self::Data(v)
    }
}

/// Astarte device connection event.
///
/// Data structure received from the [`Client`](crate::DeviceClient) when the
/// [`Connection`](crate::DeviceConnection) polls a valid event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionEvent {
    /// State of the connection.
    status: DeviceStatus,
    /// Whether the encrypted handshake has completed.
    #[cfg(feature = "encrypted-endpoints")]
    encrypted_handshake: bool,
}

impl ConnectionEvent {
    /// Create a new connection event with the given status.
    #[must_use]
    pub fn new(status: DeviceStatus) -> Self {
        Self {
            status,
            #[cfg(feature = "encrypted-endpoints")]
            encrypted_handshake: false,
        }
    }

    /// Get the connection status of the event.
    #[must_use]
    pub fn status(&self) -> DeviceStatus {
        self.status
    }

    /// Check if this event signals that the device is registered with Astarte.
    #[must_use]
    pub fn is_registered(&self) -> bool {
        self.status.is_registered()
    }

    /// Check if this event signals that the device is connected with Astarte.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.status.is_connected()
    }

    /// Check if this event signals that the device is online with Astarte.
    #[must_use]
    pub fn is_online(&self) -> bool {
        self.status.is_online()
    }

    /// Check if the encrypted handshake has happened.
    #[must_use]
    #[cfg(feature = "encrypted-endpoints")]
    #[cfg_attr(astarte_device_sdk_docsrs, doc(cfg(feature = "encrypted-endpoints")))]
    pub fn supports_encrypted(&self) -> bool {
        self.encrypted_handshake
    }

    /// Sets the encrypted handshake status
    #[cfg(feature = "encrypted-endpoints")]
    pub(crate) fn set_encrypted_handshake(&mut self, done: bool) {
        self.encrypted_handshake = done;
    }

    /// Sets the device status
    pub(crate) fn set_status(&mut self, status: DeviceStatus) {
        self.status = status;
    }
}

impl From<DeviceStatus> for ConnectionEvent {
    fn from(status: DeviceStatus) -> Self {
        Self::new(status)
    }
}

impl Display for ConnectionEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.status)
    }
}

/// State of the connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DeviceStatus {
    /// Initial connection state.
    #[default]
    Idle,
    /// The Device is not yet registered with Astarte.
    Unregistered,
    /// Registered device, not yet connected.
    Registered,
    /// Connection with Astarte started.
    Connecting,
    /// Device connected with Astarte.
    Connected,
    /// Device handshake completed.
    Online,
    /// Device disconnected from Astarte.
    ///
    /// This can be caused by a Network or Application error.
    Disconnected,
    /// The device is in an unknown connection state.
    ///
    /// This will be used for forward compatibility and possible state errors.
    Unknown,
}

impl DeviceStatus {
    /// Check if this event signals that the device is registered with Astarte.
    pub fn is_registered(&self) -> bool {
        match self {
            DeviceStatus::Idle | DeviceStatus::Unregistered | DeviceStatus::Unknown => false,
            DeviceStatus::Registered
            | DeviceStatus::Connecting
            | DeviceStatus::Connected
            | DeviceStatus::Online
            | DeviceStatus::Disconnected => true,
        }
    }

    /// Check if this event signals that the device is connected with Astarte.
    pub fn is_connected(&self) -> bool {
        match self {
            DeviceStatus::Idle
            | DeviceStatus::Unregistered
            | DeviceStatus::Registered
            | DeviceStatus::Connecting
            | DeviceStatus::Disconnected
            | DeviceStatus::Unknown => false,
            DeviceStatus::Connected | DeviceStatus::Online => true,
        }
    }

    /// Check if this event signals that the device is online with Astarte.
    #[must_use]
    pub fn is_online(&self) -> bool {
        match self {
            DeviceStatus::Idle
            | DeviceStatus::Unregistered
            | DeviceStatus::Registered
            | DeviceStatus::Connecting
            | DeviceStatus::Connected
            | DeviceStatus::Disconnected
            | DeviceStatus::Unknown => false,
            DeviceStatus::Online => true,
        }
    }
}

impl Display for DeviceStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeviceStatus::Idle => write!(f, "Idle"),
            DeviceStatus::Unregistered => write!(f, "Unregistered"),
            DeviceStatus::Registered => write!(f, "Registered"),
            DeviceStatus::Connecting => write!(f, "Connecting"),
            DeviceStatus::Connected => write!(f, "Connected"),
            DeviceStatus::Online => write!(f, "Online"),
            DeviceStatus::Disconnected => write!(f, "Disconnected"),
            DeviceStatus::Unknown => write!(f, "Unknown"),
        }
    }
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use super::*;

    #[test]
    fn value_individual() {
        let timestamp = Timestamp::now();
        let individual = AstarteData::Integer(42);
        let val = Value::Individual {
            data: individual.clone(),
            timestamp,
        };

        assert!(val.is_individual());
        assert!(!val.is_object());
        assert!(!val.is_property());
        assert_eq!(val.as_individual(), Some((&individual, &timestamp)));
        assert_eq!(val.as_object(), None);
        assert_eq!(val.as_property(), None);
        assert_eq!(
            val.clone().try_into_individual(),
            Ok((individual, timestamp))
        );
        assert_eq!(val.clone().try_into_object(), Err(val.clone()));
        assert_eq!(val.clone().try_into_property(), Err(val));
    }

    #[test]
    fn value_object() {
        let timestamp = Timestamp::now();
        let val = Value::Object {
            data: AstarteObject::new(),
            timestamp,
        };

        assert!(val.is_object());
        assert!(!val.is_individual());
        assert!(!val.is_property());
        assert_eq!(val.as_individual(), None);
        assert_eq!(val.as_property(), None);
        assert_eq!(val.as_object(), Some((&AstarteObject::new(), &timestamp)));
        assert_eq!(
            val.clone().try_into_object(),
            Ok((AstarteObject::new(), timestamp))
        );
        assert_eq!(val.clone().try_into_individual(), Err(val.clone()));
        assert_eq!(val.clone().try_into_property(), Err(val));
    }

    #[rstest]
    #[case(Some(AstarteData::Integer(42)))]
    #[case(None)]
    fn value_property(#[case] prop: Option<AstarteData>) {
        let val = Value::Property(prop.clone());

        assert!(val.is_property());
        assert!(!val.is_individual());
        assert!(!val.is_object());
        assert_eq!(val.as_property(), Some(&prop));
        assert_eq!(val.as_object(), None);
        assert_eq!(val.as_individual(), None);
        assert_eq!(val.clone().try_into_individual(), Err(val.clone()));
        assert_eq!(val.clone().try_into_object(), Err(val.clone()));
        assert_eq!(val.clone().try_into_property(), Ok(prop));
    }

    #[test]
    fn device_status_default() {
        assert_eq!(DeviceStatus::default(), DeviceStatus::Idle);
    }

    #[rstest]
    #[case(DeviceStatus::Idle, false, false, false, "Idle")]
    #[case(DeviceStatus::Unregistered, false, false, false, "Unregistered")]
    #[case(DeviceStatus::Registered, true, false, false, "Registered")]
    #[case(DeviceStatus::Connecting, true, false, false, "Connecting")]
    #[case(DeviceStatus::Connected, true, true, false, "Connected")]
    #[case(DeviceStatus::Online, true, true, true, "Online")]
    #[case(DeviceStatus::Disconnected, true, false, false, "Disconnected")]
    #[case(DeviceStatus::Unknown, false, false, false, "Unknown")]
    fn device_status(
        #[case] status: DeviceStatus,
        #[case] registered: bool,
        #[case] connected: bool,
        #[case] online: bool,
        #[case] display: &str,
    ) {
        assert_eq!(status.is_registered(), registered);
        assert_eq!(status.is_connected(), connected);
        assert_eq!(status.is_online(), online);
        assert_eq!(status.to_string(), display);
    }

    #[rstest]
    #[case(DeviceStatus::Idle)]
    #[case(DeviceStatus::Unregistered)]
    #[case(DeviceStatus::Registered)]
    #[case(DeviceStatus::Connecting)]
    #[case(DeviceStatus::Connected)]
    #[case(DeviceStatus::Online)]
    #[case(DeviceStatus::Disconnected)]
    #[case(DeviceStatus::Unknown)]
    fn connection_event(#[case] status: DeviceStatus) {
        let conn_event = ConnectionEvent::from(status);
        assert_eq!(conn_event, ConnectionEvent::new(status));
        assert_eq!(conn_event.status(), status);
        assert_eq!(conn_event.is_registered(), status.is_registered());
        assert_eq!(conn_event.is_connected(), status.is_connected());
        assert_eq!(conn_event.is_online(), status.is_online());
        assert_eq!(conn_event.to_string(), status.to_string());
    }

    #[cfg(feature = "encrypted-endpoints")]
    #[test]
    fn connection_event_encrypted() {
        let mut ev = ConnectionEvent::new(DeviceStatus::Online);
        assert!(!ev.supports_encrypted());

        ev.set_encrypted_handshake(true);
        assert!(ev.supports_encrypted());
        assert_ne!(ev, ConnectionEvent::new(DeviceStatus::Online));
        assert_eq!(ev.status(), DeviceStatus::Online);
        assert!(ev.is_registered());
        assert!(ev.is_connected());
        assert!(ev.is_online());

        ev.set_encrypted_handshake(false);
        assert!(!ev.supports_encrypted());
        assert_eq!(ev, ConnectionEvent::new(DeviceStatus::Online));
    }

    #[rstest]
    #[case(DeviceStatus::Connected)]
    #[case(DeviceStatus::Online)]
    fn event_connection(#[case] status: DeviceStatus) {
        let conn_event = ConnectionEvent::from(status);
        let ev = Event::from(conn_event);

        assert!(ev.is_connection());
        assert!(!ev.is_data());
        assert_eq!(ev.as_connection(), Some(&conn_event));
        assert_eq!(ev.as_data(), None);
        assert_eq!(ev.clone().try_into_connection(), Ok(conn_event));
        assert_eq!(ev.clone().try_into_data(), Err(ev));
    }

    #[test]
    fn event_data() {
        let dev_event = DeviceEvent {
            interface: "com.example.Test".to_string(),
            path: "/test".to_string(),
            data: Value::Property(None),
        };
        let ev = Event::from(dev_event.clone());

        assert!(ev.is_data());
        assert!(!ev.is_connection());
        assert_eq!(ev.as_data(), Some(&dev_event));
        assert_eq!(ev.as_connection(), None);
        assert_eq!(ev.clone().try_into_data(), Ok(dev_event));
        assert_eq!(ev.clone().try_into_connection(), Err(ev));
    }

    #[cfg(feature = "derive")]
    mod derive {
        use pretty_assertions::assert_eq;

        use crate::{DeviceEvent, FromEvent, Value};
        // Alias the crate to the resulting macro
        use crate::{self as astarte_device_sdk};

        use super::*;

        #[derive(Debug, FromEvent, PartialEq, Eq)]
        #[from_event(
            interface = "com.example.Sensor",
            path = "/sensor",
            aggregation = "object"
        )]
        struct Sensor {
            #[mapping(required)]
            name: String,
            #[mapping(required)]
            value: i32,
        }

        #[test]
        fn should_derive_form_event_obj() {
            let mut data = AstarteObject::new();
            data.insert("name".to_string(), "Foo".to_string().into());
            data.insert("value".to_string(), 42i32.into());

            let event = DeviceEvent {
                interface: "com.example.Sensor".to_string(),
                path: "/sensor".to_string(),
                data: Value::Object {
                    data,
                    timestamp: Timestamp::now(),
                },
            };

            let sensor = Sensor::from_event(event).expect("couldn't parse the event");

            let expected = Sensor {
                name: "Foo".to_string(),
                value: 42,
            };

            assert_eq!(sensor, expected);
        }

        #[derive(Debug, FromEvent, PartialEq, Eq)]
        #[from_event(
            interface = "com.example.Sensor",
            path = "/sensor",
            aggregation = "object"
        )]
        struct SensorOpt {
            name: Option<String>,
            value: Option<i32>,
        }

        #[rstest::rstest]
        #[case(
            AstarteObject::from_iter([
                ("name".to_string(), AstarteData::String("Foo".to_string())),
                ("value".to_string(), AstarteData::Integer(42))
            ]),
            SensorOpt {
                name: Some("Foo".to_string()),
                value: Some(42),
            }
        )]
        #[case(
            AstarteObject::from_iter([
                ("name".to_string(), AstarteData::String("Foo".to_string())),
            ]),
            SensorOpt {
                name: Some("Foo".to_string()),
                value: None,
            }
        )]
        #[case(
            AstarteObject::from_iter([
                ("value".to_string(), AstarteData::Integer(42))
            ]),
            SensorOpt {
                name: None,
                value:  Some(42),
            }
        )]
        #[case(
            AstarteObject::from_iter([]),
            SensorOpt {
                name: None,
                value:  None,
            }
        )]
        fn should_derive_form_event_obj_optional(
            #[case] data: AstarteObject,
            #[case] exp: SensorOpt,
        ) {
            let event = DeviceEvent {
                interface: "com.example.Sensor".to_string(),
                path: "/sensor".to_string(),
                data: Value::Object {
                    data,
                    timestamp: Timestamp::now(),
                },
            };

            let sensor = SensorOpt::from_event(event).expect("couldn't parse the event");

            assert_eq!(sensor, exp);
        }

        #[derive(Debug, FromEvent, PartialEq)]
        #[from_event(interface = "com.example.Sensor", aggregation = "individual")]
        enum SensorInd {
            #[mapping(endpoint = "/%{param}/luminosity")]
            Luminosity(i32),
            #[mapping(endpoint = "/sensor/temperature")]
            Temperature(f64),
        }

        #[test]
        fn should_derive_form_event_individual() {
            let event = DeviceEvent {
                interface: "com.example.Sensor".to_string(),
                path: "/sensor/luminosity".to_string(),
                data: Value::Individual {
                    data: 42i32.into(),
                    timestamp: Timestamp::now(),
                },
            };

            let luminosity = SensorInd::from_event(event).expect("couldn't parse the event");

            let expected = SensorInd::Luminosity(42);

            assert_eq!(luminosity, expected);

            let event = DeviceEvent {
                interface: "com.example.Sensor".to_string(),
                path: "/sensor/temperature".to_string(),
                data: Value::Individual {
                    data: AstarteData::try_from(3.0).unwrap(),
                    timestamp: Timestamp::now(),
                },
            };

            let temperature = SensorInd::from_event(event).expect("couldn't parse the event");

            let expected = SensorInd::Temperature(3.);

            assert_eq!(temperature, expected);
        }

        #[derive(Debug, FromEvent, PartialEq)]
        #[from_event(interface = "com.example.Sensor", interface_type = "properties")]
        enum SensorProp {
            #[mapping(endpoint = "/%{param}/luminosity")]
            Luminosity(i32),
            #[mapping(endpoint = "/sensor/temperature")]
            Temperature(f64),
            #[mapping(endpoint = "/sensor/unsettable", allow_unset = true)]
            Unsettable(Option<bool>),
        }

        #[rstest::rstest]
        #[case("/sensor/luminosity", Some(42i32.into()), SensorProp::Luminosity(42))]
        #[case("/sensor/temperature", Some(AstarteData::try_from(3.0).unwrap()), SensorProp::Temperature(3.0))]
        #[case(
            "/sensor/unsettable",
            Some(AstarteData::Boolean(true)),
            SensorProp::Unsettable(Some(true))
        )]
        #[case("/sensor/unsettable", None, SensorProp::Unsettable(None))]
        fn should_derive_form_event_property(
            #[case] path: &str,
            #[case] value: Option<AstarteData>,
            #[case] exp: SensorProp,
        ) {
            let event = DeviceEvent {
                interface: "com.example.Sensor".to_string(),
                path: path.to_string(),
                data: Value::Property(value),
            };

            let sensor = SensorProp::from_event(event).expect("couldn't parse the event");

            assert_eq!(sensor, exp);
        }
    }
}
