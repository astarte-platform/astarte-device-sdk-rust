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

//! Client to send data to astarte, add interfaces or access properties.

use std::future::Future;

use astarte_device_error::WrapError;
use astarte_interfaces::MappingPath;
use astarte_interfaces::interface::Retention;
use jiff::Timestamp;
use tracing::{debug, error, info, trace, warn};

use crate::aggregate::AstarteObject;
use crate::builder::ConnectionConfig;
use crate::error::{AstarteError, ErrorKind, InterfaceError};
use crate::event::{ConnectionEvent, DeviceEvent, Event};
use crate::logging::security::{SecurityEvent, notify_security_event};
use crate::retention::memory::{ItemValue, VolatileItemError};
use crate::retention::{Id, RetentionId, StoredRetention};
use crate::state::{ClientState, ClientStatus};
use crate::store::StoreCapabilities;
use crate::transport::Encode;
use crate::types::AstarteData;
use crate::validate::Validated;

mod individual;
mod introspection;
#[cfg(feature = "message-hub")]
#[cfg_attr(astarte_device_sdk_docsrs, doc(cfg(feature = "message-hub")))]
pub mod message_hub;
mod object;
mod property;

/// A trait representing the behavior of an Astarte device client.
///
/// A device client is responsible for interacting with the Astarte platform by sending properties
/// and datastreams, handling events, and managing device interfaces.
pub trait Client: Clone + Send + Sync + 'static {
    /// Send an individual datastream on an interface.
    ///
    /// ```no_run
    /// use astarte_device_sdk::builder::DeviceBuilder;
    /// use astarte_device_sdk::prelude::*;
    /// use astarte_device_sdk::store::memory::MemoryStore;
    /// use astarte_device_sdk::transport::mqtt::{Mqtt, MqttArgs, Credential};
    /// use astarte_device_sdk::types::AstarteData;
    /// use astarte_device_sdk::Timestamp;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let args = MqttArgs{
    ///         realm: "realm_id".to_string(),
    ///         device_id: "device_id".to_string(),
    ///         credential: Credential::secret("credential_secret"),
    ///         pairing_url: "http://api.astarte.localhost/pairing".parse().expect("a valid URL")
    ///     };
    ///     let mqtt_config = Mqtt::new(args);
    ///
    ///     let (mut client, connection) = DeviceBuilder::new().store(MemoryStore::new())
    ///         .connection(mqtt_config).build().await.unwrap();
    ///
    ///     let value: i32 = 42;
    ///     client.send_individual("my.interface.name", "/endpoint/path", value.into())
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    fn send_individual(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Send an individual datastream on an interface, with an explicit timestamp.
    ///
    /// ```no_run
    /// use astarte_device_sdk::builder::DeviceBuilder;
    /// use astarte_device_sdk::prelude::*;
    /// use astarte_device_sdk::store::memory::MemoryStore;
    /// use astarte_device_sdk::transport::mqtt::{Mqtt, MqttArgs, Credential};
    /// use astarte_device_sdk::types::AstarteData;
    /// use astarte_device_sdk::Timestamp;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let args = MqttArgs{
    ///         realm: "realm_id".to_string(),
    ///         device_id: "device_id".to_string(),
    ///         credential: Credential::secret("credential_secret"),
    ///         pairing_url: "http://api.astarte.localhost/pairing".parse().expect("a valid URL")
    ///     };
    ///     let mqtt_config = Mqtt::new(args);
    ///
    ///     let (mut client, connection) = DeviceBuilder::new().store(MemoryStore::new())
    ///         .connection(mqtt_config).build().await.unwrap();
    ///
    ///     let value: i32 = 42;
    ///     let timestamp = Timestamp::from_second(1537449422).unwrap();
    ///     client.send_individual_with_timestamp("my.interface.name", "/endpoint/path", value.into(), timestamp)
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    fn send_individual_with_timestamp(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
        timestamp: Timestamp,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Send an object datastream on an interface.
    ///
    /// The usage is the same of
    /// [`send_object_with_timestamp`](crate::Client::send_object_with_timestamp),
    /// without the timestamp.
    fn send_object(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Send an object datastream on an interface, with an explicit timestamp.
    ///
    /// ```no_run
    /// use astarte_device_sdk::store::memory::MemoryStore;
    /// use astarte_device_sdk::builder::DeviceBuilder;
    /// use astarte_device_sdk::transport::mqtt::{Mqtt, Credential, MqttArgs};
    /// use astarte_device_sdk::types::AstarteData;
    /// use astarte_device_sdk::prelude::*;
    /// # #[cfg(feature = "derive")]
    /// use astarte_device_sdk::IntoAstarteObject;
    /// # #[cfg(not(feature = "derive"))]
    /// # use astarte_device_sdk_derive::IntoAstarteObject;
    /// use astarte_device_sdk:: Timestamp;
    ///
    /// #[derive(IntoAstarteObject)]
    /// struct TestObject {
    ///     #[astarte_object(fallible)]
    ///     endpoint1: f64,
    ///     endpoint2: bool,
    /// }
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let args = MqttArgs {
    ///         realm: "realm_id".to_string(),
    ///         device_id: "device_id".to_string(),
    ///         credential: Credential::secret("credential_secret"),
    ///         pairing_url: "http://api.astarte.localhost/pairing".parse().expect("a valid URL")
    ///     };
    ///     let mqtt_config = Mqtt::new(args);
    ///
    ///     let (mut client, connection) = DeviceBuilder::new().store(MemoryStore::new())
    ///         .connection(mqtt_config).build().await.unwrap();
    ///
    ///     let data = TestObject {
    ///         endpoint1: 1.34,
    ///         endpoint2: false
    ///     };
    ///     let timestamp = Timestamp::from_second(1537449422).unwrap();
    ///     client.send_object_with_timestamp("my.interface.name", "/endpoint/path", data.try_into().unwrap(), timestamp)
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    fn send_object_with_timestamp(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
        timestamp: Timestamp,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Send an individual datastream on an interface.
    ///
    /// ```no_run
    /// use astarte_device_sdk::builder::DeviceBuilder;
    /// use astarte_device_sdk::prelude::*;
    /// use astarte_device_sdk::store::memory::MemoryStore;
    /// use astarte_device_sdk::transport::mqtt::{Mqtt, MqttArgs, Credential};
    /// use astarte_device_sdk::types::AstarteData;
    /// use astarte_device_sdk::Timestamp;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let args = MqttArgs{
    ///         realm: "realm_id".to_string(),
    ///         device_id: "device_id".to_string(),
    ///         credential: Credential::secret("credential_secret"),
    ///         pairing_url: "http://api.astarte.localhost/pairing".parse().expect("a valid URL")
    ///     };
    ///     let mqtt_config = Mqtt::new(args);
    ///
    ///     let (mut client, connection) = DeviceBuilder::new().store(MemoryStore::new())
    ///         .connection(mqtt_config).build().await.unwrap();
    ///
    ///     let value: i32 = 42;
    ///     client.set_property("my.interface.name", "/endpoint/path", value.into())
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    fn set_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Unset a device property.
    ///
    /// ```no_run
    /// use astarte_device_sdk::builder::DeviceBuilder;
    /// use astarte_device_sdk::prelude::*;
    /// use astarte_device_sdk::store::memory::MemoryStore;
    /// use astarte_device_sdk::transport::mqtt::{Mqtt, MqttArgs, Credential};
    /// use astarte_device_sdk::types::AstarteData;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let args = MqttArgs {
    ///         realm: "realm_id".to_string(),
    ///         device_id: "device_id".to_string(),
    ///         credential: Credential::secret("credential_secret"),
    ///         pairing_url: "http://api.astarte.localhost/pairing".parse().expect("a valid URL")
    ///     };
    ///     let mqtt_config = Mqtt::new(args);
    ///
    ///     let (mut device, _connection) = DeviceBuilder::new().store(MemoryStore::new())
    ///         .connection(mqtt_config).build().await.unwrap();
    ///
    ///     device
    ///         .unset_property("my.interface.name", "/endpoint/path",)
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    fn unset_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Receives an event from Astarte.
    ///
    /// When receiving a [`None`] event, the device is disconnected.
    ///
    /// # Note
    ///
    /// Data events ([`DeviceEvent`]) can only be received once, so if the client is cloned only
    /// one of the client instances will receive the message. Connection events
    /// ([`ConnectionEvent`]) are broadcast to all cloned client instances.
    fn recv(&mut self) -> impl Future<Output = Option<Event>> + Send;

    /// Receives a connection status change event from Astarte.
    ///
    /// When receiving a [`None`] event, the device is disconnected.
    fn recv_connection(&mut self) -> impl Future<Output = Option<ConnectionEvent>> + Send;

    /// Receives a data event from Astarte.
    ///
    /// When receiving a [`None`] event, the device is disconnected.
    ///
    /// # Note
    ///
    /// An event can only be received once, so if the client is cloned only one of the clients
    /// instances will receive the message.
    fn recv_data(&self) -> impl Future<Output = Option<DeviceEvent>> + Send;

    /// Retrieve the expiry (not_after) timestamp of the current certificate
    fn get_cert_expiry(&self) -> impl Future<Output = Option<Timestamp>> + Send;

    /// Retrieve the expiry (not_after) timestamp of the current certificate
    /// Note that this function will log a security event if the feature is enabled
    /// when the certificate will expire at the passed datetime
    fn is_valid_at(&self, check_dt: Timestamp) -> impl Future<Output = Option<bool>> + Send {
        async move {
            let expiry = self.get_cert_expiry().await?;

            if check_dt < expiry {
                Some(true)
            } else {
                notify_security_event(SecurityEvent::CertificateAboutToExpire);

                Some(false)
            }
        }
    }

    /// Cleanly disconnects the client consuming it.
    fn disconnect(&self) -> impl Future<Output = Result<(), AstarteError>> + Send;

    /// Check if the device is already registered on Astarte.
    fn is_registered(&self) -> bool;

    /// Check if the device is connected to Astarte.
    fn is_connected(&self) -> bool;

    /// Check if the device is online with Astarte.
    fn is_online(&self) -> bool;

    /// Get the connection status of the device with Astarte.
    fn get_status(&self) -> ConnectionEvent;

    /// Waits for a particular device status.
    ///
    /// It will error if the device disconnect method is called.
    fn wait_for_status<F>(&self, f: F) -> impl Future<Output = Result<(), AstarteError>> + Send
    where
        F: FnMut(&ConnectionEvent) -> bool + Send + Sync + 'static;
}

/// Client to send and receive message to and form Astarte or access the Device properties.
///
/// ### Notes
///
/// Cloning the client will not broadcast the [`DeviceEvent`]. Each message can
/// only be received once.
#[derive(Debug)]
pub struct DeviceClient<C, S>
where
    C: ConnectionConfig,
{
    /// Sender of the connection.
    sender: tokio::sync::mpsc::Sender<Validated>,
    /// Astarte data events.
    ///
    /// We use multi producer multi consumer instead of the mpsc channel for the DeviceEvents for
    /// the connection to che client since we need the Receiver end to be cloneable. The tokio
    /// Broadcast channel provides an async mpmc, but suffer from the "slow receiver" problem.
    events: async_channel::Receiver<DeviceEvent>,
    /// Device status, exposed by the client.
    device_status: tokio::sync::watch::Receiver<ConnectionEvent>,
    /// Shared client state.
    pub(crate) state: ClientState<S>,
    /// Encoder for the client
    ///
    /// Useful for tests to not call static methods. It can be a ZST.
    pub(crate) encoder: C::Encoder,
    /// Transport-specific client context.
    pub(crate) client_ctx: C::ClientCtx,
}

impl<C, S> DeviceClient<C, S>
where
    C: ConnectionConfig,
{
    pub(crate) fn new(
        sender: tokio::sync::mpsc::Sender<Validated>,
        events: async_channel::Receiver<DeviceEvent>,
        device_status: tokio::sync::watch::Receiver<ConnectionEvent>,
        state: ClientState<S>,
        encoder: C::Encoder,
        client_ctx: C::ClientCtx,
    ) -> Self {
        Self {
            sender,
            events,
            device_status,
            state,
            encoder,
            client_ctx,
        }
    }

    /// Sends the data to the other task with a timeout
    pub(crate) async fn send_timeout(&self, value: Validated) -> Result<(), AstarteError> {
        self.sender
            .send_timeout(value, self.state.config().send_timeout)
            .await
            .wrap_err_msg(ErrorKind::Timeout, "while sending on channel")
    }

    async fn send<T>(&self, data: T) -> Result<(), AstarteError>
    where
        C: ConnectionConfig,
        C::Encoder: Encode,
        S: StoreCapabilities,
        T: ClientPacket,
    {
        {
            let status = self.state.client_status().await;

            match status.status() {
                ClientStatus::Online => {
                    trace!("publish while connection is connected");
                }
                ClientStatus::Offline => {
                    trace!("publish while connection is offline");

                    return self.offline_send(data).await;
                }
                ClientStatus::Closed => {
                    trace!("publish while connection is closed");

                    if let Err(error) = self.offline_send(data).await {
                        error!(%error, "couldn't store the send");
                    }

                    return Err(AstarteError::with(
                        ErrorKind::Disconnected,
                        "cannot send data",
                    ));
                }
            }
        }

        match data.get_retention() {
            Retention::Volatile { .. } => self.send_volatile(data).await,
            Retention::Stored { .. } => self.send_stored(data).await,
            Retention::Discard => {
                let data = data.validated(None);

                if let Err(error) = self.sender.try_send(data) {
                    warn!(%error, "message with retention discard dropped, queue full");
                } else {
                    trace!("message queued")
                }

                Ok(())
            }
        }
    }

    async fn offline_send<T>(&self, data: T) -> Result<(), AstarteError>
    where
        C: ConnectionConfig,
        C::Encoder: Encode,
        S: StoreCapabilities,
        T: ClientPacket,
    {
        match data.get_retention() {
            Retention::Discard => {
                debug!("drop publish with retention discard since disconnected");
            }
            Retention::Volatile { .. } => {
                let id = self.state.retention_ctx().next();

                self.state.volatile_store().push_unsent(id, data).await;
            }
            Retention::Stored { .. } => {
                let id = self.state.retention_ctx().next();

                if let Some(retention) = self.state.store().get_retention() {
                    data.store_publish(retention, &self.encoder, &id, false)
                        .await?;
                } else {
                    warn!(
                        "storing interface with retention 'Stored' in volatile store since the store doesn't support retention"
                    );

                    self.state.volatile_store().push_unsent(id, data).await;
                }
            }
        }

        Ok(())
    }

    async fn send_stored<T>(&self, data: T) -> Result<(), AstarteError>
    where
        C: ConnectionConfig,
        C::Encoder: Encode,
        S: StoreCapabilities,
        T: ClientPacket,
    {
        let Some(retention) = self.state.store().get_retention() else {
            warn!(
                "storing interface with retention 'Stored' in volatile store since the store doesn't support retention"
            );

            return self.send_volatile(data).await;
        };

        // generate id after the check to avoid wasting an id generation in case it gets regenerated in send_volatile
        let id = self.state.retention_ctx().next();

        data.store_publish(retention, &self.encoder, &id, false)
            .await?;

        self.send_timeout(data.validated(Some(RetentionId::Stored(id))))
            .await?;

        Ok(())
    }

    async fn send_volatile<T>(&self, data: T) -> Result<(), AstarteError>
    where
        C: ConnectionConfig,
        C::Encoder: Encode,
        S: StoreCapabilities,
        T: ClientPacket,
    {
        let id = self.state.retention_ctx().next();

        self.state
            .volatile_store()
            .push_unsent(id, data.clone())
            .await;

        self.send_timeout(data.validated(Some(RetentionId::Volatile(id))))
            .await?;

        Ok(())
    }
    async fn recv_connection(
        device_status: &mut tokio::sync::watch::Receiver<ConnectionEvent>,
    ) -> Option<ConnectionEvent> {
        match device_status.changed().await {
            Ok(()) => Some(*device_status.borrow_and_update()),
            Err(error) => {
                error!(%error, "device disconnected");

                None
            }
        }
    }

    async fn recv_data(events: &async_channel::Receiver<DeviceEvent>) -> Option<DeviceEvent> {
        match events.recv().await {
            Ok(event) => Some(event),
            Err(error) => {
                error!(%error, "device disconnected");

                None
            }
        }
    }
}

// Cannot be derived it has specific generic bounds.
impl<C, S> Clone for DeviceClient<C, S>
where
    C: ConnectionConfig,
{
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            events: self.events.clone(),
            state: self.state.clone(),
            encoder: self.encoder.clone(),
            device_status: self.device_status.clone(),
            client_ctx: self.client_ctx.clone(),
        }
    }
}

impl<C, S> Client for DeviceClient<C, S>
where
    C: ConnectionConfig,
    S: StoreCapabilities,
    C::Encoder: Encode,
{
    async fn send_object_with_timestamp(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
        timestamp: Timestamp,
    ) -> Result<(), AstarteError> {
        let path = MappingPath::try_from(base_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_datastream_object(interface_name, &path, data, Some(timestamp))
            .await
    }

    async fn send_object(
        &self,
        interface_name: &str,
        base_path: &str,
        data: AstarteObject,
    ) -> Result<(), AstarteError> {
        let path = MappingPath::try_from(base_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_datastream_object(interface_name, &path, data, None)
            .await
    }

    async fn send_individual(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> Result<(), AstarteError> {
        let path = MappingPath::try_from(mapping_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_datastream_individual(interface_name, &path, data, None)
            .await
    }

    async fn send_individual_with_timestamp(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
        timestamp: Timestamp,
    ) -> Result<(), AstarteError> {
        let mapping = MappingPath::try_from(mapping_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_datastream_individual(interface_name, &mapping, data, Some(timestamp))
            .await
    }

    async fn set_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
        data: AstarteData,
    ) -> Result<(), AstarteError> {
        trace!("setting property {}{}", interface_name, mapping_path);

        let path = MappingPath::try_from(mapping_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_property(interface_name, &path, data).await
    }

    async fn unset_property(
        &self,
        interface_name: &str,
        mapping_path: &str,
    ) -> Result<(), AstarteError> {
        trace!("unsetting {}{}", interface_name, mapping_path);

        let path = MappingPath::try_from(mapping_path)
            .wrap_err(ErrorKind::Interface(InterfaceError::Path))?;

        self.send_unset(interface_name, &path).await
    }

    async fn recv(&mut self) -> Option<Event> {
        tokio::select! {
            biased;
            event = Self::recv_connection(&mut self.device_status) => event.map(Event::Connection),
            event = Self::recv_data(&self.events) => event.map(Event::Data),
        }
    }

    async fn recv_connection(&mut self) -> Option<ConnectionEvent> {
        Self::recv_connection(&mut self.device_status).await
    }

    async fn recv_data(&self) -> Option<DeviceEvent> {
        Self::recv_data(&self.events).await
    }

    /// Retrieve the expiry (not_after) timestamp of the current certificate
    async fn get_cert_expiry(&self) -> Option<Timestamp> {
        self.state.cert_expiry().await
    }

    async fn disconnect(&self) -> Result<(), AstarteError> {
        self.state.disconnect().await;

        info!("device disconnected");

        Ok(())
    }

    fn is_registered(&self) -> bool {
        self.get_status().is_registered()
    }

    fn is_connected(&self) -> bool {
        self.get_status().is_connected()
    }

    fn is_online(&self) -> bool {
        self.get_status().is_online()
    }

    fn get_status(&self) -> ConnectionEvent {
        *self.device_status.borrow()
    }

    async fn wait_for_status<F>(&self, f: F) -> Result<(), AstarteError>
    where
        F: FnMut(&ConnectionEvent) -> bool + Send + Sync + 'static,
    {
        let mut status = self.device_status.clone();

        status
            .wait_for(f)
            .await
            .map(drop)
            .wrap_err(ErrorKind::Disconnected)
    }
}

pub(crate) trait ClientPacket
where
    Self: TryInto<ItemValue, Error = VolatileItemError> + Clone,
{
    fn get_retention(&self) -> Retention;

    fn serialize<E>(&self, encodeer: &E) -> Result<Vec<u8>, AstarteError>
    where
        E: Encode;

    fn validated(self, retention: Option<RetentionId>) -> Validated;

    fn store_publish<S, E>(
        &self,
        retention: &S,
        encodeer: &E,
        id: &Id,
        sent: bool,
    ) -> impl Future<Output = Result<(), AstarteError>> + Send
    where
        S: StoredRetention,
        E: Encode;
}

#[cfg(test)]
pub(crate) mod tests {
    use std::ops::{Deref, DerefMut};
    use std::str::FromStr;
    use std::sync::Arc;

    use astarte_interfaces::Interface;
    use jiff::Timestamp;
    use mockall::Sequence;
    use pretty_assertions::assert_eq;

    use crate::Value;
    use crate::builder::DEFAULT_CHANNEL_SIZE;
    use crate::event::DeviceStatus;
    use crate::interfaces::Interfaces;
    use crate::state::ConnStatus;
    use crate::state::tests::mock_state;
    use crate::store::StoreCapabilities;
    use crate::store::memory::MemoryStore;
    use crate::transport::mock::{MockConfig, MockEncoder};

    use super::*;

    pub(crate) struct TestClient<S>
    where
        S: StoreCapabilities,
    {
        client: DeviceClient<MockConfig, S>,
        pub(crate) client_rx: tokio::sync::mpsc::Receiver<Validated>,
        pub(crate) events: async_channel::Sender<DeviceEvent>,
        pub(crate) device_status_tx: tokio::sync::watch::Sender<ConnectionEvent>,
    }

    impl<S> Deref for TestClient<S>
    where
        S: StoreCapabilities,
    {
        type Target = DeviceClient<MockConfig, S>;

        fn deref(&self) -> &Self::Target {
            &self.client
        }
    }

    impl<S> DerefMut for TestClient<S>
    where
        S: StoreCapabilities,
    {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.client
        }
    }

    pub(crate) fn mock_client(
        interfaces: &[&str],
        initial_status: ConnStatus,
    ) -> TestClient<MemoryStore> {
        mock_client_with_store(interfaces, initial_status, MemoryStore::new())
    }

    pub(crate) fn mock_client_with_store<S>(
        interfaces: &[&str],
        initial_status: ConnStatus,
        store: S,
    ) -> TestClient<S>
    where
        S: StoreCapabilities,
    {
        let interfaces = interfaces.iter().map(|i| Interface::from_str(i).unwrap());
        let interfaces = Interfaces::from_iter(interfaces);

        let (client_tx, client_rx) = tokio::sync::mpsc::channel(DEFAULT_CHANNEL_SIZE.get());
        let (events_tx, events_rx) = async_channel::bounded(DEFAULT_CHANNEL_SIZE.get());

        let (device_status_tx, device_status_rx) =
            tokio::sync::watch::channel(ConnectionEvent::new(DeviceStatus::Unknown));

        let state = mock_state(store, initial_status, interfaces);

        let client = DeviceClient::new(
            client_tx,
            events_rx,
            device_status_rx,
            ClientState::new(Arc::new(state)),
            MockEncoder::new(),
            (),
        );

        TestClient {
            client,
            client_rx,
            events: events_tx,
            device_status_tx,
        }
    }

    #[test]
    fn client_must_be_clone() {
        let mut client = mock_client(&[], ConnStatus::Online);

        let mut seq = Sequence::new();
        client
            .encoder
            .expect_clone()
            .once()
            .in_sequence(&mut seq)
            .returning(MockEncoder::new);

        let _ = client.client.clone();
    }

    #[tokio::test]
    async fn client_recv() {
        let mut client = mock_client(&[], ConnStatus::Online);

        let exp = DeviceEvent {
            interface: "interface".to_string(),
            path: "path".to_string(),
            data: Value::Individual {
                data: AstarteData::LongInteger(42),
                timestamp: Timestamp::now(),
            },
        };

        client.events.send(exp.clone()).await.unwrap();

        let event = client.recv().await.unwrap();

        assert_eq!(event, Event::Data(exp.clone()));

        client.events.send(exp.clone()).await.unwrap();

        let event = client.recv_data().await.unwrap();

        assert_eq!(event, exp);

        client
            .device_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Connected))
            .unwrap();

        let event = client.recv().await.unwrap();

        assert_eq!(
            event,
            Event::Connection(ConnectionEvent::new(DeviceStatus::Connected))
        );

        client
            .device_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Disconnected))
            .unwrap();

        let event = client.recv_connection().await.unwrap();

        assert_eq!(event, ConnectionEvent::new(DeviceStatus::Disconnected));

        #[cfg(feature = "encrypted-endpoints")]
        {
            let mut expected = ConnectionEvent::new(DeviceStatus::Online);
            expected.set_encrypted_handshake(true);

            client.device_status_tx.send(expected).unwrap();

            let event = client.recv_connection().await.unwrap();

            assert_eq!(event, expected);
            assert!(event.supports_encrypted());
        }
    }

    #[tokio::test]
    async fn client_disconnect_closed() {
        let client = mock_client(&[], ConnStatus::Offline);

        client.disconnect().await.unwrap();

        assert_eq!(client.state.conn_status().await, ConnStatus::Disconnect);
        assert_eq!(
            client.state.client_status().await.status(),
            ClientStatus::Closed
        );
    }

    #[test]
    fn client_status() {
        let client = mock_client(&[], ConnStatus::Offline);

        assert_eq!(
            client.get_status(),
            ConnectionEvent::new(DeviceStatus::Unknown)
        );
        assert!(!client.is_registered());
        assert!(!client.is_connected());
        assert!(!client.is_online());

        client
            .device_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Connected))
            .unwrap();
        assert_eq!(
            client.get_status(),
            ConnectionEvent::new(DeviceStatus::Connected)
        );
        assert!(client.is_registered());
        assert!(client.is_connected());
        assert!(!client.is_online());

        client
            .device_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Online))
            .unwrap();
        assert_eq!(
            client.get_status(),
            ConnectionEvent::new(DeviceStatus::Online)
        );
        assert!(client.is_registered());
        assert!(client.is_connected());
        assert!(client.is_online());

        #[cfg(feature = "encrypted-endpoints")]
        {
            assert!(!client.get_status().supports_encrypted());

            let mut encrypted = ConnectionEvent::new(DeviceStatus::Online);
            encrypted.set_encrypted_handshake(true);

            client.device_status_tx.send(encrypted).unwrap();
            assert_eq!(client.get_status(), encrypted);
            assert!(client.get_status().supports_encrypted());
            assert!(client.is_registered());
            assert!(client.is_connected());
            assert!(client.is_online());
        }

        client
            .device_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Disconnected))
            .unwrap();
        assert_eq!(
            client.get_status(),
            ConnectionEvent::new(DeviceStatus::Disconnected)
        );
        assert!(client.is_registered());
        assert!(!client.is_connected());
        assert!(!client.is_online());
    }

    #[tokio::test]
    async fn wait_for_status_immediate_async_and_disconnected() {
        let TestClient {
            client,
            device_status_tx,
            ..
        } = mock_client(&[], ConnStatus::Offline);

        // Immediate match
        client
            .wait_for_status(|s| s.status() == DeviceStatus::Unknown)
            .await
            .unwrap();

        // Async transition match
        {
            let mut fut = std::pin::pin!(client.wait_for_status(|s| s.is_online()));
            tokio::select! {
                biased;
                _ = &mut fut => panic!("wait_for_status should wait until Online"),
                _ = tokio::task::yield_now() => {}
            }

            device_status_tx
                .send(ConnectionEvent::new(DeviceStatus::Online))
                .unwrap();
            fut.await.unwrap();
        }

        // Dropping device_status_tx causes wait_for_status to fail with Disconnected.
        drop(device_status_tx);
        let err = client.wait_for_status(|_| false).await.unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Disconnected);
    }

    #[tokio::test]
    async fn send_waits_for_status_write_lock() {
        use crate::test::{E2E_DEVICE_DATASTREAM, E2E_DEVICE_DATASTREAM_NAME};

        let TestClient {
            client,
            mut client_rx,
            ..
        } = mock_client(
            &[E2E_DEVICE_DATASTREAM],
            ConnStatus::Connected {
                session_present: false,
            },
        );
        let conn = client.state.connection_state();
        let guard = conn.write_connection().await;

        let mut fut = std::pin::pin!(client.send_individual_with_timestamp(
            E2E_DEVICE_DATASTREAM_NAME,
            "/integer_endpoint",
            AstarteData::Integer(42),
            Timestamp::now(),
        ));

        tokio::select! {
            biased;
            _ = &mut fut => panic!("send should block while write guard is held"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(client_rx.is_empty());

        assert!(guard.set_online());
        fut.await.unwrap();
        assert!(client_rx.try_recv().is_ok());
    }
}
