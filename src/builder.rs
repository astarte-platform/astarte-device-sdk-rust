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

//! Provides functionality to configure an instance of the [`DeviceClient`] and
//! [`DeviceConnection`].

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::num::NonZero;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use astarte_device_error::{Error, ResultExt, WrapError};
use astarte_interfaces::Interface;
use rustls::ClientConfig;
use tracing::debug;
use tracing::trace;
use tracing::warn;

use crate::client::DeviceClient;
use crate::connection::DeviceConnection;
use crate::error::{AstarteError, ErrorKind, InterfaceError};
use crate::event::{ConnectionEvent, DeviceStatus};
use crate::interfaces::Interfaces;
use crate::logging::security::{SecurityEvent, notify_security_event};
use crate::retention::StoredRetention;
use crate::retention::memory::VolatileStore;
use crate::retry::ExponentialIter;
use crate::retry::RandomExponentialIter;
use crate::state::{ConnStatus, ConnectionState, SharedState};
use crate::store::{PropertyStore, StoreCapabilities};
use crate::utils::Size;

/// Default capacity of the channels
///
/// This constant is the default bounded channel size for *both* the rumqttc AsyncClient and
/// EventLoop and the internal channel used by the [`DeviceClient`] and [`DeviceConnection`] to send
/// events data to the external receiver and between each component.
pub const DEFAULT_CHANNEL_SIZE: NonZero<usize> = NonZero::new(50).unwrap();

/// Default capacity for the number of packets with retention volatile to store in memory.
pub const DEFAULT_VOLATILE_CAPACITY: NonZero<usize> = NonZero::new(1000).unwrap();

/// Default capacity for the number of packets w ith retention store to store in memory.
pub const DEFAULT_STORE_CAPACITY: NonZero<usize> = NonZero::new(1_000_000).unwrap();

/// Default maximum payload size.
///
/// Slightly less than the 65535 bytes the Astarte broker accepts for a whole MQTT message.
pub const DEFAULT_MAX_PAYLOAD_SIZE: Size = Size::Kb(NonZero::new(65).unwrap());

/// Default connection timeout.
///
/// This is the timeout for establishing a connection for the transport.
pub const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);

/// Default send and receive timeout.
///
/// This is not the complete timeout of the whole connection process, it's a timeout applied per
/// request.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Default receiver warning threshold.
pub const DEFAULT_SLOW_RECEIVE_THRESHOLDS: Duration = Duration::from_secs(10);

/// Default maximum delay for the backoff.
pub const DEFAULT_BACKOFF_MAXIMUM_DELAY: Duration = Duration::from_secs(256);

/// Default reset interval for the backoff.
pub const DEFAULT_BACKOFF_RESET_INTERVAL: Duration = Duration::from_secs(256 * 4);

/// Default random jitter percentage to add/subtract to the delay.
pub const DEFAULT_BACKOFF_JITTER_PERCENTAGE: u8 = 50;

/// Configuration options and parameters for the connection.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// Optional writable directory
    pub writable_dir: Option<PathBuf>,
    /// Channel size
    pub channel_size: NonZero<usize>,
    /// Connection timeout
    pub connection_timeout: Duration,
    /// Send or write timeout
    pub send_timeout: Duration,
    /// Recv or read timeout
    pub recv_timeout: Duration,
    /// Slow receiver threshold for warning
    pub slow_receive: Duration,
    /// Maximum period the backoff will wait for.
    pub exponential_backoff_max: Duration,
    /// Period till we reset the exponential backoff to the default value.
    pub exponential_backoff_reset: Duration,
    /// Percentage jitter to add to the backoff.
    pub exponential_backoff_jitter: u8,
    /// Maximum size of a payload sent or stored by the device
    pub max_payload_size: Size,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            writable_dir: None,
            channel_size: DEFAULT_CHANNEL_SIZE,
            connection_timeout: DEFAULT_CONNECTION_TIMEOUT,
            send_timeout: DEFAULT_REQUEST_TIMEOUT,
            recv_timeout: DEFAULT_REQUEST_TIMEOUT,
            slow_receive: DEFAULT_SLOW_RECEIVE_THRESHOLDS,
            exponential_backoff_max: DEFAULT_BACKOFF_MAXIMUM_DELAY,
            exponential_backoff_reset: DEFAULT_BACKOFF_RESET_INTERVAL,
            exponential_backoff_jitter: RandomExponentialIter::DEFAULT_RANDOM_JITTER_RANGE,
            max_payload_size: DEFAULT_MAX_PAYLOAD_SIZE,
        }
    }
}

/// Marker struct to identify a builder with no store configured
#[derive(Debug, Clone, Copy)]
pub struct NoStore;
/// Marker struct to identify a builder with no connection configured
#[derive(Debug, Clone, Copy)]
pub struct NoConnect;

/// Struct used to pass the connection configuration to the [`ConnectionConfig`]
#[derive(Debug)]
pub struct BuildConfig<S, E> {
    /// Shared state of the connection.
    pub state: SharedState<S>,
    /// The connection encoder.
    pub encoder: E,
}

/// Structure used to store the configuration options for an instance of [`DeviceClient`] and
/// [`DeviceConnection`].
#[derive(Debug)]
pub struct DeviceBuilder<C = NoConnect, S = NoStore> {
    config: Config,
    interfaces: Interfaces,
    stored_retention: NonZero<usize>,
    volatile_retention: NonZero<usize>,
    tls: Option<rustls::ClientConfig>,
    store: S,
    connection_config: C,
}

impl DeviceBuilder<NoConnect, NoStore> {
    /// Create a new instance of the DeviceBuilder.
    /// Has a default [`DeviceBuilder::channel_size`] that equals to [`crate::builder::DEFAULT_CHANNEL_SIZE`].
    ///
    /// ```no_run
    /// use astarte_device_sdk::builder::DeviceBuilder;
    ///
    /// #[tokio::main]
    /// async fn main(){
    ///     let mut builder =
    ///         DeviceBuilder::new()
    ///             .interface_directory("path/to/interfaces")
    ///             .unwrap();
    /// }
    /// ```
    pub fn new() -> Self {
        Self {
            volatile_retention: DEFAULT_VOLATILE_CAPACITY,
            stored_retention: DEFAULT_STORE_CAPACITY,
            interfaces: Interfaces::new(),
            connection_config: NoConnect,
            store: NoStore,
            config: Config::default(),
            tls: None,
        }
    }
}

impl<S, C> DeviceBuilder<S, C> {
    /// Add a single interface from the provided `.json` file.
    ///
    /// If an interface with the same name is present, the code will validate
    /// the passed interface to ensure it has a newer version than the one stored.
    pub fn interface_file<P>(self, path: P) -> Result<Self, AstarteError>
    where
        P: AsRef<Path>,
    {
        let path = path.as_ref();

        let interface = fs::read_to_string(path).wrap_err_with(|err| {
            Error::with(ErrorKind::Io(err.kind()), "while reading interface file")
                .set_ctx(format!("for {}", path.display()))
        })?;

        self.interface_str(&interface)
            .map_kind(ErrorKind::Interface)
            .map_err(|err| err.set_ctx(format!("for {}", path.display())))
    }

    /// Add a single interface from the provided string.
    ///
    /// If an interface with the same name is present, the code will validate
    /// the passed interface to ensure it has a newer version than the one stored.
    pub fn interface_str(self, interface: &str) -> Result<Self, Error<InterfaceError>> {
        let interface = Interface::from_str(interface).wrap_err(InterfaceError::Invalid)?;

        self.interface(interface)
    }

    /// Add a single interface.
    ///
    /// If an interface with the same name is present, the code will validate
    /// the passed interface to ensure it has a newer version than the one stored.
    pub fn interface(mut self, interface: Interface) -> Result<Self, Error<InterfaceError>> {
        debug!("adding interface {}", interface.interface_name());

        let interface = self
            .interfaces
            .validate(interface)
            .wrap_err(InterfaceError::Invalid)?;

        let Some(interface) = interface else {
            debug!("interface already present");

            return Ok(self);
        };

        self.interfaces.add(interface);

        Ok(self)
    }

    /// Add all the interfaces from the `.json` files contained in the specified folder.
    pub fn interface_directory<P>(self, interfaces_directory: P) -> Result<Self, AstarteError>
    where
        P: AsRef<Path>,
    {
        let dir = interfaces_directory.as_ref();

        walk_dir_json(dir)
            .wrap_err_with(|err| {
                Error::with(ErrorKind::Io(err.kind()), "while reading interface dir")
                    .set_ctx(format!("for {}", dir.display()))
            })?
            .iter()
            .try_fold(self, |acc, path| acc.interface_file(path))
    }

    /// This method configures the bounded channel size.
    pub fn channel_size(mut self, size: NonZero<usize>) -> Self {
        self.config.channel_size = size;

        self
    }

    /// Configure a writable directory for the device.
    pub fn writable_dir<P>(mut self, path: P) -> Self
    where
        P: AsRef<Path>,
    {
        let path = path.as_ref().to_path_buf();

        self.config.writable_dir = Some(path.to_owned());

        self
    }

    /// Set the maximum number of elements that will be kept in memory
    pub fn max_volatile_retention(mut self, items: NonZero<usize>) -> Self {
        self.volatile_retention = items;

        self
    }

    /// Set the timeout used while performing individual HTTP calls
    /// and used while waiting for a connection to the MQTT server.
    pub fn connection_timeout(mut self, timeout: Duration) -> Self {
        self.config.connection_timeout = timeout;

        self
    }

    /// Set the timeout used while sending data on the connection transport
    pub fn send_timeout(mut self, timeout: Duration) -> Self {
        self.config.send_timeout = timeout;

        self
    }

    /// Set the threshold for slow reception of the Astarte Device
    ///
    /// If the events are not dequeued in a timely manner this could impact the state of the Astarte
    /// connection.
    pub fn slow_receive_threshold(mut self, threshold: Duration) -> Self {
        self.config.slow_receive = threshold;

        self
    }

    /// Set a custom rustls [`ClientConfig`] for the connection.
    ///
    /// If this is not called, the default TLS configuration is used.
    pub fn client_tls(mut self, tls: ClientConfig) -> Self {
        self.tls = Some(tls);

        self
    }

    /// Disables server certificate and hostname verification.
    ///
    /// Connections can be intercepted. Use this option only for development and testing.
    pub fn insecure_tls(mut self) -> Result<Self, rustls::Error> {
        warn!("INSECURE: ignore TLS certificates");

        self.tls = Some(astarte_device_tls::insecure::insecure()?);

        notify_security_event(SecurityEvent::TlsValidationCheckDisabledSuccessfully);

        Ok(self)
    }

    /// Sets the maximum timeout generated by the exponential timeout generator.
    /// Used by the connection to wait in between connection retries.
    /// The timeout is an exponential timeout with a random jitter added, this duration limits the maximum
    /// of the exponential part of the timeout, the random jitter will be added on top of this maximum.
    ///
    /// ```text
    /// exponential + random(-jitter..+jitter)
    /// ```
    pub fn exponential_backoff_max(mut self, duration: Duration) -> Self {
        self.config.exponential_backoff_max = duration;

        self
    }

    /// Reset timeout interval, after this interval of time the exponential part of the timeout
    /// will be reset to 0.
    pub fn exponential_backoff_reset(mut self, interval: Duration) -> Self {
        self.config.exponential_backoff_reset = interval;

        self
    }

    /// Percentage of random jitter that will be added to the exponential retry timeout.
    /// From 0 to 100. As an example a jitter percentage of 50 will result in possible timeout values
    /// ranging from -50% to +50% of the exponential timeout.
    /// Values grater than 100 will be clamped to 100.
    pub fn exponential_backoff_jitter(mut self, percentage: u8) -> Self {
        self.config.exponential_backoff_jitter = percentage;

        self
    }

    /// Set the maximum size in bytes of a payload.
    ///
    /// Larger payloads are rejected with [`ErrorKind::PayloadTooLarge`] before being stored or sent.
    pub fn max_payload_size(mut self, size: Size) -> Self {
        self.config.max_payload_size = size;

        self
    }
}

impl<C> DeviceBuilder<C, NoStore> {
    /// Set the backing storage for the device.
    ///
    /// This will store and retrieve the device's properties.
    pub fn store<S>(self, store: S) -> DeviceBuilder<C, S>
    where
        S: PropertyStore,
    {
        DeviceBuilder {
            volatile_retention: self.volatile_retention,
            config: self.config,
            stored_retention: self.stored_retention,
            connection_config: self.connection_config,
            interfaces: self.interfaces,
            tls: self.tls,
            store,
        }
    }
}

impl<S> DeviceBuilder<NoConnect, S>
where
    S: StoredRetention,
{
    /// Set the maximum number of elements that will be kept in the store
    pub fn max_stored_retention(mut self, items: NonZero<usize>) -> Self {
        self.stored_retention = items;

        self
    }
}

impl<S> DeviceBuilder<NoConnect, S>
where
    S: PropertyStore,
{
    /// Configure the connection using the passed [`ConnectionConfig`].
    ///
    /// If the connection gets established correctly, the caller can than construct
    /// the [`DeviceClient`] and [`DeviceConnection`] using the [`DeviceBuilder::build`] method.
    pub fn connection<C>(self, connection_config: C) -> DeviceBuilder<C, S>
    where
        C: ConnectionConfig,
    {
        DeviceBuilder {
            interfaces: self.interfaces,
            store: self.store,
            volatile_retention: self.volatile_retention,
            stored_retention: self.stored_retention,
            config: self.config,
            tls: self.tls,
            connection_config,
        }
    }
}

type BuildRes<C, S> = (DeviceClient<C, S>, DeviceConnection<C, S>);

impl<C, S> DeviceBuilder<C, S>
where
    C: ConnectionConfig,
    S: StoreCapabilities,
    C::Store<S>: StoreCapabilities,
{
    /// Method that consumes the builder and returns a working [`DeviceClient`] and
    /// [`DeviceConnection`] with the specified settings.
    pub async fn build(mut self) -> Result<BuildRes<C, C::Store<S>>, AstarteError> {
        if let Some(path) = &self.config.writable_dir {
            tokio::fs::create_dir_all(path).await.wrap_err_with(|err| {
                Error::with(ErrorKind::Io(err.kind()), "while creating store dir")
                    .set_ctx(path.display().to_string())
            })?;
        }

        let volatile_store = VolatileStore::with_capacity(self.volatile_retention.get());

        let backoff = RandomExponentialIter::with_jitter(
            ExponentialIter::new(
                self.config.exponential_backoff_max,
                self.config.exponential_backoff_reset,
            ),
            self.config.exponential_backoff_jitter,
        );

        let (status_tx, status_rx) = tokio::sync::watch::channel(ConnStatus::default());

        let tls = match self.tls {
            Some(tls) => {
                trace!("using configured tls");

                tls
            }
            None => {
                trace!("using default tls configuration");

                astarte_device_tls::config()
                    .wrap_err_msg(ErrorKind::Tls, "while using default TLS configuration ")?
            }
        };

        let state = SharedState::new(
            self.config,
            self.interfaces,
            volatile_store,
            status_tx,
            self.store,
            backoff,
            tls,
        );

        let config = self.connection_config.configure(state).await?;

        let state = Arc::new(config.state);

        let registered = self.connection_config.is_registered(&state).await?;

        debug!(registered, "device registration status");

        let initial_device_status = if registered {
            ConnectionEvent::new(DeviceStatus::Registered)
        } else {
            ConnectionEvent::new(DeviceStatus::Unregistered)
        };

        let (device_status_tx, device_status_rx) =
            tokio::sync::watch::channel(initial_device_status);
        let (client_tx, client_rx) = tokio::sync::mpsc::channel(state.config.channel_size.get());
        let (events_tx, events_rx) = async_channel::bounded(state.config.channel_size.get());

        let (client_state, connection_state) = state.split();

        let client = DeviceClient::new(
            client_tx,
            events_rx,
            device_status_rx,
            client_state,
            config.encoder,
        );

        let connection = DeviceConnection::new(
            self.connection_config,
            connection_state,
            events_tx,
            device_status_tx,
            client_rx,
            status_rx,
        );

        connection.init_store(self.stored_retention).await?;

        Ok((client, connection))
    }
}

impl Default for DeviceBuilder {
    fn default() -> Self {
        Self::new()
    }
}

type RegisterResult<Client, Connection> = Result<ControlFlow<(Client, Connection)>, AstarteError>;

/// Crate private connection implementation.
pub trait ConnectionConfig: Send + Sync + 'static {
    /// Type of the constructed Connection
    type Connection: Send + Sync + 'static;

    /// Sender for the connection.
    ///
    /// This is the client part of the connection to send data.
    type Client: Send + Sync + 'static;

    /// Storage configured by the connection.
    type Store<S>: Send + Sync + 'static
    where
        S: Send + Sync + 'static;

    /// Serializer for the client
    type Encoder: Clone + Send + Sync + 'static;

    /// Configures the connection.
    fn configure<S>(
        &mut self,
        config: SharedState<S>,
    ) -> impl Future<Output = Result<BuildConfig<Self::Store<S>, Self::Encoder>, AstarteError>> + Send
    where
        S: StoreCapabilities;

    /// Check if the device is already paired
    fn is_registered<S>(
        &mut self,
        state: &SharedState<S>,
    ) -> impl Future<Output = Result<bool, AstarteError>> + Send
    where
        S: StoreCapabilities;

    /// Register the device and returns the connection.
    fn register<S>(
        &mut self,
        state: &ConnectionState<S>,
    ) -> impl Future<Output = RegisterResult<Self::Client, Self::Connection>> + Send
    where
        S: StoreCapabilities;
}

/// Walks a directory returning an array of json files
fn walk_dir_json<P>(path: P) -> Result<Vec<PathBuf>, io::Error>
where
    P: AsRef<Path>,
{
    std::fs::read_dir(path)?
        .map(|res| {
            res.and_then(|entry| {
                let path = entry.path();
                let metadata = entry.metadata()?;

                Ok((path, metadata))
            })
        })
        .filter_map(|res| match res {
            Ok((path, metadata)) => {
                if metadata.is_file() && path.extension() == Some(OsStr::new("json")) {
                    Some(Ok(path))
                } else {
                    None
                }
            }
            Err(e) => Some(Err(e)),
        })
        .collect()
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use mockall::{Sequence, predicate};
    use tempfile::TempDir;

    use crate::store::memory::MemoryStore;
    use crate::test::DEVICE_PROPERTIES;
    use crate::transport::mock::{MockConfig, MockEncoder};

    use super::*;

    #[test]
    fn interface_directory() {
        let res =
            DeviceBuilder::new().interface_directory("examples/individual_datastream/interfaces");

        assert!(
            res.is_ok(),
            "Failed to load interfaces from directory: {res:?}"
        );
    }

    #[test]
    fn interface_existing_directory() {
        let res = DeviceBuilder::new()
            .interface_directory("examples/individual_datastream/interfaces")
            .unwrap()
            .interface_directory("examples/individual_datastream/interfaces");

        assert!(
            res.is_ok(),
            "Failed to load interfaces from directory: {res:?}"
        );
    }

    #[test]
    fn should_get_writable_path() {
        let dir = TempDir::new().unwrap();

        let builder = DeviceBuilder::new().writable_dir(dir.path());

        assert_eq!(builder.config.writable_dir, Some(dir.path().to_owned()))
    }

    #[test]
    fn should_set_max_payload_size() {
        let size = Size::KiB(NonZero::new(2).unwrap());

        let builder = DeviceBuilder::new().max_payload_size(size);

        assert_eq!(builder.config.max_payload_size, size);
    }

    #[test]
    fn should_have_default_max_payload_size() {
        let builder = DeviceBuilder::new();

        assert_eq!(builder.config.max_payload_size, DEFAULT_MAX_PAYLOAD_SIZE);
    }

    #[tokio::test]
    async fn should_build() {
        let dir = TempDir::new().unwrap();

        // TODO: add expectations
        let mut config = MockConfig::new();
        let mut seq = Sequence::new();

        let tmp_path = Some(dir.path().to_path_buf());

        config
            .expect_configure::<MemoryStore>()
            .once()
            .in_sequence(&mut seq)
            .withf(
                move |
                          state,
                      | {
                        state.config.writable_dir == tmp_path
                        && state.interfaces.try_read().unwrap().get("org.astarte-platform.rust.examples.individual-properties.DeviceProperties").is_some()
                },
            )
            .returning(|state| Ok(BuildConfig { state, encoder: MockEncoder::new() }));

        config
            .expect_is_registered::<MemoryStore>()
            .once()
            .in_sequence(&mut seq)
            .with(predicate::always())
            .returning(|_| Ok(false));

        let (_client, _connection) = tokio::time::timeout(
            Duration::from_secs(3),
            DeviceBuilder::new()
                .writable_dir(dir.path())
                .store(MemoryStore::default())
                .interface_str(DEVICE_PROPERTIES)
                .unwrap()
                .connection(config)
                .build(),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[test]
    fn test_get_introspection_string() {
        let options = DeviceBuilder::new()
            .interface_directory("examples/individual_datastream/interfaces")
            .expect("Failed to set interface directory");

        let ifa = options.interfaces;

        let expected = [
            "org.astarte-platform.rust.examples.individual-datastream.DeviceDatastream:0:1",
            "org.astarte-platform.rust.examples.individual-datastream.ServerDatastream:0:1",
        ];

        let intro = ifa.get_introspection_string();
        let mut res: Vec<&str> = intro.split(';').collect();

        res.sort_unstable();

        assert_eq!(res, expected);
    }
}
