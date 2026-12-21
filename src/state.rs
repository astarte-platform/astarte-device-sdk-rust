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

use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use jiff::Timestamp;
use rustls::ClientConfig;
use tokio::sync::{Mutex, Notify, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tracing::{debug, instrument};

use crate::builder::Config;
use crate::interfaces::Interfaces;
use crate::retention;
use crate::retention::TimestampMillis;
use crate::retention::memory::VolatileStore;
use crate::retry::RandomExponentialIter;
use crate::store;

/// Context to create a unique [`Id`].
#[derive(Debug)]
pub struct Context {
    counter: AtomicU32,
}

impl Context {
    /// Create a new context
    pub fn new() -> Self {
        Self {
            counter: AtomicU32::new(0),
        }
    }

    fn next_counter(&self) -> u32 {
        // We want the values to be unique, this will wrap around, but it will never wrap on the
        // same ms, the ordering can be relaxed since the only guarantee we need is the operation to
        // be atomic and the counter to yield unique values.
        self.counter.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns the next unique id.
    pub fn next(&self) -> retention::Id {
        let timestamp = TimestampMillis::now();

        let counter = self.next_counter();

        retention::Id { timestamp, counter }
    }

    /// Returns the next unique updated_at.
    pub fn next_updated_at(&self) -> store::UpdatedAt {
        let timestamp = Timestamp::now();

        let counter = self.next_counter();

        store::UpdatedAt::new(timestamp, counter)
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) trait SharedStateExt {
    fn backoff(&self) -> &Mutex<RandomExponentialIter>;

    fn wait_for_closed(&self) -> impl Future<Output = ()> + Send;

    fn wait_for_disconnect(&self) -> impl Future<Output = ()> + Send;
}

/// Shared status between the connection and client.
///
/// It's used to have a single allocation and dereference through a single [`Arc`].
#[derive(Debug)]
pub struct SharedState<S> {
    pub(crate) config: Config,
    pub(crate) property_ctx: Context,
    pub(crate) retention_ctx: Context,
    pub(crate) interfaces: RwLock<Interfaces>,
    pub(crate) status: RwLock<ConnStatus>,
    pub(crate) status_notify: Notify,
    pub(crate) cert_expiry: RwLock<Option<Timestamp>>,
    pub(crate) volatile_store: VolatileStore,
    pub(crate) store: S,
    pub(crate) backoff: Mutex<RandomExponentialIter>,
    pub(crate) tls: rustls::ClientConfig,
}

impl<S> SharedState<S> {
    pub(crate) fn new(
        config: Config,
        interfaces: Interfaces,
        volatile_store: VolatileStore,
        status: ConnStatus,
        store: S,
        backoff: RandomExponentialIter,
        tls: rustls::ClientConfig,
    ) -> Self {
        Self {
            config,
            interfaces: RwLock::new(interfaces),
            volatile_store,
            property_ctx: Context::new(),
            retention_ctx: Context::new(),
            status: RwLock::new(status),
            status_notify: Notify::new(),
            cert_expiry: RwLock::new(None),
            store,
            backoff: Mutex::new(backoff),
            tls,
        }
    }

    pub(crate) fn split(self: Arc<Self>) -> (ClientState<S>, ConnectionState<S>) {
        (
            ClientState::new(Arc::clone(&self)),
            ConnectionState::new(self),
        )
    }

    /// Gets the config for the retention
    pub fn config(&self) -> &Config {
        &self.config
    }

    async fn update_status(&self, f: impl FnOnce(&mut ConnStatus) -> bool) {
        let changed = {
            let mut status = self.status.write().await;
            f(&mut status)
        };

        if changed {
            self.status_notify.notify_waiters();
        }
    }

    async fn wait_for_status<F>(&self, mut predicate: F) -> ConnStatus
    where
        F: FnMut(&ConnStatus) -> bool,
    {
        loop {
            let notified = self.status_notify.notified();
            tokio::pin!(notified);
            // Enable before reading the lock so no notification can be missed between
            // dropping the read guard and awaiting `notified`.
            notified.as_mut().enable();

            {
                let status = self.status.read().await;
                if predicate(&status) {
                    return *status;
                }
            }

            notified.await;
        }
    }
}

/// Read guard over the connection status held by client operations.
#[derive(Debug)]
pub(crate) struct ClientStatusGuard<'a> {
    guard: RwLockReadGuard<'a, ConnStatus>,
}

impl ClientStatusGuard<'_> {
    /// Returns the [`ClientStatus`] snapshot for the held read lock.
    pub(crate) fn status(&self) -> ClientStatus {
        ClientStatus::from(*self.guard)
    }
}

/// Write guard over the connection status held while checking remaining resend data.
#[derive(Debug)]
pub(crate) struct ConnStatusWriteGuard<'a> {
    guard: RwLockWriteGuard<'a, ConnStatus>,
    notify: &'a Notify,
}

impl ConnStatusWriteGuard<'_> {
    /// Returns the current [`ConnStatus`] under the write lock.
    pub(crate) fn status(&self) -> ConnStatus {
        *self.guard
    }

    /// Transitions [`ConnStatus::Connected`] to [`ConnStatus::Online`], releasing the lock before notifying waiters.
    pub(crate) fn set_online(mut self) -> bool {
        if matches!(*self.guard, ConnStatus::Connected { .. }) {
            debug!("connection status updated");

            *self.guard = ConnStatus::Online;
            let notify = self.notify;
            drop(self.guard);
            notify.notify_waiters();

            true
        } else {
            debug!(status = %*self.guard, "connection not connected, not setting online");

            false
        }
    }
}

/// State of the [`DeviceClient`](crate::DeviceClient)
#[derive(Debug)]
pub(crate) struct ClientState<S>(Arc<SharedState<S>>);

impl<S> ClientState<S> {
    pub(crate) fn new(shared_state: Arc<SharedState<S>>) -> Self {
        Self(shared_state)
    }

    pub(crate) fn interfaces(&self) -> &RwLock<Interfaces> {
        &self.0.interfaces
    }

    pub(crate) fn volatile_store(&self) -> &VolatileStore {
        &self.0.volatile_store
    }

    pub(crate) fn property_ctx(&self) -> &Context {
        &self.0.property_ctx
    }

    pub(crate) fn retention_ctx(&self) -> &Context {
        &self.0.retention_ctx
    }

    #[instrument(skip_all)]
    pub(crate) async fn client_status(&self) -> ClientStatusGuard<'_> {
        let guard = self.0.status.read().await;

        ClientStatusGuard { guard }
    }

    pub(crate) async fn disconnect(&self) {
        self.0
            .update_status(|status| {
                if status.should_exit() {
                    return false;
                }

                *status = ConnStatus::Disconnect;
                true
            })
            .await;
    }

    pub(crate) async fn cert_expiry(&self) -> Option<Timestamp> {
        *self.0.cert_expiry.read().await
    }

    pub(crate) fn store(&self) -> &S {
        &self.0.store
    }

    pub(crate) fn config(&self) -> &Config {
        &self.0.config
    }
}

impl<S> Clone for ClientState<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// State of the [`DeviceConnection`](crate::DeviceConnection)
#[derive(Debug)]
pub struct ConnectionState<S>(Arc<SharedState<S>>);

impl<S> ConnectionState<S> {
    pub(crate) fn new(shared_state: Arc<SharedState<S>>) -> Self {
        Self(shared_state)
    }

    pub(crate) fn property_ctx(&self) -> &Context {
        &self.0.property_ctx
    }

    pub(crate) async fn should_exit(&self) -> bool {
        self.0.status.read().await.should_exit()
    }

    #[instrument(skip(self))]
    pub(crate) async fn set_connection(&self, new: ConnStatus) {
        self.0
            .update_status(|status| match *status {
                ConnStatus::Disconnect | ConnStatus::Closed => {
                    debug!("connection disconnected, not updating state");
                    false
                }
                cur if cur == new => {
                    debug!("connection status unchanged");
                    false
                }
                _ => {
                    debug!("connection status updated");
                    *status = new;
                    true
                }
            })
            .await;
    }

    pub(crate) async fn close_connection(&self) {
        self.0
            .update_status(|status| {
                if *status == ConnStatus::Closed {
                    return false;
                }

                *status = ConnStatus::Closed;
                true
            })
            .await;
    }

    pub(crate) async fn write_connection(&self) -> ConnStatusWriteGuard<'_> {
        ConnStatusWriteGuard {
            guard: self.0.status.write().await,
            notify: &self.0.status_notify,
        }
    }

    pub(crate) async fn wait_for_status<F>(&self, predicate: F) -> ConnStatus
    where
        F: FnMut(&ConnStatus) -> bool,
    {
        self.0.wait_for_status(predicate).await
    }

    pub(crate) async fn wait_for_closed(&self) {
        self.wait_for_status(|s| *s == ConnStatus::Closed).await;
    }

    pub(crate) async fn wait_for_disconnect(&self) {
        self.wait_for_status(|s| s.should_exit()).await;
    }

    pub(crate) async fn set_cert_expiry(&self, expiry: Option<Timestamp>) {
        *self.0.cert_expiry.write().await = expiry;
    }

    pub(crate) fn interfaces(&self) -> &RwLock<Interfaces> {
        &self.0.interfaces
    }

    pub(crate) fn store(&self) -> &S {
        &self.0.store
    }

    pub(crate) fn volatile_store(&self) -> &VolatileStore {
        &self.0.volatile_store
    }

    pub(crate) fn config(&self) -> &Config {
        &self.0.config
    }

    pub(crate) fn tls(&self) -> &ClientConfig {
        &self.0.tls
    }
}

impl<S> SharedStateExt for ConnectionState<S>
where
    S: Send + Sync,
{
    fn backoff(&self) -> &Mutex<RandomExponentialIter> {
        &self.0.backoff
    }

    async fn wait_for_closed(&self) {
        ConnectionState::wait_for_closed(self).await;
    }

    async fn wait_for_disconnect(&self) {
        ConnectionState::wait_for_disconnect(self).await;
    }
}

impl<S> Clone for ConnectionState<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// Shared state of the connection
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ConnStatus {
    /// Disconnected from Astarte.
    #[default]
    Offline,
    /// Connected to Astarte.
    Connected {
        /// The connection has a session present
        session_present: bool,
    },
    /// Device is online.
    Online,
    /// A client requested a disconnect
    Disconnect,
    /// Connection closed with a disconnect.
    Closed,
}

impl ConnStatus {
    /// Check if we should exit with the current status.
    pub(crate) fn should_exit(&self) -> bool {
        matches!(self, ConnStatus::Disconnect | ConnStatus::Closed)
    }
}

impl Display for ConnStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnStatus::Offline => write!(f, "Offline"),
            ConnStatus::Connected { session_present } => {
                write!(f, "Connected(session_present: {session_present})")
            }
            ConnStatus::Online => write!(f, "Online"),
            ConnStatus::Disconnect => write!(f, "Disconnect"),
            ConnStatus::Closed => write!(f, "Closed"),
        }
    }
}

/// Status of the client.
///
/// Will make decision on what to do on an outgoing packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientStatus {
    /// Connection online.
    ///
    /// Client can send all the packets.
    Online,
    /// Cannot send right now.
    ///
    /// Either store or discard a packet based on the retention.
    Offline,
    /// Connection closed.
    ///
    /// Client should store the packet and exit.
    Closed,
}

impl Display for ClientStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientStatus::Online => write!(f, "Online"),
            ClientStatus::Offline => write!(f, "Offline"),
            ClientStatus::Closed => write!(f, "Closed"),
        }
    }
}

impl From<ConnStatus> for ClientStatus {
    fn from(value: ConnStatus) -> Self {
        match value {
            ConnStatus::Online => ClientStatus::Online,
            ConnStatus::Offline | ConnStatus::Connected { .. } => ClientStatus::Offline,
            ConnStatus::Disconnect | ConnStatus::Closed => ClientStatus::Closed,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;

    use crate::builder::DEFAULT_VOLATILE_CAPACITY;
    use crate::store::memory::MemoryStore;

    use super::*;

    use pretty_assertions::assert_eq;
    use rstest::rstest;

    impl<S> ClientState<S> {
        pub(crate) async fn conn_status(&self) -> ConnStatus {
            *self.0.status.read().await
        }

        pub(crate) fn connection_state(&self) -> ConnectionState<S> {
            ConnectionState::new(Arc::clone(&self.0))
        }
    }

    impl<S> ConnectionState<S> {
        pub(crate) fn retention_ctx(&self) -> &Context {
            &self.0.retention_ctx
        }

        pub(crate) async fn conn_status(&self) -> ConnStatus {
            *self.0.status.read().await
        }

        pub(crate) fn try_set_connection(&self, new: ConnStatus) {
            let mut guard = self.0.status.try_write().expect("status lock contended");
            *guard = new;
            drop(guard);
            self.0.status_notify.notify_waiters();
        }
    }

    pub(crate) fn mock_state<S>(
        store: S,
        status: ConnStatus,
        interfaces: Interfaces,
    ) -> SharedState<S> {
        SharedState::new(
            Config::default(),
            interfaces,
            VolatileStore::with_capacity(DEFAULT_VOLATILE_CAPACITY.get()),
            status,
            store,
            RandomExponentialIter::default(),
            astarte_device_tls::config().unwrap(),
        )
    }

    #[test]
    fn default_connection_state() {
        // Must start disconnected
        assert_eq!(ConnStatus::default(), ConnStatus::Offline)
    }

    #[test]
    fn id_should_be_unique() {
        const NUM: usize = 5;
        const CAP: usize = 1000;
        let ctx = Arc::new(Context::new());

        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<retention::Id>>(NUM);

        let handles = (0..NUM)
            .map(|_| {
                std::thread::spawn({
                    let ctx = Arc::clone(&ctx);
                    let tx = tx.clone();

                    move || {
                        let mut out = Vec::with_capacity(CAP);
                        let mut prev = ctx.next();
                        for _i in 0..CAP {
                            let new = ctx.next();

                            assert!(new > prev);

                            out.push(prev);
                            prev = new;
                        }

                        tx.send(out).expect("channel closed");
                    }
                })
            })
            .collect::<Vec<_>>();

        drop(tx);

        let mut recvd = HashSet::new();
        while let Ok(out) = rx.recv() {
            for i in out {
                assert!(recvd.insert(i));
            }
        }

        for handle in handles {
            handle.join().expect("worker thread panicked");
        }
    }

    #[rstest]
    #[case(ConnStatus::Offline, ClientStatus::Offline)]
    #[case(ConnStatus::Connected { session_present: false }, ClientStatus::Offline)]
    #[case(ConnStatus::Connected { session_present: true }, ClientStatus::Offline)]
    #[case(ConnStatus::Online, ClientStatus::Online)]
    #[case(ConnStatus::Disconnect, ClientStatus::Closed)]
    #[case(ConnStatus::Closed, ClientStatus::Closed)]
    fn client_status_from_conn_status(#[case] conn: ConnStatus, #[case] expected: ClientStatus) {
        assert_eq!(ClientStatus::from(conn), expected);
    }

    #[tokio::test]
    async fn set_connection_does_not_overwrite_disconnect_or_closed() {
        let shared = Arc::new(mock_state(
            MemoryStore::new(),
            ConnStatus::Offline,
            Interfaces::new(),
        ));
        let (client, conn) = shared.split();

        conn.set_connection(ConnStatus::Connected {
            session_present: true,
        })
        .await;
        assert_eq!(
            client.conn_status().await,
            ConnStatus::Connected {
                session_present: true
            }
        );

        conn.set_connection(ConnStatus::Online).await;
        assert_eq!(client.conn_status().await, ConnStatus::Online);

        client.disconnect().await;
        assert_eq!(client.conn_status().await, ConnStatus::Disconnect);

        // Must not overwrite Disconnect
        conn.set_connection(ConnStatus::Online).await;
        assert_eq!(client.conn_status().await, ConnStatus::Disconnect);

        conn.close_connection().await;
        assert_eq!(client.conn_status().await, ConnStatus::Closed);

        // Must not overwrite Closed even on disconnect()
        client.disconnect().await;
        conn.set_connection(ConnStatus::Online).await;
        assert_eq!(client.conn_status().await, ConnStatus::Closed);
    }

    #[tokio::test]
    async fn write_connection_blocks_client_status_until_online_or_drop() {
        let shared = Arc::new(mock_state(
            MemoryStore::new(),
            ConnStatus::Connected {
                session_present: false,
            },
            Interfaces::new(),
        ));
        let (client, conn) = shared.split();

        // Transitioning via set_online unblocks client_status
        let guard = conn.write_connection().await;
        assert_eq!(
            guard.status(),
            ConnStatus::Connected {
                session_present: false
            }
        );

        {
            let mut fut = std::pin::pin!(client.client_status());
            tokio::select! {
                biased;
                _ = &mut fut => panic!("client_status should block while write guard is held"),
                _ = tokio::task::yield_now() => {}
            }

            assert!(guard.set_online());
            assert_eq!(fut.await.status(), ClientStatus::Online);
        }

        // Calling set_online when already Online is a no-op
        assert!(!conn.write_connection().await.set_online());

        // Dropping write guard without calling set_online still unblocks client_status
        let guard = conn.write_connection().await;
        let mut fut = std::pin::pin!(client.client_status());
        tokio::select! {
            biased;
            _ = &mut fut => panic!("client_status should block while write guard is held"),
            _ = tokio::task::yield_now() => {}
        }
        drop(guard);
        assert_eq!(fut.await.status(), ClientStatus::Online);
    }

    #[tokio::test]
    async fn wait_for_closed_and_disconnect_notify() {
        // Already closed/disconnected wakes immediately
        let shared = Arc::new(mock_state(
            MemoryStore::new(),
            ConnStatus::Closed,
            Interfaces::new(),
        ));
        let (_, conn) = shared.split();
        conn.wait_for_closed().await;
        conn.wait_for_disconnect().await;

        // Async wakeup on disconnect vs closed
        let shared = Arc::new(mock_state(
            MemoryStore::new(),
            ConnStatus::Online,
            Interfaces::new(),
        ));
        let (client, conn) = shared.split();

        let mut closed_fut = std::pin::pin!(conn.wait_for_closed());
        let mut disconnect_fut = std::pin::pin!(conn.wait_for_disconnect());
        tokio::select! {
            biased;
            _ = &mut closed_fut => panic!("wait_for_closed should wait while Online"),
            _ = &mut disconnect_fut => panic!("wait_for_disconnect should wait while Online"),
            _ = tokio::task::yield_now() => {}
        }

        client.disconnect().await;
        disconnect_fut.await;
        tokio::select! {
            biased;
            _ = &mut closed_fut => panic!("wait_for_closed should wait on Disconnect"),
            _ = tokio::task::yield_now() => {}
        }

        conn.close_connection().await;
        closed_fut.await;
    }
}
