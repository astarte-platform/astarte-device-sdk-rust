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

use std::num::NonZero;
use std::ops::ControlFlow;

use astarte_device_error::ResultExt;
use astarte_interfaces::interface::InterfaceTypeAggregation;
use astarte_interfaces::{AggregationIndividual, MappingPath};
use tracing::{debug, error, info, instrument, trace};

use crate::connection::ConnectionEventExt;
use crate::error::{AstarteError, ErrorKind};
use crate::interfaces::Interfaces;
use crate::retention::memory::ItemValue;
use crate::retention::{Id, PublishInfo, RetentionId, StoredRetention};
use crate::retry::RetryAction;
use crate::state::{ConnStatus, ConnectionState};
use crate::store::{OptStoredProp, PropertyState, StoreCapabilities, UpdatedAt};
use crate::transport::Sender;
use crate::validate::properties::{ValidatedProperty, ValidatedUnset};
use crate::{ConnectionEvent, DeviceStatus};

pub(crate) struct ResendCtx<'a, C, S> {
    pub(crate) sender: &'a mut C,
    pub(crate) state: &'a ConnectionState<S>,
    pub(crate) device_status: &'a tokio::sync::watch::Sender<ConnectionEvent>,
    pub(crate) interfaces: &'a Interfaces,
}

impl<'a, C, S> ResendCtx<'a, C, S>
where
    C: Sender,
{
    /// Send all the publishes from another task to not block the event loop.
    ///
    /// This needs to be somewhat cancel safe, since on disconnect will by cancelled externally
    #[instrument(skip(self))]
    pub(crate) async fn resend(&mut self) -> Result<ControlFlow<()>, AstarteError>
    where
        S: StoreCapabilities,
    {
        const ONE: NonZero<usize> = NonZero::new(1).unwrap();
        const THIRDS: NonZero<usize> = NonZero::new(3).unwrap();

        trace!("starting resend task");

        // NOTE this should use div_ceil on NonZero but requires MSRV 1.92. This will never be 0
        //      anyway, so the unwrap_or is not needed
        let limit = NonZero::new(
            self.state
                .config()
                .channel_size
                .get()
                .div_ceil(THIRDS.get()),
        )
        .unwrap_or(ONE);

        let mut stored_last_id = None;
        let mut prop_last_updated_at = None;

        loop {
            if self.check_and_set_online().await?.is_break() {
                return Ok(ControlFlow::Break(()));
            }

            let mut total_sent = 0usize;

            total_sent = total_sent.saturating_add(self.resend_volatile_publishes(limit).await?);
            total_sent = total_sent.saturating_add(
                self.resend_stored_publishes(limit, &mut stored_last_id)
                    .await?,
            );
            total_sent = total_sent.saturating_add(
                self.send_device_properties(limit, &mut prop_last_updated_at)
                    .await?,
            );

            debug!(total_sent);

            if total_sent == 0 {
                // Reset cursors so out-of-order Id and UpdatedAt writes are also scanned.
                stored_last_id = None;
                prop_last_updated_at = None;
            }
        }
    }

    /// Locks the connection status for write, counts remaining unsent items across all stores,
    /// and transitions [`ConnStatus::Connected`] to [`ConnStatus::Online`] when none remain.
    #[instrument(skip_all)]
    async fn check_and_set_online(&self) -> Result<ControlFlow<()>, AstarteError>
    where
        S: StoreCapabilities,
    {
        let guard = self.state.write_connection().await;

        if !matches!(guard.status(), ConnStatus::Connected { .. }) {
            debug!(
                status = %guard.status(),
                "connection is no longer connected, aborting resend"
            );

            return Ok(ControlFlow::Break(()));
        }

        let volatile_remaining = self.state.volatile_store().count_unsent().await;

        let stored_remaining = match self.state.store().get_retention() {
            Some(retention) => retention
                .count_unsent_publishes()
                .await
                .map_kind(ErrorKind::Retention)?,
            None => 0,
        };

        let props_remaining = self
            .state
            .store()
            .count_device_props_with_unset(PropertyState::Changed)
            .await
            .map_kind(ErrorKind::Store)?;

        let remaining = volatile_remaining
            .saturating_add(stored_remaining)
            .saturating_add(props_remaining);

        debug!(
            volatile_remaining,
            stored_remaining, props_remaining, remaining, "checked remaining items to resend"
        );

        if remaining == 0 {
            if guard.set_online() {
                self.device_status.set_device_status(DeviceStatus::Online);

                info!("all packet sent");
            }

            return Ok(ControlFlow::Break(()));
        }

        Ok(ControlFlow::Continue(()))
    }

    /// Sends the device owned properties even the null values.
    /// This ignores the purge properties that should be sent by the connection implementation.
    /// Since the purge properties we sent earlier new properties could have gotten unset.
    async fn send_device_properties(
        &mut self,
        limit: NonZero<usize>,
        last_updated_at: &mut Option<UpdatedAt>,
    ) -> Result<usize, AstarteError>
    where
        S: StoreCapabilities,
    {
        let mut sent = 0usize;

        loop {
            let device_properties = self
                .state
                .store()
                .device_props_with_unset(PropertyState::Changed, limit, *last_updated_at)
                .await
                .map_kind(ErrorKind::Store)?;

            let count = device_properties.len();

            debug!(count, limit, "fetched properties");

            for prop in device_properties {
                let updated_at = prop.updated_at();
                *last_updated_at = Some(updated_at);

                if self.send_single_property(prop).await? {
                    sent = sent.saturating_add(1);
                }
            }

            if sent > 0 || count < limit.get() {
                break;
            }
        }

        Ok(sent)
    }

    async fn send_single_property(&mut self, prop: OptStoredProp) -> Result<bool, AstarteError>
    where
        S: StoreCapabilities,
    {
        let path = match MappingPath::try_from(prop.path.as_str()) {
            Ok(path) => path,
            Err(error) => {
                error!(interface = prop.interface, path = prop.path, %error, "couldn't send property");

                self.on_property_error(&prop.interface, &prop.path, prop.epoch())
                    .await?;

                return Ok(false);
            }
        };

        let mapping = match self.interfaces.get_property(&prop.interface, &path) {
            Ok(mapping) => mapping,
            Err(error) => {
                error!(interface = prop.interface, path = prop.path, %error, "couldn't send property");

                self.on_property_error(&prop.interface, &prop.path, prop.epoch())
                    .await?;

                return Ok(false);
            }
        };

        debug!(
            interface = prop.interface,
            path = prop.path,
            "sending device-owned property",
        );

        let epoch = prop.epoch();

        match prop.value {
            Some(value) => match ValidatedProperty::validate(mapping, value) {
                Ok(validated) => {
                    self.sender
                        .send_property(self.state, validated, epoch)
                        .await?;

                    Ok(true)
                }
                Err(error) => {
                    error!(interface = prop.interface, path = prop.path, %error, "invalid stored property");

                    self.on_property_error(&prop.interface, &prop.path, epoch)
                        .await?;

                    Ok(false)
                }
            },
            None => match ValidatedUnset::validate(mapping) {
                Ok(unset) => {
                    self.sender.unset(self.state, unset, epoch).await?;

                    Ok(true)
                }
                Err(error) => {
                    error!(interface = prop.interface, path = prop.path, %error, "invalid stored unset");

                    self.on_property_error(&prop.interface, &prop.path, epoch)
                        .await?;

                    Ok(false)
                }
            },
        }
    }

    async fn on_property_error(
        &self,
        interface: &str,
        path: &str,
        epoch: u8,
    ) -> Result<(), AstarteError>
    where
        S: StoreCapabilities,
    {
        self.state
            .store()
            .update_state(interface, path, PropertyState::Completed, epoch)
            .await
            .map_kind(ErrorKind::Store)?;

        Ok(())
    }

    async fn resend_volatile_publishes(
        &mut self,
        limit: NonZero<usize>,
    ) -> Result<usize, AstarteError>
    where
        S: StoreCapabilities,
    {
        let mut buf = Vec::new();

        let count = self
            .state
            .volatile_store()
            .get_unsent(&mut buf, limit.get())
            .await;

        trace!("loaded {count} volatile publishes");

        for (id, value) in buf {
            match value {
                ItemValue::Individual(individual) => {
                    self.sender
                        .send_individual_stored(self.state, RetentionId::Volatile(id), individual)
                        .await?;
                }
                ItemValue::Object(object) => {
                    self.sender
                        .send_object_stored(self.state, RetentionId::Volatile(id), object)
                        .await?;
                }
            };
        }

        Ok(count)
    }

    async fn resend_stored_publishes(
        &mut self,
        limit: NonZero<usize>,
        last_id: &mut Option<Id>,
    ) -> Result<usize, AstarteError>
    where
        S: StoreCapabilities,
    {
        let Some(retention) = self.state.store().get_retention() else {
            return Ok(0);
        };

        let mut buf = Vec::new();
        let mut sent = 0usize;

        debug!("start sending store publishes");

        loop {
            buf.clear();

            let count = retention
                .unsent_publishes(limit.get(), *last_id, &mut buf)
                .await
                .map_kind(ErrorKind::Retention)?;

            trace!("loaded {count} stored publishes");

            // TODO: validate the info
            for (id, info) in buf.drain(..) {
                *last_id = Some(id);

                if self.resend_single_stored(retention, id, info).await? {
                    sent = sent.saturating_add(1);
                }
            }

            if sent > 0 || count < limit.get() {
                break;
            }
        }

        Ok(sent)
    }

    async fn resend_single_stored(
        &mut self,
        retention: &S::Retention,
        id: Id,
        info: PublishInfo<'_>,
    ) -> Result<bool, AstarteError>
    where
        S: StoreCapabilities,
    {
        let Some(interface) = self.interfaces.get(&info.interface) else {
            error!(
                interface = %info.interface,
                path = %info.path,
                "stored item not found in introspection",
            );

            retention
                .delete_interface(&info.interface)
                .await
                .map_kind(ErrorKind::Retention)?;

            return Ok(false);
        };

        match interface.inner() {
            InterfaceTypeAggregation::DatastreamIndividual(datastream_individual) => {
                let path = match MappingPath::try_from(info.path.as_ref()) {
                    Ok(path) => path,
                    Err(error) => {
                        error!(
                            interface = %info.interface,
                            path = %info.path,
                            %error,
                            "skipping stored item",
                        );

                        retention
                            .mark_received(&id)
                            .await
                            .map_kind(ErrorKind::Retention)?;

                        return Ok(false);
                    }
                };

                let Some(mapping) = datastream_individual.mapping(&path) else {
                    error!(
                        interface = %info.interface,
                        path = %info.path,
                        "stored item mapping not found in introspection",
                    );

                    retention
                        .mark_received(&id)
                        .await
                        .map_kind(ErrorKind::Retention)?;

                    return Ok(false);
                };

                self.sender
                    .resend_stored_individual(self.state, mapping, RetentionId::Stored(id), info)
                    .await?;

                Ok(true)
            }
            InterfaceTypeAggregation::DatastreamObject(datastream_object) => {
                self.sender
                    .resend_stored_object(
                        self.state,
                        datastream_object,
                        RetentionId::Stored(id),
                        info,
                    )
                    .await?;

                Ok(true)
            }
            InterfaceTypeAggregation::Properties(_) => {
                error!(
                    interface = %info.interface,
                    path = %info.path,
                    "stored item is property in introspection",
                );

                retention
                    .delete_interface(&info.interface)
                    .await
                    .map_kind(ErrorKind::Retention)?;

                Ok(false)
            }
        }
    }
}

impl<'a, C, S> RetryAction for ResendCtx<'a, C, S>
where
    C: Sender,
    S: StoreCapabilities,
{
    type Out = ();
    type Err = AstarteError;

    async fn make(&mut self) -> Result<ControlFlow<Self::Out>, Self::Err> {
        self.resend().await
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use astarte_device_error::Error;
    use astarte_interfaces::interface::Retention;
    use astarte_interfaces::schema::{Ownership, Reliability};
    use mockall::{Sequence, predicate};
    use rstest::rstest;
    use tempfile::TempDir;

    use crate::AstarteData;
    use crate::aggregate::AstarteObject;
    use crate::connection::outgoing::SenderTask;
    use crate::connection::outgoing::tests::mock_sender_task;
    use crate::state::ConnStatus;
    use crate::store::error::StoreError;
    use crate::store::memory::MemoryStore;
    use crate::store::mock::MockStore;
    use crate::store::{Prop, PropertyMapping, PropertyStore, SqliteStore};
    use crate::test::{
        E2E_DEVICE_PROPERTY, E2E_DEVICE_PROPERTY_NAME, STORED_DEVICE_DATASTREAM,
        STORED_DEVICE_DATASTREAM_NAME, STORED_DEVICE_OBJECT, STORED_DEVICE_OBJECT_NAME,
        VOLATILE_DEVICE_DATASTREAM_NAME, VOLATILE_DEVICE_OBJECT_NAME,
    };
    use crate::transport::mock::MockSender;
    use crate::validate::individual::ValidatedIndividual;
    use crate::validate::object::ValidatedObject;

    use super::*;

    fn block_on<F: Future>(f: F) -> F::Output {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f))
    }

    async fn run_resend<S: StoreCapabilities>(
        task: &mut SenderTask<MockSender, S>,
    ) -> Result<ControlFlow<()>, AstarteError> {
        let interfaces = task.state.interfaces().read().await;
        let mut ctx = ResendCtx {
            sender: &mut task.sender,
            state: &task.state,
            device_status: &task.device_status,
            interfaces: &interfaces,
        };

        ctx.resend().await
    }

    fn mark_prop_completed<S: StoreCapabilities>(
        state: &ConnectionState<S>,
        interface: &str,
        path: &str,
        epoch: u8,
    ) {
        block_on(
            state
                .store()
                .update_state(interface, path, PropertyState::Completed, epoch),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn resend_success_no_data() {
        let (mut this, _client_tx) = mock_sender_task(
            MemoryStore::new(),
            &[],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_volatile_publishes() {
        let (mut this, _client_tx) = mock_sender_task(
            MemoryStore::new(),
            &[],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let id1 = this.state.retention_ctx().next();
        let ind = ValidatedIndividual {
            interface: VOLATILE_DEVICE_DATASTREAM_NAME.to_string(),
            path: "/integer_endpoint".to_string(),
            version_major: 0,
            reliability: Reliability::Guaranteed,
            retention: Retention::Volatile { expiry: None },
            timestamp: None,
            data: AstarteData::Integer(7),
            #[cfg(feature = "encrypted-endpoints")]
            encrypted: false,
        };
        this.state
            .volatile_store()
            .push_unsent(id1, ind.clone())
            .await;

        let id2 = this.state.retention_ctx().next();
        let obj = ValidatedObject {
            interface: VOLATILE_DEVICE_OBJECT_NAME.to_string(),
            path: "/sensor_1".to_string(),
            version_major: 0,
            reliability: Reliability::Unique,
            retention: Retention::Volatile { expiry: None },
            timestamp: None,
            data: AstarteObject::from_iter([(
                "double_endpoint".to_string(),
                AstarteData::Integer(1),
            )]),
            #[cfg(feature = "encrypted-endpoints")]
            encrypted: false,
        };
        this.state
            .volatile_store()
            .push_unsent(id2, obj.clone())
            .await;

        this.sender
            .expect_send_individual_stored_call::<MemoryStore>()
            .once()
            .with(
                predicate::always(),
                predicate::eq(RetentionId::Volatile(id1)),
                predicate::eq(ind),
            )
            .returning(|state, id, _| {
                let RetentionId::Volatile(id) = id else {
                    unreachable!();
                };
                block_on(state.volatile_store().mark_sent(&id, true));
                Ok(())
            });

        this.sender
            .expect_send_object_stored_call::<MemoryStore>()
            .once()
            .with(
                predicate::always(),
                predicate::eq(RetentionId::Volatile(id2)),
                predicate::eq(obj),
            )
            .returning(|state, id, _| {
                let RetentionId::Volatile(id) = id else {
                    unreachable!();
                };
                block_on(state.volatile_store().mark_sent(&id, true));
                Ok(())
            });

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert_eq!(this.state.volatile_store().count_unsent().await, 0);
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_stored_publishes() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[STORED_DEVICE_DATASTREAM, STORED_DEVICE_OBJECT],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let id1 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id1,
                PublishInfo::from_ref(
                    STORED_DEVICE_DATASTREAM_NAME,
                    "/endpoint1",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"ind",
                ),
            )
            .await
            .unwrap();

        let id2 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id2,
                PublishInfo::from_ref(
                    STORED_DEVICE_OBJECT_NAME,
                    "/endpoint",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"obj",
                ),
            )
            .await
            .unwrap();

        // Unknown interface stored publish must be skipped without looping.
        let skipped_id = this.state.retention_ctx().next();
        store
            .store_publish(
                &skipped_id,
                PublishInfo::from_ref(
                    "org.example.Missing",
                    "/foo",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"missing",
                ),
            )
            .await
            .unwrap();

        this.sender
            .expect_resend_stored_individual_call::<SqliteStore>()
            .once()
            .returning(|state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                block_on(state.store().update_sent_flag(&id, true)).unwrap();
                Ok(())
            });

        this.sender
            .expect_resend_stored_object_call::<SqliteStore>()
            .once()
            .returning(|state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                block_on(state.store().update_sent_flag(&id, true)).unwrap();
                Ok(())
            });

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert_eq!(store.count_unsent_publishes().await.unwrap(), 0);
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_device_properties_set_unset_and_skipped_invalid() {
        let store = MemoryStore::new();
        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[E2E_DEVICE_PROPERTY],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let prop1 = Prop {
            interface: E2E_DEVICE_PROPERTY_NAME.to_string(),
            path: "/sensor_1/integer_endpoint".to_string(),
            value: AstarteData::Integer(10),
            interface_major: 0,
            ownership: Ownership::Device,
            updated_at: this.state.property_ctx().next_updated_at(),
        };
        store.store_prop(prop1).await.unwrap();

        let prop2 = Prop {
            interface: E2E_DEVICE_PROPERTY_NAME.to_string(),
            path: "/sensor_1/longinteger_endpoint".to_string(),
            value: AstarteData::LongInteger(20),
            interface_major: 0,
            ownership: Ownership::Device,
            updated_at: this.state.property_ctx().next_updated_at(),
        };
        store.store_prop(prop2.clone()).await.unwrap();
        store
            .unset_prop(
                &PropertyMapping {
                    interface_name: &prop2.interface,
                    version_major: 0,
                    ownership: Ownership::Device,
                    path: &prop2.path,
                },
                this.state.property_ctx().next_updated_at(),
            )
            .await
            .unwrap();

        // Missing interface property is invalid and must be skipped without infinite loop.
        store
            .store_prop(Prop {
                interface: "org.example.MissingProp".to_string(),
                path: "/bad".to_string(),
                value: AstarteData::Boolean(true),
                interface_major: 0,
                ownership: Ownership::Device,
                updated_at: this.state.property_ctx().next_updated_at(),
            })
            .await
            .unwrap();

        this.sender
            .expect_send_property_call::<MemoryStore>()
            .once()
            .returning(|state, data, epoch| {
                mark_prop_completed(state, &data.interface, &data.path, epoch);
                Ok(())
            });

        this.sender
            .expect_unset_call::<MemoryStore>()
            .once()
            .returning(|state, data, epoch| {
                mark_prop_completed(state, &data.interface, &data.path, epoch);
                Ok(())
            });

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        // Invalid property is marked Completed.
        assert_eq!(
            store
                .count_device_props_with_unset(PropertyState::Changed)
                .await
                .unwrap(),
            0
        );
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[rstest]
    #[case(ConnStatus::Offline)]
    #[case(ConnStatus::Disconnect)]
    #[case(ConnStatus::Closed)]
    #[tokio::test]
    async fn resend_aborts_when_offline_or_disconnected(#[case] initial_status: ConnStatus) {
        let (mut this, _client_tx) = mock_sender_task(MemoryStore::new(), &[], initial_status);

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Unknown);
        assert_eq!(this.state.conn_status().await, initial_status);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_catches_concurrent_writes_and_out_of_order_updated_at() {
        let store = MemoryStore::new();
        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[E2E_DEVICE_PROPERTY],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        // Create two timestamps T1 < T2; initially only T2 is in the store.
        let t1 = this.state.property_ctx().next_updated_at();
        let t2 = this.state.property_ctx().next_updated_at();
        assert!(t1 < t2);

        store
            .store_prop(Prop {
                interface: E2E_DEVICE_PROPERTY_NAME.to_string(),
                path: "/sensor_1/integer_endpoint".to_string(),
                value: AstarteData::Integer(2),
                interface_major: 0,
                ownership: Ownership::Device,
                updated_at: t2,
            })
            .await
            .unwrap();

        let injected = Arc::new(AtomicBool::new(false));
        let injected_flag = Arc::clone(&injected);

        let mut seq = Sequence::new();
        this.sender
            .expect_send_property_call::<MemoryStore>()
            .once()
            .in_sequence(&mut seq)
            .returning(move |state, data, epoch| {
                mark_prop_completed(state, &data.interface, &data.path, epoch);

                // Simulate concurrent client finishing store_prop with an earlier UpdatedAt T1
                // while resend is in progress.
                if !injected_flag.swap(true, Ordering::SeqCst) {
                    block_on(state.store().store_prop(Prop {
                        interface: E2E_DEVICE_PROPERTY_NAME.to_string(),
                        path: "/sensor_1/double_endpoint".to_string(),
                        value: AstarteData::try_from(1.5).unwrap(),
                        interface_major: 0,
                        ownership: Ownership::Device,
                        updated_at: t1,
                    }))
                    .unwrap();
                }
                Ok(())
            });

        this.sender
            .expect_send_property_call::<MemoryStore>()
            .once()
            .in_sequence(&mut seq)
            .returning(|state, data, epoch| {
                mark_prop_completed(state, &data.interface, &data.path, epoch);
                Ok(())
            });

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert!(injected.load(Ordering::SeqCst));
        assert_eq!(
            store
                .count_device_props_with_unset(PropertyState::Changed)
                .await
                .unwrap(),
            0
        );
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[tokio::test]
    async fn resend_releases_lock_on_error() {
        let mut store = MockStore::new();
        let mut seq = Sequence::new();

        store
            .expect_return_retention()
            .once()
            .in_sequence(&mut seq)
            .returning(|| false);
        store
            .expect_count_device_props_with_unset()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(Error::new(StoreError::DeviceProps)));

        let (mut this, _client_tx) = mock_sender_task(
            store,
            &[],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let err = run_resend(&mut this).await.unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Store(StoreError::DeviceProps));

        // Status lock must be released and status must remain Connected (not Online).
        let guard = tokio::time::timeout(Duration::from_secs(1), this.state.write_connection())
            .await
            .unwrap();
        assert_eq!(
            guard.status(),
            ConnStatus::Connected {
                session_present: false
            }
        );
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Unknown);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_stored_publishes_paginates_past_skipped_items() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[STORED_DEVICE_DATASTREAM, STORED_DEVICE_OBJECT],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let id1 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id1,
                PublishInfo::from_ref(
                    "org.example.Missing1",
                    "/foo",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"missing1",
                ),
            )
            .await
            .unwrap();

        let id2 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id2,
                PublishInfo::from_ref(
                    "org.example.Missing2",
                    "/foo",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"missing2",
                ),
            )
            .await
            .unwrap();

        let id3 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id3,
                PublishInfo::from_ref(
                    STORED_DEVICE_DATASTREAM_NAME,
                    "/endpoint1",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"ind",
                ),
            )
            .await
            .unwrap();

        let id4 = this.state.retention_ctx().next();
        store
            .store_publish(
                &id4,
                PublishInfo::from_ref(
                    STORED_DEVICE_OBJECT_NAME,
                    "/endpoint",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"obj",
                ),
            )
            .await
            .unwrap();

        this.sender
            .expect_resend_stored_individual_call::<SqliteStore>()
            .once()
            .returning(|state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                block_on(state.store().update_sent_flag(&id, true)).unwrap();
                Ok(())
            });

        this.sender
            .expect_resend_stored_object_call::<SqliteStore>()
            .once()
            .returning(|state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                block_on(state.store().update_sent_flag(&id, true)).unwrap();
                Ok(())
            });

        let interfaces = this.state.interfaces().read().await;
        let mut ctx = ResendCtx {
            sender: &mut this.sender,
            state: &this.state,
            device_status: &this.device_status,
            interfaces: &interfaces,
        };

        let mut last_id = None;
        let sent = ctx
            .resend_stored_publishes(NonZero::new(2).unwrap(), &mut last_id)
            .await
            .unwrap();
        assert_eq!(sent, 2);
        assert_eq!(last_id, Some(id4));

        let sent_again = ctx
            .resend_stored_publishes(NonZero::new(2).unwrap(), &mut last_id)
            .await
            .unwrap();
        assert_eq!(sent_again, 0);
        assert_eq!(store.count_unsent_publishes().await.unwrap(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_catches_concurrent_writes_and_out_of_order_stored_id() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[STORED_DEVICE_DATASTREAM],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let id1 = this.state.retention_ctx().next();
        let id2 = this.state.retention_ctx().next();
        assert!(id1 < id2);

        store
            .store_publish(
                &id2,
                PublishInfo::from_ref(
                    STORED_DEVICE_DATASTREAM_NAME,
                    "/endpoint1",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"ind2",
                ),
            )
            .await
            .unwrap();

        let injected = Arc::new(AtomicBool::new(false));
        let injected_flag = Arc::clone(&injected);

        let mut seq = Sequence::new();
        this.sender
            .expect_resend_stored_individual_call::<SqliteStore>()
            .once()
            .in_sequence(&mut seq)
            .returning(move |state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                assert_eq!(id, id2);
                block_on(state.store().update_sent_flag(&id, true)).unwrap();

                if !injected_flag.swap(true, Ordering::SeqCst) {
                    block_on(state.store().store_publish(
                        &id1,
                        PublishInfo::from_ref(
                            STORED_DEVICE_DATASTREAM_NAME,
                            "/endpoint1",
                            0,
                            Reliability::Guaranteed,
                            Retention::Stored { expiry: None },
                            false,
                            b"ind1",
                        ),
                    ))
                    .unwrap();
                }
                Ok(())
            });

        this.sender
            .expect_resend_stored_individual_call::<SqliteStore>()
            .once()
            .in_sequence(&mut seq)
            .returning(move |state, _, id, _| {
                let RetentionId::Stored(id) = id else {
                    unreachable!();
                };
                assert_eq!(id, id1);
                block_on(state.store().update_sent_flag(&id, true)).unwrap();
                Ok(())
            });

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert!(injected.load(Ordering::SeqCst));
        assert_eq!(store.count_unsent_publishes().await.unwrap(), 0);
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resend_stored_publishes_cleans_up_invalid_path_and_mapping() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let (mut this, _client_tx) = mock_sender_task(
            store.clone(),
            &[STORED_DEVICE_DATASTREAM],
            ConnStatus::Connected {
                session_present: false,
            },
        );

        let invalid_path_id = this.state.retention_ctx().next();
        store
            .store_publish(
                &invalid_path_id,
                PublishInfo::from_ref(
                    STORED_DEVICE_DATASTREAM_NAME,
                    "invalid_path",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"bad_path",
                ),
            )
            .await
            .unwrap();

        let missing_mapping_id = this.state.retention_ctx().next();
        store
            .store_publish(
                &missing_mapping_id,
                PublishInfo::from_ref(
                    STORED_DEVICE_DATASTREAM_NAME,
                    "/nonexistent",
                    0,
                    Reliability::Guaranteed,
                    Retention::Stored { expiry: None },
                    false,
                    b"bad_mapping",
                ),
            )
            .await
            .unwrap();

        let res = run_resend(&mut this).await.unwrap();

        assert_eq!(res, ControlFlow::Break(()));
        assert_eq!(store.count_unsent_publishes().await.unwrap(), 0);
        assert_eq!(this.device_status.borrow().status(), DeviceStatus::Online);
        assert_eq!(this.state.conn_status().await, ConnStatus::Online);
    }
}
