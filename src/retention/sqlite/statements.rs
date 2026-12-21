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

use std::{borrow::Cow, collections::HashSet, time::Duration};

use astarte_device_error::{Error, WrapError};
use rusqlite::{Connection, OptionalExtension, Transaction};
use tracing::{debug, instrument, trace, warn};

use crate::retention::{Id, PublishInfo, StoredInterface};
use crate::store::sqlite::connection::{ReadConnection, WriteConnection};
use crate::store::sqlite::error::SqliteError;
use crate::store::sqlite::statements::include_query;

use super::{RetentionMapping, RetentionPublish, RetentionReliability, TimestampSecs};

impl WriteConnection {
    #[instrument(skip_all)]
    pub(super) fn store(
        &mut self,
        mapping: &RetentionMapping<'_>,
        publish: &RetentionPublish<'_>,
    ) -> Result<(), Error<SqliteError>> {
        let exists = read_mapping(self, &mapping.interface, &mapping.path)?.is_some_and(|stored| {
            if stored != *mapping {
                warn!("mappings differ, replacing");

                false
            } else {
                trace!("mapping already exists");

                true
            }
        });

        self.free_retention_items(1)?;

        let transaction = self.transaction().wrap_err(SqliteError::Transaction)?;

        if !exists {
            Self::store_mapping(&transaction, mapping)?;
            trace!("mapping stored");
        }

        Self::store_publish(&transaction, publish)?;
        trace!("publish stored");

        transaction.commit().wrap_err(SqliteError::Transaction)?;

        Ok(())
    }

    #[instrument(skip_all)]
    pub(super) fn store_mapping(
        transaction: &Transaction<'_>,
        mapping: &RetentionMapping<'_>,
    ) -> Result<(), Error<SqliteError>> {
        let mut statement = transaction
            .prepare_cached(include_query!("queries/retention/write/store_mapping.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let expiry_sec = mapping.expiry_to_sql();

        statement
            .execute((
                &mapping.interface,
                &mapping.path,
                mapping.version_major,
                mapping.reliability,
                expiry_sec,
            ))
            .wrap_err(SqliteError::Query)?;

        Ok(())
    }

    #[instrument(skip_all)]
    pub(super) fn store_publish(
        transaction: &Transaction<'_>,
        publish: &RetentionPublish<'_>,
    ) -> Result<(), Error<SqliteError>> {
        let mut statement = transaction
            .prepare_cached(include_query!("queries/retention/write/store_publish.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let be_bytes = publish.id.timestamp.to_bytes();
        let timestamp = be_bytes.as_slice();
        let counter = publish.id.counter;

        let expiry = publish.expiry_time.map(|e| e.to_bytes());
        let expiry = expiry.as_ref().map(|e| e.as_slice());

        statement
            .execute((
                timestamp,
                counter,
                &publish.interface,
                &publish.path,
                expiry,
                publish.sent,
                &publish.payload,
            ))
            .wrap_err(SqliteError::Query)?;

        Ok(())
    }

    /// Retrieve the number of stored properties
    pub(crate) fn count_stored(&self) -> Result<usize, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/read/count_stored.sql"))
            .wrap_err(SqliteError::Prepare)?;

        statement
            .query_row((), |row| row.get::<_, i64>(0))
            .wrap_err(SqliteError::Query)
            // count is positive
            .map(|value| value as usize)
    }

    /// Remove the N oldest elements from the store
    pub(crate) fn remove_oldest(&self, to_remove: usize) -> Result<usize, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!(
                "queries/retention/write/delete_n_oldest.sql"
            ))
            .wrap_err(SqliteError::Prepare)?;

        let to_remove = i64::try_from(to_remove).unwrap_or_else(|_| {
            warn!("removing only the last i64::MAX elements");

            i64::MAX
        });

        statement.execute([to_remove]).wrap_err(SqliteError::Query)
    }

    pub(super) fn update_publish_sent_flag(
        &self,
        id: &Id,
        sent: bool,
    ) -> Result<(), Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/write/update_sent.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let timestamp = id.timestamp.to_bytes();
        let timestamp = timestamp.as_slice();

        let changed = statement
            .execute((sent, timestamp, id.counter))
            .wrap_err(SqliteError::Query)?;

        // If we remove an interface before the ACK is received the publish will also be deleted
        debug_assert!((0..=1).contains(&changed));

        Ok(())
    }

    pub(super) fn delete_publish_by_id(&self, id: &Id) -> Result<(), Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/write/delete_publish.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let timestamp = id.timestamp.to_bytes();
        let timestamp = timestamp.as_slice();

        let changed = statement
            .execute((timestamp, id.counter))
            .wrap_err(SqliteError::Query)?;

        if changed == 0 {
            debug!(?id, "no retention row deleted");
        }

        // If remove an interface before the ACK is received the publish will also be deleted
        debug_assert!((0..=1).contains(&changed));

        Ok(())
    }

    pub(super) fn delete_interface(&mut self, interface: &str) -> Result<(), Error<SqliteError>> {
        let transaction = self.transaction().wrap_err(SqliteError::Transaction)?;

        Self::delete_interface_transaction(&transaction, interface)?;

        transaction.commit().wrap_err(SqliteError::Transaction)?;

        Ok(())
    }

    fn delete_interface_transaction(
        transaction: &Transaction,
        interface: &str,
    ) -> Result<(), Error<SqliteError>> {
        // Delete publishes
        let mut statement = transaction
            .prepare_cached(include_query!(
                "queries/retention/write/delete_publish_by_interface.sql"
            ))
            .wrap_err(SqliteError::Prepare)?;

        statement
            .execute([interface])
            .wrap_err(SqliteError::Query)?;

        // Delete mappings
        let mut statement = transaction
            .prepare_cached(include_query!(
                "queries/retention/write/delete_mapping_by_interface.sql"
            ))
            .wrap_err(SqliteError::Prepare)?;

        statement
            .execute([interface])
            .wrap_err(SqliteError::Query)?;

        Ok(())
    }

    pub(super) fn delete_expired(&self, now: &TimestampSecs) -> Result<usize, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/write/delete_expired.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let timestamp = now.to_bytes();
        let timestamp = timestamp.as_slice();

        let deleted = statement
            .execute([timestamp])
            .wrap_err(SqliteError::Query)?;

        debug!(deleted, "deleted expired records");

        Ok(deleted)
    }

    pub(super) fn reset_all_sent(&self) -> Result<(), Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/write/reset_all_sent.sql"))
            .wrap_err(SqliteError::Prepare)?;

        statement.execute([]).wrap_err(SqliteError::Query)?;

        Ok(())
    }
}

impl ReadConnection {
    pub(super) fn all_interfaces(&self) -> Result<HashSet<StoredInterface>, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/read/all_interfaces.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let interfaces = statement
            .query_map([], |row| {
                Ok(StoredInterface {
                    name: row.get(0)?,
                    version_major: row.get(1)?,
                })
            })
            .wrap_err(SqliteError::Query)?
            .collect::<Result<HashSet<StoredInterface>, rusqlite::Error>>()
            .wrap_err(SqliteError::Query)?;

        Ok(interfaces)
    }

    pub(super) fn unsent_publishes(
        &self,
        buf: &mut Vec<(Id, PublishInfo<'static>)>,
        now: &TimestampSecs,
        limit: usize,
        last_id: Option<Id>,
    ) -> Result<usize, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!(
                "queries/retention/read/unsent_publishes.sql"
            ))
            .wrap_err(SqliteError::Prepare)?;

        let now = now.to_bytes();
        let now = now.as_slice();

        let last_ts = last_id.map(|id| id.timestamp.to_bytes());
        let last_ts = last_ts.as_ref().map(|b| b.as_slice());
        let last_counter = last_id.map(|id| id.counter);

        // Cap to max
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);

        let (count, _) = statement
            .query_map((now, last_ts, last_counter, limit), |row| {
                let id = Id {
                    timestamp: row.get(0)?,
                    counter: row.get(1)?,
                };

                Ok((
                    id,
                    PublishInfo {
                        interface: Cow::Owned(row.get(2)?),
                        path: Cow::Owned(row.get(3)?),
                        sent: row.get(4)?,
                        value: Cow::Owned(row.get(5)?),
                        reliability: row.get::<_, RetentionReliability>(6)?.into(),
                        version_major: row.get(7)?,
                        expiry: expiry_from_sql(row.get(8)?),
                    },
                ))
            })
            .wrap_err(SqliteError::Query)?
            .try_fold((0usize, buf), |(count, buf), res| {
                let res = res.wrap_err(SqliteError::Query)?;

                buf.push(res);

                Ok((count.saturating_add(1), buf))
            })?;

        Ok(count)
    }

    pub(super) fn count_unsent(&self, now: &TimestampSecs) -> Result<usize, Error<SqliteError>> {
        let mut statement = self
            .prepare_cached(include_query!("queries/retention/read/count_unsent.sql"))
            .wrap_err(SqliteError::Prepare)?;

        let now = now.to_bytes();
        let now = now.as_slice();

        let count = statement
            .query_row([now], |row| row.get::<_, i64>(0))
            .wrap_err(SqliteError::Query)?;

        usize::try_from(count).wrap_err(SqliteError::Conversion)
    }
}

fn read_mapping(
    connection: &Connection,
    interface: &str,
    path: &str,
) -> Result<Option<RetentionMapping<'static>>, Error<SqliteError>> {
    let mut statement = connection
        .prepare_cached(include_query!("queries/retention/read/mapping.sql"))
        .wrap_err(SqliteError::Prepare)?;

    statement
        .query_row([interface, path], |row| {
            let expiry: Option<i64> = row.get(4)?;
            let expiry = expiry.and_then(|exp| {
                // If the conversion fails, let's keep the packet forever.
                exp.try_into().ok().map(Duration::from_secs)
            });

            Ok(RetentionMapping {
                interface: Cow::Owned(row.get(0)?),
                path: Cow::Owned(row.get(1)?),
                version_major: row.get(2)?,
                reliability: row.get(3)?,
                expiry,
            })
        })
        .optional()
        .wrap_err(SqliteError::Query)
}

fn expiry_from_sql(expiry: Option<i64>) -> Option<Duration> {
    expiry.and_then(|exp| {
        // If the conversion fails, since the u64 was to big for the i64, we will keep the
        // packet forever.
        exp.try_into().ok().map(Duration::from_secs)
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use astarte_interfaces::{interface::Retention, schema::Reliability};

    use crate::retention::{StoredRetention, TimestampMillis, sqlite::tests::publish_with_expiry};
    use crate::state::Context;
    use crate::store::SqliteStore;

    use super::*;

    impl ReadConnection {
        fn publish(
            &self,
            id: &Id,
        ) -> Result<Option<RetentionPublish<'static>>, Error<SqliteError>> {
            let timestamp = id.timestamp.to_bytes();
            let timestamp = timestamp.as_slice();

            let mut statement = self
                .prepare_cached(include_query!("queries/retention/read/publish.sql"))
                .wrap_err(SqliteError::Prepare)?;

            statement
                .query_row((timestamp, id.counter), |row| {
                    let id = Id {
                        timestamp: row.get(0)?,
                        counter: row.get(1)?,
                    };

                    Ok(RetentionPublish {
                        id,
                        interface: Cow::Owned(row.get(2)?),
                        path: Cow::Owned(row.get(3)?),
                        expiry_time: row.get(4)?,
                        sent: row.get(5)?,
                        payload: Cow::Owned(row.get(6)?),
                    })
                })
                .optional()
                .wrap_err(SqliteError::Query)
        }
    }

    async fn store_mapping(store: &SqliteStore, mapping: &RetentionMapping<'_>) {
        let mapping = mapping.clone().into_owned();
        store
            .pool
            .acquire_writer(move |writer| -> Result<_, Error<SqliteError>> {
                let t = writer.transaction().wrap_err(SqliteError::Transaction)?;

                WriteConnection::store_mapping(&t, &mapping)?;

                t.commit().wrap_err(SqliteError::Transaction)?;

                Ok(())
            })
            .await
            .unwrap();
    }

    async fn store_publish(store: &SqliteStore, publish: &RetentionPublish<'_>) {
        let publish = publish.clone().into_owned();
        store
            .pool
            .acquire_writer(move |writer| -> Result<_, Error<SqliteError>> {
                let t = writer.transaction().wrap_err(SqliteError::Transaction)?;

                WriteConnection::store_publish(&t, &publish).unwrap();

                t.commit().wrap_err(SqliteError::Transaction)?;

                Ok(())
            })
            .await
            .unwrap();
    }

    pub(crate) async fn fetch_publish(
        store: &SqliteStore,
        id: &Id,
    ) -> Option<RetentionPublish<'static>> {
        let id = *id;
        store
            .pool
            .acquire_reader(move |reader| reader.publish(&id))
            .await
            .expect("failed to fetch publish")
    }

    pub(crate) async fn fetch_mapping(
        store: &SqliteStore,
        interface: &str,
        path: &str,
    ) -> Option<RetentionMapping<'static>> {
        let interface = interface.to_string();
        let path = path.to_string();
        store
            .pool
            .acquire_reader(move |reader| read_mapping(reader, &interface, &path))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn should_store_and_check_mapping() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let mapping = RetentionMapping {
            interface: "com.Foo".into(),
            path: "/bar".into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let res = fetch_mapping(&store, &mapping.interface, &mapping.path)
            .await
            .unwrap();

        assert_eq!(res, mapping);
    }

    #[tokio::test]
    async fn should_replace_mapping() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let mut mapping = RetentionMapping {
            interface: "com.Foo".into(),
            path: "/bar".into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let res = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();
                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(res, mapping);

        mapping.version_major = 2;

        store_mapping(&store, &mapping).await;

        let res = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();
                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(res, mapping);
    }

    #[tokio::test]
    async fn expiry_too_big() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let mut mapping = RetentionMapping {
            interface: "com.Foo".into(),
            path: "/bar".into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: Some(Duration::from_secs(u64::MAX)),
        };

        store_mapping(&store, &mapping).await;

        let res = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();

                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap()
            .unwrap();

        mapping.expiry = None;

        assert_eq!(res, mapping);
    }

    #[tokio::test]
    async fn should_store_and_check_publish() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: Some(Duration::from_secs(2)),
        };
        store_mapping(&store, &mapping).await;

        let mut expiry_time = TimestampSecs::now();
        expiry_time.0 += 100;

        let publish = RetentionPublish {
            id: Id {
                timestamp: TimestampMillis(1),
                counter: 2,
            },
            interface: interface.into(),
            path: path.into(),
            payload: [].as_slice().into(),
            sent: false,
            expiry_time: Some(expiry_time),
        };

        store_publish(&store, &publish).await;

        let res = fetch_publish(&store, &publish.id).await.unwrap();

        assert_eq!(res, publish);
    }

    #[tokio::test]
    async fn should_store_and_replace_mapping() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mut mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };
        store_mapping(&store, &mapping).await;

        let res = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();

                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(res, mapping);

        mapping.version_major = 42;

        let publish = RetentionPublish {
            id: Id {
                timestamp: TimestampMillis(1),
                counter: 2,
            },
            interface: interface.into(),
            path: path.into(),
            payload: [].as_slice().into(),
            sent: false,
            expiry_time: None,
        };

        store
            .pool
            .acquire_writer({
                let mapping = mapping.clone();
                let publish = publish.clone();

                move |writer| writer.store(&mapping, &publish)
            })
            .await
            .unwrap();

        let res = fetch_publish(&store, &publish.id).await.unwrap();

        assert_eq!(res, publish);

        let res = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();

                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(res, mapping);
    }

    #[tokio::test]
    async fn should_update_sent_flag() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let mut publish = RetentionPublish {
            id: Id {
                timestamp: TimestampMillis(1),
                counter: 2,
            },
            interface: interface.into(),
            path: path.into(),
            payload: [].as_slice().into(),
            sent: false,
            expiry_time: None,
        };
        store_publish(&store, &publish).await;

        store.update_sent_flag(&publish.id, true).await.unwrap();

        let res = fetch_publish(&store, &publish.id).await.unwrap();

        publish.sent = true;

        assert_eq!(res, publish);

        store.update_sent_flag(&publish.id, false).await.unwrap();

        let res = fetch_publish(&store, &publish.id).await.unwrap();

        publish.sent = false;

        assert_eq!(res, publish);
    }

    #[tokio::test]
    async fn should_remove_sent_packet() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };
        store_mapping(&store, &mapping).await;

        let id = Id {
            timestamp: TimestampMillis(1),
            counter: 1,
        };
        let exp = RetentionPublish {
            id,
            interface: interface.into(),
            path: path.into(),
            expiry_time: None,
            sent: false,
            payload: [].as_slice().into(),
        };

        store_publish(&store, &exp).await;

        store.mark_received(&id).await.unwrap();

        let publish = fetch_publish(&store, &exp.id).await;

        assert_eq!(publish, None);
    }

    #[tokio::test]
    async fn should_delete_interface() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };
        store_mapping(&store, &mapping).await;

        let id = Id {
            timestamp: TimestampMillis(1),
            counter: 1,
        };
        let exp = RetentionPublish {
            id,
            interface: interface.into(),
            path: path.into(),
            expiry_time: None,
            sent: false,
            payload: [].as_slice().into(),
        };

        store_publish(&store, &exp).await;

        store.delete_interface(interface).await.unwrap();

        let publish = fetch_publish(&store, &id).await;

        assert_eq!(publish, None);

        let mapping = store
            .pool
            .acquire_reader({
                let mapping = mapping.clone();

                move |reader| read_mapping(reader, &mapping.interface, &mapping.path)
            })
            .await
            .unwrap();

        assert_eq!(mapping, None);
    }

    #[tokio::test]
    async fn should_get_all_packets() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let publishes = [
            RetentionPublish {
                id: Id {
                    timestamp: TimestampMillis(1),
                    counter: 2,
                },
                interface: interface.into(),
                path: path.into(),
                expiry_time: None,
                sent: false,
                payload: [].as_slice().into(),
            },
            RetentionPublish {
                id: Id {
                    timestamp: TimestampMillis(2),
                    counter: 0,
                },
                interface: interface.into(),
                path: path.into(),
                expiry_time: None,
                sent: false,
                payload: [].as_slice().into(),
            },
            RetentionPublish {
                id: Id {
                    timestamp: TimestampMillis(2),
                    counter: 1,
                },
                interface: interface.into(),
                path: path.into(),
                expiry_time: None,
                sent: false,
                payload: [].as_slice().into(),
            },
        ];

        for publish in &publishes {
            store_publish(&store, publish).await;
        }

        let expected = publishes
            .into_iter()
            .map(|p| {
                (
                    p.id,
                    PublishInfo {
                        interface: p.interface,
                        path: p.path,
                        reliability: mapping.reliability.into(),
                        version_major: mapping.version_major,
                        value: p.payload,
                        sent: p.sent,
                        expiry: mapping.expiry,
                    },
                )
            })
            .collect::<Vec<_>>();

        let mut res = Vec::new();
        let count = store.unsent_publishes(100, None, &mut res).await.unwrap();

        assert_eq!(count, 3);

        assert_eq!(res, expected);
    }

    #[tokio::test]
    async fn should_store_and_delete_publish() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };
        store_mapping(&store, &mapping).await;

        let publish = RetentionPublish {
            id: Id {
                timestamp: TimestampMillis(1),
                counter: 2,
            },
            interface: interface.into(),
            path: path.into(),
            expiry_time: None,
            sent: false,
            payload: [].as_slice().into(),
        };
        store_publish(&store, &publish).await;

        let res = fetch_publish(&store, &publish.id).await.unwrap();

        assert_eq!(res, publish);

        store.mark_received(&publish.id).await.unwrap();

        let res = fetch_publish(&store, &publish.id).await;

        assert!(res.is_none());
    }

    #[tokio::test]
    async fn should_resend_all_without_expired() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: Some(Duration::from_secs(3600)),
        };

        store_mapping(&store, &mapping).await;

        let ctx = Context::new();

        let info = PublishInfo::from_ref(
            interface,
            path,
            mapping.version_major,
            mapping.reliability.into(),
            Retention::Stored {
                expiry: mapping.expiry,
            },
            false,
            &[],
        );

        // Only the first is still valid.
        let packets = [
            RetentionPublish::from_info(ctx.next(), &info).unwrap(),
            RetentionPublish::from_info(
                Id {
                    timestamp: TimestampMillis(2),
                    counter: 0,
                },
                &info,
            )
            .unwrap(),
            RetentionPublish::from_info(
                Id {
                    timestamp: TimestampMillis(2),
                    counter: 1,
                },
                &info,
            )
            .unwrap(),
        ];

        for publish in &packets {
            store_publish(&store, publish).await;
        }

        let expected = packets
            .into_iter()
            // Only the first
            .take(1)
            .map(|p| {
                (
                    p.id,
                    PublishInfo {
                        interface: p.interface,
                        path: p.path,
                        reliability: mapping.reliability.into(),
                        version_major: mapping.version_major,
                        expiry: mapping.expiry,
                        sent: p.sent,
                        value: p.payload,
                    },
                )
            })
            .collect::<Vec<_>>();

        let mut res = Vec::new();
        let count = store.unsent_publishes(100, None, &mut res).await.unwrap();

        assert_eq!(count, 1);

        assert_eq!(res, expected);
    }

    #[tokio::test]
    async fn should_get_unsent_publishes() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let ctx = Context::new();

        let mut info = PublishInfo::from_ref(
            interface,
            path,
            mapping.version_major,
            mapping.reliability.into(),
            Retention::Stored {
                expiry: mapping.expiry,
            },
            false,
            &[],
        );

        // Only the first is still valid.
        let info_cl = info.clone();
        let mut packets = vec![RetentionPublish::from_info(ctx.next(), &info_cl).unwrap()];

        info.sent = true;

        packets.push(
            RetentionPublish::from_info(
                Id {
                    timestamp: TimestampMillis(2),
                    counter: 0,
                },
                &info,
            )
            .unwrap(),
        );

        packets.push(
            RetentionPublish::from_info(
                Id {
                    timestamp: TimestampMillis(2),
                    counter: 1,
                },
                &info,
            )
            .unwrap(),
        );

        for publish in &packets {
            store_publish(&store, publish).await;
        }

        let expected = packets
            .into_iter()
            // Only the first
            .take(1)
            .map(|p| {
                (
                    p.id,
                    PublishInfo {
                        interface: p.interface,
                        path: p.path,
                        reliability: mapping.reliability.into(),
                        version_major: mapping.version_major,
                        expiry: mapping.expiry,
                        sent: p.sent,
                        value: p.payload,
                    },
                )
            })
            .collect::<Vec<_>>();

        let mut res = Vec::new();
        let count = store.unsent_publishes(100, None, &mut res).await.unwrap();

        assert_eq!(count, 1);

        assert_eq!(res, expected);
    }

    #[tokio::test]
    async fn should_paginate_unsent_publishes() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping).await;

        let make_publish = |millis: u128, counter: u32, sent: bool| RetentionPublish {
            id: Id {
                timestamp: TimestampMillis(millis),
                counter,
            },
            interface: interface.into(),
            path: path.into(),
            expiry_time: None,
            sent,
            payload: [].as_slice().into(),
        };

        let p1 = make_publish(10, 0, false);
        let p2 = make_publish(10, 1, false);
        let p_sent = make_publish(10, 2, true);
        let p3 = make_publish(11, 0, false);
        let p4 = make_publish(12, 0, false);

        for publish in [&p1, &p2, &p_sent, &p3, &p4] {
            store_publish(&store, publish).await;
        }

        let to_expected = |p: &RetentionPublish<'static>| {
            (
                p.id,
                PublishInfo {
                    interface: p.interface.clone(),
                    path: p.path.clone(),
                    reliability: mapping.reliability.into(),
                    version_major: mapping.version_major,
                    value: p.payload.clone(),
                    sent: p.sent,
                    expiry: mapping.expiry,
                },
            )
        };
        let expected = vec![
            to_expected(&p1),
            to_expected(&p2),
            to_expected(&p3),
            to_expected(&p4),
        ];

        for limit in [1, 2] {
            let mut collected = Vec::new();
            let mut last_id = None;
            let mut buf = Vec::new();

            loop {
                buf.clear();
                let count = store
                    .unsent_publishes(limit, last_id, &mut buf)
                    .await
                    .unwrap();
                if count == 0 {
                    break;
                }
                last_id = buf.last().map(|(id, _)| *id);
                collected.append(&mut buf);
            }

            assert_eq!(collected, expected);
        }

        // last_id at the last unsent publish returns 0
        let mut buf = Vec::new();
        let count = store
            .unsent_publishes(10, Some(p4.id), &mut buf)
            .await
            .unwrap();
        assert_eq!(count, 0);
        assert!(buf.is_empty());

        // last_id pointing at a sent publish returns only strictly later unsent publishes
        let count = store
            .unsent_publishes(10, Some(p_sent.id), &mut buf)
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(buf, vec![to_expected(&p3), to_expected(&p4)]);
    }

    #[tokio::test]
    async fn should_get_interfaces() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let mapping1 = RetentionMapping {
            interface: "com.Foo".into(),
            path: "/path".into(),
            version_major: 1,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        let mapping2 = RetentionMapping {
            interface: "com.Bar".into(),
            path: "path".into(),
            version_major: 2,
            reliability: Reliability::Guaranteed.into(),
            expiry: None,
        };

        store_mapping(&store, &mapping1).await;
        store_mapping(&store, &mapping2).await;

        let res = store
            .pool
            .acquire_reader(|reader| reader.all_interfaces())
            .await
            .unwrap();

        let mut expected = HashSet::new();
        expected.insert(StoredInterface {
            name: "com.Foo".to_string(),
            version_major: 1,
        });
        expected.insert(StoredInterface {
            name: "com.Bar".to_string(),
            version_major: 2,
        });

        assert_eq!(expected, res);
    }

    #[tokio::test]
    async fn should_count_stored() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let id1 = Context::new().next();
        store
            .store_publish(&id1, publish_with_expiry("/path1", None))
            .await
            .unwrap();

        let count = store
            .pool
            .acquire_writer(|writer| writer.count_stored())
            .await
            .unwrap();

        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn should_remove_oldest() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        // insert 3 elements and check removal properly works
        let ctx = Context::new();

        let id1 = ctx.next();
        store
            .store_publish(&id1, publish_with_expiry("/path1", None))
            .await
            .unwrap();

        let id2 = ctx.next();
        store
            .store_publish(&id2, publish_with_expiry("/path2", None))
            .await
            .unwrap();

        let id3 = ctx.next();
        store
            .store_publish(&id3, publish_with_expiry("/path3", None))
            .await
            .unwrap();

        store
            .pool
            .acquire_writer(|writer| -> Result<_, Error<SqliteError>> {
                let removed = writer.remove_oldest(0).unwrap();
                assert_eq!(removed, 0);

                let removed = writer.remove_oldest(2).unwrap();
                assert_eq!(removed, 2);

                Ok(())
            })
            .await
            .unwrap();

        // check that the remaining publish is the last one
        let res = fetch_publish(&store, &id3).await.unwrap();

        let publish3 = RetentionPublish {
            id: id3,
            interface: "com.Foo".into(),
            path: "/path3".into(),
            payload: [].as_slice().into(),
            sent: false,
            expiry_time: None,
        };

        assert_eq!(res, publish3);

        // try removing more elements than available
        let removed = store
            .pool
            .acquire_writer(|writer| writer.remove_oldest(2))
            .await
            .unwrap();

        // only 1 element remains from the previous removal
        assert_eq!(removed, 1);
    }

    #[tokio::test]
    async fn should_delete_expired_and_do_nothing_on_delete() {
        let dir = tempfile::tempdir().unwrap();

        let store = SqliteStore::options()
            .with_writable_dir(dir.path())
            .await
            .unwrap();

        let interface = "com.Foo";
        let path = "/bar";

        let mapping = RetentionMapping {
            interface: interface.into(),
            path: path.into(),
            version_major: 1,
            reliability: RetentionReliability::from(Reliability::Guaranteed),
            expiry: Some(Duration::from_secs(100)),
        };

        store_mapping(&store, &mapping).await;

        let id = Id {
            timestamp: TimestampMillis::now(),
            counter: 1,
        };

        let info = PublishInfo {
            interface: mapping.interface,
            path: mapping.path,
            version_major: mapping.version_major,
            reliability: mapping.reliability.into(),
            expiry: mapping.expiry,
            sent: true,
            value: [].as_slice().into(),
        };
        let exp = RetentionPublish::from_info(id, &info).unwrap();

        store_publish(&store, &exp).await;

        // delete expired by adding 101 seconds to be sure the mock record gets deleted
        store
            .pool
            .acquire_writer(|w| {
                w.delete_expired(&TimestampSecs(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        + 101,
                ))
            })
            .await
            .unwrap();

        // check that we can still delete the record
        store.mark_received(&id).await.unwrap();
    }
}
