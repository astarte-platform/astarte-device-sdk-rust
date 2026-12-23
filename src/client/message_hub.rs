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

//! Query the Astarte Message Hub connection status and receive its connection events.

use std::future::Future;

use astarte_device_error::WrapError;
use tracing::error;

use crate::client::DeviceClient;
use crate::error::{AstarteError, ErrorKind};
use crate::event::{ConnectionEvent, DeviceStatus};
use crate::transport::grpc::convert::convert_connection_state;
use crate::transport::grpc::error::GrpcError;
use crate::transport::grpc::{Grpc, tonic};

/// Trait to query the Astarte Message Hub connection status and receive its connection events.
///
/// Unlike [`Client`](crate::Client) connection status methods (which reflect this node's
/// gRPC connection to the Message Hub), `QueryMessageHub` exposes the Message Hub's own
/// connection state with Astarte.
pub trait QueryMessageHub: Send + Sync + 'static {
    /// Query the Message Hub to check whether the device is registered with Astarte.
    fn is_hub_registered(&self) -> impl Future<Output = Result<bool, AstarteError>> + Send;

    /// Query the Message Hub to check whether the device is connected to Astarte.
    fn is_hub_connected(&self) -> impl Future<Output = Result<bool, AstarteError>> + Send;

    /// Query the Message Hub for the current Astarte connection state.
    fn get_hub_connection_state(
        &self,
    ) -> impl Future<Output = Result<DeviceStatus, AstarteError>> + Send;

    /// Returns the latest cached connection status event received from the Message Hub.
    ///
    /// Starts as [`DeviceStatus::Unknown`] until the first connection event is received
    /// from the Message Hub attach stream.
    fn hub_status(&self) -> ConnectionEvent;

    /// Receives the next connection status change event streamed from the Message Hub.
    ///
    /// Returns [`None`] when the connection to the Message Hub is closed.
    fn recv_hub_connection(&mut self) -> impl Future<Output = Option<ConnectionEvent>> + Send;

    /// Waits until the Message Hub connection status satisfies the given predicate.
    ///
    /// Returns an error if the connection closes before the predicate is satisfied.
    fn wait_for_hub_status<F>(&self, f: F) -> impl Future<Output = Result<(), AstarteError>> + Send
    where
        F: FnMut(&ConnectionEvent) -> bool + Send + Sync + 'static;
}

impl<S> QueryMessageHub for DeviceClient<Grpc, S>
where
    S: Send + Sync + 'static,
{
    async fn is_hub_registered(&self) -> Result<bool, AstarteError> {
        let resp = self
            .client_ctx
            .client
            .lock()
            .await
            .is_registered(tonic::Request::new(()))
            .await
            .map_err(|status| {
                AstarteError::with(
                    ErrorKind::Grpc(GrpcError::Status),
                    "while checking if Message Hub is registered",
                )
                .set_ctx(status)
            })?;

        Ok(resp.into_inner().registered)
    }

    async fn is_hub_connected(&self) -> Result<bool, AstarteError> {
        let resp = self
            .client_ctx
            .client
            .lock()
            .await
            .is_connected(tonic::Request::new(()))
            .await
            .map_err(|status| {
                AstarteError::with(
                    ErrorKind::Grpc(GrpcError::Status),
                    "while checking if Message Hub is connected",
                )
                .set_ctx(status)
            })?;

        Ok(resp.into_inner().connected)
    }

    async fn get_hub_connection_state(&self) -> Result<DeviceStatus, AstarteError> {
        let resp = self
            .client_ctx
            .client
            .lock()
            .await
            .get_connection_state(tonic::Request::new(()))
            .await
            .map_err(|status| {
                AstarteError::with(
                    ErrorKind::Grpc(GrpcError::Status),
                    "while getting Message Hub connection state",
                )
                .set_ctx(status)
            })?;

        Ok(convert_connection_state(resp.into_inner().state))
    }

    fn hub_status(&self) -> ConnectionEvent {
        *self.client_ctx.hub_status.borrow()
    }

    async fn recv_hub_connection(&mut self) -> Option<ConnectionEvent> {
        match self.client_ctx.hub_status.changed().await {
            Ok(()) => Some(*self.client_ctx.hub_status.borrow_and_update()),
            Err(error) => {
                error!(%error, "message hub connection events channel closed");

                None
            }
        }
    }

    async fn wait_for_hub_status<F>(&self, f: F) -> Result<(), AstarteError>
    where
        F: FnMut(&ConnectionEvent) -> bool + Send + Sync + 'static,
    {
        let mut status = self.client_ctx.hub_status.clone();

        status
            .wait_for(f)
            .await
            .map(drop)
            .wrap_err(ErrorKind::Disconnected)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use astarte_message_hub_proto::{
        ConnectionState, GetConnectionStateResponse, IsConnectedResponse, IsRegisteredResponse,
    };
    use astarte_message_hub_proto_mock::mockall::Sequence;
    use pretty_assertions::assert_eq;
    use tokio::sync::Mutex;

    use crate::builder::DEFAULT_CHANNEL_SIZE;
    use crate::interfaces::Interfaces;
    use crate::state::tests::mock_state;
    use crate::state::{ClientState, ConnStatus};
    use crate::store::memory::MemoryStore;
    use crate::transport::grpc::{GrpcClientCtx, GrpcEncoder, MsgHubClient};

    use super::*;

    struct TestGrpcClient {
        client: DeviceClient<Grpc, MemoryStore>,
        hub_status_tx: tokio::sync::watch::Sender<ConnectionEvent>,
    }

    fn mock_grpc_client(msg_hub_client: MsgHubClient) -> TestGrpcClient {
        let (client_tx, _client_rx) = tokio::sync::mpsc::channel(DEFAULT_CHANNEL_SIZE.get());
        let (_events_tx, events_rx) = async_channel::bounded(DEFAULT_CHANNEL_SIZE.get());
        let (_device_status_tx, device_status_rx) =
            tokio::sync::watch::channel(ConnectionEvent::new(DeviceStatus::Unknown));
        let (hub_status_tx, hub_status_rx) =
            tokio::sync::watch::channel(ConnectionEvent::new(DeviceStatus::Unknown));

        let state = mock_state(MemoryStore::new(), ConnStatus::Online, Interfaces::new());
        let client_ctx = GrpcClientCtx {
            client: Arc::new(Mutex::new(msg_hub_client)),
            hub_status: hub_status_rx,
        };

        let client = DeviceClient::new(
            client_tx,
            events_rx,
            device_status_rx,
            ClientState::new(Arc::new(state)),
            GrpcEncoder {},
            client_ctx,
        );

        TestGrpcClient {
            client,
            hub_status_tx,
        }
    }

    #[test]
    fn hub_status_initial_and_updated() {
        let TestGrpcClient {
            client,
            hub_status_tx,
        } = mock_grpc_client(MsgHubClient::new());

        assert_eq!(
            client.hub_status(),
            ConnectionEvent::new(DeviceStatus::Unknown)
        );

        hub_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Connected))
            .unwrap();

        assert_eq!(
            client.hub_status(),
            ConnectionEvent::new(DeviceStatus::Connected)
        );
    }

    #[tokio::test]
    async fn recv_hub_connection_broadcasts_and_closes() {
        let TestGrpcClient {
            mut client,
            hub_status_tx,
        } = mock_grpc_client(MsgHubClient::new());
        let mut cloned = client.clone();

        hub_status_tx
            .send(ConnectionEvent::new(DeviceStatus::Connecting))
            .unwrap();

        assert_eq!(
            client.recv_hub_connection().await,
            Some(ConnectionEvent::new(DeviceStatus::Connecting))
        );
        assert_eq!(
            cloned.recv_hub_connection().await,
            Some(ConnectionEvent::new(DeviceStatus::Connecting))
        );

        drop(hub_status_tx);

        assert_eq!(client.recv_hub_connection().await, None);
        assert_eq!(cloned.recv_hub_connection().await, None);
    }

    #[tokio::test]
    async fn wait_for_hub_status_immediate_async_and_disconnected() {
        let TestGrpcClient {
            client,
            hub_status_tx,
        } = mock_grpc_client(MsgHubClient::new());

        client
            .wait_for_hub_status(|s| s.status() == DeviceStatus::Unknown)
            .await
            .unwrap();

        {
            let mut fut = std::pin::pin!(client.wait_for_hub_status(|s| s.is_connected()));
            tokio::select! {
                biased;
                _ = &mut fut => panic!("wait_for_hub_status should wait until Connected"),
                _ = tokio::task::yield_now() => {}
            }

            hub_status_tx
                .send(ConnectionEvent::new(DeviceStatus::Connected))
                .unwrap();
            fut.await.unwrap();
        }

        drop(hub_status_tx);
        let err = client.wait_for_hub_status(|_| false).await.unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Disconnected);
    }

    #[tokio::test]
    async fn query_hub_status_rpcs_success() {
        let mut seq = Sequence::new();
        let mut mock = MsgHubClient::new();

        mock.expect_is_registered::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Ok(tonic::Response::new(IsRegisteredResponse {
                    registered: true,
                }))
            });

        mock.expect_is_connected::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Ok(tonic::Response::new(IsConnectedResponse {
                    connected: true,
                }))
            });

        mock.expect_get_connection_state::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Ok(tonic::Response::new(GetConnectionStateResponse {
                    state: ConnectionState::Connected as i32,
                }))
            });

        let TestGrpcClient { client, .. } = mock_grpc_client(mock);

        assert!(client.is_hub_registered().await.unwrap());
        assert!(client.is_hub_connected().await.unwrap());
        assert_eq!(
            client.get_hub_connection_state().await.unwrap(),
            DeviceStatus::Connected
        );
    }

    #[tokio::test]
    async fn query_hub_status_rpcs_error() {
        let mut seq = Sequence::new();
        let mut mock = MsgHubClient::new();

        mock.expect_is_registered::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(tonic::Status::unavailable("hub down")));

        mock.expect_is_connected::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(tonic::Status::unavailable("hub down")));

        mock.expect_get_connection_state::<tonic::Request<()>>()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(tonic::Status::unavailable("hub down")));

        let TestGrpcClient { client, .. } = mock_grpc_client(mock);

        assert_eq!(
            *client.is_hub_registered().await.unwrap_err().kind(),
            ErrorKind::Grpc(GrpcError::Status)
        );
        assert_eq!(
            *client.is_hub_connected().await.unwrap_err().kind(),
            ErrorKind::Grpc(GrpcError::Status)
        );
        assert_eq!(
            *client.get_hub_connection_state().await.unwrap_err().kind(),
            ErrorKind::Grpc(GrpcError::Status)
        );
    }
}
