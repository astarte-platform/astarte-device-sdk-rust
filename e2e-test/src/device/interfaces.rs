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

use std::collections::HashSet;

use astarte_device_sdk::prelude::DeviceIntrospection;
use eyre::ensure;
use tracing::{debug, instrument};

use crate::api::ApiClient;
use crate::device::individual::DeviceDatastream;
use crate::device::object::DeviceAggregate;
use crate::device::property::DeviceProperty;
use crate::server::individual::ServerDatastream;
use crate::server::object::ServerAggregate;
use crate::server::property::ServerProperty;
use crate::{AstarteClient, retry};

#[instrument(skip_all)]
pub(crate) async fn check_add(api: &ApiClient, client: &mut AstarteClient) -> eyre::Result<()> {
    let mut expected = HashSet::<String>::from_iter(
        [
            DeviceAggregate::INTERFACE_NAME,
            DeviceDatastream::INTERFACE_NAME,
            ServerAggregate::INTERFACE_NAME,
        ]
        .map(str::to_string),
    );

    retry(20, || async {
        let interfaces = api.interfaces().await?;
        let set = HashSet::<String>::from_iter(interfaces);

        debug!(interfaces = ?set);

        ensure!(expected.is_subset(&set), "missing interfaces");

        Ok(())
    })
    .await?;

    expected.extend(
        [
            DeviceProperty::INTERFACE_NAME,
            ServerDatastream::INTERFACE_NAME,
            ServerProperty::INTERFACE_NAME,
        ]
        .map(str::to_string),
    );

    let additional_interfaces = [
        DeviceProperty::interface(),
        ServerProperty::interface(),
        ServerDatastream::interface(),
    ];
    // Add the remaining interfaces
    debug!("adding {} interfaces", additional_interfaces.len());
    client.extend_interfaces(additional_interfaces).await?;

    retry(20, || async {
        let interfaces = api.interfaces().await?;
        let set = HashSet::<String>::from_iter(interfaces);

        debug!(interfaces = ?set);

        ensure!(expected.is_subset(&set), "missing interfaces");

        Ok(())
    })
    .await?;

    Ok(())
}

#[instrument(skip_all)]
pub(crate) async fn check_remove(api: &ApiClient, client: &mut AstarteClient) -> eyre::Result<()> {
    let expected = HashSet::<String>::from_iter(
        [
            DeviceAggregate::INTERFACE_NAME,
            DeviceDatastream::INTERFACE_NAME,
            ServerAggregate::INTERFACE_NAME,
        ]
        .map(str::to_string),
    );

    client
        .remove_interfaces(
            [
                DeviceProperty::INTERFACE_NAME,
                ServerDatastream::INTERFACE_NAME,
                ServerProperty::INTERFACE_NAME,
            ]
            .map(str::to_string),
        )
        .await?;

    retry(20, || async {
        let interfaces = api.interfaces().await?;
        let set = HashSet::<String>::from_iter(interfaces);

        debug!(interfaces = ?set);

        ensure!(expected.is_subset(&set), "missing interfaces");

        Ok(())
    })
    .await?;

    Ok(())
}
