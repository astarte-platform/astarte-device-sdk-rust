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

//! Checks that values over the maximum size are rejected and never sent.

use std::collections::HashMap;

use astarte_device_sdk::aggregate::AstarteObject;
use astarte_device_sdk::error::{AstarteError, ErrorKind};
use astarte_device_sdk::prelude::PropAccess;
use astarte_device_sdk::{AstarteData, Client};
use eyre::{bail, ensure};
use jiff::Timestamp;
use tracing::{info, instrument};

use crate::data::{InterfaceData, InterfaceDataObject};
use crate::{AstarteClient, Channel};

use super::individual::validate_individual;
use super::object::validate_object;
use super::property::validate_property;

/// Maximum size of a binary blob in Astarte.
const MAX_BLOB_SIZE: usize = 64 * 1024;

/// The broker limits the whole MQTT message to 65535 bytes, so leave space for topic and BSON.
const VALID_BLOB_SIZE: usize = 60 * 1024;

const INDIVIDUAL_PATH: &str = "/binaryblob_endpoint";
const PROPERTY_PATH: &str = "/sensor_1/binaryblob_endpoint";

fn blob(size: usize) -> AstarteData {
    AstarteData::BinaryBlob(vec![0; size])
}

fn object(blob_size: usize) -> AstarteObject {
    AstarteObject::from_iter([
        (
            "string_endpoint".to_string(),
            AstarteData::String("Hello".to_string()),
        ),
        ("binaryblob_endpoint".to_string(), blob(blob_size)),
    ])
}

#[derive(Debug)]
struct PayloadCheckBinaryBlob {}

impl InterfaceData for PayloadCheckBinaryBlob {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.PayloadCheckBinaryBlob".to_string()
    }

    fn data() -> eyre::Result<HashMap<String, AstarteData>> {
        Ok(HashMap::from([(
            INDIVIDUAL_PATH.to_string(),
            blob(VALID_BLOB_SIZE),
        )]))
    }
}

#[derive(Debug)]
struct PayloadCheckObject {}

impl InterfaceData for PayloadCheckObject {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.PayloadCheckObject".to_string()
    }
}

impl InterfaceDataObject for PayloadCheckObject {
    fn data() -> eyre::Result<AstarteObject> {
        Ok(object(VALID_BLOB_SIZE))
    }
}

#[derive(Debug)]
struct PayloadCheckProperty {}

impl InterfaceData for PayloadCheckProperty {
    fn interface() -> String {
        "org.astarte-platform.rust.e2etest.PayloadCheckProperty".to_string()
    }

    fn data() -> eyre::Result<HashMap<String, AstarteData>> {
        Ok(HashMap::from([(
            PROPERTY_PATH.to_string(),
            blob(VALID_BLOB_SIZE),
        )]))
    }
}

fn ensure_too_large(interface: &str, res: Result<(), AstarteError>) -> eyre::Result<()> {
    match res {
        Err(err) if *err.kind() == ErrorKind::PayloadTooLarge => {
            info!(interface, "value over the maximum rejected");

            Ok(())
        }
        Err(err) => bail!("expected a payload too large error for {interface}, got: {err}"),
        Ok(()) => bail!("value over the maximum was accepted for {interface}"),
    }
}

#[instrument(skip_all)]
pub(crate) async fn check(channel: &mut Channel, client: &mut AstarteClient) -> eyre::Result<()> {
    // Individual
    let interface = PayloadCheckBinaryBlob::interface();
    let res = client
        .send_individual_with_timestamp(
            &interface,
            INDIVIDUAL_PATH,
            blob(MAX_BLOB_SIZE + 1),
            Timestamp::now(),
        )
        .await;
    ensure_too_large(&interface, res)?;
    validate_individual::<PayloadCheckBinaryBlob>(channel, client).await?;

    // Object
    let interface = PayloadCheckObject::interface();
    let res = client
        .send_object_with_timestamp(
            &interface,
            &PayloadCheckObject::base_path(),
            object(MAX_BLOB_SIZE + 1),
            Timestamp::now(),
        )
        .await;
    ensure_too_large(&interface, res)?;
    validate_object::<PayloadCheckObject>(channel, client).await?;

    // Property
    let interface = PayloadCheckProperty::interface();
    let res = client
        .set_property(&interface, PROPERTY_PATH, blob(MAX_BLOB_SIZE + 1))
        .await;
    ensure_too_large(&interface, res)?;
    ensure!(
        client.property(&interface, PROPERTY_PATH).await?.is_none(),
        "the rejected property was stored"
    );
    validate_property::<PayloadCheckProperty>(channel, client, true).await?;

    Ok(())
}
