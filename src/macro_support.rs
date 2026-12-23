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

//! Internal support types and traits used by `astarte-device-sdk-derive`.

#![allow(missing_docs)]

use std::str::FromStr;

use astarte_device_error::{Error, ResultExt};
use astarte_interfaces::MappingPath;

use crate::Timestamp;
use crate::error::{AstarteError, ErrorKind, InterfaceError};
use crate::event::FromEventError;
use crate::properties::PropAccess;
use crate::types::{AstarteData, Double, TypeError};

pub struct DoubleType;
pub struct IntegerType;
pub struct BooleanType;
pub struct LongIntegerType;
pub struct StringType;
pub struct BinaryBlobType;
pub struct DateTimeType;
pub struct DoubleArrayType;
pub struct IntegerArrayType;
pub struct BooleanArrayType;
pub struct LongIntegerArrayType;
pub struct StringArrayType;
pub struct BinaryBlobArrayType;
pub struct DateTimeArrayType;

/// Compile-time typed conversion into [`AstarteData`] for required device-owned mappings.
pub trait IntoAstarte<M> {
    fn into_astarte(self) -> AstarteData;
}

/// Compile-time typed conversion into `Option<AstarteData>` for optional device-owned mappings.
pub trait IntoOptionalAstarte<M> {
    fn into_optional_astarte(self) -> Option<AstarteData>;
}

/// Compile-time typed conversion from [`AstarteData`] for server-owned mappings and property getters.
pub trait FromAstarte<M>: Sized {
    fn from_astarte(data: AstarteData) -> Result<Self, Error<TypeError>>;
}

/// Compile-time typed conversion from `Option<AstarteData>` for optional server-owned mappings.
pub trait FromOptionalAstarte<M>: Sized {
    fn from_optional_astarte(data: Option<AstarteData>) -> Result<Self, Error<TypeError>>;
}

macro_rules! impl_into_astarte {
    ($(($marker:ty, $ty:ty)),* $(,)?) => {
        $(
            impl IntoAstarte<$marker> for $ty {
                fn into_astarte(self) -> AstarteData {
                    self.into()
                }
            }

            impl IntoOptionalAstarte<$marker> for $ty {
                fn into_optional_astarte(self) -> Option<AstarteData> {
                    Some(self.into_astarte())
                }
            }

            impl IntoOptionalAstarte<$marker> for Option<$ty> {
                fn into_optional_astarte(self) -> Option<AstarteData> {
                    self.map(IntoAstarte::into_astarte)
                }
            }
        )*
    };
}

impl_into_astarte!(
    (DoubleType, Double),
    (IntegerType, i32),
    (BooleanType, bool),
    (LongIntegerType, i64),
    (StringType, String),
    (StringType, &str),
    (BinaryBlobType, Vec<u8>),
    (DateTimeType, Timestamp),
    (DoubleArrayType, Vec<Double>),
    (IntegerArrayType, Vec<i32>),
    (BooleanArrayType, Vec<bool>),
    (LongIntegerArrayType, Vec<i64>),
    (StringArrayType, Vec<String>),
    (BinaryBlobArrayType, Vec<Vec<u8>>),
    (DateTimeArrayType, Vec<Timestamp>),
);

impl IntoAstarte<BinaryBlobType> for &[u8] {
    fn into_astarte(self) -> AstarteData {
        AstarteData::BinaryBlob(self.to_vec())
    }
}

impl IntoOptionalAstarte<BinaryBlobType> for &[u8] {
    fn into_optional_astarte(self) -> Option<AstarteData> {
        Some(self.into_astarte())
    }
}

impl IntoOptionalAstarte<BinaryBlobType> for Option<&[u8]> {
    fn into_optional_astarte(self) -> Option<AstarteData> {
        self.map(IntoAstarte::into_astarte)
    }
}

macro_rules! impl_from_astarte {
    ($(($marker:ty, $ty:ty)),* $(,)?) => {
        $(
            impl FromAstarte<$marker> for $ty {
                fn from_astarte(data: AstarteData) -> Result<Self, Error<TypeError>> {
                    Self::try_from(data)
                }
            }
        )*
    };
}

impl_from_astarte!(
    (DoubleType, Double),
    (DoubleType, f64),
    (IntegerType, i32),
    (BooleanType, bool),
    (LongIntegerType, i64),
    (StringType, String),
    (BinaryBlobType, Vec<u8>),
    (DateTimeType, Timestamp),
    (DoubleArrayType, Vec<Double>),
    (DoubleArrayType, Vec<f64>),
    (IntegerArrayType, Vec<i32>),
    (BooleanArrayType, Vec<bool>),
    (LongIntegerArrayType, Vec<i64>),
    (StringArrayType, Vec<String>),
    (BinaryBlobArrayType, Vec<Vec<u8>>),
    (DateTimeArrayType, Vec<Timestamp>),
);

impl<M, T> FromOptionalAstarte<M> for Option<T>
where
    T: FromAstarte<M>,
{
    fn from_optional_astarte(data: Option<AstarteData>) -> Result<Self, Error<TypeError>> {
        data.map(T::from_astarte).transpose()
    }
}

/// Extracts and parses a parametric path segment at `level_idx` from a validated [`MappingPath`].
pub fn parse_path_param<T>(
    interface: &str,
    path: &MappingPath<'_>,
    level_idx: usize,
    param_name: &str,
) -> Result<T, Error<FromEventError>>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    // MappingPath always starts with '/', so split('/').nth(level_idx + 1) indexes level_idx.
    let segment = path.as_str().split('/').nth(level_idx + 1).ok_or_else(|| {
        Error::with(
            FromEventError::Interface(InterfaceError::Path),
            "missing path parameter",
        )
        .set_ctx(format!("for {interface}{path} parameter %{{{param_name}}}"))
    })?;

    segment.parse::<T>().map_err(|err| {
        Error::with(
            FromEventError::Interface(InterfaceError::Path),
            "invalid path parameter",
        )
        .set_ctx(format!(
            "for {interface}{path} parameter %{{{param_name}}} with value {segment:?}"
        ))
        .set_source(err)
    })
}

/// Fetches a typed property via [`PropAccess::property`].
pub async fn get_property_typed<M, T, C>(
    client: &C,
    interface: &str,
    path: &str,
) -> Result<Option<T>, AstarteError>
where
    C: PropAccess,
    T: FromAstarte<M>,
{
    let value = client.property(interface, path).await?;

    value
        .map(T::from_astarte)
        .transpose()
        .map_kind(|_| ErrorKind::Interface(InterfaceError::MappingType))
}
