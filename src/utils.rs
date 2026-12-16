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

//! Size of a quantity of bytes, expressed in different units.

use std::num::NonZero;

use serde::{Deserialize, Serialize};

/// Size expressed in a unit of bytes
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(tag = "unit", content = "value")]
pub enum Size {
    /// Dimension expressed in KiloBytes
    #[serde(rename = "kb")]
    Kb(NonZero<u64>),
    /// Dimension expressed in MegaBytes
    #[serde(rename = "mb")]
    Mb(NonZero<u64>),
    /// Dimension expressed in GigaBytes
    #[serde(rename = "gb")]
    Gb(NonZero<u64>),
    /// Dimension expressed in KibiBytes
    #[serde(rename = "kib")]
    KiB(NonZero<u64>),
    /// Dimension expressed in MebiBytes
    #[serde(rename = "mib")]
    MiB(NonZero<u64>),
    /// Dimension expressed in GibiBytes
    #[serde(rename = "gib")]
    GiB(NonZero<u64>),
}

impl Size {
    pub(crate) const ONE: NonZero<u32> = NonZero::<u32>::new(1).unwrap();

    const KB: NonZero<u64> = NonZero::<u64>::new(1000).unwrap();
    const MB: NonZero<u64> = NonZero::<u64>::new(1000 * 1000).unwrap();
    const GB: NonZero<u64> = NonZero::<u64>::new(1000 * 1000 * 1000).unwrap();
    const KI_B: NonZero<u64> = NonZero::<u64>::new(1024).unwrap();
    const MI_B: NonZero<u64> = NonZero::<u64>::new(1024 * 1024).unwrap();
    const GI_B: NonZero<u64> = NonZero::<u64>::new(1024 * 1024 * 1024).unwrap();

    /// Convert the size to bytes
    pub(crate) const fn to_bytes(self) -> NonZero<u64> {
        match self {
            Size::Kb(kb) => kb.saturating_mul(Self::KB),
            Size::Mb(mb) => mb.saturating_mul(Self::MB),
            Size::Gb(gb) => gb.saturating_mul(Self::GB),
            Size::KiB(kib) => kib.saturating_mul(Self::KI_B),
            Size::MiB(mib) => mib.saturating_mul(Self::MI_B),
            Size::GiB(gib) => gib.saturating_mul(Self::GI_B),
        }
    }

    pub(crate) const fn to_kibibytes_ceil(self) -> u64 {
        self.to_bytes().get().div_ceil(1024)
    }

    /// Convert the size to bytes as a `usize`, saturating if it doesn't fit.
    pub(crate) fn to_bytes_usize(self) -> usize {
        usize::try_from(self.to_bytes().get()).unwrap_or(usize::MAX)
    }
}
