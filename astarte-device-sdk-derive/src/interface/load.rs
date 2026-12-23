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

//! Interface JSON loading and path resolution for `#[derive(AstarteInterface)]`.

use std::error::Error as StdError;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use astarte_interfaces::Interface;
use darling::util::SpannedValue;

/// Parsed Astarte interface along with the canonicalized file path for Cargo rebuild tracking.
pub(crate) struct LoadedInterface {
    pub(crate) interface: Interface,
    pub(crate) tracked_path: Option<String>,
}

/// Loads and parses an Astarte interface JSON from a file path.
///
/// Relative paths are resolved relative to the calling Rust source file via
/// `Span::local_file()` (matching `include_str!` semantics), falling back to
/// `CARGO_MANIFEST_DIR`.
pub(crate) fn load_from_path(path: &SpannedValue<String>) -> darling::Result<LoadedInterface> {
    let raw = path.as_str();
    let span = path.span();
    let rel_path = Path::new(raw);

    let mut candidates = Vec::new();
    if rel_path.is_absolute() {
        candidates.push(rel_path.to_path_buf());
    } else {
        if let Some(local_dir) = span
            .local_file()
            .and_then(|file| file.parent().map(Path::to_path_buf))
        {
            candidates.push(local_dir.join(rel_path));
            if local_dir.is_relative()
                && let Ok(manifest_dir) = std::env::var("CARGO_MANIFEST_DIR")
            {
                candidates.push(PathBuf::from(manifest_dir).join(&local_dir).join(rel_path));
            }
        }

        if let Ok(manifest_dir) = std::env::var("CARGO_MANIFEST_DIR") {
            let manifest_candidate = PathBuf::from(manifest_dir).join(rel_path);
            if !candidates.contains(&manifest_candidate) {
                candidates.push(manifest_candidate);
            }
        }
    }

    let resolved = candidates
        .iter()
        .find(|candidate| candidate.is_file())
        .cloned()
        .ok_or_else(|| {
            let searched = if candidates.is_empty() {
                raw.to_string()
            } else {
                candidates
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            darling::Error::custom(format!(
                "couldn't find interface file `{raw}` (searched: {searched})"
            ))
            .with_span(&span)
        })?;

    let contents = std::fs::read_to_string(&resolved).map_err(|err| {
        darling::Error::custom(format!(
            "couldn't read interface file `{}`: {err}",
            resolved.display()
        ))
        .with_span(&span)
    })?;

    let canonical = std::fs::canonicalize(&resolved).unwrap_or(resolved);
    let canonical_str = canonical.to_str().ok_or_else(|| {
        darling::Error::custom(format!(
            "interface path `{}` is not valid UTF-8",
            canonical.display()
        ))
        .with_span(&span)
    })?;

    let interface = parse_interface(&contents, span)?;

    Ok(LoadedInterface {
        interface,
        tracked_path: Some(canonical_str.to_string()),
    })
}

/// Parses an inline Astarte interface JSON string.
pub(crate) fn load_from_json(json: &SpannedValue<String>) -> darling::Result<LoadedInterface> {
    let raw = json.as_str();
    let interface = parse_interface(raw, json.span())?;

    Ok(LoadedInterface {
        interface,
        tracked_path: None,
    })
}

fn parse_interface(contents: &str, span: proc_macro2::Span) -> darling::Result<Interface> {
    Interface::from_str(contents).map_err(|err| {
        let mut msg = format!("invalid Astarte interface definition: {err}");
        let mut source = err.source();
        while let Some(cause) = source {
            msg.push_str(&format!(": {cause}"));
            source = cause.source();
        }
        darling::Error::custom(msg).with_span(&span)
    })
}
