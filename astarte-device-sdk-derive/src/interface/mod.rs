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

//! Derives typed device/server bindings and `FromEvent` from an Astarte interface JSON.

use astarte_interfaces::interface::InterfaceTypeAggregation;
use astarte_interfaces::schema::Ownership;
use darling::util::{Override, SpannedValue};
use darling::{FromDeriveInput, FromField, FromVariant};
use proc_macro2::TokenStream;
use quote::quote;

use crate::case::RenameRule;
use crate::interface::device::{
    quote_device_individual, quote_device_object, quote_device_properties,
};
use crate::interface::load::{LoadedInterface, load_from_json, load_from_path};
use crate::interface::server::{
    quote_server_individual, quote_server_object, quote_server_properties,
};
use crate::interface::types::{format_doc, quote_interface_builder};

mod device;
mod load;
mod server;
mod types;

#[derive(Debug, FromDeriveInput)]
#[darling(
    attributes(astarte_interface),
    supports(struct_unit, struct_named, enum_newtype, enum_named)
)]
pub(crate) struct AstarteInterfaceDerive {
    /// Path to the interface `.json` file (relative to calling file or `CARGO_MANIFEST_DIR`).
    #[darling(default)]
    path: Option<SpannedValue<String>>,
    /// Inline JSON string of the interface (mutually exclusive with `path`).
    #[darling(default)]
    json: Option<SpannedValue<String>>,
    /// Rename rule for struct fields when matching object mappings.
    #[darling(default)]
    rename_all: Option<RenameRule>,
    /// Struct or enum identifier.
    pub(crate) ident: syn::Ident,
    /// Generic parameters.
    pub(crate) generics: syn::Generics,
    /// Struct fields or enum variants.
    pub(crate) data: darling::ast::Data<InterfaceVariant, InterfaceField>,
}

#[derive(Debug, FromVariant)]
#[darling(attributes(mapping))]
pub(crate) struct InterfaceVariant {
    /// Exact endpoint string in the Astarte interface (e.g. `"/%{sensor_id}/value"`).
    #[darling(default)]
    pub(crate) endpoint: Option<String>,
    /// Optional explicit `allow_unset` check (validated against the interface JSON).
    #[darling(default)]
    pub(crate) allow_unset: Option<bool>,
    /// Variant identifier.
    pub(crate) ident: syn::Ident,
    /// Variant fields.
    pub(crate) fields: darling::ast::Fields<InterfaceField>,
}

#[derive(Debug, FromField)]
#[darling(attributes(mapping))]
pub(crate) struct InterfaceField {
    /// Rename the struct field to match the Astarte object mapping field.
    #[darling(default)]
    pub(crate) rename: Option<String>,
    /// Override whether an optional server object mapping is required at runtime.
    #[darling(default)]
    pub(crate) required: Option<bool>,
    /// Extract an endpoint parameter into this field on server-owned structs/variants.
    #[darling(default)]
    pub(crate) param: Option<Override<String>>,
    /// Disallowed on fields (surfaced with a clear diagnostic if used).
    #[darling(default)]
    pub(crate) endpoint: Option<String>,
    /// Disallowed on fields (surfaced with a clear diagnostic if used).
    #[darling(default)]
    pub(crate) allow_unset: Option<bool>,
    /// Field identifier (for named fields).
    pub(crate) ident: Option<syn::Ident>,
    /// Field type (used for `quote_spanned!` compile-time type diagnostics).
    pub(crate) ty: syn::Type,
}

impl InterfaceField {
    pub(crate) fn astarte_field_name(&self, rename_rule: Option<RenameRule>) -> String {
        let raw = self
            .ident
            .as_ref()
            .map(std::string::ToString::to_string)
            .unwrap_or_default();

        if let Some(rename) = &self.rename {
            rename.clone()
        } else if let Some(rule) = rename_rule {
            rule.apply_to_field(&raw)
        } else {
            raw
        }
    }
}

impl AstarteInterfaceDerive {
    pub(crate) fn quote(&self) -> darling::Result<TokenStream> {
        let LoadedInterface {
            interface,
            tracked_path,
        } = match (&self.path, &self.json) {
            (Some(path), None) => load_from_path(path)?,
            (None, Some(json)) => load_from_json(json)?,
            (Some(path), Some(_)) => {
                return Err(darling::Error::custom(
                    "`path` and `json` attributes are mutually exclusive",
                )
                .with_span(&path.span()));
            }
            (None, None) => {
                return Err(darling::Error::custom(
                    "missing required attribute `path` (or `json`) in `#[astarte_interface(...)]`",
                )
                .with_span(&self.ident));
            }
        };

        let interface_name = interface.interface_name();
        let version_major = interface.version_major();
        let version_minor = interface.version_minor();
        let (impl_generics, ty_generics, where_clause) = self.generics.split_for_impl();
        let ident = &self.ident;

        let iface_fn_doc = format_doc(
            format!(
                "Returns the [`Interface`](astarte_device_sdk::astarte_interfaces::Interface) definition for `{interface_name}`."
            ),
            interface.description(),
            interface.doc(),
        );
        let iface_name_doc = format!("Interface name for `{interface_name}`.");
        let major_doc = format!("Major version for `{interface_name}`.");
        let minor_doc = format!("Minor version for `{interface_name}`.");
        let interface_body = quote_interface_builder(&interface);
        let track_file = tracked_path.map(|path| {
            quote! {
                const _: &[u8] = ::core::include_bytes!(#path);
            }
        });

        let common = quote! {
            #track_file

            impl #impl_generics #ident #ty_generics #where_clause {
                #[doc = #iface_name_doc]
                pub const INTERFACE_NAME: &'static str = #interface_name;
                #[doc = #major_doc]
                pub const VERSION_MAJOR: i32 = #version_major;
                #[doc = #minor_doc]
                pub const VERSION_MINOR: i32 = #version_minor;

                #iface_fn_doc
                #[must_use]
                pub fn interface() -> astarte_device_sdk::astarte_interfaces::Interface {
                    #interface_body
                }
            }
        };

        let body = match (interface.ownership(), interface.inner()) {
            (Ownership::Device, InterfaceTypeAggregation::DatastreamObject(obj)) => {
                quote_device_object(self, obj)?
            }
            (Ownership::Device, InterfaceTypeAggregation::DatastreamIndividual(ind)) => {
                quote_device_individual(self, ind)?
            }
            (Ownership::Device, InterfaceTypeAggregation::Properties(props)) => {
                quote_device_properties(self, props)?
            }
            (Ownership::Server, InterfaceTypeAggregation::DatastreamObject(obj)) => {
                quote_server_object(self, obj)?
            }
            (Ownership::Server, InterfaceTypeAggregation::DatastreamIndividual(ind)) => {
                quote_server_individual(self, ind)?
            }
            (Ownership::Server, InterfaceTypeAggregation::Properties(props)) => {
                quote_server_properties(self, props)?
            }
        };

        Ok(quote! {
            #common
            #body
        })
    }
}
