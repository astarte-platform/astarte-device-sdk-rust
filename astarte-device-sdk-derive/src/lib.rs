// This file is part of Astarte.
//
// Copyright 2023-2026 SECO Mind Srl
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

//! Proc macro helpers for the [Astarte Device SDK](https://crates.io/crates/astarte-device-sdk)

use std::fmt::Debug;

use darling::{FromDeriveInput, FromField};
use proc_macro::TokenStream;

use quote::{quote, quote_spanned};
use syn::{GenericParam, Generics, parse_macro_input, parse_quote};

use crate::{case::RenameRule, event::FromEventDerive, interface::AstarteInterfaceDerive};

mod case;
mod event;
mod interface;

/// Handle for the `#[derive(IntoAstarteObject)]` derive macro.
///
/// Uses the `#[astarte_object(..)]` attribute for configuration.
///
/// ### Example
///
/// ```no_compile
/// #[derive(IntoAstarteObject)]
/// #[astarte_object(rename_all = "camelCase")]
/// struct Foo {
///     #[astarte_object(rename = "some")]
///     bar: String,
///     #[astarte_object(rename = "some", fallible)]
///     fallible: f32,
/// }
/// ```
#[derive(Debug, FromDeriveInput)]
#[darling(attributes(astarte_object), supports(struct_named))]
struct ObjectDerive {
    /// Rename the fields in the resulting HashMap, see the [`RenameRule`] variants.
    #[darling(default)]
    rename_all: Option<RenameRule>,
    /// name of the struct
    ident: syn::Ident,
    /// Generic bounds
    generics: syn::Generics,
    /// fields
    data: darling::ast::Data<(), ObjectField>,
}

impl ObjectDerive {
    fn quote(&self) -> darling::Result<proc_macro2::TokenStream> {
        let st_name = &self.ident;

        let Some(fields) = self.data.as_ref().take_struct() else {
            return Err(darling::Error::unsupported_shape_with_expected(
                "enum",
                &"object must be astruct",
            )
            .with_span(&self.ident));
        };

        let mut errors = darling::Error::accumulator();

        let capacity = fields.len();
        let fields = fields.iter()
            .filter_map(|field| {
                errors.handle_in(||
                    field.field_name(self.rename_all).ok_or_else(||
                        darling::Error::custom( "missing struct fields")
                            .with_span(&self.ident)
                    ))
                    .map(|(field_i, field_n)| {
                        // Value comes from the other quotes
                        let conversion = if field.fallible {
                            quote_spanned! {field_i.span() => {
                                    let res: Result<
                                        astarte_device_sdk::types::AstarteData,
                                        astarte_device_sdk::astarte_device_error::Error<astarte_device_sdk::types::TypeError>
                                    > = ::std::convert::TryInto::try_into(value);

                                    res?
                                }
                            }
                        } else {
                            quote_spanned! {field_i.span() =>
                                ::std::convert::Into::<astarte_device_sdk::types::AstarteData>::into(value)
                            }
                        };

                        if field.required {
                            quote_spanned! {field_i.span() =>
                                object.insert(#field_n.to_string(), {
                                    let value = value.#field_i;

                                    #conversion
                                });
                            }
                        } else {
                            quote_spanned! {field_i.span() =>
                                if let Some(value) = value.#field_i {
                                    object.insert(#field_n.to_string(), #conversion);
                                }
                            }
                        }
                    })
            }).collect::<Vec<proc_macro2::TokenStream>>();

        errors.finish()?;

        let generics = Self::add_trait_bound(&self.generics);
        let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();

        Ok(quote! {
            impl #impl_generics ::std::convert::TryFrom<#st_name #ty_generics> for astarte_device_sdk::aggregate::AstarteObject #where_clause {
                type Error = astarte_device_sdk::astarte_device_error::Error<astarte_device_sdk::types::TypeError>;

                fn try_from(value: #st_name #ty_generics) -> ::std::result::Result<Self, Self::Error> {
                    let mut object = Self::with_capacity(#capacity);
                    #(#fields)*
                    Ok(object)
                }
            }
        })
    }

    pub fn add_trait_bound(generics: &Generics) -> Generics {
        let mut generics = generics.clone();

        for param in &mut generics.params {
            if let GenericParam::Type(type_param) = param {
                type_param.bounds.push(parse_quote!(
                    std::convert::TryInto<astarte_device_sdk::types::AstarteData, Error = astarte_device_sdk::error::Error>
                ));
            }
        }

        generics
    }
}

#[derive(Debug, FromField)]
#[darling(attributes(astarte_object))]
struct ObjectField {
    /// Rename the fields to the given value
    #[darling(default)]
    rename: Option<String>,
    /// Use a fallible conversion.
    #[darling(default)]
    fallible: bool,
    /// Use a fallible conversion.
    #[darling(default = || true)]
    required: bool,
    /// Name of the field
    ident: Option<syn::Ident>,
}

impl ObjectField {
    fn field_name(&self, rename_rule: Option<RenameRule>) -> Option<(&syn::Ident, String)> {
        self.ident.as_ref().map(|i| {
            let mut name = i.to_string();

            if let Some(rename) = &self.rename {
                name = rename.clone();
            } else if let Some(rename_rule) = rename_rule {
                name = rename_rule.apply_to_field(&name);
            }

            (i, name)
        })
    }
}

/// Derive macro `#[derive(IntoAstarteObject)]` to implement IntoAstarteObject.
///
/// ### Example
///
/// ```no_compile
/// #[derive(IntoAstarteObject)]
/// struct Foo {
///     bar: String
/// }
/// ```
#[proc_macro_derive(IntoAstarteObject, attributes(astarte_object))]
pub fn astarte_aggregate_derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::DeriveInput);

    match ObjectDerive::from_derive_input(&input).and_then(|obj| obj.quote()) {
        Ok(t) => t.into(),
        Err(error) => error.write_errors().into(),
    }
}

/// Derive macro `#[derive(FromEvent)]` to implement the FromEvent trait.
///
/// ### Example
///
/// To derive the trait for an individual.
///
/// ```no_compile
/// #[derive(FromEvent)]
/// #[from_event(interface = "com.example.Sensor")]
/// enum Sensor {
///     #[mapping(endpoint = "/sensor/luminosity")]
///     Luminosity(i32),
///     #[mapping(endpoint = "/sensor/temerature")]
///     Temperature(Option<f64>),
/// }
/// ```
///
/// To derive the trait it for an object.
///
/// ```no_compile
/// #[derive(FromEvent)]
/// #[from_event(interface = "com.example.Foo", path = "/obj", aggregation = "object")]
/// struct Foo {
///     bar: String
/// }
/// ```
///
///
/// To derive the trait it for a property.
///
/// ```no_compile
/// #[derive(FromEvent)]
/// #[from_event(interface = "com.example.Sensor", interface_type = "properties", aggregation = "individual")]
/// enum Sensor {
///     #[mapping(endpoint = "/sensor/luminosity")]
///     Luminosity(i32),
///     #[mapping(endpoint = "/sensor/temerature")]
///     Temperature(Option<f64>),
/// }
/// ```
#[proc_macro_derive(FromEvent, attributes(from_event, mapping))]
pub fn from_event_derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::DeriveInput);

    let res = FromEventDerive::from_derive_input(&input).and_then(|from_event| from_event.quote());

    // Build the trait implementation
    match res {
        Ok(t) => t.into(),
        Err(err) => err.write_errors().into(),
    }
}

/// Derive macro `#[derive(AstarteInterface)]` to generate type-checked Astarte interface
/// bindings directly from an interface JSON file.
///
/// Uses `#[astarte_interface(path = "...")]` (resolved relative to the calling file, falling back
/// to `CARGO_MANIFEST_DIR`) or `#[astarte_interface(json = "...")]`, and optional `#[mapping(...)]`
/// attributes on fields or variants.
///
/// ### Generated Items
///
/// Every derived type receives:
/// - `INTERFACE_NAME: &'static str`, `VERSION_MAJOR: i32`, `VERSION_MINOR: i32`,
///   and `fn interface() -> Interface` for introspection.
/// - **Device-owned Object Datastream** (named `struct`): implements `From<Self> for AstarteObject`
///   and `async fn send(self, client: &impl Client, <params...>, [timestamp: Timestamp])`.
/// - **Device-owned Individual Datastream** (empty/unit `struct`): generates
///   `async fn send_<endpoint>(client: &impl Client, <params...>, value, [timestamp: Timestamp])`.
/// - **Device-owned Properties** (empty/unit `struct`): generates `set_<endpoint>`,
///   `get_<endpoint>` (via `PropAccess`), and `unset_<endpoint>` (when `allow_unset: true`).
/// - **Server-owned Object Datastream** (named `struct`): implements `FromEvent` with exhaustive
///   mapping/type validation and optional `#[mapping(param)]` path parameter extraction.
/// - **Server-owned Individual Datastream / Properties** (`enum`): implements `FromEvent` with
///   exhaustive `#[mapping(endpoint = "...")]` coverage, optional `#[mapping(param)]` fields in
///   struct variants, and `get_<endpoint>` getters on properties enums.
#[proc_macro_derive(AstarteInterface, attributes(astarte_interface, mapping))]
pub fn astarte_interface_derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::DeriveInput);

    let res = AstarteInterfaceDerive::from_derive_input(&input).and_then(|iface| iface.quote());

    match res {
        Ok(t) => t.into(),
        Err(err) => err.write_errors().into(),
    }
}
