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

//! Type mapping, endpoint naming, and path formatting utilities.

use std::collections::{HashMap, HashSet};

use astarte_interfaces::interface::InterfaceTypeAggregation;
use astarte_interfaces::mapping::endpoint::Level;
use astarte_interfaces::schema::{
    Aggregation, InterfaceType, MappingType, Ownership, Reliability, Retention,
};
use astarte_interfaces::{Endpoint, Interface, InterfaceMapping, Schema};
use proc_macro2::{Span, TokenStream};
use quote::quote;

use crate::case::{make_ident, to_snake_case};

/// Returns the `__macro_support` ZST marker type for a [`MappingType`].
pub(crate) fn marker_type(mapping_type: MappingType) -> TokenStream {
    match mapping_type {
        MappingType::Double => quote! { astarte_device_sdk::__macro_support::DoubleType },
        MappingType::Integer => quote! { astarte_device_sdk::__macro_support::IntegerType },
        MappingType::Boolean => quote! { astarte_device_sdk::__macro_support::BooleanType },
        MappingType::LongInteger => {
            quote! { astarte_device_sdk::__macro_support::LongIntegerType }
        }
        MappingType::String => quote! { astarte_device_sdk::__macro_support::StringType },
        MappingType::BinaryBlob => quote! { astarte_device_sdk::__macro_support::BinaryBlobType },
        MappingType::DateTime => quote! { astarte_device_sdk::__macro_support::DateTimeType },
        MappingType::DoubleArray => {
            quote! { astarte_device_sdk::__macro_support::DoubleArrayType }
        }
        MappingType::IntegerArray => {
            quote! { astarte_device_sdk::__macro_support::IntegerArrayType }
        }
        MappingType::BooleanArray => {
            quote! { astarte_device_sdk::__macro_support::BooleanArrayType }
        }
        MappingType::LongIntegerArray => {
            quote! { astarte_device_sdk::__macro_support::LongIntegerArrayType }
        }
        MappingType::StringArray => {
            quote! { astarte_device_sdk::__macro_support::StringArrayType }
        }
        MappingType::BinaryBlobArray => {
            quote! { astarte_device_sdk::__macro_support::BinaryBlobArrayType }
        }
        MappingType::DateTimeArray => {
            quote! { astarte_device_sdk::__macro_support::DateTimeArrayType }
        }
    }
}

/// Returns the parameter type for generated `send_*` and `set_*` methods.
///
/// Uses `Double` / `Vec<Double>` for double mappings so conversions to [`AstarteData`]
/// are infallible at the call site.
pub(crate) fn param_value_type(mapping_type: MappingType) -> (TokenStream, ValueConversion) {
    match mapping_type {
        MappingType::Double => (
            quote! { astarte_device_sdk::types::Double },
            ValueConversion::Direct,
        ),
        MappingType::Integer => (quote! { i32 }, ValueConversion::Direct),
        MappingType::Boolean => (quote! { bool }, ValueConversion::Direct),
        MappingType::LongInteger => (quote! { i64 }, ValueConversion::Direct),
        MappingType::String => (
            quote! { impl ::std::convert::Into<::std::string::String> },
            ValueConversion::IntoString,
        ),
        MappingType::BinaryBlob => (
            quote! { impl ::std::convert::Into<::std::vec::Vec<u8>> },
            ValueConversion::IntoBytes,
        ),
        MappingType::DateTime => (
            quote! { astarte_device_sdk::Timestamp },
            ValueConversion::Direct,
        ),
        MappingType::DoubleArray => (
            quote! { ::std::vec::Vec<astarte_device_sdk::types::Double> },
            ValueConversion::Direct,
        ),
        MappingType::IntegerArray => (quote! { ::std::vec::Vec<i32> }, ValueConversion::Direct),
        MappingType::BooleanArray => (quote! { ::std::vec::Vec<bool> }, ValueConversion::Direct),
        MappingType::LongIntegerArray => (quote! { ::std::vec::Vec<i64> }, ValueConversion::Direct),
        MappingType::StringArray => (
            quote! { ::std::vec::Vec<::std::string::String> },
            ValueConversion::Direct,
        ),
        MappingType::BinaryBlobArray => (
            quote! { ::std::vec::Vec<::std::vec::Vec<u8>> },
            ValueConversion::Direct,
        ),
        MappingType::DateTimeArray => (
            quote! { ::std::vec::Vec<astarte_device_sdk::Timestamp> },
            ValueConversion::Direct,
        ),
    }
}

/// How to convert the method's `value` argument into `AstarteData`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ValueConversion {
    Direct,
    IntoString,
    IntoBytes,
}

impl ValueConversion {
    pub(crate) fn to_astarte_expr(self, marker: &TokenStream) -> TokenStream {
        match self {
            ValueConversion::Direct => {
                quote! { astarte_device_sdk::__macro_support::IntoAstarte::<#marker>::into_astarte(value) }
            }
            ValueConversion::IntoString => {
                quote! {
                    astarte_device_sdk::__macro_support::IntoAstarte::<#marker>::into_astarte(
                        ::std::convert::Into::<::std::string::String>::into(value)
                    )
                }
            }
            ValueConversion::IntoBytes => {
                quote! {
                    astarte_device_sdk::__macro_support::IntoAstarte::<#marker>::into_astarte(
                        ::std::convert::Into::<::std::vec::Vec<u8>>::into(value)
                    )
                }
            }
        }
    }
}

/// Returns the concrete return type for generated `get_*` property methods.
pub(crate) fn return_value_type(mapping_type: MappingType) -> TokenStream {
    match mapping_type {
        MappingType::Double => quote! { astarte_device_sdk::types::Double },
        MappingType::Integer => quote! { i32 },
        MappingType::Boolean => quote! { bool },
        MappingType::LongInteger => quote! { i64 },
        MappingType::String => quote! { ::std::string::String },
        MappingType::BinaryBlob => quote! { ::std::vec::Vec<u8> },
        MappingType::DateTime => quote! { astarte_device_sdk::Timestamp },
        MappingType::DoubleArray => {
            quote! { ::std::vec::Vec<astarte_device_sdk::types::Double> }
        }
        MappingType::IntegerArray => quote! { ::std::vec::Vec<i32> },
        MappingType::BooleanArray => quote! { ::std::vec::Vec<bool> },
        MappingType::LongIntegerArray => quote! { ::std::vec::Vec<i64> },
        MappingType::StringArray => quote! { ::std::vec::Vec<::std::string::String> },
        MappingType::BinaryBlobArray => quote! { ::std::vec::Vec<::std::vec::Vec<u8>> },
        MappingType::DateTimeArray => {
            quote! { ::std::vec::Vec<astarte_device_sdk::Timestamp> }
        }
    }
}

/// Computes collision-free `snake_case` method base names for a list of endpoints.
///
/// Uses non-parameter (`Level::Simple`) segments joined by `_`, falling back to
/// including parameter names for any endpoints that would otherwise collide or
/// have no static segments.
pub(crate) fn endpoint_method_names(
    endpoints: &[&Endpoint<String>],
    span: Span,
) -> darling::Result<Vec<String>> {
    let mut names: Vec<String> = endpoints
        .iter()
        .map(|ep| {
            let simple: Vec<String> = ep
                .iter()
                .filter_map(|lvl| match lvl {
                    Level::Simple(s) => Some(to_snake_case(s)),
                    Level::Parameter(_) => None,
                })
                .collect();

            if simple.is_empty() {
                all_levels_snake(ep)
            } else {
                simple.join("_")
            }
        })
        .collect();

    let mut counts: HashMap<String, usize> = HashMap::new();
    for name in &names {
        *counts.entry(name.clone()).or_default() += 1;
    }

    for (idx, ep) in endpoints.iter().enumerate() {
        if counts.get(&names[idx]).copied().unwrap_or_default() > 1 {
            names[idx] = all_levels_snake(ep);
        }
    }

    let mut seen: HashMap<&str, usize> = HashMap::new();
    for (idx, name) in names.iter().enumerate() {
        if let Some(prev) = seen.insert(name.as_str(), idx) {
            return Err(darling::Error::custom(format!(
                "endpoints `{}` and `{}` map to the same generated method suffix `{name}`",
                endpoints[prev], endpoints[idx]
            ))
            .with_span(&span));
        }
    }

    Ok(names)
}

fn all_levels_snake(ep: &Endpoint<String>) -> String {
    ep.iter()
        .map(|lvl| match lvl {
            Level::Simple(s) | Level::Parameter(s) => to_snake_case(s),
        })
        .collect::<Vec<_>>()
        .join("_")
}

/// Builds function parameter declarations and a path expression (`&str` literal or `String`)
/// from a slice of endpoint levels.
///
/// Returns `(param_args, path_expr, is_owned_string)`.
pub(crate) fn build_path_expr(
    levels: &[&Level<String>],
    reserved: &[&str],
    span: Span,
) -> (Vec<TokenStream>, TokenStream, bool) {
    let has_params = levels.iter().any(|lvl| matches!(lvl, Level::Parameter(_)));

    if !has_params {
        let mut path = String::new();
        for lvl in levels {
            path.push('/');
            if let Level::Simple(s) = lvl {
                path.push_str(s);
            }
        }
        return (Vec::new(), quote! { #path }, false);
    }

    let mut used: HashSet<String> = reserved.iter().map(|s| (*s).to_string()).collect();
    let mut fmt_str = String::new();
    let mut param_args = Vec::new();
    let mut arg_idents = Vec::new();

    for lvl in levels {
        fmt_str.push('/');
        match lvl {
            Level::Simple(s) => fmt_str.push_str(s),
            Level::Parameter(name) => {
                fmt_str.push_str("{}");

                let base = to_snake_case(name);
                let base_ident_str = make_ident(&base, span).to_string();
                let mut ident = if !used.contains(&base) && !used.contains(&base_ident_str) {
                    make_ident(&base, span)
                } else {
                    let param_candidate = format!("{base}_param");
                    if !used.contains(&param_candidate) {
                        make_ident(&param_candidate, span)
                    } else {
                        let mut suffix = 2usize;
                        loop {
                            let numbered = format!("{base}_{suffix}");
                            if !used.contains(&numbered) {
                                break make_ident(&numbered, span);
                            }
                            suffix += 1;
                        }
                    }
                };

                // Ensure the chosen identifier string itself is tracked as used.
                let ident_str = ident.to_string();
                if used.contains(&ident_str) {
                    let mut suffix = 2usize;
                    loop {
                        let numbered = format!("{base}_{suffix}");
                        if !used.contains(&numbered) {
                            ident = make_ident(&numbered, span);
                            break;
                        }
                        suffix += 1;
                    }
                }

                used.insert(ident.to_string());
                param_args.push(quote! { #ident: impl ::std::fmt::Display });
                arg_idents.push(ident);
            }
        }
    }

    let path_expr = quote! { ::std::format!(#fmt_str, #(#arg_idents),*) };
    (param_args, path_expr, true)
}

/// Formats doc attributes for generated items, including optional interface/mapping docs.
pub(crate) fn format_doc(
    summary: String,
    description: Option<&str>,
    doc: Option<&str>,
) -> TokenStream {
    let mut lines = vec![summary];

    if let Some(description) = description.filter(|s| !s.is_empty()) {
        lines.push(String::new());
        lines.push(description.to_string());
    }

    if let Some(doc) = doc.filter(|s| !s.is_empty()) {
        lines.push(String::new());
        lines.push(doc.to_string());
    }

    quote! {
        #(#[doc = #lines])*
    }
}

/// Generates a body constructing an `astarte_interfaces::Interface` directly via
/// `InterfaceJson::new`, `Mapping::new`, and their setter methods without retaining raw JSON.
pub(crate) fn quote_interface_builder(interface: &Interface) -> TokenStream {
    let interface_name = interface.interface_name();
    let version_major = interface.version_major();
    let version_minor = interface.version_minor();
    let interface_type = quote_interface_type(interface.interface_type());
    let ownership = quote_ownership(interface.ownership());

    let mappings: Vec<TokenStream> = match interface.inner() {
        InterfaceTypeAggregation::DatastreamObject(obj) => {
            let reliability = obj.reliability();
            let explicit_timestamp = obj.explicit_timestamp();
            let retention_schema: Retention = obj.retention().into();
            let expiry = obj.retention().as_expiry_seconds();
            let encrypted = obj.encrypted();

            obj.iter_mappings()
                .map(|m| {
                    let endpoint = m.endpoint().to_string();
                    let mapping_type = quote_mapping_type(m.mapping_type());
                    let mut setters = Vec::new();

                    if reliability != Reliability::Unreliable {
                        let r = quote_reliability(reliability);
                        setters.push(quote! { .set_reliability(::core::option::Option::Some(#r)) });
                    }
                    if explicit_timestamp {
                        setters.push(
                            quote! { .set_explicit_timestamp(::core::option::Option::Some(true)) },
                        );
                    }
                    if retention_schema != Retention::Discard {
                        let r = quote_retention(retention_schema);
                        setters.push(quote! { .set_retention(::core::option::Option::Some(#r)) });
                    }
                    if let Some(exp) = expiry {
                        setters.push(quote! { .set_expiry(::core::option::Option::Some(#exp)) });
                    }
                    if m.required() {
                        setters.push(quote! { .set_required(::core::option::Option::Some(true)) });
                    }
                    if encrypted {
                        setters.push(quote! { .set_encrypted(::core::option::Option::Some(true)) });
                    }
                    if let Some(desc) = m.description() {
                        setters
                            .push(quote! { .set_description(::core::option::Option::Some(#desc)) });
                    }
                    if let Some(doc) = m.doc() {
                        setters.push(quote! { .set_doc(::core::option::Option::Some(#doc)) });
                    }

                    quote_mapping_expr(&endpoint, mapping_type, setters)
                })
                .collect()
        }
        InterfaceTypeAggregation::DatastreamIndividual(ind) => ind
            .iter_mappings()
            .map(|m| {
                let endpoint = m.endpoint().to_string();
                let mapping_type = quote_mapping_type(m.mapping_type());
                let retention_schema: Retention = m.retention().into();
                let mut setters = Vec::new();

                if m.reliability() != Reliability::Unreliable {
                    let r = quote_reliability(m.reliability());
                    setters.push(quote! { .set_reliability(::core::option::Option::Some(#r)) });
                }
                if m.explicit_timestamp() {
                    setters.push(
                        quote! { .set_explicit_timestamp(::core::option::Option::Some(true)) },
                    );
                }
                if retention_schema != Retention::Discard {
                    let r = quote_retention(retention_schema);
                    setters.push(quote! { .set_retention(::core::option::Option::Some(#r)) });
                }
                if let Some(exp) = m.retention().as_expiry_seconds() {
                    setters.push(quote! { .set_expiry(::core::option::Option::Some(#exp)) });
                }
                if m.encrypted() {
                    setters.push(quote! { .set_encrypted(::core::option::Option::Some(true)) });
                }
                if let Some(desc) = m.description() {
                    setters.push(quote! { .set_description(::core::option::Option::Some(#desc)) });
                }
                if let Some(doc) = m.doc() {
                    setters.push(quote! { .set_doc(::core::option::Option::Some(#doc)) });
                }

                quote_mapping_expr(&endpoint, mapping_type, setters)
            })
            .collect(),
        InterfaceTypeAggregation::Properties(props) => props
            .iter_mappings()
            .map(|m| {
                let endpoint = m.endpoint().to_string();
                let mapping_type = quote_mapping_type(m.mapping_type());
                let mut setters = Vec::new();

                if m.allow_unset() {
                    setters.push(quote! { .set_allow_unset(::core::option::Option::Some(true)) });
                }
                if m.encrypted() {
                    setters.push(quote! { .set_encrypted(::core::option::Option::Some(true)) });
                }
                if let Some(desc) = m.description() {
                    setters.push(quote! { .set_description(::core::option::Option::Some(#desc)) });
                }
                if let Some(doc) = m.doc() {
                    setters.push(quote! { .set_doc(::core::option::Option::Some(#doc)) });
                }

                quote_mapping_expr(&endpoint, mapping_type, setters)
            })
            .collect(),
    };

    let mut schema_setters = Vec::new();
    if interface.aggregation() == Aggregation::Object {
        let agg = quote_aggregation(Aggregation::Object);
        schema_setters.push(quote! { .set_aggregation(::core::option::Option::Some(#agg)) });
    }
    if let Some(desc) = interface.description() {
        schema_setters.push(quote! { .set_description(::core::option::Option::Some(#desc)) });
    }
    if let Some(doc) = interface.doc() {
        schema_setters.push(quote! { .set_doc(::core::option::Option::Some(#doc)) });
    }

    let schema_init = if schema_setters.is_empty() {
        quote! {
            let schema = astarte_device_sdk::astarte_interfaces::schema::InterfaceJson::<&'static str>::new(
                #interface_name,
                #version_major,
                #version_minor,
                #interface_type,
                #ownership,
                ::std::vec![#(#mappings),*],
            );
        }
    } else {
        quote! {
            let mut schema = astarte_device_sdk::astarte_interfaces::schema::InterfaceJson::<&'static str>::new(
                #interface_name,
                #version_major,
                #version_minor,
                #interface_type,
                #ownership,
                ::std::vec![#(#mappings),*],
            );
            schema #(#schema_setters)*;
        }
    };

    quote! {
        #schema_init
        astarte_device_sdk::astarte_interfaces::Interface::try_from(schema)
            .expect("validated at compile time by #[derive(AstarteInterface)]")
    }
}

fn quote_mapping_expr(
    endpoint: &str,
    mapping_type: TokenStream,
    setters: Vec<TokenStream>,
) -> TokenStream {
    if setters.is_empty() {
        quote! {
            astarte_device_sdk::astarte_interfaces::schema::Mapping::<&'static str>::new(
                #endpoint,
                #mapping_type,
            )
        }
    } else {
        quote! {
            {
                let mut mapping = astarte_device_sdk::astarte_interfaces::schema::Mapping::<&'static str>::new(
                    #endpoint,
                    #mapping_type,
                );
                mapping #(#setters)*;
                mapping
            }
        }
    }
}

fn quote_interface_type(ty: InterfaceType) -> TokenStream {
    match ty {
        InterfaceType::Datastream => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::InterfaceType::Datastream }
        }
        InterfaceType::Properties => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::InterfaceType::Properties }
        }
    }
}

fn quote_ownership(ownership: Ownership) -> TokenStream {
    match ownership {
        Ownership::Device => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Ownership::Device }
        }
        Ownership::Server => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Ownership::Server }
        }
    }
}

fn quote_aggregation(aggregation: Aggregation) -> TokenStream {
    match aggregation {
        Aggregation::Individual => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Aggregation::Individual }
        }
        Aggregation::Object => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Aggregation::Object }
        }
    }
}

fn quote_mapping_type(mapping_type: MappingType) -> TokenStream {
    match mapping_type {
        MappingType::Double => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::Double }
        }
        MappingType::Integer => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::Integer }
        }
        MappingType::Boolean => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::Boolean }
        }
        MappingType::LongInteger => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::LongInteger }
        }
        MappingType::String => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::String }
        }
        MappingType::BinaryBlob => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::BinaryBlob }
        }
        MappingType::DateTime => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::DateTime }
        }
        MappingType::DoubleArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::DoubleArray }
        }
        MappingType::IntegerArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::IntegerArray }
        }
        MappingType::BooleanArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::BooleanArray }
        }
        MappingType::LongIntegerArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::LongIntegerArray }
        }
        MappingType::StringArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::StringArray }
        }
        MappingType::BinaryBlobArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::BinaryBlobArray }
        }
        MappingType::DateTimeArray => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::MappingType::DateTimeArray }
        }
    }
}

fn quote_reliability(reliability: Reliability) -> TokenStream {
    match reliability {
        Reliability::Unreliable => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Reliability::Unreliable }
        }
        Reliability::Guaranteed => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Reliability::Guaranteed }
        }
        Reliability::Unique => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Reliability::Unique }
        }
    }
}

fn quote_retention(retention: Retention) -> TokenStream {
    match retention {
        Retention::Discard => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Retention::Discard }
        }
        Retention::Volatile => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Retention::Volatile }
        }
        Retention::Stored => {
            quote! { astarte_device_sdk::astarte_interfaces::schema::Retention::Stored }
        }
    }
}
