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

//! Code generation for server-owned Astarte interfaces (`FromEvent`).

use std::collections::{HashMap, HashSet};

use astarte_interfaces::mapping::endpoint::Level;
use astarte_interfaces::schema::MappingType;
use astarte_interfaces::{
    DatastreamIndividual, DatastreamObject, Endpoint, InterfaceMapping, Properties, Schema,
};
use darling::ast::Style;
use darling::util::Override;
use proc_macro2::TokenStream;
use quote::{quote, quote_spanned};
use syn::spanned::Spanned;

use crate::interface::device::quote_property_getters;
use crate::interface::types::marker_type;
use crate::interface::{AstarteInterfaceDerive, InterfaceField, InterfaceVariant};

/// Generates `FromEvent` for a server-owned object datastream struct.
pub(crate) fn quote_server_object(
    derive: &AstarteInterfaceDerive,
    interface: &DatastreamObject,
) -> darling::Result<TokenStream> {
    let Some(struct_data) = derive.data.as_ref().take_struct() else {
        return Err(darling::Error::unsupported_shape_with_expected(
            "enum",
            &"server-owned object datastream requires a named struct",
        )
        .with_span(&derive.ident));
    };

    if !struct_data.style.is_struct() {
        return Err(darling::Error::unsupported_shape_with_expected(
            "unit or tuple struct",
            &"server-owned object datastream requires a named struct",
        )
        .with_span(&derive.ident));
    }

    let first_mapping = interface
        .iter_mappings()
        .next()
        .ok_or_else(|| darling::Error::custom("object interface has no mappings"))?;
    let all_levels: Vec<&Level<String>> = first_mapping.endpoint().iter().collect();
    let base_levels = &all_levels[..all_levels.len().saturating_sub(1)];

    let mut base_path = String::new();
    let mut available_params: HashMap<&str, usize> = HashMap::new();
    for (idx, lvl) in base_levels.iter().enumerate() {
        base_path.push('/');
        match lvl {
            Level::Simple(s) => base_path.push_str(s),
            Level::Parameter(p) => {
                base_path.push_str("%{");
                base_path.push_str(p);
                base_path.push('}');
                available_params.insert(p.as_str(), idx);
            }
        }
    }

    let valid_mappings: Vec<String> = interface
        .iter_mappings()
        .filter_map(|m| {
            m.endpoint().iter().last().map(|l| match l {
                Level::Simple(s) | Level::Parameter(s) => s.clone(),
            })
        })
        .collect();

    let mut errors = darling::Error::accumulator();
    let mut seen_params: HashSet<String> = HashSet::new();
    let mut seen_fields: HashMap<String, proc_macro2::Span> = HashMap::new();
    let mut param_extractions = Vec::new();
    let mut field_extractions = Vec::new();
    let mut field_idents = Vec::with_capacity(struct_data.fields.len());

    for field in &struct_data.fields {
        let Some(field_ident) = &field.ident else {
            errors.push(
                darling::Error::custom("object struct fields must be named")
                    .with_span(&derive.ident),
            );
            continue;
        };

        if field.endpoint.is_some() {
            errors.push(
                darling::Error::custom("`#[mapping(endpoint)]` is only valid on enum variants")
                    .with_span(field_ident),
            );
        }
        if field.allow_unset.is_some() {
            errors.push(
                darling::Error::custom("`#[mapping(allow_unset)]` is only valid on properties")
                    .with_span(field_ident),
            );
        }

        if let Some(param_attr) = &field.param {
            if field.rename.is_some() || field.required.is_some() {
                errors.push(
                    darling::Error::custom(
                        "`#[mapping(param)]` cannot be combined with `rename` or `required`",
                    )
                    .with_span(field_ident),
                );
                continue;
            }

            let param_name = match param_attr {
                Override::Inherit => field_ident.to_string(),
                Override::Explicit(explicit) => explicit.clone(),
            };

            let Some(&level_idx) = available_params.get(param_name.as_str()) else {
                let available: Vec<&str> = available_params.keys().copied().collect();
                errors.push(
                    darling::Error::custom(format!(
                        "unknown path parameter `{param_name}` for interface `{}` base path `{base_path}` (available: {})",
                        interface.name(),
                        if available.is_empty() {
                            "none".to_string()
                        } else {
                            available.join(", ")
                        }
                    ))
                    .with_span(field_ident),
                );
                continue;
            };

            if !seen_params.insert(param_name.clone()) {
                errors.push(
                    darling::Error::custom(format!(
                        "duplicate path parameter `{param_name}` extracted more than once"
                    ))
                    .with_span(field_ident),
                );
                continue;
            }

            let ty_span = field.ty.span();
            param_extractions.push(quote_spanned! {ty_span =>
                let #field_ident = astarte_device_sdk::__macro_support::parse_path_param(
                    INTERFACE,
                    &path,
                    #level_idx,
                    #param_name,
                )?;
            });
            field_idents.push(field_ident);
            continue;
        }

        let astarte_name = field.astarte_field_name(derive.rename_all);
        if let Some(prev_span) = seen_fields.insert(astarte_name.clone(), field_ident.span()) {
            errors.push(
                darling::Error::custom(format!(
                    "duplicate Astarte mapping field `{astarte_name}` (previously mapped at {:?})",
                    prev_span.start()
                ))
                .with_span(field_ident),
            );
            continue;
        }

        let Some(mapping) = interface.mapping(&astarte_name) else {
            errors.push(
                darling::Error::custom(format!(
                    "field `{astarte_name}` does not match any mapping in interface `{}` (expected one of: {})",
                    interface.name(),
                    valid_mappings.join(", ")
                ))
                .with_span(field_ident),
            );
            continue;
        };

        let is_required = match (mapping.required(), field.required) {
            (true, Some(false)) => {
                errors.push(
                    darling::Error::custom(format!(
                        "mapping `{astarte_name}` is marked `required: true` in `{}` and cannot have `#[mapping(required = false)]`",
                        interface.name()
                    ))
                    .with_span(field_ident),
                );
                continue;
            }
            (true, _) => true,
            (false, Some(req)) => req,
            (false, None) => false,
        };

        let marker = marker_type(mapping.mapping_type());
        let ty_span = field.ty.span();

        let extraction = if is_required {
            quote_spanned! {ty_span =>
                let #field_ident = {
                    let raw = object.remove(#astarte_name).ok_or_else(|| {
                        Error::new(FromEventError::Interface(InterfaceError::MappingRequired))
                            .set_ctx(format!("for interface {INTERFACE} endpoint {BASE_PATH}/{}", #astarte_name))
                    })?;
                    astarte_device_sdk::__macro_support::FromAstarte::<#marker>::from_astarte(raw)
                        .map_kind(FromEventError::Conversion)
                        .map_err(|mut err| {
                            err.set_message(concat!("for mapping ", #astarte_name));
                            err
                        })?
                };
            }
        } else {
            quote_spanned! {ty_span =>
                let #field_ident = astarte_device_sdk::__macro_support::FromOptionalAstarte::<#marker>::from_optional_astarte(
                    object.remove(#astarte_name)
                )
                .map_kind(FromEventError::Conversion)
                .map_err(|mut err| {
                    err.set_message(concat!("for mapping ", #astarte_name));
                    err
                })?;
            }
        };

        field_extractions.push(extraction);
        field_idents.push(field_ident);
    }

    let mapped_names: HashSet<&str> = seen_fields.keys().map(String::as_str).collect();
    let missing: Vec<&str> = valid_mappings
        .iter()
        .map(String::as_str)
        .filter(|name| !mapped_names.contains(name))
        .collect();

    if !missing.is_empty() {
        errors.push(
            darling::Error::custom(format!(
                "struct `{}` is missing interface mappings for `{}`: {}",
                derive.ident,
                interface.name(),
                missing.join(", ")
            ))
            .with_span(&derive.ident),
        );
    }

    errors.finish()?;

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();
    let ident = &derive.ident;
    let interface_name = interface.name();

    Ok(quote! {
        impl #impl_generics astarte_device_sdk::FromEvent for #ident #ty_generics #where_clause {
            type Err = astarte_device_sdk::astarte_device_error::Error<astarte_device_sdk::event::FromEventError>;

            fn from_event(
                event: astarte_device_sdk::DeviceEvent,
            ) -> ::std::result::Result<Self, Self::Err> {
                use astarte_device_sdk::Value;
                use astarte_device_sdk::astarte_device_error::{Error, ResultExt, WrapError};
                use astarte_device_sdk::astarte_interfaces::MappingPath;
                use astarte_device_sdk::astarte_interfaces::mapping::endpoint::Endpoint;
                use astarte_device_sdk::astarte_interfaces::schema::{Aggregation, InterfaceType};
                use astarte_device_sdk::error::InterfaceError;
                use astarte_device_sdk::event::FromEventError;

                const INTERFACE: &str = #interface_name;
                const BASE_PATH: &str = #base_path;

                if event.interface != INTERFACE {
                    return Err(
                        Error::with(FromEventError::Interface(InterfaceError::Invalid), "for event")
                            .set_ctx(format!("expected {INTERFACE} but got {}", event.interface)),
                    );
                }

                let endpoint: Endpoint<&str> = WrapError::wrap_err_msg(
                    Endpoint::try_from(BASE_PATH),
                    FromEventError::Interface(InterfaceError::Invalid),
                    "while parsing endpoint",
                )?;

                let path = WrapError::wrap_err_with(
                    MappingPath::try_from(event.path.as_str()),
                    |_| {
                        Error::with(
                            FromEventError::Interface(InterfaceError::Path),
                            "while parsing event path",
                        )
                        .set_ctx(format!("for {INTERFACE}{}", event.path))
                    },
                )?;

                if !endpoint.eq_mapping(&path) {
                    return Err(
                        Error::new(FromEventError::Interface(InterfaceError::ObjectPath))
                            .set_ctx(format!("for {INTERFACE}{endpoint}")),
                    );
                }

                let mut object = match event.data {
                    Value::Object { data, .. } => data,
                    Value::Individual { .. } => {
                        return Err(InterfaceError::aggregation(
                            "from event",
                            INTERFACE,
                            event.path,
                            Aggregation::Object,
                            Aggregation::Individual,
                        ))
                        .map_kind(FromEventError::Interface);
                    }
                    Value::Property(_) => {
                        return Err(InterfaceError::interface_type(
                            "from event",
                            INTERFACE,
                            event.path,
                            InterfaceType::Datastream,
                            InterfaceType::Properties,
                        ))
                        .map_kind(FromEventError::Interface);
                    }
                };

                #(#param_extractions)*
                #(#field_extractions)*

                Ok(Self {
                    #(#field_idents),*
                })
            }
        }
    })
}

/// Generates `FromEvent` for a server-owned individual datastream enum.
pub(crate) fn quote_server_individual(
    derive: &AstarteInterfaceDerive,
    interface: &DatastreamIndividual,
) -> darling::Result<TokenStream> {
    let Some(variants) = derive.data.as_ref().take_enum() else {
        return Err(darling::Error::unsupported_shape_with_expected(
            "struct",
            &"server-owned individual datastream requires an enum",
        )
        .with_span(&derive.ident));
    };

    let mapping_refs: Vec<(&Endpoint<String>, MappingType, bool)> = interface
        .iter_mappings()
        .map(|m| (m.endpoint(), m.mapping_type(), false))
        .collect();

    quote_server_enum(
        derive,
        &variants,
        interface.name(),
        &mapping_refs,
        ServerEnumKind::DatastreamIndividual,
    )
}

/// Generates `FromEvent` (and `get_*` getters) for a server-owned properties enum.
pub(crate) fn quote_server_properties(
    derive: &AstarteInterfaceDerive,
    interface: &Properties,
) -> darling::Result<TokenStream> {
    let Some(variants) = derive.data.as_ref().take_enum() else {
        return Err(darling::Error::unsupported_shape_with_expected(
            "struct",
            &"server-owned properties interface requires an enum",
        )
        .with_span(&derive.ident));
    };

    let mapping_refs: Vec<(&Endpoint<String>, MappingType, bool)> = interface
        .iter_mappings()
        .map(|m| (m.endpoint(), m.mapping_type(), m.allow_unset()))
        .collect();

    let from_event = quote_server_enum(
        derive,
        &variants,
        interface.name(),
        &mapping_refs,
        ServerEnumKind::Properties,
    )?;

    let getters = quote_property_getters(derive, interface)?;

    Ok(quote! {
        #from_event
        #getters
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerEnumKind {
    DatastreamIndividual,
    Properties,
}

fn quote_server_enum(
    derive: &AstarteInterfaceDerive,
    variants: &[&InterfaceVariant],
    interface_name: &str,
    mappings: &[(&Endpoint<String>, MappingType, bool)],
    kind: ServerEnumKind,
) -> darling::Result<TokenStream> {
    let mapping_by_ep: HashMap<String, (&Endpoint<String>, MappingType, bool)> = mappings
        .iter()
        .map(|&(ep, ty, allow_unset)| (ep.to_string(), (ep, ty, allow_unset)))
        .collect();

    let mut errors = darling::Error::accumulator();
    let mut seen_endpoints: HashMap<String, proc_macro2::Span> = HashMap::new();
    let mut ordered_endpoints = Vec::with_capacity(variants.len());
    let mut match_arms = Vec::with_capacity(variants.len());

    let enum_ident = &derive.ident;

    for (idx, variant) in variants.iter().enumerate() {
        let variant_ident = &variant.ident;

        let Some(ep_attr) = &variant.endpoint else {
            errors.push(darling::Error::missing_field("endpoint").with_span(variant_ident));
            continue;
        };

        if let Some(prev_span) = seen_endpoints.insert(ep_attr.clone(), variant_ident.span()) {
            errors.push(
                darling::Error::custom(format!(
                    "duplicate endpoint `{ep_attr}` on variant `{variant_ident}` (previously mapped at {:?})",
                    prev_span.start()
                ))
                .with_span(variant_ident),
            );
            continue;
        }

        let Some(&(endpoint, mapping_type, allow_unset)) = mapping_by_ep.get(ep_attr.as_str())
        else {
            let valid: Vec<String> = mappings.iter().map(|(ep, _, _)| ep.to_string()).collect();
            errors.push(
                darling::Error::custom(format!(
                    "endpoint `{ep_attr}` does not match any mapping in interface `{interface_name}` (expected one of: {})",
                    valid.join(", ")
                ))
                .with_span(variant_ident),
            );
            continue;
        };

        if kind == ServerEnumKind::DatastreamIndividual && variant.allow_unset.is_some() {
            errors.push(
                darling::Error::custom(
                    "`#[mapping(allow_unset)]` is only valid on properties interfaces",
                )
                .with_span(variant_ident),
            );
        } else if kind == ServerEnumKind::Properties
            && let Some(explicit_unset) = variant.allow_unset
            && explicit_unset != allow_unset
        {
            errors.push(
                darling::Error::custom(format!(
                    "`allow_unset = {explicit_unset}` conflicts with interface mapping `{ep_attr}` (`allow_unset: {allow_unset}`)"
                ))
                .with_span(variant_ident),
            );
        }

        let variant_extraction =
            match extract_variant_fields(variant, endpoint, interface_name, &mut errors) {
                Some(v) => v,
                None => continue,
            };

        ordered_endpoints.push(ep_attr.clone());

        let marker = marker_type(mapping_type);
        let arm = build_variant_arm(
            idx,
            enum_ident,
            variant_ident,
            kind,
            allow_unset,
            &marker,
            variant_extraction,
        );
        match_arms.push(arm);
    }

    let missing: Vec<String> = mappings
        .iter()
        .map(|(ep, _, _)| ep.to_string())
        .filter(|ep| !seen_endpoints.contains_key(ep))
        .collect();

    if !missing.is_empty() {
        errors.push(
            darling::Error::custom(format!(
                "enum `{enum_ident}` is missing variants for interface `{interface_name}` mappings: {}",
                missing.join(", ")
            ))
            .with_span(enum_ident),
        );
    }

    errors.finish()?;

    let endpoint_parsers = ordered_endpoints.iter().map(|ep| {
        quote! {
            WrapError::wrap_err_with(
                Endpoint::<&str>::try_from(#ep),
                |_| {
                    Error::with(FromEventError::Interface(InterfaceError::Invalid), "endpoint")
                        .set_ctx(format!("for {INTERFACE} with endpoint {}", #ep))
                }
            )?
        }
    });

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();

    Ok(quote! {
        impl #impl_generics astarte_device_sdk::FromEvent for #enum_ident #ty_generics #where_clause {
            type Err = astarte_device_sdk::astarte_device_error::Error<astarte_device_sdk::event::FromEventError>;

            fn from_event(
                event: astarte_device_sdk::DeviceEvent,
            ) -> ::std::result::Result<Self, Self::Err> {
                use astarte_device_sdk::Value;
                use astarte_device_sdk::astarte_device_error::{Error, ResultExt, WrapError};
                use astarte_device_sdk::astarte_interfaces::MappingPath;
                use astarte_device_sdk::astarte_interfaces::mapping::endpoint::Endpoint;
                use astarte_device_sdk::astarte_interfaces::schema::{Aggregation, InterfaceType};
                use astarte_device_sdk::error::InterfaceError;
                use astarte_device_sdk::event::FromEventError;

                const INTERFACE: &str = #interface_name;

                if event.interface != INTERFACE {
                    return Err(
                        Error::with(FromEventError::Interface(InterfaceError::Invalid), "wrong interface")
                            .set_ctx(format!("expected {INTERFACE} but got {}", event.interface)),
                    );
                }

                let endpoints = [#(#endpoint_parsers),*];

                let path = WrapError::wrap_err_with(
                    MappingPath::try_from(event.path.as_str()),
                    |_| {
                        Error::with(FromEventError::Interface(InterfaceError::Path), "from event")
                            .set_ctx(format!("for {INTERFACE}"))
                    },
                )?;

                let position = endpoints
                    .iter()
                    .position(|e| e.eq_mapping(&path))
                    .ok_or_else(|| {
                        Error::with(
                            FromEventError::Interface(InterfaceError::MappingNotFound),
                            "from event",
                        )
                        .set_ctx(format!("for {INTERFACE}{path}"))
                    })?;

                match position {
                    #(#match_arms)*
                    _ => unreachable!("BUG: endpoint found, but outside the range of the variants"),
                }
            }
        }
    })
}

enum VariantExtraction<'a> {
    Tuple {
        value_span: proc_macro2::Span,
    },
    Struct {
        param_extractions: Vec<TokenStream>,
        value_ident: &'a syn::Ident,
        value_span: proc_macro2::Span,
        all_field_idents: Vec<&'a syn::Ident>,
    },
}

fn extract_variant_fields<'a>(
    variant: &'a InterfaceVariant,
    endpoint: &Endpoint<String>,
    interface_name: &str,
    errors: &mut darling::error::Accumulator,
) -> Option<VariantExtraction<'a>> {
    match variant.fields.style {
        Style::Tuple => {
            if variant.fields.len() != 1 {
                errors.push(
                    darling::Error::custom(format!(
                        "tuple variant `{}` must have exactly 1 value field",
                        variant.ident
                    ))
                    .with_span(&variant.ident),
                );
                return None;
            }
            let field = &variant.fields.fields[0];
            if field.param.is_some() {
                errors.push(
                    darling::Error::custom(
                        "`#[mapping(param)]` requires a struct variant with named fields",
                    )
                    .with_span(&field.ty),
                );
                return None;
            }
            Some(VariantExtraction::Tuple {
                value_span: field.ty.span(),
            })
        }
        Style::Struct => {
            let mut available_params: HashMap<&str, usize> = HashMap::new();
            for (idx, lvl) in endpoint.iter().enumerate() {
                if let Level::Parameter(p) = lvl {
                    available_params.insert(p.as_str(), idx);
                }
            }

            let mut seen_params = HashSet::new();
            let mut param_extractions = Vec::new();
            let mut value_field: Option<&InterfaceField> = None;
            let mut all_field_idents = Vec::with_capacity(variant.fields.len());

            for field in &variant.fields.fields {
                let Some(field_ident) = &field.ident else {
                    continue;
                };
                all_field_idents.push(field_ident);

                if let Some(param_attr) = &field.param {
                    let param_name = match param_attr {
                        Override::Inherit => field_ident.to_string(),
                        Override::Explicit(explicit) => explicit.clone(),
                    };

                    let Some(&level_idx) = available_params.get(param_name.as_str()) else {
                        let available: Vec<&str> = available_params.keys().copied().collect();
                        errors.push(
                            darling::Error::custom(format!(
                                "unknown path parameter `{param_name}` for endpoint `{endpoint}` in `{interface_name}` (available: {})",
                                if available.is_empty() {
                                    "none".to_string()
                                } else {
                                    available.join(", ")
                                }
                            ))
                            .with_span(field_ident),
                        );
                        continue;
                    };

                    if !seen_params.insert(param_name.clone()) {
                        errors.push(
                            darling::Error::custom(format!(
                                "duplicate path parameter `{param_name}` on variant `{}`",
                                variant.ident
                            ))
                            .with_span(field_ident),
                        );
                        continue;
                    }

                    let ty_span = field.ty.span();
                    param_extractions.push(quote_spanned! {ty_span =>
                        let #field_ident = astarte_device_sdk::__macro_support::parse_path_param(
                            INTERFACE,
                            &path,
                            #level_idx,
                            #param_name,
                        )?;
                    });
                } else if value_field.is_some() {
                    errors.push(
                        darling::Error::custom(format!(
                            "struct variant `{}` can have only one non-parameter value field \
                             (annotate path parameters with `#[mapping(param)]`)",
                            variant.ident
                        ))
                        .with_span(field_ident),
                    );
                } else {
                    value_field = Some(field);
                }
            }

            let Some(value_field) = value_field else {
                errors.push(
                    darling::Error::custom(format!(
                        "struct variant `{}` must contain one non-parameter value field",
                        variant.ident
                    ))
                    .with_span(&variant.ident),
                );
                return None;
            };

            let value_ident = value_field.ident.as_ref()?;
            Some(VariantExtraction::Struct {
                param_extractions,
                value_ident,
                value_span: value_field.ty.span(),
                all_field_idents,
            })
        }
        Style::Unit => {
            errors.push(
                darling::Error::custom(format!(
                    "unit variant `{}` is not supported; use a tuple or struct variant",
                    variant.ident
                ))
                .with_span(&variant.ident),
            );
            None
        }
    }
}

fn build_variant_arm(
    idx: usize,
    enum_ident: &syn::Ident,
    variant_ident: &syn::Ident,
    kind: ServerEnumKind,
    allow_unset: bool,
    marker: &TokenStream,
    extraction: VariantExtraction<'_>,
) -> TokenStream {
    let (value_span, param_extractions, construct_expr) = match extraction {
        VariantExtraction::Tuple { value_span } => (
            value_span,
            Vec::new(),
            quote! { #enum_ident::#variant_ident(__value) },
        ),
        VariantExtraction::Struct {
            param_extractions,
            value_ident,
            value_span,
            all_field_idents,
        } => (
            value_span,
            param_extractions,
            quote! {
                let #value_ident = __value;
                #enum_ident::#variant_ident {
                    #(#all_field_idents),*
                }
            },
        ),
    };

    match kind {
        ServerEnumKind::DatastreamIndividual => {
            let convert = quote_spanned! {value_span =>
                astarte_device_sdk::__macro_support::FromAstarte::<#marker>::from_astarte(individual)
                    .map_kind(FromEventError::Conversion)?
            };
            quote! {
                #idx => {
                    let individual = match event.data {
                        Value::Individual { data, .. } => data,
                        Value::Object { .. } => {
                            return Err(InterfaceError::aggregation(
                                "from event",
                                INTERFACE,
                                event.path,
                                Aggregation::Individual,
                                Aggregation::Object,
                            ))
                            .map_kind(FromEventError::Interface);
                        }
                        Value::Property(_) => {
                            return Err(InterfaceError::interface_type(
                                "from event",
                                INTERFACE,
                                event.path,
                                InterfaceType::Datastream,
                                InterfaceType::Properties,
                            ))
                            .map_kind(FromEventError::Interface);
                        }
                    };

                    #(#param_extractions)*
                    let __value = #convert;
                    Ok({ #construct_expr })
                }
            }
        }
        ServerEnumKind::Properties => {
            let prop_body = if allow_unset {
                let convert = quote_spanned! {value_span =>
                    astarte_device_sdk::__macro_support::FromOptionalAstarte::<#marker>::from_optional_astarte(prop)
                        .map_kind(FromEventError::Conversion)?
                };
                quote! {
                    #(#param_extractions)*
                    let __value = #convert;
                    Ok({ #construct_expr })
                }
            } else {
                let convert = quote_spanned! {value_span =>
                    astarte_device_sdk::__macro_support::FromAstarte::<#marker>::from_astarte(val)
                        .map_kind(FromEventError::Conversion)?
                };
                quote! {
                    match prop {
                        ::core::option::Option::Some(val) => {
                            #(#param_extractions)*
                            let __value = #convert;
                            Ok({ #construct_expr })
                        }
                        ::core::option::Option::None => {
                            Err(
                                Error::with(
                                    FromEventError::Interface(InterfaceError::Unset),
                                    "from event",
                                )
                                .set_ctx(format!("for {INTERFACE}{}", event.path)),
                            )
                        }
                    }
                }
            };

            quote! {
                #idx => {
                    let prop = match event.data {
                        Value::Individual { .. } | Value::Object { .. } => {
                            return Err(InterfaceError::interface_type(
                                "from event data",
                                INTERFACE,
                                event.path,
                                InterfaceType::Properties,
                                InterfaceType::Datastream,
                            ))
                            .map_kind(FromEventError::Interface);
                        }
                        Value::Property(prop) => prop,
                    };

                    #prop_body
                }
            }
        }
    }
}
