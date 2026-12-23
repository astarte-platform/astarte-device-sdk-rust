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

//! Code generation for device-owned Astarte interfaces.

use std::collections::{HashMap, HashSet};

use astarte_interfaces::mapping::endpoint::Level;
use astarte_interfaces::{
    DatastreamIndividual, DatastreamObject, InterfaceMapping, Properties, Schema,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::spanned::Spanned;

use crate::interface::types::{
    build_path_expr, endpoint_method_names, format_doc, marker_type, param_value_type,
    return_value_type,
};
use crate::interface::{AstarteInterfaceDerive, InterfaceField};

/// Generates `From<Self> for AstarteObject` and `async fn send` for a device-owned object datastream.
pub(crate) fn quote_device_object(
    derive: &AstarteInterfaceDerive,
    interface: &DatastreamObject,
) -> darling::Result<TokenStream> {
    let Some(struct_data) = derive.data.as_ref().take_struct() else {
        return Err(darling::Error::unsupported_shape_with_expected(
            "enum",
            &"device-owned object datastream requires a named struct",
        )
        .with_span(&derive.ident));
    };

    if !struct_data.style.is_struct() {
        return Err(darling::Error::unsupported_shape_with_expected(
            "unit or tuple struct",
            &"device-owned object datastream requires a named struct",
        )
        .with_span(&derive.ident));
    }

    let mut errors = darling::Error::accumulator();
    let mut seen_fields: HashMap<String, proc_macro2::Span> = HashMap::new();
    let mut insertions = Vec::with_capacity(struct_data.fields.len());

    let valid_mappings: Vec<String> = interface
        .iter_mappings()
        .filter_map(|m| {
            m.endpoint().iter().last().map(|l| match l {
                Level::Simple(s) | Level::Parameter(s) => s.clone(),
            })
        })
        .collect();

    for field in &struct_data.fields {
        let Some(field_ident) = &field.ident else {
            errors.push(
                darling::Error::custom("object struct fields must be named")
                    .with_span(&derive.ident),
            );
            continue;
        };

        validate_device_object_field_attrs(field, &mut errors);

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

        let marker = marker_type(mapping.mapping_type());
        let ty_span = field.ty.span();

        let insert_stmt = if mapping.required() {
            quote_spanned! {ty_span =>
                object.insert(
                    #astarte_name.to_string(),
                    astarte_device_sdk::__macro_support::IntoAstarte::<#marker>::into_astarte(
                        value.#field_ident
                    ),
                );
            }
        } else {
            quote_spanned! {ty_span =>
                if let ::core::option::Option::Some(val) =
                    astarte_device_sdk::__macro_support::IntoOptionalAstarte::<#marker>::into_optional_astarte(
                        value.#field_ident
                    )
                {
                    object.insert(#astarte_name.to_string(), val);
                }
            }
        };

        insertions.push(insert_stmt);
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
                "struct `{}` is missing required interface mappings for `{}`: {}",
                derive.ident,
                interface.name(),
                missing.join(", ")
            ))
            .with_span(&derive.ident),
        );
    }

    errors.finish()?;

    let first_mapping = interface
        .iter_mappings()
        .next()
        .ok_or_else(|| darling::Error::custom("object interface has no mappings"))?;
    let all_levels: Vec<&Level<String>> = first_mapping.endpoint().iter().collect();
    let base_levels = &all_levels[..all_levels.len().saturating_sub(1)];

    let mut reserved = vec!["client", "self"];
    if interface.explicit_timestamp() {
        reserved.push("timestamp");
    }

    let (param_args, path_expr, is_owned) =
        build_path_expr(base_levels, &reserved, derive.ident.span());
    let path_arg = if is_owned {
        quote! { &#path_expr }
    } else {
        path_expr
    };

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();
    let ident = &derive.ident;
    let capacity = insertions.len();

    let (timestamp_arg, send_call) = if interface.explicit_timestamp() {
        (
            quote! { timestamp: astarte_device_sdk::Timestamp },
            quote! {
                client
                    .send_object_with_timestamp(
                        Self::INTERFACE_NAME,
                        #path_arg,
                        self.into(),
                        timestamp,
                    )
                    .await
            },
        )
    } else {
        (
            quote! {},
            quote! {
                client
                    .send_object(Self::INTERFACE_NAME, #path_arg, self.into())
                    .await
            },
        )
    };

    let send_doc = format_doc(
        format!(
            "Sends this object aggregate on interface `{}`.",
            interface.name()
        ),
        interface.description(),
        interface.doc(),
    );

    Ok(quote! {
        impl #impl_generics ::std::convert::From<#ident #ty_generics>
            for astarte_device_sdk::aggregate::AstarteObject #where_clause
        {
            fn from(value: #ident #ty_generics) -> Self {
                let mut object = Self::with_capacity(#capacity);
                #(#insertions)*
                object
            }
        }

        impl #impl_generics #ident #ty_generics #where_clause {
            #send_doc
            pub async fn send<C>(
                self,
                client: &C,
                #(#param_args,)*
                #timestamp_arg
            ) -> ::std::result::Result<(), astarte_device_sdk::error::AstarteError>
            where
                C: astarte_device_sdk::Client,
            {
                #send_call
            }
        }
    })
}

fn validate_device_object_field_attrs(
    field: &InterfaceField,
    errors: &mut darling::error::Accumulator,
) {
    if field.param.is_some() {
        errors.push(
            darling::Error::custom(
                "`#[mapping(param)]` is only supported on server-owned interfaces; \
                 device-owned object parameters are passed to `send()`",
            )
            .with_span(&field.ty),
        );
    }
    if field.endpoint.is_some() {
        errors.push(
            darling::Error::custom("`#[mapping(endpoint)]` is only valid on enum variants")
                .with_span(&field.ty),
        );
    }
    if field.required.is_some() {
        errors.push(
            darling::Error::custom(
                "`#[mapping(required)]` is read automatically from the interface JSON on device-owned objects",
            )
            .with_span(&field.ty),
        );
    }
    if field.allow_unset.is_some() {
        errors.push(
            darling::Error::custom("`#[mapping(allow_unset)]` is only valid on properties")
                .with_span(&field.ty),
        );
    }
}

/// Generates `send_<endpoint>` methods on an empty/unit struct for a device-owned individual datastream.
pub(crate) fn quote_device_individual(
    derive: &AstarteInterfaceDerive,
    interface: &DatastreamIndividual,
) -> darling::Result<TokenStream> {
    ensure_empty_struct(derive, "device-owned individual datastream")?;

    let mappings: Vec<_> = interface.iter_mappings().collect();
    let endpoints: Vec<_> = mappings.iter().map(|m| m.endpoint()).collect();
    let method_names = endpoint_method_names(&endpoints, derive.ident.span())?;

    let mut methods = Vec::with_capacity(mappings.len());
    for (mapping, base_name) in mappings.into_iter().zip(method_names) {
        let method_ident = format_ident!("send_{base_name}", span = derive.ident.span());
        let levels: Vec<&Level<String>> = mapping.endpoint().iter().collect();

        let mut reserved = vec!["client", "value", "self"];
        if mapping.explicit_timestamp() {
            reserved.push("timestamp");
        }

        let (param_args, path_expr, is_owned) =
            build_path_expr(&levels, &reserved, derive.ident.span());
        let path_arg = if is_owned {
            quote! { &#path_expr }
        } else {
            path_expr
        };

        let marker = marker_type(mapping.mapping_type());
        let (val_ty, conversion) = param_value_type(mapping.mapping_type());
        let data_expr = conversion.to_astarte_expr(&marker);

        let (timestamp_arg, send_call) = if mapping.explicit_timestamp() {
            (
                quote! { timestamp: astarte_device_sdk::Timestamp },
                quote! {
                    client
                        .send_individual_with_timestamp(
                            Self::INTERFACE_NAME,
                            #path_arg,
                            #data_expr,
                            timestamp,
                        )
                        .await
                },
            )
        } else {
            (
                quote! {},
                quote! {
                    client
                        .send_individual(Self::INTERFACE_NAME, #path_arg, #data_expr)
                        .await
                },
            )
        };

        let doc = format_doc(
            format!("Sends data to endpoint `{}`.", mapping.endpoint()),
            mapping.description(),
            mapping.doc(),
        );

        methods.push(quote! {
            #doc
            pub async fn #method_ident<C>(
                client: &C,
                #(#param_args,)*
                value: #val_ty,
                #timestamp_arg
            ) -> ::std::result::Result<(), astarte_device_sdk::error::AstarteError>
            where
                C: astarte_device_sdk::Client,
            {
                #send_call
            }
        });
    }

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();
    let ident = &derive.ident;

    Ok(quote! {
        impl #impl_generics #ident #ty_generics #where_clause {
            #(#methods)*
        }
    })
}

/// Generates `set_<endpoint>`, `get_<endpoint>`, and optional `unset_<endpoint>` methods on an
/// empty/unit struct for a device-owned properties interface.
pub(crate) fn quote_device_properties(
    derive: &AstarteInterfaceDerive,
    interface: &Properties,
) -> darling::Result<TokenStream> {
    ensure_empty_struct(derive, "device-owned properties")?;

    let mappings: Vec<_> = interface.iter_mappings().collect();
    let endpoints: Vec<_> = mappings.iter().map(|m| m.endpoint()).collect();
    let method_names = endpoint_method_names(&endpoints, derive.ident.span())?;

    let mut methods = Vec::with_capacity(mappings.len() * 2);
    for (mapping, base_name) in mappings.into_iter().zip(&method_names) {
        let levels: Vec<&Level<String>> = mapping.endpoint().iter().collect();

        // set_<name>
        let set_ident = format_ident!("set_{base_name}", span = derive.ident.span());
        let (set_params, set_path_expr, set_is_owned) =
            build_path_expr(&levels, &["client", "value", "self"], derive.ident.span());
        let set_path_arg = if set_is_owned {
            quote! { &#set_path_expr }
        } else {
            set_path_expr
        };

        let marker = marker_type(mapping.mapping_type());
        let (val_ty, conversion) = param_value_type(mapping.mapping_type());
        let data_expr = conversion.to_astarte_expr(&marker);

        let set_doc = format_doc(
            format!("Sets property at endpoint `{}`.", mapping.endpoint()),
            mapping.description(),
            mapping.doc(),
        );

        methods.push(quote! {
            #set_doc
            pub async fn #set_ident<C>(
                client: &C,
                #(#set_params,)*
                value: #val_ty,
            ) -> ::std::result::Result<(), astarte_device_sdk::error::AstarteError>
            where
                C: astarte_device_sdk::Client,
            {
                client
                    .set_property(Self::INTERFACE_NAME, #set_path_arg, #data_expr)
                    .await
            }
        });

        // unset_<name> (only when allow_unset is true)
        if mapping.allow_unset() {
            let unset_ident = format_ident!("unset_{base_name}", span = derive.ident.span());
            let (unset_params, unset_path_expr, unset_is_owned) =
                build_path_expr(&levels, &["client", "self"], derive.ident.span());
            let unset_path_arg = if unset_is_owned {
                quote! { &#unset_path_expr }
            } else {
                unset_path_expr
            };

            let unset_doc = format_doc(
                format!("Unsets property at endpoint `{}`.", mapping.endpoint()),
                mapping.description(),
                mapping.doc(),
            );

            methods.push(quote! {
                #unset_doc
                pub async fn #unset_ident<C>(
                    client: &C,
                    #(#unset_params,)*
                ) -> ::std::result::Result<(), astarte_device_sdk::error::AstarteError>
                where
                    C: astarte_device_sdk::Client,
                {
                    client
                        .unset_property(Self::INTERFACE_NAME, #unset_path_arg)
                        .await
                }
            });
        }
    }

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();
    let ident = &derive.ident;
    let getters = quote_property_getters(derive, interface)?;

    Ok(quote! {
        impl #impl_generics #ident #ty_generics #where_clause {
            #(#methods)*
        }

        #getters
    })
}

/// Generates typed `get_<endpoint>` methods via [`PropAccess`] for both device-owned
/// and server-owned `Properties` interfaces.
pub(crate) fn quote_property_getters(
    derive: &AstarteInterfaceDerive,
    interface: &Properties,
) -> darling::Result<TokenStream> {
    let mappings: Vec<_> = interface.iter_mappings().collect();
    let endpoints: Vec<_> = mappings.iter().map(|m| m.endpoint()).collect();
    let method_names = endpoint_method_names(&endpoints, derive.ident.span())?;

    let mut getters = Vec::with_capacity(mappings.len());
    for (mapping, base_name) in mappings.into_iter().zip(method_names) {
        let get_ident = format_ident!("get_{base_name}", span = derive.ident.span());
        let levels: Vec<&Level<String>> = mapping.endpoint().iter().collect();

        let (get_params, get_path_expr, get_is_owned) =
            build_path_expr(&levels, &["client", "self"], derive.ident.span());
        let get_path_arg = if get_is_owned {
            quote! { &#get_path_expr }
        } else {
            get_path_expr
        };

        let marker = marker_type(mapping.mapping_type());
        let ret_ty = return_value_type(mapping.mapping_type());
        let get_doc = format_doc(
            format!(
                "Reads the stored property at endpoint `{}` via [`PropAccess`](astarte_device_sdk::properties::PropAccess).",
                mapping.endpoint()
            ),
            mapping.description(),
            mapping.doc(),
        );

        getters.push(quote! {
            #get_doc
            pub async fn #get_ident<C>(
                client: &C,
                #(#get_params,)*
            ) -> ::std::result::Result<
                ::core::option::Option<#ret_ty>,
                astarte_device_sdk::error::AstarteError,
            >
            where
                C: astarte_device_sdk::properties::PropAccess,
            {
                astarte_device_sdk::__macro_support::get_property_typed::<#marker, #ret_ty, C>(
                    client,
                    Self::INTERFACE_NAME,
                    #get_path_arg,
                )
                .await
            }
        });
    }

    let (impl_generics, ty_generics, where_clause) = derive.generics.split_for_impl();
    let ident = &derive.ident;

    Ok(quote! {
        impl #impl_generics #ident #ty_generics #where_clause {
            #(#getters)*
        }
    })
}

fn ensure_empty_struct(derive: &AstarteInterfaceDerive, kind: &str) -> darling::Result<()> {
    let Some(struct_data) = derive.data.as_ref().take_struct() else {
        return Err(darling::Error::unsupported_shape_with_expected(
            "enum",
            &format!("{kind} interface requires an empty or unit struct"),
        )
        .with_span(&derive.ident));
    };

    if !struct_data.fields.is_empty() {
        return Err(darling::Error::custom(format!(
            "{kind} interface must be derived on an empty or unit struct (e.g. `struct {};`)",
            derive.ident
        ))
        .with_span(&derive.ident));
    }

    Ok(())
}
