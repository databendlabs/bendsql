// Copyright 2021 Datafuse Labs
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

//! `#[derive(FromRow)]` and `#[derive(ToRow)]`.
//!
//! Both derives share the `#[row(...)]` field attribute and its parser. Each
//! derive accepts every option, so a struct can derive both, and only acts on
//! the options that affect it.

use proc_macro::TokenStream;
use quote::{quote, quote_spanned};
use syn::ext::IdentExt;
use syn::{spanned::Spanned, Data, DeriveInput, Field, Fields, LitStr};

pub fn derive_from_row(input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as DeriveInput);
    expand_from_row(&item).unwrap_or_else(|err| err.into_compile_error().into())
}

pub fn derive_to_row(input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as DeriveInput);
    expand_to_row(&item).unwrap_or_else(|err| err.into_compile_error().into())
}

fn expand_from_row(item: &DeriveInput) -> syn::Result<TokenStream> {
    let fields = parse_fields(item, "FromRow")?;
    let struct_name = &item.ident;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    // Result columns are matched by position: the k-th column is read into the
    // k-th field that is not `skip_read`. `?fields` lists the same fields in the
    // same order, so `SELECT ?fields` always lines up.
    let mut read_index = 0usize;
    // Struct literal fields are evaluated in source order, which keeps the
    // shared column iterator aligned with these positions.
    let field_values = fields
        .iter()
        .map(|(field, options)| {
            let field_name = &field.ident;
            if options.skip_read {
                return quote_spanned! {field.span() =>
                    #field_name: ::core::default::Default::default(),
                };
            }
            let index = read_index;
            read_index += 1;
            let column_name = &options.column_name;
            let field_type = &field.ty;
            quote_spanned! {field.span() =>
                #field_name: ::databend_driver::_macro_internal::decode_field::<#field_type>(
                    &schema, &mut values, #index, #column_name,
                )?,
            }
        })
        .collect::<Vec<_>>();
    let query_field_names = fields
        .iter()
        .filter(|(_, options)| !options.skip_read)
        .map(|(_, options)| &options.column_name);
    let read_values = if read_index > 0 {
        quote! {
            let schema = row.schema();
            let mut values = row.into_iter();
        }
    } else {
        quote! { let _ = row; }
    };

    Ok(quote! {
        impl #impl_generics ::databend_driver::FromRow for #struct_name #ty_generics #where_clause {
            fn query_field_names() -> ::std::vec::Vec<&'static str> {
                ::std::vec![#(#query_field_names),*]
            }

            fn from_row(row: ::databend_driver::Row) -> ::databend_driver::Result<Self> {
                #read_values
                ::core::result::Result::Ok(Self { #(#field_values)* })
            }
        }

        // Keeps `row.try_into()` and `RowIterator::try_collect` working.
        impl #impl_generics ::core::convert::TryFrom<::databend_driver::Row>
            for #struct_name #ty_generics #where_clause
        {
            type Error = ::databend_driver::Error;

            fn try_from(row: ::databend_driver::Row) -> ::databend_driver::Result<Self> {
                <Self as ::databend_driver::FromRow>::from_row(row)
            }
        }
    }
    .into())
}

fn expand_to_row(item: &DeriveInput) -> syn::Result<TokenStream> {
    let fields = parse_fields(item, "ToRow")?;
    let struct_name = &item.ident;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    let write_fields = fields
        .iter()
        .filter(|(_, options)| !options.skip_write)
        .collect::<Vec<_>>();
    let insert_field_names = write_fields.iter().map(|(_, options)| &options.column_name);
    let values = write_fields.iter().map(|(field, _)| {
        let field_name = &field.ident;
        quote_spanned! {field.span() => (&self.#field_name).into() }
    });

    Ok(quote! {
        impl #impl_generics ::databend_driver::ToRow for #struct_name #ty_generics #where_clause {
            fn insert_field_names() -> ::std::vec::Vec<&'static str> {
                ::std::vec![#(#insert_field_names),*]
            }

            fn to_values(&self) -> ::std::vec::Vec<::databend_driver::Value> {
                ::std::vec![#(#values),*]
            }
        }
    }
    .into())
}

fn parse_fields<'a>(
    item: &'a DeriveInput,
    derive: &str,
) -> syn::Result<Vec<(&'a Field, FieldOptions)>> {
    if let Some(attr) = item.attrs.iter().find(|attr| attr.path().is_ident("row")) {
        return Err(syn::Error::new_spanned(
            attr,
            "`#[row(...)]` is only supported on fields",
        ));
    }
    let Data::Struct(data) = &item.data else {
        return Err(syn::Error::new(
            item.ident.span(),
            format!("{derive} requires a struct"),
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            item.ident.span(),
            format!("{derive} requires named fields"),
        ));
    };
    fields
        .named
        .iter()
        .map(|field| Ok((field, FieldOptions::parse(field)?)))
        .collect()
}

struct FieldOptions {
    /// The column name used by `?fields` and generated inserts.
    column_name: LitStr,
    /// Not read from results and initialized with `Default`.
    skip_read: bool,
    /// Not written by `insert`.
    skip_write: bool,
}

impl FieldOptions {
    fn parse(field: &Field) -> syn::Result<Self> {
        let mut rename = None;
        let mut skip_read = false;
        let mut skip_write = false;
        for attr in field
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("row"))
        {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("rename") {
                    if rename.is_some() {
                        return Err(meta.error("duplicate `rename`"));
                    }
                    let name: LitStr = meta.value()?.parse()?;
                    if name.value().is_empty() {
                        return Err(syn::Error::new(name.span(), "column name cannot be empty"));
                    }
                    rename = Some(name);
                    return Ok(());
                }
                let (read, write) = if meta.path.is_ident("skip") {
                    (true, true)
                } else if meta.path.is_ident("skip_read") {
                    (true, false)
                } else if meta.path.is_ident("skip_write") {
                    (false, true)
                } else {
                    return Err(meta.error(
                        "expected `rename`, `skip`, `skip_read` or `skip_write` on a field",
                    ));
                };
                if (read && skip_read) || (write && skip_write) {
                    return Err(meta.error("duplicate skip option"));
                }
                skip_read |= read;
                skip_write |= write;
                Ok(())
            })?;
        }

        let ident = field.ident.as_ref().expect("named field");
        Ok(Self {
            column_name: rename
                .unwrap_or_else(|| LitStr::new(&ident.unraw().to_string(), ident.span())),
            skip_read,
            skip_write,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    fn options(field: Field) -> syn::Result<FieldOptions> {
        FieldOptions::parse(&field)
    }

    #[test]
    fn parses_field_options() {
        let parsed = options(parse_quote! {
            #[row(rename = r"skip_write_flag", skip_read)]
            value: String
        })
        .unwrap();
        assert_eq!(parsed.column_name.value(), "skip_write_flag");
        assert!(parsed.skip_read && !parsed.skip_write);

        let parsed = options(parse_quote! { #[row(skip)] r#type: String }).unwrap();
        assert_eq!(parsed.column_name.value(), "type");
        assert!(parsed.skip_read && parsed.skip_write);

        let parsed = options(parse_quote! { #[row(skip_read)] #[row(skip_write)] v: i32 }).unwrap();
        assert!(parsed.skip_read && parsed.skip_write);
    }

    #[test]
    fn rejects_invalid_attributes() {
        for field in [
            parse_quote! { #[row(unknown)] value: String },
            parse_quote! { #[row(skip_serializing)] value: String },
            parse_quote! { #[row(rename = unknown)] value: String },
            parse_quote! { #[row(rename = "")] value: String },
            parse_quote! { #[row(rename = "a", rename = "b")] value: String },
            parse_quote! { #[row(skip, skip_read)] value: String },
            parse_quote! { #[row(skip_write)] #[row(skip_write)] value: String },
        ] {
            assert!(options(field).is_err());
        }

        let item: DeriveInput = parse_quote! { #[row(rename = "t")] struct Row { id: i32 } };
        assert!(parse_fields(&item, "FromRow").is_err());
        let item: DeriveInput = parse_quote! { struct Row(i32); };
        assert!(parse_fields(&item, "FromRow").is_err());
        let item: DeriveInput = parse_quote! { enum Row { A } };
        assert!(parse_fields(&item, "ToRow").is_err());
    }
}
