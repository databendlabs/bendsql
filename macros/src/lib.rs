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

use proc_macro::TokenStream;

mod row;

/// Derives `databend_driver::FromRow`, which reads a query result row by position.
#[proc_macro_derive(FromRow, attributes(row))]
pub fn derive_from_row(input: TokenStream) -> TokenStream {
    row::derive_from_row(input)
}

/// Derives `databend_driver::ToRow`, which writes a struct with `Connection::insert`.
#[proc_macro_derive(ToRow, attributes(row))]
pub fn derive_to_row(input: TokenStream) -> TokenStream {
    row::derive_to_row(input)
}
