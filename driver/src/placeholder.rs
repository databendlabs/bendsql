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

use std::collections::HashSet;

use databend_common_ast::ast::{
    ColumnID, ColumnPosition, ColumnRef, Expr, Identifier, IdentifierType, Statement,
};
use databend_common_ast::Range;
use derive_visitor::{Drive, Visitor};

use crate::params::json_value_to_sql_string;
use crate::{Error, Params, Result};

#[derive(Default, Visitor)]
#[visitor(Expr(enter), Identifier(enter), ColumnRef(enter))]
struct PlaceholderVisitor {
    placeholders: Vec<Range>,
    column_positions: Vec<(usize, Range)>,
    names: Vec<(String, Range)>,
}

impl PlaceholderVisitor {
    fn enter_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Hole {
                name,
                span: Some(range),
            } => self.names.push((name.clone(), *range)),
            Expr::Placeholder { span: Some(range) } => self.placeholders.push(*range),
            _ => {}
        }
    }

    fn enter_identifier(&mut self, ident: &Identifier) {
        if let (IdentifierType::Hole, Some(range)) = (ident.ident_type, ident.span) {
            self.names.push((ident.name.clone(), range));
        }
    }

    fn enter_column_ref(&mut self, r: &ColumnRef) {
        if let ColumnID::Position(ColumnPosition {
            span: Some(range),
            pos,
            ..
        }) = r.column
        {
            self.column_positions.push((pos, range));
        }
    }
}

/// References into one parameter set, paired with spans in the original SQL.
pub(crate) struct Bindings<'a> {
    values: Vec<(Range, &'a serde_json::Value)>,
    pub(crate) has_dollar_positions: bool,
}

impl<'a> Bindings<'a> {
    pub(crate) fn new(statement: Option<&Statement>, params: &'a Params) -> Result<Self> {
        let statement = statement.ok_or_else(|| {
            Error::bad_argument("Cannot parse SQL for client-side parameter binding")
        })?;
        let mut visitor = PlaceholderVisitor::default();
        statement.drive(&mut visitor);
        // An ambiguous lambda is visited both as a function argument and as
        // a lambda. Count each source span once, not each AST occurrence.
        visitor.placeholders.sort_unstable();
        visitor.placeholders.dedup();
        visitor.names.sort_unstable_by_key(|(_, span)| *span);
        visitor.names.dedup_by_key(|(_, span)| *span);
        visitor
            .column_positions
            .sort_unstable_by_key(|(_, span)| *span);
        visitor.column_positions.dedup_by_key(|(_, span)| *span);
        let PlaceholderVisitor {
            placeholders,
            mut column_positions,
            names,
        } = visitor;
        // $N can also name a stage column. Keep those spans out of binding
        // unless positional values were supplied, but always render locally.
        let has_dollar_positions = !column_positions.is_empty();
        if !params.has_positional_values() {
            column_positions.clear();
        }
        let bind_dollars = !column_positions.is_empty();
        if (!names.is_empty() && (!placeholders.is_empty() || bind_dollars))
            || (bind_dollars && !placeholders.is_empty())
        {
            return Err(Error::bad_argument(
                "Cannot mix ?, $n and :name placeholders",
            ));
        }

        let mut bindings = Vec::new();
        let used = if !names.is_empty() {
            let mut used = HashSet::new();
            for (name, range) in names {
                let value = params
                    .get_by_name(&name)
                    .ok_or_else(|| Error::bad_argument(format!("Missing parameter :{name}")))?;
                used.insert(name);
                bindings.push((range, value));
            }
            used.len()
        } else {
            let mut positions = HashSet::new();
            for (index, range) in column_positions.into_iter().chain(
                placeholders
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (i + 1, r)),
            ) {
                let value = params.get_by_index(index).ok_or_else(|| {
                    Error::bad_argument(format!("Missing positional parameter {index}"))
                })?;
                if bind_dollars {
                    positions.insert(index);
                }
                bindings.push((range, value));
            }
            if bind_dollars {
                positions.len()
            } else {
                bindings.len()
            }
        };
        if used != params.len() {
            return Err(Error::bad_argument(format!(
                "Expected {used} parameters, got {}",
                params.len()
            )));
        }
        Ok(Self {
            values: bindings,
            has_dollar_positions,
        })
    }

    pub(crate) fn render(self, sql: &str) -> Result<String> {
        // Only one binding style is active, already in source order.
        let mut result = String::with_capacity(sql.len());
        let mut offset = 0;
        for (range, value) in self.values {
            let start = range.start as usize;
            let end = range.end as usize;
            if offset > start || sql.get(start..end).is_none() {
                return Err(Error::bad_argument("Invalid parameter span"));
            }
            result.push_str(&sql[offset..start]);
            result.push_str(&json_value_to_sql_string(value));
            offset = end;
        }
        result.push_str(&sql[offset..]);
        Ok(result)
    }
}
