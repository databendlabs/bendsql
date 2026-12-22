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

use std::cell::OnceCell;
use std::marker::PhantomData;

use databend_common_ast::ast::Statement;
use tokio_stream::StreamExt;

use super::{replace_query_fields_placeholder, Connection, FromRow};
use crate::params::parse_statement;
use crate::placeholder::Bindings;
use crate::{Params, Result, Row, RowIterator, RowStatsIterator};

struct BoundStatement {
    sql: String,
    params: Option<Params>,
    parsed: OnceCell<Option<Statement>>,
}

impl BoundStatement {
    fn new(sql: &str) -> Self {
        Self {
            sql: sql.to_owned(),
            params: None,
            parsed: OnceCell::new(),
        }
    }

    fn expand_fields(&mut self, names: &[&str]) -> Result<()> {
        self.sql = replace_query_fields_placeholder(&self.sql, names)?;
        // Placeholder spans in the cached AST refer to the original SQL.
        self.parsed.take();
        Ok(())
    }

    fn ast(&self) -> Option<&Statement> {
        self.parsed
            .get_or_init(|| parse_statement(&self.sql))
            .as_ref()
    }

    fn resolve(self, server_side: bool) -> Result<(String, Option<serde_json::Value>)> {
        let Some(params) = &self.params else {
            return Ok((self.sql, None));
        };
        let ast = self.ast();
        // Newer servers can bind syntax that our local parser doesn't recognize.
        if server_side && ast.is_none() {
            return Ok((self.sql, Some(params.to_json_value())));
        }
        let bindings = Bindings::new(ast, params)?;
        if server_side && !bindings.has_dollar_positions {
            Ok((self.sql, Some(params.to_json_value())))
        } else {
            Ok((bindings.render(&self.sql)?, None))
        }
    }
}

fn statement_is_dml(statement: Option<&Statement>) -> bool {
    match statement {
        Some(Statement::StatementWithSettings { stmt, .. }) => statement_is_dml(Some(stmt)),
        Some(
            Statement::Insert(_)
            | Statement::InsertMultiTable(_)
            | Statement::Replace(_)
            | Statement::MergeInto(_)
            | Statement::Delete(_)
            | Statement::Update(_)
            | Statement::CopyIntoTable(_),
        ) => true,
        _ => false,
    }
}

/// A query created by [`Connection::query`] or [`Connection::query_as`].
#[must_use = "the query does not run until you await first(), all() or iter()"]
pub struct QueryBuilder<'a, T = Row> {
    connection: &'a Connection,
    statement: BoundStatement,
    expand_fields: bool,
    marker: PhantomData<fn() -> T>,
}

impl<'a> QueryBuilder<'a> {
    pub(super) fn new(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            statement: BoundStatement::new(sql),
            expand_fields: false,
            marker: PhantomData,
        }
    }

    pub fn is_dml(&self) -> bool {
        statement_is_dml(self.statement.ast())
    }

    /// Returns untyped rows interleaved with server progress updates.
    pub async fn iter_with_stats(self) -> Result<RowStatsIterator> {
        self.rows_with_stats().await
    }
}

impl<'a, T: FromRow> QueryBuilder<'a, T> {
    pub(super) fn typed(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            statement: BoundStatement::new(sql),
            expand_fields: sql.contains("?fields"),
            marker: PhantomData,
        }
    }

    pub fn bind<P: Into<Params> + Send>(mut self, params: P) -> Self {
        self.statement.params = Some(params.into());
        self
    }

    async fn rows_with_stats(mut self) -> Result<RowStatsIterator> {
        if self.expand_fields {
            self.statement.expand_fields(&T::query_field_names())?;
        }
        let conn = &self.connection.inner;
        let (sql, params) = self.statement.resolve(conn.supports_server_side_params())?;
        conn.query_iter_ext(&sql, params).await
    }

    /// Streams rows, decoding each row only when polled.
    pub async fn iter(self) -> Result<RowIterator<T>> {
        Ok(self.rows_with_stats().await?.filter_rows().into_typed())
    }

    /// Returns the first row, or `None` if the result is empty.
    ///
    /// Drops the remaining result without waiting for the query to finish.
    /// To detect errors after the first row, use [`Self::all`] or consume
    /// [`Self::iter`] to completion.
    pub async fn first(self) -> Result<Option<T>> {
        self.iter().await?.next().await.transpose()
    }

    /// Collects all rows, returning the first execution or conversion error.
    pub async fn all(self) -> Result<Vec<T>> {
        self.iter().await?.collect().await
    }
}

/// A statement created by [`Connection::exec`].
#[must_use = "the statement does not run unless awaited"]
pub struct ExecBuilder<'a> {
    connection: &'a Connection,
    statement: BoundStatement,
}

impl<'a> ExecBuilder<'a> {
    pub(super) fn new(connection: &'a Connection, sql: &str) -> Self {
        Self {
            connection,
            statement: BoundStatement::new(sql),
        }
    }

    pub fn bind<P: Into<Params> + Send>(mut self, params: P) -> Self {
        self.statement.params = Some(params.into());
        self
    }

    pub async fn execute(self) -> Result<i64> {
        let conn = &self.connection.inner;
        let (sql, params) = self.statement.resolve(conn.supports_server_side_params())?;
        conn.exec(&sql, params).await
    }
}

impl<'a> std::future::IntoFuture for ExecBuilder<'a> {
    type Output = Result<i64>;
    type IntoFuture =
        std::pin::Pin<Box<dyn std::future::Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statement_is_dml() {
        let insert = parse_statement("INSERT INTO t VALUES (1)");
        let update = parse_statement("SETTINGS(max_threads = 1) UPDATE t SET a = 1");
        let query = parse_statement("SELECT * FROM t");

        assert!(statement_is_dml(insert.as_ref()));
        assert!(statement_is_dml(update.as_ref()));
        assert!(!statement_is_dml(query.as_ref()));
    }

    #[test]
    fn expansion_invalidates_cached_placeholder_spans() {
        let mut stmt = BoundStatement::new("SELECT ?fields FROM t WHERE id = ?");
        let _ = stmt.ast();
        stmt.expand_fields(&["a", "long name"]).unwrap();
        stmt.params = Some((42,).into());
        assert_eq!(
            stmt.resolve(false).unwrap().0,
            "SELECT `a`, `long name` FROM t WHERE id = 42"
        );
    }

    #[test]
    fn stage_columns_survive_empty_and_named_bindings() {
        for server_side in [false, true] {
            for sql in [
                "SELECT $1, $2 FROM @s",
                "COPY INTO t FROM (SELECT $1 FROM @s)",
            ] {
                for params in [crate::params![], Params::named(Default::default())] {
                    assert_eq!(params.replace(sql).unwrap(), sql);
                    let mut stmt = BoundStatement::new(sql);
                    stmt.params = Some(params);
                    assert_eq!(stmt.resolve(server_side).unwrap(), (sql.to_owned(), None));
                }
            }
            let sql = "SELECT $1 FROM @s WHERE $1 > :min";
            let expected = "SELECT $1 FROM @s WHERE $1 > 3";
            let params = crate::params! {min => 3};
            assert_eq!(params.replace(sql).unwrap(), expected);
            let mut stmt = BoundStatement::new(sql);
            stmt.params = Some(params);
            assert_eq!(
                stmt.resolve(server_side).unwrap(),
                (expected.to_owned(), None)
            );
        }
    }

    #[test]
    fn binding_rejects_partial_unused_and_mixed_parameters() {
        for server_side in [false, true] {
            for (sql, params) in [
                ("SELECT ?", Params::default()),
                ("SELECT ?, ?", crate::params![1]),
                ("SELECT ?", crate::params![1, 2]),
                ("SELECT 1", crate::params![1]),
                ("SELECT :a, :b", crate::params! {a => 1}),
                ("SELECT :a", crate::params! {a => 1, b => 2}),
                ("SELECT :a", crate::params![1]),
                ("SELECT ?", crate::params! {a => 1}),
                ("SELECT $2", crate::params![1]),
                ("SELECT $2", crate::params![1, 2]),
                ("SELECT ?, $1", crate::params!["longer than a placeholder"]),
                ("SELECT :a, ?", crate::params! {a => 1}),
                ("SELECT $1, :a", crate::params![1]),
            ] {
                let mut stmt = BoundStatement::new(sql);
                assert!(stmt.ast().is_some(), "{sql}");
                assert_eq!(params.replace(sql).unwrap_err().sql_state(), "22023");
                stmt.params = Some(params);
                assert_eq!(
                    stmt.resolve(server_side).unwrap_err().sql_state(),
                    "22023",
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn unparsed_sql_requires_native_binding_only_when_bound() {
        let sql = "SELECT (";
        let bound = || {
            let mut stmt = BoundStatement::new(sql);
            stmt.params = Some((42,).into());
            stmt
        };
        assert_eq!(bound().resolve(false).unwrap_err().sql_state(), "22023");
        assert_eq!(
            bound().resolve(true).unwrap(),
            (sql.into(), Some(serde_json::json!([42])))
        );
        assert_eq!(
            BoundStatement::new(sql).resolve(false).unwrap(),
            (sql.into(), None)
        );
    }

    #[test]
    fn binding_uses_server_params_except_for_dollar_positions() {
        for server_side in [false, true] {
            for (placeholder, params) in [
                ("?", crate::params![42]),
                ("$1", crate::params![42]),
                (":min", crate::params! {min => 42}),
            ] {
                let sql = format!("SELECT array_filter(a, x -> x > {placeholder}) FROM t");
                let expected = if server_side && placeholder != "$1" {
                    (sql.clone(), Some(params.to_json_value()))
                } else {
                    (
                        "SELECT array_filter(a, x -> x > 42) FROM t".to_owned(),
                        None,
                    )
                };
                let mut stmt = BoundStatement::new(&sql);
                stmt.params = Some(params);
                assert_eq!(stmt.resolve(server_side).unwrap(), expected);
            }
        }
        for (sql, server_side, expected_sql, expected_params) in [
            ("SELECT ?", true, "SELECT ?", Some(serde_json::json!([42]))),
            ("SELECT ?", false, "SELECT 42", None),
            ("SELECT $1", true, "SELECT 42", None),
        ] {
            let mut stmt = BoundStatement::new(sql);
            stmt.params = Some((42,).into());
            assert_eq!(
                stmt.resolve(server_side).unwrap(),
                (expected_sql.to_owned(), expected_params)
            );
        }
    }
}
