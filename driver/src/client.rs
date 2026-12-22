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

mod query;
pub use query::{ExecBuilder, QueryBuilder};

use log::error;
use once_cell::sync::Lazy;
use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;
use url::Url;

use crate::{ConnectionInfo, Params, Reader, RowStatsIterator};

use databend_client::{is_cloud_webapi_host, PresignedResponse};
use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::parser::token::TokenKind;
use databend_common_ast::parser::{parse_table_ref, tokenize_sql, Dialect};
use databend_driver_core::error::{Error, Result};
use databend_driver_core::rows::{Row, ServerStats};
use databend_driver_core::value::Value;

use crate::rest_api::RestAPIConnection;

static VERSION: Lazy<String> = Lazy::new(|| {
    let version = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
    version.to_string()
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadMethod {
    Stage,
    Streaming,
}

impl FromStr for LoadMethod {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "stage" => Ok(LoadMethod::Stage),
            "streaming" => Ok(LoadMethod::Streaming),
            _ => Err(Error::bad_argument(format!("invalid load method: {s}"))),
        }
    }
}

#[derive(Clone)]
pub struct Client {
    dsn: String,
    name: String,
}

pub struct Connection {
    inner: RestAPIConnection,
}

impl Client {
    pub fn new(dsn: impl Into<String>) -> Self {
        let name = format!("databend-driver-rust/{}", VERSION.as_str());
        Self {
            dsn: dsn.into(),
            name,
        }
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    pub async fn get_conn(&self) -> Result<Connection> {
        let u =
            Url::parse(&self.dsn).map_err(|e| Error::bad_argument(format!("invalid DSN: {e}")))?;
        let has_org = u.query_pairs().any(|(key, _)| key == "org");
        if !has_org
            && (u.query_pairs().any(|(key, _)| key == "cloud_api_token")
                || u.host_str().is_some_and(is_cloud_webapi_host))
        {
            return Err(Error::bad_argument(
                "Cloud WebAPI requires org (Organization ID); cloud_api_token alone does not select Cloud mode",
            ));
        }
        match u.scheme() {
            "databend" | "databend+http" | "databend+https" => {
                let conn = RestAPIConnection::try_create(&self.dsn, self.name.clone()).await?;
                Ok(Connection { inner: conn })
            }
            _ => Err(Error::bad_argument(format!(
                "Unsupported scheme: {}",
                u.scheme()
            ))),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Err(e) = self.inner.close_with_spawn() {
            error!("fail to close connection: {}", e);
        }
    }
}

impl Connection {
    pub async fn info(&self) -> ConnectionInfo {
        self.inner.info().await
    }
    pub async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    pub fn last_query_id(&self) -> Option<String> {
        self.inner.last_query_id()
    }

    pub async fn version(&self) -> Result<String> {
        self.inner.version().await
    }

    pub fn format_sql<P: Into<Params> + Send>(&self, sql: &str, params: P) -> Result<String> {
        let params = params.into();
        params.replace(sql)
    }

    /// Kill a query by ID. Queries started by this connection are cancelled
    /// through their own query session; any other ID runs `KILL QUERY`, which
    /// lets users kill their own queries and SUPER kill anyone's.
    pub async fn kill_query(&self, query_id: &str) -> Result<()> {
        self.inner.kill_query(query_id).await
    }

    pub fn query(&self, sql: &str) -> QueryBuilder<'_> {
        QueryBuilder::new(self, sql)
    }

    pub fn exec(&self, sql: &str) -> ExecBuilder<'_> {
        ExecBuilder::new(self, sql)
    }

    /// Get presigned url for a given operation and stage location.
    /// The operation can be "UPLOAD" or "DOWNLOAD".
    pub async fn get_presigned_url(
        &self,
        operation: &str,
        stage: &str,
    ) -> Result<PresignedResponse> {
        self.inner.get_presigned_url(operation, stage).await
    }

    pub async fn upload_to_stage(&self, stage: &str, data: Reader, size: u64) -> Result<()> {
        self.inner.upload_to_stage(stage, data, size).await
    }

    pub async fn load_data(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        self.inner.load_data(sql, data, size, method).await
    }

    pub async fn load_file(&self, sql: &str, fp: &Path, method: LoadMethod) -> Result<ServerStats> {
        self.inner.load_file(sql, fp, method).await
    }

    pub async fn load_file_with_options(
        &self,
        sql: &str,
        fp: &Path,
        file_format_options: Option<BTreeMap<&str, &str>>,
        copy_options: Option<BTreeMap<&str, &str>>,
    ) -> Result<ServerStats> {
        self.inner
            .load_file_with_options(sql, fp, file_format_options, copy_options)
            .await
    }

    pub async fn stream_load(
        &self,
        sql: &str,
        data: Vec<Vec<&str>>,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        self.inner.stream_load(sql, data, method).await
    }

    pub fn set_warehouse(&self, warehouse: &str) -> Result<()> {
        self.inner.set_warehouse(warehouse)
    }

    pub fn set_database(&self, database: &str) -> Result<()> {
        self.inner.set_database(database)
    }

    pub fn set_role(&self, role: &str) -> Result<()> {
        self.inner.set_role(role)
    }

    pub fn set_session(&self, key: &str, value: &str) -> Result<()> {
        self.inner.set_session(key, value)
    }

    // PUT file://<path_to_file>/<filename> internalStage|externalStage
    pub async fn put_files(&self, local_file: &str, stage: &str) -> Result<RowStatsIterator> {
        self.inner.put_files(local_file, stage).await
    }

    pub async fn get_files(&self, stage: &str, local_file: &str) -> Result<RowStatsIterator> {
        self.inner.get_files(stage, local_file).await
    }

    /// Builds a typed query. Use `?fields` to select the columns in read order.
    /// Choose [`QueryBuilder::first`], [`QueryBuilder::all`] or [`QueryBuilder::iter`]
    /// to execute it.
    pub fn query_as<T>(&self, sql: &str) -> QueryBuilder<'_, T>
    where
        T: FromRow,
    {
        QueryBuilder::typed(self, sql)
    }

    /// Builds a typed insert locally. Only [`InsertCursor::end`] sends SQL to the server.
    ///
    /// `table_name` is written into the generated `INSERT` as is, so it may be
    /// qualified (`db.table` or `catalog.db.table`) and quoted with backticks
    /// (`` `My Table` ``) or, in the default SQL dialect, double quotes. Anything
    /// that is not such a name, such as extra SQL or comments, is rejected with
    /// SQLSTATE `22023`. Values are always bound as parameters.
    pub fn insert<T>(&self, table_name: &str) -> Result<InsertCursor<'_, T>>
    where
        T: ToRow,
    {
        validate_table_name(table_name)?;
        let field_names = T::insert_field_names();
        if field_names.is_empty() {
            return Err(Error::bad_argument(format!(
                "cannot insert `{}`: every field is marked `skip_write` or `skip`",
                std::any::type_name::<T>()
            )));
        }
        Ok(InsertCursor::new(self, table_name.to_string(), field_names))
    }
}

/// Buffers rows for `Connection::insert`. Nothing is written until `end()` is
/// awaited; dropping the cursor discards the buffered rows.
#[must_use = "rows are only written when `end()` is awaited"]
pub struct InsertCursor<'a, T> {
    connection: &'a Connection,
    table_name: String,
    field_names: Vec<&'static str>,
    rows: Vec<Vec<Value>>,
    _phantom: std::marker::PhantomData<fn(&T)>,
}

impl<'a, T> InsertCursor<'a, T>
where
    T: ToRow,
{
    fn new(connection: &'a Connection, table_name: String, field_names: Vec<&'static str>) -> Self {
        Self {
            connection,
            table_name,
            field_names,
            rows: Vec::new(),
            _phantom: std::marker::PhantomData,
        }
    }

    /// Buffer a row for insertion. Non-finite floats bind as strings, even in nested values.
    pub async fn write(&mut self, row: &T) -> Result<()> {
        let values = row.to_values();
        if values.len() != self.field_names.len() {
            return Err(Error::bad_argument(format!(
                "expected {} values for ORM insert, got {}",
                self.field_names.len(),
                values.len()
            )));
        }
        self.rows.push(values);
        Ok(())
    }

    pub async fn end(self) -> Result<i64> {
        if self.rows.is_empty() {
            return Ok(0);
        }
        let connection = self.connection;
        // Insert the fields that are not `skip_write`, in declaration order.
        let field_list = quote_orm_columns(&self.field_names);
        let placeholder_list = (0..self.field_names.len())
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(", ");

        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            self.table_name, field_list, placeholder_list
        );

        let mut total_inserted = 0;
        for values in self.rows {
            let json_values: Vec<serde_json::Value> =
                values.into_iter().map(|v| v.to_json_value()).collect();
            let params = Params::positional(json_values);
            let inserted = connection.exec(&sql).bind(params).await?;
            total_inserted += inserted;
        }

        Ok(total_inserted)
    }
}

// Field names are logical result labels. Quote them only when generating SQL.
fn quote_orm_columns(field_names: &[&str]) -> String {
    field_names
        .iter()
        .map(|name| QuotedIdent(name, '`').to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Expands each `?fields` placeholder into the quoted column list.
///
/// Only a `?` token immediately followed by the word `fields` is expanded, so
/// text inside string literals, quoted identifiers and comments is left alone.
/// Value placeholders (`?`) are kept for parameter binding, which runs after
/// this expansion on either the client or the server.
fn replace_query_fields_placeholder(sql: &str, field_names: &[&str]) -> Result<String> {
    if !sql.contains("?fields") {
        return Ok(sql.to_owned());
    }
    let tokens = tokenize_sql(sql)
        .map_err(|e| Error::bad_argument(format!("cannot expand ?fields in SQL: {e:?}")))?;
    let columns = quote_orm_columns(field_names);
    let mut expanded = sql.to_owned();
    // Replace from the end so earlier byte offsets stay valid.
    for pair in tokens.windows(2).rev() {
        let (mark, word) = (&pair[0], &pair[1]);
        if mark.kind == TokenKind::Placeholder
            && word.text() == "fields"
            && mark.span.end == word.span.start
        {
            if field_names.is_empty() {
                return Err(Error::bad_argument(
                    "`?fields` has no columns to expand: every field is marked `skip_read` or `skip`",
                ));
            }
            expanded.replace_range(mark.span.start as usize..word.span.end as usize, &columns);
        }
    }
    Ok(expanded)
}

/// Checks that `table` is a table name and nothing else, because it is written
/// into the generated `INSERT` as is.
///
/// Accepts one to three names separated by `.` (`table`, `db.table` or
/// `catalog.db.table`). Use the same dialect as parameter binding so both
/// backticks and double quotes are available before the first query.
fn validate_table_name(table: &str) -> Result<()> {
    let invalid = || {
        Error::bad_argument(format!(
            "invalid table name {table:?}: expected `table`, `db.table` or `catalog.db.table`"
        ))
    };
    let name = parse_table_ref(table, Dialect::PostgreSQL).map_err(|_| invalid())?;
    // The parser skips comments. Only whitespace and the separating dot may
    // occur outside the static identifiers in the original SQL fragment.
    let mut end = 0;
    for ident in [name.catalog, name.database, Some(name.table)]
        .into_iter()
        .flatten()
    {
        let span = ident.span.ok_or_else(invalid)?;
        let separator = if end == 0 { "" } else { "." };
        if ident.is_hole()
            || ident.is_variable()
            || table[end..span.start as usize].trim() != separator
        {
            return Err(invalid());
        }
        end = span.end as usize;
    }
    if !table[end..].trim().is_empty() {
        return Err(invalid());
    }
    Ok(())
}

impl FromRow for Row {
    fn query_field_names() -> Vec<&'static str> {
        Vec::new()
    }

    fn from_row(row: Row) -> Result<Self> {
        Ok(row)
    }
}

/// A type that can be read from a query result row, used by `Connection::query_as`.
///
/// Derive it with `#[derive(FromRow)]`. The derive reads result columns by
/// position: column k is read into the k-th field that is not marked
/// `#[row(skip_read)]` or `#[row(skip)]`. Extra result columns are ignored
/// and skipped fields are initialized with `Default`. `rename` affects the
/// generated projection, not decoding. The derive also implements `TryFrom<Row>`.
///
/// ```
/// use databend_driver::{FromRow, ToRow};
///
/// #[derive(FromRow, ToRow)]
/// struct Book {
///     title: String,
///     #[row(rename = "publication_year")]
///     year: i32,
/// }
///
/// assert_eq!(<Book as FromRow>::query_field_names(), ["title", "publication_year"]);
/// ```
pub trait FromRow: Sized {
    /// Columns that `?fields` expands to, in the order `from_row` reads them.
    fn query_field_names() -> Vec<&'static str>;

    /// Reads one result row.
    fn from_row(row: Row) -> Result<Self>;
}

/// A type that can be written with `Connection::insert`.
///
/// Derive it with `#[derive(ToRow)]`. Fields marked `#[row(skip_write)]` or
/// `#[row(skip)]` are not written. A type that only derives `FromRow` cannot be
/// inserted:
///
/// ```compile_fail
/// use databend_driver::{FromRow, ToRow};
///
/// #[derive(FromRow)]
/// struct BookView { title: String }
///
/// fn require_insertable<T: ToRow>() {}
/// require_insertable::<BookView>();
/// ```
pub trait ToRow {
    /// Columns to write, in the order in which `to_values` returns their values.
    fn insert_field_names() -> Vec<&'static str>;

    /// The values to write for this row.
    fn to_values(&self) -> Vec<Value>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orm_quoted_columns_work_with_client_side_binding() {
        let fields = ["User ID", "有`?`号"];
        let sql = format!(
            "INSERT INTO t ({}) VALUES (?, ?)",
            quote_orm_columns(&fields)
        );
        assert_eq!(
            Params::from((1, 7)).replace(&sql).unwrap(),
            "INSERT INTO t (`User ID`, `有``?``号`) VALUES (1, 7)"
        );
        let sql = replace_query_fields_placeholder("SELECT ?fields FROM t WHERE id = ?", &fields)
            .unwrap();
        assert_eq!(
            Params::from((7,)).replace(&sql).unwrap(),
            "SELECT `User ID`, `有``?``号` FROM t WHERE id = 7"
        );
    }

    #[test]
    fn orm_expands_only_fields_placeholder_tokens() {
        let expand = |sql| replace_query_fields_placeholder(sql, &["a", "b"]).unwrap();
        assert_eq!(
            expand("SELECT ?fields FROM t WHERE x = ? UNION SELECT ?fields FROM u"),
            "SELECT `a`, `b` FROM t WHERE x = ? UNION SELECT `a`, `b` FROM u"
        );
        // Text that only looks like the placeholder is left alone.
        for sql in [
            "SELECT ?fields, 'note: ?fields' FROM t -- ?fields",
            "SELECT ?fields /* ?fields */, `?fields` FROM t",
        ] {
            assert_eq!(expand(sql).matches("`a`, `b`").count(), 1, "{sql}");
            assert!(expand(sql).contains("?fields"), "{sql}");
        }
        // A value placeholder followed by an alias named `fields`.
        assert_eq!(expand("SELECT ? fields"), "SELECT ? fields");
        assert_eq!(expand("SELECT 1"), "SELECT 1");

        // A struct that reads no fields cannot expand `?fields`, but it can
        // still be used with queries that do not use the placeholder.
        let error = replace_query_fields_placeholder("SELECT ?fields FROM t", &[]).unwrap_err();
        assert!(
            error.sql_state() == "22023" && error.to_string().contains("no columns"),
            "{error}"
        );
        assert_eq!(
            replace_query_fields_placeholder("SELECT 1, '?fields'", &[]).unwrap(),
            "SELECT 1, '?fields'"
        );
    }

    #[test]
    fn insert_accepts_only_table_names() {
        for name in [
            "books",
            "db1.books",
            "default.books",
            "iceberg.db1.books",
            " db1 . books ",
            "`User Table`",
            "\"User Table\"",
            "db1.\"has`tick\"",
            "db1.`has``tick`",
            "`db``name`.`有``?``号`",
            "\"a\"\"b\"\"c\"",
            "db.`select`",
            "db.user",
            "库.表",
        ] {
            assert!(validate_table_name(name).is_ok(), "{name}");
        }
        for name in [
            "",
            " ",
            "db1.",
            ".books",
            "db1..books",
            "db.select",
            "db /* comment */ . books",
            "books/branch",
            "a.b.c.d",
            "'books'",
            "`a` `b`",
            "books;",
            "books -- comment",
            "/* x */ books",
            "books (id)",
            "t; DROP TABLE t",
        ] {
            let error = validate_table_name(name).unwrap_err();
            assert!(
                error.sql_state() == "22023" && error.to_string().contains("invalid table name"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn orm_encodes_nested_non_finite_floats_as_text() {
        let value = Value::Array(vec![Value::Tuple(vec![
            Value::Map(vec![(
                "key".into(),
                Value::Vector(vec![f32::INFINITY, f32::NEG_INFINITY]),
            )]),
            f64::NAN.into(),
            0.5_f64.into(),
            Value::Null,
        ])]);
        assert_eq!(
            value.to_json_value(),
            serde_json::json!([[{"key": ["inf", "-inf"]}, "NaN", 0.5, null]])
        );
    }

    #[tokio::test]
    async fn insert_rejects_bad_tables_and_rows_without_columns() {
        struct Written;
        impl ToRow for Written {
            fn insert_field_names() -> Vec<&'static str> {
                vec!["id"]
            }
            fn to_values(&self) -> Vec<Value> {
                vec![1_i32.into()]
            }
        }
        struct AllSkipped;
        impl ToRow for AllSkipped {
            fn insert_field_names() -> Vec<&'static str> {
                vec![]
            }
            fn to_values(&self) -> Vec<Value> {
                vec![]
            }
        }

        let client =
            Client::new("databend://localhost/?login=disable&presign=off").with_name("insert-test");
        let conn = client.get_conn().await.unwrap();
        assert!(conn.insert::<Written>("db1.t").is_ok());
        fn expect_bad_argument<T>(result: Result<InsertCursor<'_, T>>, expected: &str) {
            assert!(
                matches!(result, Err(ref error) if error.sql_state() == "22023" && error.to_string().contains(expected)),
                "expected {expected:?}"
            );
        }
        expect_bad_argument(
            conn.insert::<Written>("t; DROP TABLE t"),
            "invalid table name",
        );
        expect_bad_argument(conn.insert::<AllSkipped>("t"), "every field is marked");
    }

    #[tokio::test]
    async fn typed_conversion_names_the_query() {
        use crate::RowIterator;
        use tokio_stream::StreamExt;
        struct NeedsNumber;
        impl FromRow for NeedsNumber {
            fn query_field_names() -> Vec<&'static str> {
                vec!["number"]
            }
            fn from_row(row: Row) -> Result<Self> {
                let _: (i64,) = row.try_into()?;
                Ok(Self)
            }
        }
        let row = Row::new(Default::default(), vec![Value::String("x".into())]);
        let rows = RowIterator::new(
            Default::default(),
            Box::pin(tokio_stream::iter(vec![Ok(row)])),
        )
        .with_query_id(Some("q".into()));
        let err = rows
            .into_typed::<NeedsNumber>()
            .next()
            .await
            .unwrap()
            .err()
            .unwrap();
        assert_eq!((err.sql_state(), err.query_id()), ("22000", Some("q")));
    }
}
