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

//! Server-free API contracts compiled as a downstream crate.

use std::future::{Future, IntoFuture};
use std::marker::{PhantomData, PhantomPinned};
use std::rc::Rc;

use databend_driver::{
    params, Client, Connection, ConnectionInfo, ExecBuilder, FromRow, InsertCursor, LoadMethod,
    Params, QueryBuilder, Reader, Result, Row, RowIterator, RowStatsIterator, RowWithStats, ToRow,
};
use futures_core::stream::FusedStream;

#[derive(FromRow, ToRow)]
struct Book {
    id: i64,
}

// The stream does not store decoded values. A manual FromRow should not need
// TryFrom<Row>, Send, Unpin or 'static, even when the stream itself is Send.
struct Local<'a>(PhantomData<&'a Rc<()>>, PhantomPinned);

impl FromRow for Local<'_> {
    fn query_field_names() -> Vec<&'static str> {
        vec!["id"]
    }

    fn from_row(_: Row) -> Result<Self> {
        Ok(Self(PhantomData, PhantomPinned))
    }
}

fn assert_stream<S: FusedStream<Item = Result<T>> + Send + Unpin, T>() {}

// Type-check the public futures without polling them or contacting a server.
fn expect_future<T>(_: impl Future<Output = Result<T>> + Send) {}

fn check_query<T: FromRow>(conn: &Connection) {
    let query = || -> QueryBuilder<'_, T> { conn.query_as::<T>("SELECT ?fields FROM books") };
    expect_future::<Option<T>>(query().first());
    // Unlike the stream, all() holds decoded values across awaits.
    fn expect_collection<T>(_: impl Future<Output = Result<Vec<T>>>) {}
    expect_collection::<T>(query().all());
    expect_future::<RowIterator<T>>(query().iter());
    assert_stream::<RowIterator<T>, T>();
}

async fn offline_connection() -> Result<Connection> {
    Client::new("databend://127.0.0.1:1/?login=disable&presign=off&sslmode=disable")
        .with_name("public-api-test")
        .get_conn()
        .await
}

#[tokio::test]
async fn public_types_and_builder_outputs() -> Result<()> {
    fn clone_debug<T: Clone + std::fmt::Debug>() {}
    fn eq<T: Eq>() {}
    fn sync<T: Sync>() {}
    sync::<QueryBuilder<'static>>();
    sync::<ExecBuilder<'static>>();
    clone_debug::<ConnectionInfo>();
    eq::<LoadMethod>();
    let conn = offline_connection().await?;
    check_query::<Book>(&conn);
    expect_future::<Vec<Book>>(conn.query_as::<Book>("SELECT 1 AS id").all());
    check_query::<Local<'_>>(&conn);
    let query = || -> QueryBuilder<'_> { conn.query("SELECT ?").bind((1,)) };
    expect_future::<Option<Row>>(query().first());
    expect_future::<Vec<Row>>(query().all());
    expect_future::<RowIterator>(query().iter());
    expect_future::<RowStatsIterator>(query().iter_with_stats());
    assert_stream::<RowIterator, Row>();
    assert_stream::<RowStatsIterator, RowWithStats>();
    let exec = || -> ExecBuilder<'_> {
        conn.exec("DELETE FROM books WHERE id = :id")
            .bind(params! {id => 1})
    };
    expect_future::<i64>(exec().into_future());
    expect_future::<i64>(exec().execute());
    let mut insert: InsertCursor<'_, Book> = conn.insert("books")?;
    insert.write(&Book { id: 1 }).await?;
    expect_future::<i64>(insert.end());
    let reader: Reader = Box::new(tokio::io::empty());
    expect_future::<()>(conn.upload_to_stage("@~/books", reader, 0));
    assert!(conn.last_query_id().is_none());
    Ok(())
}

#[tokio::test]
async fn invalid_bindings_fail_before_submission() -> Result<()> {
    let conn = offline_connection().await?;
    let params: Params = params! {id => 7};
    assert_eq!(conn.format_sql("SELECT :id", params)?, "SELECT 7");
    let errors = [
        conn.format_sql("SELECT ?", ()).unwrap_err(),
        conn.query("SELECT ?, ?")
            .bind((1,))
            .all()
            .await
            .unwrap_err(),
        conn.query_as::<Book>("SELECT ?fields FROM books WHERE id = :id")
            .bind(params! {other => 1})
            .first()
            .await
            .err()
            .unwrap(),
        conn.exec("DELETE FROM books WHERE id = $1 OR id = ?")
            .bind((1,))
            .await
            .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.sql_state(), "22023", "{error}");
        assert_eq!(error.query_id(), None);
    }
    assert_eq!(conn.last_query_id(), None);
    Ok(())
}
