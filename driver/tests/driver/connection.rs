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

use std::sync::Arc;

use databend_driver::{Client, ErrorKind};

use crate::common::DEFAULT_DSN;

#[tokio::test]
async fn trait_with_clone() {
    let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
    let client = Client::new(dsn.to_string());
    let conn = client.get_conn().await.unwrap();
    let conn = Arc::new(conn);

    let row = conn.query_row("select 'hello'").await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (String,) = row.try_into().unwrap();
    assert_eq!(val, "hello");

    let conn2 = conn.clone();
    let row = conn2.query_row("select 'world'").await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (String,) = row.try_into().unwrap();
    assert_eq!(val, "world");
}

#[tokio::test]
async fn sql_error_reports_code_sql_state_and_query_id() {
    let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
    let conn = Client::new(dsn.to_string()).get_conn().await.unwrap();
    let err = conn
        .exec("SELECT * FROM missing_table_for_error_attributes")
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Server, "{err}");
    assert_eq!(err.code(), Some(1025), "{err}");
    assert_eq!(err.sql_state(), "42P01", "{err}");
    assert_eq!(err.query_id(), conn.last_query_id().as_deref(), "{err}");
    assert!(err.query_id().is_some(), "{err}");
}
