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

use std::fmt::Debug;
use std::future::Future;

use chrono::{NaiveDate, NaiveDateTime};
use databend_driver::{
    Client, Connection, Error, Field, FromRow, Row, RowIterator, Schema, ToRow, Value,
};
use futures_core::stream::FusedStream;
use tokio_stream::StreamExt;

use crate::common::DEFAULT_DSN;

async fn prepare() -> Connection {
    let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
    let client = Client::new(dsn.to_string());
    client.get_conn().await.unwrap()
}

#[derive(FromRow, ToRow, Debug, PartialEq, Default)]
struct UserRow {
    id: i32,
    #[row(rename = "user_name")]
    username: String,
    email: String,
    dt: NaiveDate,
    note: Option<String>,

    #[row(skip_write)]
    created_at: NaiveDateTime,
    #[row(skip_write)]
    value: String,

    #[row(skip)]
    unknown: String,
}

#[tokio::test]
async fn test_orm() -> databend_driver::Result<()> {
    let connection = prepare().await;

    let _ = connection
        .exec(
            "CREATE OR REPLACE TABLE users (
                id INT NOT NULL,
                user_name STRING NOT NULL,
                email STRING NOT NULL,
                dt Date NOT NULL,
                note STRING NULL,
                created_at timestamp default now(),
                value String default 'abc'
            )",
        )
        .await
        .unwrap();

    let test_users = vec![
        UserRow {
            id: 1,
            username: "alice".to_string(),
            email: "alice@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 6).unwrap(),
            note: Some("sent an invite".to_string()),
            ..Default::default()
        },
        UserRow {
            id: 2,
            username: "bob".to_string(),
            email: "bob@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 7).unwrap(),
            ..Default::default()
        },
        UserRow {
            id: 3,
            username: "charlie".to_string(),
            email: "charlie@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 8).unwrap(),
            ..Default::default()
        },
        UserRow {
            id: 4,
            username: "diana".to_string(),
            email: "diana@example.com".to_string(),
            dt: NaiveDate::from_ymd_opt(2011, 3, 9).unwrap(),
            ..Default::default()
        },
    ];

    let mut insert = connection.insert::<UserRow>("users")?;

    for user in &test_users {
        insert.write(user).await?;
    }

    let rows_inserted = insert.end().await?;
    assert_eq!(
        rows_inserted,
        test_users.len() as i64,
        "Should insert {} rows",
        test_users.len()
    );
    let retrieved_users = connection
        .query_as::<UserRow>("SELECT * FROM users ORDER BY id")
        .all()
        .await?;

    assert_eq!(
        retrieved_users.len(),
        test_users.len(),
        "Retrieved {} users, expected {}",
        retrieved_users.len(),
        test_users.len()
    );

    for (expected, actual) in test_users.iter().zip(retrieved_users.iter()) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.username, expected.username);
        assert_eq!(actual.email, expected.email);
        assert_eq!(actual.dt, expected.dt);
        assert_eq!(actual.note, expected.note);
        assert_eq!(actual.value, "abc");
        assert!(actual.unknown.is_empty());
    }

    let query = |id: i32| {
        connection
            .query_as::<UserView>("SELECT ?fields FROM users WHERE id >= ? ORDER BY id")
            .bind((id,))
    };
    let selected = query(2).first().await?.unwrap();
    assert_eq!(selected.username.0, "bob");
    assert_eq!(selected.note, None);
    assert!(selected.local.is_empty());
    assert!(query(5).first().await?.is_none());
    let mut rows: RowIterator<UserView> = query(1).iter().await?;
    assert!(rows.query_id().is_some());
    assert_eq!(rows.schema().fields().len(), 2);
    let first_two = (&mut rows)
        .take(2)
        .collect::<databend_driver::Result<Vec<_>>>()
        .await?;
    assert_eq!(first_two[0].username.0, "alice");
    assert_eq!(first_two[1].username.0, "bob");
    assert!(!rows.is_terminated());
    rows.close();
    rows.close();
    assert!(rows.is_terminated());
    assert!(rows.next().await.is_none());
    assert!(rows.next().await.is_none());
    assert!(rows.query_id().is_some());
    assert_eq!(rows.schema().fields().len(), 2);

    // Explicit projections are read by position; result labels need not match.
    let mut rows = connection
        .query_as::<UserView>(
            "SELECT user_name AS name_alias, note AS note_alias FROM users WHERE id = 1",
        )
        .iter()
        .await?;
    let selected = rows.next().await.unwrap()?;
    assert_eq!(selected.username.0, "alice");
    assert_eq!(selected.note.as_deref(), Some("sent an invite"));
    assert!(rows.next().await.is_none());

    let _ = connection.exec("DROP TABLE users").await?;
    Ok(())
}

#[tokio::test]
async fn test_orm_nested_non_finite_floats() -> databend_driver::Result<()> {
    struct Samples;
    impl ToRow for Samples {
        fn insert_field_names() -> Vec<&'static str> {
            vec!["samples"]
        }
        fn to_values(&self) -> Vec<Value> {
            vec![Value::Array(vec![
                f64::NAN.into(),
                f64::INFINITY.into(),
                f64::NEG_INFINITY.into(),
            ])]
        }
    }

    let connection = prepare().await;
    let database = format!(
        "orm_floats_{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    let table = format!("{database}.readings");
    with_test_database(&connection, &database, async {
        connection.exec(&format!("CREATE TABLE {table} (samples ARRAY(DOUBLE))")).await?;
        let mut insert = connection.insert::<Samples>(&table)?;
        insert.write(&Samples).await?;
        insert.end().await?;
        let sql = format!("SELECT isnan(samples[1]), isinf(samples[2]), isinf(samples[3]), samples[3] < 0 FROM {table}");
        let row = connection.query(&sql).first().await?.ok_or_else(|| Error::bad_argument("missing samples"))?;
        let flags: (bool, bool, bool, bool) = row.try_into()?;
        check_eq(&flags, &(true, true, true, true), "nested floats")
    }).await
}

#[tokio::test]
async fn test_orm_quoted_names_and_nullable_floats() -> databend_driver::Result<()> {
    #[derive(FromRow, ToRow, Debug, PartialEq)]
    struct Reading {
        #[row(rename = "User ID")]
        user_id: i32,
        #[row(rename = "has`tick")]
        reading_id: i32,
        single_value: Option<f32>,
        double_value: Option<f64>,
    }

    // Typed queries follow the connection's binding mode, so check both.
    for mode in ["enable", "disable"] {
        let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
        let separator = if dsn.contains('?') { '&' } else { '?' };
        let connection = Client::new(format!("{dsn}{separator}server_side_params={mode}"))
            .get_conn()
            .await?;
        let database = format!(
            "orm_quoted_{mode}_{}_{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        );
        let table = format!("{database}.`sensor``readings`");
        with_test_database(&connection, &database, async {
            connection
                .exec(&format!(
                    "CREATE TABLE {table} (`User ID` INT NOT NULL, `has``tick` INT NOT NULL, single_value FLOAT NULL, double_value DOUBLE NULL)"
                ))
                .await?;
            let mut insert = connection.insert::<Reading>(&table)?;
            let expected = vec![
                Reading { user_id: 1, reading_id: 7, single_value: Some(1.25), double_value: Some(-2.5) },
                Reading { user_id: 2, reading_id: 8, single_value: None, double_value: None },
                Reading { user_id: 3, reading_id: 9, single_value: Some(f32::INFINITY), double_value: Some(f64::NEG_INFINITY) },
                Reading { user_id: 4, reading_id: 10, single_value: Some(f32::NEG_INFINITY), double_value: Some(f64::INFINITY) },
            ];
            for reading in &expected {
                insert.write(reading).await?;
            }
            insert.write(&Reading { user_id: 5, reading_id: 11, single_value: Some(f32::NAN), double_value: Some(f64::NAN) }).await?;
            check_eq(&insert.end().await?, &5, "inserted row count")?;

            // The `?fields` inside the string literal must not be expanded.
            let sql = format!(
                "SELECT ?fields FROM {table} WHERE `has``tick` >= ? AND 'x?fields' <> '' ORDER BY `User ID`"
            );
            let mut rows = connection.query_as::<Reading>(&sql).bind((7,)).all().await?;
            let nan = rows.pop().ok_or_else(|| Error::bad_argument("missing NaN row"))?;
            check_eq(&nan.single_value.map(f32::is_nan), &Some(true), "Float32 NaN")?;
            check_eq(&nan.double_value.map(f64::is_nan), &Some(true), "Float64 NaN")?;
            check_eq(&rows, &expected, &format!("query_as rows ({mode})"))
        })
        .await?;
    }
    Ok(())
}

async fn with_test_database(
    connection: &Connection,
    name: &str,
    checks: impl Future<Output = databend_driver::Result<()>>,
) -> databend_driver::Result<()> {
    connection.exec(&format!("CREATE DATABASE {name}")).await?;
    let result = checks.await;
    let cleanup = connection.exec(&format!("DROP DATABASE {name}")).await;
    test_database_result(name, result, cleanup.map(|_| ()))
}

fn test_database_result(
    name: &str,
    result: databend_driver::Result<()>,
    cleanup: databend_driver::Result<()>,
) -> databend_driver::Result<()> {
    match (result, cleanup) {
        (Err(check_error), Err(cleanup_error)) => Err(Error::bad_argument(format!(
            "checks failed for test database {name}: {check_error}; DROP DATABASE also failed: {cleanup_error}"
        ))),
        (result, cleanup) => result.and(cleanup),
    }
}

#[test]
fn test_orm_reports_both_check_and_cleanup_errors() {
    let error = test_database_result(
        "orm_example",
        Err(Error::bad_argument("comparison failed")),
        Err(Error::io("cleanup connection lost")),
    )
    .unwrap_err();
    assert_eq!(error.sql_state(), "22023");
    let message = error.to_string();
    assert!(message.contains("orm_example"), "{message}");
    assert!(message.contains("comparison failed"), "{message}");
    assert!(message.contains("DROP DATABASE also failed"), "{message}");
    assert!(message.contains("cleanup connection lost"), "{message}");
}

fn check_eq<T: PartialEq + Debug + ?Sized>(
    actual: &T,
    expected: &T,
    label: &str,
) -> databend_driver::Result<()> {
    if actual != expected {
        return Err(Error::bad_argument(format!(
            "{label}: expected {expected:?}, got {actual:?}"
        )));
    }
    Ok(())
}

#[tokio::test]
async fn test_orm_disposable_database_cleaned_after_failed_comparison(
) -> databend_driver::Result<()> {
    let connection = prepare().await;
    let database = format!(
        "orm_clean_{}_{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    let result = with_test_database(&connection, &database, async {
        connection
            .exec(&format!("CREATE TABLE {database}.probe (id INT)"))
            .await?;
        check_eq(&2, &1, "deliberately failing comparison")
    })
    .await;
    let database_row = connection
        .query("SELECT name FROM system.databases WHERE name = ?")
        .bind((database,))
        .first()
        .await?;
    assert!(
        database_row.is_none(),
        "the failed comparison left its database behind"
    );
    assert!(
        matches!(result, Err(error) if error.sql_state() == "22023" && error.to_string().contains("deliberately failing comparison: expected 1, got 2"))
    );
    Ok(())
}

#[tokio::test]
async fn temporal_insert_preserves_instant_and_wall_clock() -> databend_driver::Result<()> {
    #[derive(Debug, PartialEq, FromRow, ToRow)]
    struct Event {
        local: NaiveDateTime,
        instant: chrono::DateTime<chrono::Utc>,
        missing: Option<chrono::DateTime<chrono::Utc>>,
    }
    let dt = chrono::DateTime::parse_from_rfc3339("2025-01-01T12:00:00.123456+05:30").unwrap();
    let event = Event {
        local: dt.naive_local(),
        instant: dt.to_utc(),
        missing: None,
    };
    for mode in ["enable", "disable"] {
        let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
        let separator = if dsn.contains('?') { '&' } else { '?' };
        let conn = Client::new(format!("{dsn}{separator}server_side_params={mode}"))
            .get_conn()
            .await?;
        conn.exec("SET timezone = 'Asia/Shanghai'").await?;
        let database = format!(
            "orm_dates_{mode}_{}_{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        );
        let table = format!("{database}.events");
        with_test_database(&conn, &database, async {
            conn.exec(&format!("CREATE TABLE {table} (`local` TIMESTAMP, instant TIMESTAMP, missing TIMESTAMP NULL)")).await?;
            let mut insert = conn.insert::<Event>(&table)?;
            insert.write(&event).await?;
            insert.end().await?;
            let same_session: Event = conn.query(&format!("SELECT * FROM {table}")).first().await?
                .ok_or_else(|| Error::bad_argument("missing temporal row"))?.try_into()?;
            check_eq(&same_session, &event, mode)?;
            conn.exec("SET timezone = 'UTC'").await?;
            let row = conn.query(&format!("SELECT * FROM {table}")).first().await?
                .ok_or_else(|| Error::bad_argument("missing temporal row"))?;
            let actual: Event = row.try_into()?;
            let expected = Event {
                local: event.local - chrono::Duration::hours(8),
                ..event
            };
            check_eq(&actual, &expected, mode)
        }).await?;
    }
    Ok(())
}

#[test]
fn temporal_writes_match_regular_params() {
    use databend_driver::Params;

    #[derive(ToRow)]
    struct Event {
        day: NaiveDate,
        local: NaiveDateTime,
        instant: chrono::DateTime<chrono::Utc>,
        original: Option<chrono::DateTime<chrono::FixedOffset>>,
        missing: Option<NaiveDateTime>,
    }

    let dt = chrono::DateTime::parse_from_rfc3339("2025-01-01T12:00:00.123456-03:30").unwrap();
    let event = Event {
        day: dt.date_naive(),
        local: dt.naive_local(),
        instant: dt.to_utc(),
        original: Some(dt),
        missing: None,
    };
    let values = event.to_values();
    assert_eq!(values[1], Value::TimestampNtz(event.local));
    assert_eq!(values[4], Value::Null);
    let encoded = Params::positional(values.iter().map(Value::to_json_value).collect());
    let bound = Params::from((
        event.day,
        event.local,
        event.instant,
        event.original,
        event.missing,
    ));
    assert_eq!(encoded.to_json_value(), bound.to_json_value());
}

#[test]
fn test_usage_patterns() {
    assert_eq!(
        UserRow::insert_field_names(),
        vec!["id", "user_name", "email", "dt", "note"]
    );

    let user = UserRow {
        id: 123,
        username: "alice".to_string(),
        email: "alice@example.com".to_string(),
        dt: NaiveDate::from_ymd_opt(2011, 3, 6).unwrap(),
        ..Default::default()
    };

    let values = user.to_values();
    assert_eq!(values.len(), 5);
    assert_eq!(values[4], Value::Null);
}

#[allow(dead_code)]
#[derive(FromRow, ToRow, Debug, Clone, Default)]
struct TestFieldExclusionStruct {
    id: i32,
    username: String,

    #[row(skip_write)]
    created_at: String,

    #[row(skip_read)]
    password: String,

    #[row(skip)]
    internal_field: String,
}

#[test]
fn test_comprehensive_field_exclusion() {
    // Query fields exclude skip_read and skip fields.
    let query_fields = TestFieldExclusionStruct::query_field_names();
    assert_eq!(query_fields, vec!["id", "username", "created_at"]);

    // Insert fields exclude skip_write and skip fields.
    let insert_fields = TestFieldExclusionStruct::insert_field_names();
    assert_eq!(insert_fields, vec!["id", "username", "password"]);
}

#[test]
fn test_field_exclusion() {
    // UserRow has created_at and value (skip_write) and unknown (skip).
    // Query fields include everything except the skip field.
    let query_fields = UserRow::query_field_names();
    assert_eq!(
        query_fields,
        vec![
            "id",
            "user_name",
            "email",
            "dt",
            "note",
            "created_at",
            "value"
        ]
    );

    // Insert fields exclude created_at, value and unknown.
    let insert_fields = UserRow::insert_field_names();
    assert_eq!(
        insert_fields,
        vec!["id", "user_name", "email", "dt", "note"]
    );
}

#[test]
fn row_does_not_collide_with_user_methods() {
    // The derives only implement traits, so the struct may define methods with
    // the same names. Method calls pick the user's methods; the driver and
    // fully qualified calls use the trait methods.
    #[derive(FromRow, ToRow)]
    struct Order {
        id: i32,
    }

    impl Order {
        fn to_values(&self) -> String {
            format!("order {}", self.id)
        }

        fn query_field_names() -> &'static str {
            "user-defined"
        }
    }

    let order = Order { id: 7 };
    assert_eq!(order.to_values(), "order 7");
    assert_eq!(Order::query_field_names(), "user-defined");
    assert_eq!(ToRow::to_values(&order), [Value::from(7_i32)]);
    assert_eq!(<Order as FromRow>::query_field_names(), ["id"]);
    assert_eq!(<Order as ToRow>::insert_field_names(), ["id"]);
}

#[derive(Debug)]
struct ReadOnlyName(String);

impl TryFrom<Value> for ReadOnlyName {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        String::try_from(value).map(Self)
    }
}

// A read-only struct: it derives only FromRow, so its field types only need the
// read conversion from `Value`.
#[derive(FromRow, Debug)]
struct UserView {
    #[row(rename = "user_name")]
    username: ReadOnlyName,
    #[row(skip_read)]
    local: String,
    note: Option<String>,
}

fn make_row(columns: &[(&str, Value)]) -> Row {
    let fields = columns
        .iter()
        .map(|(name, value)| Field {
            name: (*name).to_owned(),
            data_type: value.get_type(),
        })
        .collect();
    let values = columns.iter().map(|(_, value)| value.clone()).collect();
    Row::new(Schema::from_vec(fields).into(), values)
}

#[test]
fn row_read_only_reads_by_position_and_skips_fields() {
    // `local` is skip_read, so it takes no column: column 1 is read into
    // `username` and column 2 into `note`. `?fields` lists the same columns.
    assert_eq!(UserView::query_field_names(), ["user_name", "note"]);
    // Result labels are not used for matching, and trailing columns are ignored.
    let view = UserView::try_from(make_row(&[
        ("name_alias", "alice".into()),
        ("note_alias", "extra notes".into()),
        ("ignored", false.into()),
    ]))
    .unwrap();
    assert_eq!(view.username.0, "alice");
    assert_eq!(view.note.as_deref(), Some("extra notes"));
    assert_eq!(view.local, "");

    let view = UserView::try_from(make_row(&[
        ("user_name", "alice".into()),
        ("note", Value::Null),
    ]))
    .unwrap();
    assert_eq!(view.note, None);

    // Two fields may read the same column name; `?fields` selects it twice.
    #[derive(FromRow, Debug)]
    struct Price {
        #[row(rename = "amount")]
        raw: String,
        #[row(rename = "amount")]
        copy: String,
    }
    assert_eq!(Price::query_field_names(), ["amount", "amount"]);
    let price = Price::try_from(make_row(&[
        ("amount", "100".into()),
        ("amount", "100".into()),
    ]))
    .unwrap();
    assert_eq!((price.raw.as_str(), price.copy.as_str()), ("100", "100"));
}

#[test]
fn row_rejects_missing_and_mismatched_columns() {
    for (row, expected) in [
        (
            make_row(&[("user_name", "alice".into())]),
            ["column 2", "missing column for `note`", "missing column"],
        ),
        (
            // A reordered projection with incompatible types names both columns.
            make_row(&[("note", false.into()), ("user_name", "alice".into())]),
            [
                "column 1 `note`",
                "expected column `user_name`",
                "cannot convert",
            ],
        ),
    ] {
        let error = UserView::try_from(row).unwrap_err();
        assert_eq!(error.sql_state(), "22000");
        let message = error.to_string();
        for part in expected {
            assert!(message.contains(part), "{message}");
        }
    }
}

#[test]
fn row_write_only_writes_nullable_values_without_clone_or_misread_rename() {
    // Can be written but not read: there is no `TryFrom<Value>` for it.
    struct WriteOnlyTag(&'static str);

    impl From<&WriteOnlyTag> for Value {
        fn from(tag: &WriteOnlyTag) -> Self {
            Value::String(tag.0.to_owned())
        }
    }

    // A write-only struct: it derives only ToRow and needs no read conversions.
    #[derive(ToRow)]
    struct NullableRow {
        #[row(rename = "skip_write_flag")]
        flag: Option<bool>,
        note: Option<String>,
        tag: WriteOnlyTag,
    }

    assert_eq!(
        NullableRow::insert_field_names(),
        ["skip_write_flag", "note", "tag"]
    );
    let row = NullableRow {
        flag: Some(true),
        note: None,
        tag: WriteOnlyTag("new"),
    };
    let values = row.to_values();
    assert_eq!(
        values,
        [Value::Boolean(true), Value::Null, Value::from("new")]
    );
}
