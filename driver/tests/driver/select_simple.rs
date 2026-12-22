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

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use chrono_tz::Tz;
use databend_client::schema::{DataType, DecimalDataType};
use databend_driver::{params, Client, Connection, DecimalSize, NumberValue, Value};
use std::assert_eq;
use std::collections::HashMap;

use crate::common::DEFAULT_DSN;

async fn prepare() -> Connection {
    let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
    let client = Client::new(dsn.to_string());
    client.get_conn().await.unwrap()
}

#[tokio::test]
async fn select_null() {
    {
        let conn = prepare().await;
        conn.exec("DROP TABLE IF EXISTS select_null").await.unwrap();
        conn.exec(
            "CREATE TABLE `select_null` (
            a String,
            b UInt64,
            c String
        );",
        )
        .await
        .unwrap();
        conn.exec("INSERT INTO `select_null` (a) VALUES ('NULL')")
            .await
            .unwrap();
    }
    {
        let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
        let client = Client::new(dsn.to_string());
        let conn = client.get_conn().await.unwrap();
        conn.exec("SET format_null_as_str=1").await.unwrap();
        let row = conn
            .query("select * from select_null")
            .first()
            .await
            .unwrap();
        assert!(row.is_some());
        let row = row.unwrap();
        let (val1, val2, val3): (Option<String>, Option<u64>, Option<String>) =
            row.try_into().unwrap();
        assert_eq!(val1, Some("NULL".to_string()));
        assert_eq!(val2, None);
        assert_eq!(val3, Some("NULL".to_string()));
    }
    {
        let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
        let client = Client::new(dsn.to_string());
        let conn = client.get_conn().await.unwrap();
        conn.exec("SET format_null_as_str=0").await.unwrap();
        let row = conn
            .query("select * from select_null")
            .first()
            .await
            .unwrap();
        assert!(row.is_some());
        let row = row.unwrap();
        let (val1, val2, val3): (Option<String>, Option<u64>, Option<String>) =
            row.try_into().unwrap();
        assert_eq!(val1, Some("NULL".to_string()));
        assert_eq!(val2, None);
        assert_eq!(val3, None);
    }
    {
        let conn = prepare().await;
        conn.exec("DROP TABLE IF EXISTS select_null").await.unwrap();
    }
}

#[tokio::test]
async fn select_string() {
    let conn = prepare().await;
    let row = conn.query("select 'hello'").first().await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (String,) = row.try_into().unwrap();
    assert_eq!(val, "hello");
}

#[tokio::test]
async fn select_params() {
    let conn = prepare().await;

    // Test with positional parameters
    let row = conn
        .query("SELECT $1, $2, $3, $4")
        .bind((3, false, 4, "55"))
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (v1, v2, v3, v4): (i32, bool, i32, String) = row.try_into().unwrap();
    assert_eq!((v1, v2, v3, v4), (3, false, 4, "55".to_string()));

    // Test with named parameters
    let params = params! {a => 3, b => false, c => 4, d => "55"};
    let row = conn
        .query("SELECT :a, :b, :c, :d")
        .bind(params)
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (v1, v2, v3, v4): (i32, bool, i32, String) = row.try_into().unwrap();
    assert_eq!((v1, v2, v3, v4), (3, false, 4, "55".to_string()));

    // Test with positional parameters again
    let row = conn
        .query("SELECT ?, ?, ?, ?")
        .bind((3, false, 4, "55"))
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (v1, v2, v3, v4): (i32, bool, i32, String) = row.try_into().unwrap();
    assert_eq!((v1, v2, v3, v4), (3, false, 4, "55".to_string()));
}

#[tokio::test]
async fn select_boolean() {
    let conn = prepare().await;
    let row = conn.query("select true").first().await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (bool,) = row.try_into().unwrap();
    assert!(val);
}

#[tokio::test]
async fn select_numbers_convert_only_when_exact() {
    let conn = prepare().await;
    // Integer 0/1 flags, such as a UInt8 column, read as booleans.
    let row = conn
        .query("select to_uint8(0), to_uint8(1), 3000000000::Int64, 2.5::Float64")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (off, on, big, ratio): (bool, bool, i64, f64) = row.clone().try_into().unwrap();
    assert_eq!((off, on, big, ratio), (false, true, 3_000_000_000, 2.5));
    // A value the target type cannot hold is an error, not a truncated value.
    let error = <(bool, bool, i32, f64)>::try_from(row.clone()).unwrap_err();
    assert!(error.to_string().contains("out of range"), "{error}");
    let error = <(bool, bool, i64, i64)>::try_from(row).unwrap_err();
    assert!(
        error.to_string().contains("has a fractional part"),
        "{error}"
    );
}

#[tokio::test]
async fn select_u16() {
    let conn = prepare().await;
    let row = conn.query("select to_uint16(15532)").first().await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (u16,) = row.try_into().unwrap();
    assert_eq!(val, 15532);
}

#[tokio::test]
async fn select_f64() {
    let conn = prepare().await;
    let row = conn
        .query("select to_float64(3.1415925)")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (f64,) = row.try_into().unwrap();
    assert_eq!(val, 3.1415925);
}

#[tokio::test]
async fn select_date() {
    let conn = prepare().await;
    let row = conn
        .query("select to_date('2023-03-28')")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    {
        let (val,): (i32,) = row.clone().try_into().unwrap();
        assert_eq!(val, 19444);
    }
    {
        let (val,): (NaiveDate,) = row.try_into().unwrap();
        assert_eq!(val, NaiveDate::from_ymd_opt(2023, 3, 28).unwrap());
    }
}

#[tokio::test]
async fn select_timestamp_ntz_params() -> databend_driver::Result<()> {
    let dsn = option_env!("TEST_DATABEND_DSN").unwrap_or(DEFAULT_DSN);
    let separator = if dsn.contains('?') { '&' } else { '?' };
    let ts = "2025-01-01 12:00:00.123456";
    let expected = NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S%.f").unwrap();
    for mode in ["disable", "enable"] {
        let conn = Client::new(format!("{dsn}{separator}server_side_params={mode}"))
            .get_conn()
            .await?;
        let sql = "SELECT CAST(? AS TIMESTAMP_NTZ), ?::TIMESTAMP_NTZ, ?";
        assert_eq!(
            conn.format_sql(sql, (ts, ts, 7))?,
            format!("SELECT CAST('{ts}' AS TIMESTAMP_NTZ), '{ts}'::TIMESTAMP_NTZ, 7")
        );
        // Older servers do not expose TIMESTAMP_NTZ.
        if conn
            .query("SHOW SETTINGS LIKE 'enable_timestamp_ntz'")
            .first()
            .await?
            .is_none()
        {
            continue;
        }
        conn.exec("SET enable_timestamp_ntz = 1").await?;
        conn.exec("SET timezone = 'Asia/Shanghai'").await?;
        let row = conn.query(sql).bind((ts, ts, 7)).first().await?.unwrap();
        let actual: (NaiveDateTime, NaiveDateTime, i64) = row.try_into()?;
        assert_eq!(actual, (expected, expected, 7), "{mode}");
    }
    Ok(())
}

#[tokio::test]
async fn select_datetime() {
    let conn = prepare().await;
    let row = conn
        .query("select to_datetime('2023-03-28 12:34:56.789')")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    {
        let (val,): (DateTime<Tz>,) = row.clone().try_into().unwrap();
        assert_eq!(val.timestamp_micros(), 1680006896789000);
    }
    {
        let (val,): (NaiveDateTime,) = row.try_into().unwrap();
        assert_eq!(
            val,
            DateTime::parse_from_rfc3339("2023-03-28T12:34:56.789Z")
                .unwrap()
                .naive_utc()
        );
    }
}

#[tokio::test]
async fn select_datetime_boundaries() {
    let conn = prepare().await;
    for (tz, expected) in [
        (Tz::UTC, "9999-12-31 23:59:59.999999"),
        (Tz::Asia__Shanghai, "+10000-01-01 07:59:59.999999"),
    ] {
        conn.exec(&format!("SET timezone = '{tz}'")).await.unwrap();
        // The UTC instant stays within SQL bounds, even when its local year is 10000.
        let row = conn
            .query(
                "SELECT to_timestamp(253402300799999999), \
                 to_timestamp_tz('9999-12-31 23:59:59.999999 +0530')",
            )
            .first()
            .await
            .unwrap()
            .unwrap();
        let values = row.values();
        assert_eq!(values[0].to_string(), expected);
        assert_eq!(values[1].to_string(), "9999-12-31 23:59:59.999999 +0530");
        let naive = NaiveDateTime::try_from(values[0].clone()).unwrap();
        let utc = DateTime::<chrono::Utc>::try_from(values[0].clone()).unwrap();
        let offset_utc = DateTime::<chrono::Utc>::try_from(values[1].clone()).unwrap();
        let (ts, z): (DateTime<Tz>, DateTime<chrono::FixedOffset>) = row.try_into().unwrap();
        assert_eq!(ts.timestamp_micros(), 253_402_300_799_999_999);
        assert_eq!(ts.timezone(), tz);
        assert_eq!(naive, ts.naive_local());
        assert_eq!(utc, ts.to_utc());
        assert_eq!(offset_utc, z.to_utc());
        assert_eq!(z.timestamp_micros(), 253_402_280_999_999_999);
        assert_eq!(z.offset().local_minus_utc(), 19800);
    }
}

#[tokio::test]
async fn select_decimal() {
    let conn = prepare().await;
    let row = conn
        .query("select 1::Decimal(15,2), 2.0 + 3.0")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let values = row.values().to_owned();
    let ty = values[0].get_type();
    let exp = match ty {
        DataType::Decimal(DecimalDataType::Decimal64(_)) => vec![
            Value::Number(NumberValue::Decimal64(
                100i64,
                DecimalSize {
                    precision: 15,
                    scale: 2,
                },
            )),
            Value::Number(NumberValue::Decimal64(
                50i64,
                DecimalSize {
                    precision: 2,
                    scale: 1,
                },
            )),
        ],
        DataType::Decimal(DecimalDataType::Decimal128(_)) => vec![
            Value::Number(NumberValue::Decimal128(
                100i128,
                DecimalSize {
                    precision: 15,
                    scale: 2,
                },
            )),
            Value::Number(NumberValue::Decimal128(
                50i128,
                DecimalSize {
                    precision: 2,
                    scale: 1,
                },
            )),
        ],
        _ => unreachable!(),
    };
    assert_eq!(values, exp);
}

#[tokio::test]
async fn select_nullable() {
    let conn = prepare().await;
    let row = conn
        .query("select sum(number) from numbers(0)")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (Option<u64>,) = row.try_into().unwrap();
    assert_eq!(val, None);
}

#[tokio::test]
async fn select_nullable_u64() {
    let conn = prepare().await;
    let row = conn
        .query("select sum(number) from numbers(100)")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (Option<u64>,) = row.try_into().unwrap();
    assert_eq!(val, Some(4950));
}

#[tokio::test]
async fn select_array() {
    let conn = prepare().await;

    let row1 = conn.query("select []").first().await.unwrap().unwrap();
    let (val1,): (Vec<String>,) = row1.try_into().unwrap();
    assert_eq!(val1, Vec::<String>::new());

    let row2 = conn
        .query("select [1, 2, 3, 4, 5]")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val2,): (Vec<u8>,) = row2.try_into().unwrap();
    assert_eq!(val2, vec![1, 2, 3, 4, 5]);

    let row3 = conn
        .query("select [10::Decimal(15,2), 1.1+2.3]")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val3,): (Vec<String>,) = row3.try_into().unwrap();
    assert_eq!(val3, vec!["10.00".to_string(), "3.40".to_string()]);

    let row4 = conn
        .query("select [to_binary('xyz')]")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val4,): (Vec<Vec<u8>>,) = row4.try_into().unwrap();
    assert_eq!(val4, vec![vec![120, 121, 122]]);
}

#[tokio::test]
async fn select_map() {
    let conn = prepare().await;

    let row1 = conn.query("select {}").first().await.unwrap().unwrap();
    let (val1,): (HashMap<u8, u8>,) = row1.try_into().unwrap();
    assert_eq!(val1, HashMap::new());

    let row2 = conn
        .query("select {'k1':'v1','k2':'v2'}")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val2,): (HashMap<String, String>,) = row2.try_into().unwrap();
    assert_eq!(
        val2,
        vec![
            ("k1".to_string(), "v1".to_string()),
            ("k2".to_string(), "v2".to_string())
        ]
        .into_iter()
        .collect()
    );

    let row3 = conn
        .query("select {'xx':to_date('2020-01-01')}")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val3,): (HashMap<String, NaiveDate>,) = row3.try_into().unwrap();
    assert_eq!(
        val3,
        vec![(
            "xx".to_string(),
            NaiveDate::from_ymd_opt(2020, 1, 1).unwrap()
        )]
        .into_iter()
        .collect()
    );

    let row4 = conn
        .query("select {1: 'a', 2: 'b'}")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val4,): (HashMap<u8, String>,) = row4.try_into().unwrap();
    assert_eq!(
        val4,
        vec![(1, "a".to_string()), (2, "b".to_string())]
            .into_iter()
            .collect()
    );
}

#[tokio::test]
async fn select_tuple() {
    let conn = prepare().await;

    let row1 = conn
        .query("select (parse_json('[1,2]'), [1,2], true)")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val1,): ((String, Vec<u8>, bool),) = row1.try_into().unwrap();
    assert_eq!(val1, ("[1,2]".to_string(), vec![1, 2], true,));

    let row2 = conn
        .query("select (to_binary('xyz'), to_timestamp('2024-10-22 10:11:12'))")
        .first()
        .await
        .unwrap()
        .unwrap();
    let (val2,): ((Vec<u8>, NaiveDateTime),) = row2.try_into().unwrap();
    assert_eq!(
        val2,
        (
            vec![120, 121, 122],
            DateTime::parse_from_rfc3339("2024-10-22T10:11:12Z")
                .unwrap()
                .naive_utc()
        )
    );
}

#[tokio::test]
async fn select_variant() {
    // TODO:
}

#[tokio::test]
async fn select_bitmap() {
    // TODO:
    // let (conn, _) = prepare("select_bitmap_string").await;
    // let mut rows = conn
    //     .query("select build_bitmap([1,2,3,4,5,6]), 11::String")
    //     .iter()
    //     .await
    //     .unwrap();
    // let mut result = vec![];
    // while let Some(row) = rows.next().await {
    //     let row: (String, String) = row.unwrap().try_into().unwrap();
    //     assert!(row.0.contains('\0'));
    //     result.push(row.1);
    // }
    // assert_eq!(result, vec!["11".to_string()]);
}

#[tokio::test]
async fn select_geometry() {
    // TODO: response type changed to json after
    // https://github.com/databendlabs/databend/pull/15214
}

#[tokio::test]
async fn select_multiple_columns() {
    let conn = prepare().await;
    let row = conn
        .query("select to_uint8(1), to_float64(2.2), '3'")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (v1, v2, v3): (u8, f64, String) = row.try_into().unwrap();
    assert_eq!(v1, 1);
    assert_eq!(v2, 2.2);
    assert_eq!(v3, "3");
}

#[tokio::test]
async fn select_multiple_rows() {
    let conn = prepare().await;
    let row = conn
        .query("select * from numbers(3)")
        .first()
        .await
        .unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (u64,) = row.try_into().unwrap();
    assert_eq!(val, 0);
}

#[tokio::test]
async fn select_sleep() {
    let conn = prepare().await;
    let row = conn.query("select SLEEP(3);").first().await.unwrap();
    assert!(row.is_some());
    let row = row.unwrap();
    let (val,): (u8,) = row.try_into().unwrap();
    assert_eq!(val, 0);
}
