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

#[macro_use]
extern crate napi_derive;

mod error;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use databend_driver::{LoadMethod, Param};
use napi::{bindgen_prelude::*, Env};
use once_cell::sync::Lazy;
use std::str::FromStr;
use std::sync::Arc;
use std::{collections::HashMap, path::Path};
use tokio_stream::StreamExt;

use crate::error::{DriverItem, DriverOutcome};

static VERSION: Lazy<String> = Lazy::new(|| {
    let version = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
    version.to_string()
});

#[napi]
#[derive(Clone, Debug, Default)]
pub struct ValueOptions {
    pub variant_as_object: bool,
}

#[napi]
impl FromNapiValue for ValueOptions {
    unsafe fn from_napi_value(env: sys::napi_env, val: sys::napi_value) -> Result<Self> {
        let mut opts = ValueOptions::default();
        let obj = Object::from_napi_value(env, val)?;
        if let Some(val) = obj.get("variantAsObject")? {
            opts.variant_as_object = val;
        }
        Ok(opts)
    }
}

#[napi]
pub struct Client {
    inner: databend_driver::Client,
    opts: ValueOptions,
}

#[napi]
impl Client {
    /// Create a new databend client with a given DSN.
    #[napi(constructor)]
    pub fn new(dsn: String, opts: Option<ValueOptions>) -> Self {
        let name = format!("databend-driver-nodejs/{}", VERSION.as_str());
        let client = databend_driver::Client::new(dsn).with_name(name);
        Self {
            inner: client,
            opts: opts.unwrap_or_default(),
        }
    }

    /// Get a connection from the client.
    #[napi(ts_return_type = "Promise<Connection>")]
    pub async fn get_conn(&self) -> DriverOutcome<Connection> {
        self.inner
            .get_conn()
            .await
            .map(|conn| Connection::new(conn, self.opts.clone()))
            .into()
    }
}

// N-API's serde_json conversion treats Date as an object with no enumerable
// properties. Recognize it before traversing named and positional parameters.
pub struct BindValue(serde_json::Value);

impl BindValue {
    // Normalize only the outer container, never nested array or object values.
    fn into_params(self) -> Option<databend_driver::Params> {
        let params = databend_driver::Params::from(self.0);
        (!params.is_empty()).then_some(params)
    }
}

// Exact JSON integers for 64-bit values, decimal text up to 128 bits.
// Decode the words directly: napi's lossless flags misreport i128::MIN.
fn bigint_param(value: &BigInt) -> Result<serde_json::Value> {
    let out_of_range =
        || Error::from_reason("BigInt parameter is outside the 128-bit integer range");
    let magnitude = match value.words.as_slice() {
        // napi 2.16.17 reports zero as one zero word; accept an empty list too.
        [] => 0,
        [low] => u128::from(*low),
        [low, high] => u128::from(*low) | (u128::from(*high) << 64),
        _ => return Err(out_of_range()),
    };
    if !value.sign_bit {
        return Ok(
            u64::try_from(magnitude).map_or_else(|_| magnitude.to_string().into(), Into::into)
        );
    }
    let negative = 0i128
        .checked_sub_unsigned(magnitude)
        .ok_or_else(out_of_range)?;
    Ok(i64::try_from(negative).map_or_else(|_| negative.to_string().into(), Into::into))
}

impl FromNapiValue for BindValue {
    unsafe fn from_napi_value(env: sys::napi_env, val: sys::napi_value) -> Result<Self> {
        let js = napi::JsUnknown::from_napi_value(env, val)?;
        let ty = js.get_type()?;
        if ty == napi::ValueType::BigInt {
            return bigint_param(&BigInt::from_napi_value(env, val)?).map(Self);
        }
        if ty == napi::ValueType::Number {
            let number = f64::from_napi_value(env, val)?;
            if !number.is_finite() {
                return Ok(Self(number.as_json_value()));
            }
        }
        if ty != napi::ValueType::Object {
            return serde_json::Value::from_napi_value(env, val).map(Self);
        }
        if js.is_date()? {
            let millis = napi::JsDate::from_napi_value(env, val)?.value_of()?;
            if !millis.is_finite() {
                return Err(Error::from_reason("Invalid Date parameter"));
            }
            let dt = chrono::DateTime::from_timestamp_millis(millis as i64)
                .ok_or_else(|| Error::from_reason("Date parameter out of range"))?;
            return Ok(Self(dt.as_json_value()));
        }
        if js.is_array()? {
            let entries = Vec::<Self>::from_napi_value(env, val)?;
            return Ok(Self(serde_json::Value::Array(
                entries.into_iter().map(|v| v.0).collect(),
            )));
        }
        let obj = Object::from_napi_value(env, val)?;
        let mut entries = serde_json::Map::new();
        for key in Object::keys(&obj)? {
            if let Some(Self(value)) = obj.get(&key)? {
                entries.insert(key, value);
            }
        }
        Ok(Self(serde_json::Value::Object(entries)))
    }
}

#[napi]
pub struct Connection {
    inner: Arc<databend_driver::Connection>,
    opts: ValueOptions,
}

impl Connection {
    pub fn new(inner: databend_driver::Connection, opts: ValueOptions) -> Self {
        Self {
            inner: Arc::new(inner),
            opts,
        }
    }
}

#[napi]
impl Connection {
    /// Get the connection information.
    #[napi]
    pub async fn info(&self) -> ConnectionInfo {
        ConnectionInfo(self.inner.info().await)
    }

    /// Get the databend version.
    #[napi(ts_return_type = "Promise<string>")]
    pub async fn version(&self) -> DriverOutcome<String> {
        self.inner.version().await.into()
    }

    #[napi]
    pub fn format_sql(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> Result<String> {
        match params.and_then(BindValue::into_params) {
            Some(p) => self.inner.format_sql(&sql, p).map_err(format_napi_error),
            None => Ok(sql),
        }
    }

    /// Get the last executed query ID
    #[napi]
    pub fn last_query_id(&self) -> Option<String> {
        self.inner.last_query_id()
    }

    /// Kill a running query by its query ID.
    ///
    /// Queries started by this connection are cancelled through their own query
    /// session; any other ID runs `KILL QUERY` (own queries, or any with SUPER).
    #[napi(ts_return_type = "Promise<void>")]
    pub async fn kill_query(&self, query_id: String) -> DriverOutcome<()> {
        self.inner.kill_query(&query_id).await.into()
    }

    /// Execute a SQL query, return the number of affected rows.
    #[napi(ts_return_type = "Promise<number>")]
    pub async fn exec(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> DriverOutcome<i64> {
        let result = if let Some(p) = params.and_then(BindValue::into_params) {
            self.inner.exec(&sql).bind(p).await
        } else {
            self.inner.exec(&sql).await
        };
        result.into()
    }

    /// Execute a SQL query, and only return the first row.
    #[napi(ts_return_type = "Promise<Row | null>")]
    pub async fn query_row(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> DriverOutcome<Option<Row>> {
        let ret = if let Some(p) = params.and_then(BindValue::into_params) {
            self.inner.query(&sql).bind(p).first().await
        } else {
            self.inner.query(&sql).first().await
        };
        ret.map(|row| row.map(|r| Row::new(r, self.opts.clone())))
            .into()
    }

    /// Execute a SQL query and fetch all data into the result
    #[napi(ts_return_type = "Promise<Array<Row>>")]
    pub async fn query_all(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> DriverOutcome<Vec<Row>> {
        let rows = if let Some(p) = params.and_then(BindValue::into_params) {
            self.inner.query(&sql).bind(p).all().await
        } else {
            self.inner.query(&sql).all().await
        };
        rows.map(|rows| {
            rows.into_iter()
                .map(|r| Row::new(r, self.opts.clone()))
                .collect()
        })
        .into()
    }

    /// Execute a SQL query, and return all rows.
    #[napi(ts_return_type = "Promise<RowIterator>")]
    pub async fn query_iter(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> DriverOutcome<RowIterator> {
        let iterator = if let Some(p) = params.and_then(BindValue::into_params) {
            self.inner.query(&sql).bind(p).iter().await
        } else {
            self.inner.query(&sql).iter().await
        };
        iterator
            .map(|iter| RowIterator::new(iter, self.opts.clone(), self.inner.clone()))
            .into()
    }

    /// Execute a SQL query, and return all rows with schema and stats.
    #[napi(ts_return_type = "Promise<RowIteratorExt>")]
    pub async fn query_iter_ext(
        &self,
        sql: String,
        #[napi(ts_arg_type = "any")] params: Option<BindValue>,
    ) -> DriverOutcome<RowIteratorExt> {
        let iterator = if let Some(p) = params.and_then(BindValue::into_params) {
            self.inner.query(&sql).bind(p).iter_with_stats().await
        } else {
            self.inner.query(&sql).iter_with_stats().await
        };
        iterator
            .map(|iter| RowIteratorExt::new(iter, self.opts.clone(), self.inner.clone()))
            .into()
    }

    /// Load data with stage attachment.
    /// The SQL can be `INSERT INTO tbl VALUES` or `REPLACE INTO tbl VALUES`.
    #[napi(ts_return_type = "Promise<ServerStats>")]
    pub async fn stream_load(
        &self,
        sql: String,
        data: Vec<Vec<&str>>,
        method: Option<String>,
    ) -> DriverOutcome<ServerStats> {
        let method = match LoadMethod::from_str(method.as_deref().unwrap_or("stage")) {
            Ok(method) => method,
            Err(error) => return Err(error).into(),
        };
        self.inner
            .stream_load(&sql, data, method)
            .await
            .map(ServerStats)
            .into()
    }

    /// Load file with stage attachment.
    /// The SQL can be `INSERT INTO tbl VALUES` or `REPLACE INTO tbl VALUES`.
    #[napi(ts_return_type = "Promise<ServerStats>")]
    pub async fn load_file(
        &self,
        sql: String,
        file: String,
        method: Option<String>,
    ) -> DriverOutcome<ServerStats> {
        let method = match LoadMethod::from_str(method.as_deref().unwrap_or("stage")) {
            Ok(method) => method,
            Err(error) => return Err(error).into(),
        };
        self.inner
            .load_file(&sql, Path::new(&file), method)
            .await
            .map(ServerStats)
            .into()
    }

    /// Close the Connection and release resources.
    #[napi(ts_return_type = "Promise<void>")]
    pub async fn close(&self) -> DriverOutcome<()> {
        self.inner.close().await.into()
    }
}

#[napi]
pub struct ConnectionInfo(databend_driver::ConnectionInfo);

#[napi]
impl ConnectionInfo {
    #[napi(getter)]
    pub fn handler(&self) -> String {
        self.0.handler.to_string()
    }

    #[napi(getter)]
    pub fn host(&self) -> String {
        self.0.host.to_string()
    }

    #[napi(getter)]
    pub fn port(&self) -> u16 {
        self.0.port
    }

    #[napi(getter)]
    pub fn user(&self) -> String {
        self.0.user.to_string()
    }

    #[napi(getter)]
    pub fn database(&self) -> Option<String> {
        self.0.database.clone()
    }

    #[napi(getter)]
    pub fn warehouse(&self) -> Option<String> {
        self.0.warehouse.clone()
    }
}

pub struct Value<'v> {
    inner: &'v databend_driver::Value,
    opts: &'v ValueOptions,
}

impl<'v> Value<'v> {
    pub fn new(inner: &'v databend_driver::Value, opts: &'v ValueOptions) -> Self {
        Self { inner, opts }
    }
}

impl ToNapiValue for Value<'_> {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> Result<sys::napi_value> {
        let ctx = Env::from(env);
        match val.inner {
            databend_driver::Value::Null => Null::to_napi_value(env, Null),
            databend_driver::Value::EmptyArray => {
                let arr = ctx.create_array(0)?;
                Array::to_napi_value(env, arr)
            }
            databend_driver::Value::EmptyMap => {
                let obj = ctx.create_object()?;
                Object::to_napi_value(env, obj)
            }
            databend_driver::Value::Boolean(b) => bool::to_napi_value(env, *b),
            databend_driver::Value::Binary(b) => {
                Buffer::to_napi_value(env, Buffer::from(b.as_slice()))
            }
            databend_driver::Value::String(s) => String::to_napi_value(env, s.to_string()),
            databend_driver::Value::Number(n) => {
                NumberValue::to_napi_value(env, NumberValue(n.clone()))
            }
            databend_driver::Value::Timestamp(dt) => {
                let mut js_date = std::ptr::null_mut();
                let millis = dt.timestamp_millis() as f64;
                check_status!(
                    unsafe { sys::napi_create_date(env, millis, &mut js_date) },
                    "Failed to convert timestamp into napi value",
                )?;
                Ok(js_date)
            }
            databend_driver::Value::TimestampTz(dt) => {
                let mut js_date = std::ptr::null_mut();
                let millis = dt.timestamp_millis() as f64;
                check_status!(
                    unsafe { sys::napi_create_date(env, millis, &mut js_date) },
                    "Failed to convert timestamp_tz into napi value",
                )?;
                Ok(js_date)
            }
            databend_driver::Value::TimestampNtz(dt) => {
                // A JS Date is an instant, so the wall clock is stored as UTC:
                // read it back with the `getUTC*` methods.
                let mut js_date = std::ptr::null_mut();
                let millis = dt.and_utc().timestamp_millis() as f64;
                check_status!(
                    unsafe { sys::napi_create_date(env, millis, &mut js_date) },
                    "Failed to convert timestamp_ntz into napi value",
                )?;
                Ok(js_date)
            }
            databend_driver::Value::Date(_) => {
                let inner = val.inner.clone();
                let v = NaiveDate::try_from(inner).map_err(format_napi_error)?;
                NaiveDateTime::to_napi_value(
                    env,
                    NaiveDateTime::new(v, NaiveTime::from_hms_opt(0, 0, 0).unwrap()),
                )
            }
            databend_driver::Value::Array(inner) => {
                let mut arr = ctx.create_array(inner.len() as u32)?;
                for (i, v) in inner.iter().enumerate() {
                    arr.set(i as u32, Value::new(v, val.opts))?;
                }
                Array::to_napi_value(env, arr)
            }
            databend_driver::Value::Map(inner) => {
                let mut obj = ctx.create_object()?;
                for (k, v) in inner.iter() {
                    obj.set(k.to_string(), Value::new(v, val.opts))?;
                }
                Object::to_napi_value(env, obj)
            }
            databend_driver::Value::Tuple(inner) => {
                let mut arr = ctx.create_array(inner.len() as u32)?;
                for (i, v) in inner.iter().enumerate() {
                    arr.set(i as u32, Value::new(v, val.opts))?;
                }
                Array::to_napi_value(env, arr)
            }
            databend_driver::Value::Bitmap(s) => String::to_napi_value(env, s.to_string()),
            databend_driver::Value::Variant(s) => {
                if val.opts.variant_as_object {
                    let val: serde_json::Value = serde_json::from_str(s)
                        .map_err(|e| Error::from_reason(format!("parse variant error: {e}")))?;
                    serde_json::Value::to_napi_value(env, val)
                } else {
                    String::to_napi_value(env, s.to_string())
                }
            }
            databend_driver::Value::Geometry(s) => match s {
                databend_driver_core::value::GeoValue::String(s) => {
                    String::to_napi_value(env, s.to_string())
                }
                databend_driver_core::value::GeoValue::Binary(b) => {
                    Buffer::to_napi_value(env, Buffer::from(b.as_slice()))
                }
            },
            databend_driver::Value::Interval(s) => String::to_napi_value(env, s.to_string()),
            databend_driver::Value::Geography(s) => match s {
                databend_driver_core::value::GeoValue::String(s) => {
                    String::to_napi_value(env, s.to_string())
                }
                databend_driver_core::value::GeoValue::Binary(b) => {
                    Buffer::to_napi_value(env, Buffer::from(b.as_slice()))
                }
            },
            databend_driver::Value::Vector(inner) => {
                let mut arr = ctx.create_array(inner.len() as u32)?;
                for (i, v) in inner.iter().enumerate() {
                    arr.set(
                        i as u32,
                        Value::new(
                            &databend_driver::Value::Number(databend_driver::NumberValue::Float32(
                                *v,
                            )),
                            val.opts,
                        ),
                    )?;
                }
                Array::to_napi_value(env, arr)
            }
        }
    }
}

pub struct NumberValue(databend_driver::NumberValue);

impl ToNapiValue for NumberValue {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> Result<sys::napi_value> {
        match val.0 {
            databend_driver::NumberValue::Int8(i) => i8::to_napi_value(env, i),
            databend_driver::NumberValue::Int16(i) => i16::to_napi_value(env, i),
            databend_driver::NumberValue::Int32(i) => i32::to_napi_value(env, i),
            // BigInt like UInt64: a Number would round values beyond 2^53.
            databend_driver::NumberValue::Int64(i) => i64n::to_napi_value(env, i64n(i)),
            databend_driver::NumberValue::UInt8(i) => u8::to_napi_value(env, i),
            databend_driver::NumberValue::UInt16(i) => u16::to_napi_value(env, i),
            databend_driver::NumberValue::UInt32(i) => u32::to_napi_value(env, i),
            databend_driver::NumberValue::UInt64(i) => u64::to_napi_value(env, i),
            databend_driver::NumberValue::Float32(i) => f32::to_napi_value(env, i),
            databend_driver::NumberValue::Float64(i) => f64::to_napi_value(env, i),
            databend_driver::NumberValue::Decimal64(_, _) => {
                String::to_napi_value(env, val.0.to_string())
            }
            databend_driver::NumberValue::Decimal128(_, _) => {
                String::to_napi_value(env, val.0.to_string())
            }
            databend_driver::NumberValue::Decimal256(_, _) => {
                String::to_napi_value(env, val.0.to_string())
            }
        }
    }
}

#[napi]
pub struct Schema(databend_driver::SchemaRef);

#[napi]
impl Schema {
    #[napi]
    pub fn fields(&self) -> Vec<Field> {
        self.0
            .fields()
            .iter()
            .map(|f| Field {
                name: f.name.clone(),
                data_type: f.data_type.to_string().clone(),
            })
            .collect()
    }
}

#[napi(object)]
pub struct Field {
    pub name: String,
    pub data_type: String,
}

#[napi]
pub struct RowIterator {
    inner: databend_driver::RowIterator,
    opts: ValueOptions,
    _conn: Arc<databend_driver::Connection>,
}

impl RowIterator {
    pub fn new(
        inner: databend_driver::RowIterator,
        opts: ValueOptions,
        _conn: Arc<databend_driver::Connection>,
    ) -> Self {
        Self { inner, opts, _conn }
    }
}

#[napi]
impl RowIterator {
    /// Get Schema for rows.
    #[napi]
    pub fn schema(&self) -> Schema {
        Schema(self.inner.schema().clone())
    }

    #[napi]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe fn close(&mut self) {
        self.inner.close()
    }

    /// Fetch next row.
    /// Returns `None` if there are no more rows.
    #[napi(ts_return_type = "Promise<Error | Row | null>")]
    #[allow(clippy::missing_safety_doc)]
    pub async unsafe fn next(&mut self) -> Option<DriverItem<Row>> {
        self.inner
            .next()
            .await
            .map(|row| row.map(|r| Row::new(r, self.opts.clone())).into())
    }
}

#[napi]
pub struct RowIteratorExt {
    inner: databend_driver::RowStatsIterator,
    opts: ValueOptions,
    _conn: Arc<databend_driver::Connection>,
}

impl RowIteratorExt {
    pub fn new(
        inner: databend_driver::RowStatsIterator,
        opts: ValueOptions,
        _conn: Arc<databend_driver::Connection>,
    ) -> Self {
        Self { inner, opts, _conn }
    }
}

#[napi]
impl RowIteratorExt {
    #[napi]
    pub fn schema(&self) -> Schema {
        Schema(self.inner.schema().clone())
    }

    #[napi]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe fn close(&mut self) {
        self.inner.close()
    }

    /// Fetch next row or stats.
    /// Returns `None` if there are no more rows.
    #[napi(ts_return_type = "Promise<Error | RowOrStats | null>")]
    #[allow(clippy::missing_safety_doc)]
    pub async unsafe fn next(&mut self) -> Option<DriverItem<RowOrStats>> {
        match self.inner.next().await {
            None => None,
            Some(r0) => match r0 {
                Ok(r1) => match r1 {
                    databend_driver::RowWithStats::Row(r) => Some(
                        Ok(RowOrStats {
                            row: Some(Row::new(r, self.opts.clone())),
                            stats: None,
                        })
                        .into(),
                    ),
                    databend_driver::RowWithStats::Stats(ss) => Some(
                        Ok(RowOrStats {
                            row: None,
                            stats: Some(ServerStats(ss)),
                        })
                        .into(),
                    ),
                },
                Err(e) => Some(Err(e).into()),
            },
        }
    }
}

/// Must contain either row or stats.
#[napi]
pub struct RowOrStats {
    row: Option<Row>,
    stats: Option<ServerStats>,
}

#[napi]
impl RowOrStats {
    #[napi(getter)]
    pub fn row(&self) -> Option<Row> {
        self.row.clone()
    }

    #[napi(getter)]
    pub fn stats(&self) -> Option<ServerStats> {
        self.stats.clone()
    }
}

#[napi]
#[derive(Clone)]
pub struct Row {
    inner: databend_driver::Row,
    opts: ValueOptions,
}

impl Row {
    pub fn new(inner: databend_driver::Row, opts: ValueOptions) -> Self {
        Self { inner, opts }
    }
}

#[napi]
impl Row {
    #[napi]
    pub fn set_opts(&mut self, opts: ValueOptions) {
        self.opts = opts;
    }

    #[napi]
    pub fn values(&self) -> Vec<Value<'_>> {
        self.inner
            .values()
            .iter()
            .map(|v| Value::new(v, &self.opts))
            .collect()
    }

    #[napi]
    pub fn data(&self) -> HashMap<String, Value<'_>> {
        let mut map = HashMap::new();
        let schema = self.inner.schema();
        for (name, value) in schema
            .fields()
            .iter()
            .map(|f| f.name.to_string())
            .zip(self.inner.values().iter())
        {
            map.insert(name.clone(), Value::new(value, &self.opts));
        }
        map
    }
}

#[napi]
#[derive(Clone)]
pub struct ServerStats(databend_driver::ServerStats);

#[napi]
impl ServerStats {
    #[napi(getter)]
    pub fn total_rows(&self) -> usize {
        self.0.total_rows
    }

    #[napi(getter)]
    pub fn total_bytes(&self) -> usize {
        self.0.total_bytes
    }

    #[napi(getter)]
    pub fn read_rows(&self) -> usize {
        self.0.read_rows
    }

    #[napi(getter)]
    pub fn read_bytes(&self) -> usize {
        self.0.read_bytes
    }

    #[napi(getter)]
    pub fn write_rows(&self) -> usize {
        self.0.write_rows
    }

    #[napi(getter)]
    pub fn write_bytes(&self) -> usize {
        self.0.write_bytes
    }

    #[napi(getter)]
    pub fn spill_file_nums(&self) -> usize {
        self.0.spill_file_nums
    }

    #[napi(getter)]
    pub fn running_time_ms(&self) -> f64 {
        self.0.running_time_ms
    }
}

fn format_napi_error(err: databend_driver::Error) -> Error {
    Error::from_reason(format!("{err}"))
}

#[ctor]
fn init_logger() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn"))
        .target(env_logger::Target::Stdout)
        .init();
}
