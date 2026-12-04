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

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime};
use chrono_tz::Tz;
use databend_client::schema::{DataType, DecimalDataType, DecimalSize, NumberDataType};
use databend_client::GeometryDataType;
use ethnum::i256;
use std::borrow::Cow;

use crate::error::ConvertError;

// Thu 1970-01-01 is R.D. 719163
pub(crate) const DAYS_FROM_CE: i32 = 719_163;
pub(crate) const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";
pub(crate) const TIMESTAMP_TIMEZONE_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f %z";

/// Convert a Databend day count (days since 1970-01-01) into a `NaiveDate`.
///
/// Returns `None` when the count is outside chrono's range or when adding the
/// epoch offset overflows `i32`, so every caller can fail loudly instead of
/// fabricating a plausible-looking date such as `1970-01-01`.
pub(crate) fn date_from_day_count(days: i32) -> Option<NaiveDate> {
    days.checked_add(DAYS_FROM_CE)
        .and_then(NaiveDate::from_num_days_from_ce_opt)
}

#[derive(Clone, Debug, PartialEq)]
pub enum NumberValue {
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Decimal64(i64, DecimalSize),
    Decimal128(i128, DecimalSize),
    Decimal256(i256, DecimalSize),
}

#[derive(Clone, Debug, PartialEq)]
pub enum GeoValue {
    String(String),
    Binary(Vec<u8>),
}

impl GeoValue {
    pub fn from_string(s: String, typ: GeometryDataType) -> crate::error::Result<Self> {
        match typ {
            GeometryDataType::WKB | GeometryDataType::EWKB => {
                // A caller conversion error; the result decoders turn it into
                // Protocol because their input comes from the server.
                let v = hex::decode(&s).map_err(|e| {
                    ConvertError::new("geometry", s.clone())
                        .with_message(format!("fail to unhex {typ:?} data: {e}"))
                })?;
                Ok(GeoValue::Binary(v))
            }
            _ => Ok(GeoValue::String(s)),
        }
    }

    pub fn from_binary(v: Vec<u8>, typ: GeometryDataType) -> crate::error::Result<Self> {
        match typ {
            GeometryDataType::WKB | GeometryDataType::EWKB => Ok(GeoValue::Binary(v)),
            _ => Ok(GeoValue::String(String::from_utf8(v).map_err(|e| {
                ConvertError::new(
                    "geometry",
                    String::from_utf8_lossy(e.as_bytes()).into_owned(),
                )
                .with_message(format!("fail to decode {typ:?} data as utf-8: {e}"))
            })?)),
        }
    }

    pub fn to_string(&self) -> Cow<'_, String> {
        match self {
            Self::String(s) => Cow::Borrowed(s),
            Self::Binary(v) => Cow::Owned(hex::encode_upper(v)),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    EmptyArray,
    EmptyMap,
    Boolean(bool),
    Binary(Vec<u8>),
    String(String),
    Number(NumberValue),
    /// Microseconds from 1970-01-01 00:00:00 UTC
    Timestamp(DateTime<Tz>),
    TimestampTz(DateTime<FixedOffset>),
    /// Wall-clock time without a timezone (`TIMESTAMP_NTZ`).
    TimestampNtz(NaiveDateTime),
    Date(i32),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Tuple(Vec<Value>),
    Bitmap(String),
    Variant(String),
    Geometry(GeoValue),
    Geography(GeoValue),
    Interval(String),
    Vector(Vec<f32>),
}

impl Value {
    pub fn get_type(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::EmptyArray => DataType::EmptyArray,
            Self::EmptyMap => DataType::EmptyMap,
            Self::Boolean(_) => DataType::Boolean,
            Self::Binary(_) => DataType::Binary,
            Self::String(_) => DataType::String,
            Self::Number(n) => match n {
                NumberValue::Int8(_) => DataType::Number(NumberDataType::Int8),
                NumberValue::Int16(_) => DataType::Number(NumberDataType::Int16),
                NumberValue::Int32(_) => DataType::Number(NumberDataType::Int32),
                NumberValue::Int64(_) => DataType::Number(NumberDataType::Int64),
                NumberValue::UInt8(_) => DataType::Number(NumberDataType::UInt8),
                NumberValue::UInt16(_) => DataType::Number(NumberDataType::UInt16),
                NumberValue::UInt32(_) => DataType::Number(NumberDataType::UInt32),
                NumberValue::UInt64(_) => DataType::Number(NumberDataType::UInt64),
                NumberValue::Float32(_) => DataType::Number(NumberDataType::Float32),
                NumberValue::Float64(_) => DataType::Number(NumberDataType::Float64),
                NumberValue::Decimal64(_, s) => DataType::Decimal(DecimalDataType::Decimal64(*s)),
                NumberValue::Decimal128(_, s) => DataType::Decimal(DecimalDataType::Decimal128(*s)),
                NumberValue::Decimal256(_, s) => DataType::Decimal(DecimalDataType::Decimal256(*s)),
            },
            Self::Timestamp(_) => DataType::Timestamp,
            Self::TimestampTz(_) => DataType::TimestampTz,
            Self::TimestampNtz(_) => DataType::TimestampNtz,
            Self::Date(_) => DataType::Date,
            Self::Interval(_) => DataType::Interval,
            Self::Array(vals) => {
                if vals.is_empty() {
                    DataType::EmptyArray
                } else {
                    DataType::Array(Box::new(vals[0].get_type()))
                }
            }
            Self::Map(kvs) => {
                if kvs.is_empty() {
                    DataType::EmptyMap
                } else {
                    let inner_ty = DataType::Tuple(vec![kvs[0].0.get_type(), kvs[0].1.get_type()]);
                    DataType::Map(Box::new(inner_ty))
                }
            }
            Self::Tuple(vals) => {
                let inner_tys = vals.iter().map(|v| v.get_type()).collect::<Vec<_>>();
                DataType::Tuple(inner_tys)
            }
            Self::Bitmap(_) => DataType::Bitmap,
            Self::Variant(_) => DataType::Variant,
            Self::Geometry(_) => DataType::Geometry,
            Self::Geography(_) => DataType::Geography,
            Self::Vector(v) => DataType::Vector(v.len() as u64),
        }
    }
}
