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

use crate::_macro_internal::Value;
use crate::value::base::{date_from_day_count, NumberValue, TIMESTAMP_FORMAT};
use crate::value::format::display::{display_decimal_128, display_decimal_256};

// Unlike result display, a bound instant must not depend on the session timezone.
fn timestamp_param(dt: chrono::DateTime<chrono::FixedOffset>) -> String {
    // Do not round historical sub-minute offsets to a different instant.
    let format = if dt.offset().local_minus_utc() % 60 == 0 {
        "%Y-%m-%d %H:%M:%S%.6f%:z"
    } else {
        "%Y-%m-%d %H:%M:%S%.6f%::z"
    };
    dt.format(format).to_string()
}

impl Value {
    /// Convert a Value to a serde_json::Value for use in Params.
    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            Value::Null => serde_json::Value::Null,
            Value::EmptyArray => serde_json::json!([]),
            Value::EmptyMap => serde_json::json!({}),
            Value::Boolean(b) => serde_json::Value::Bool(*b),
            Value::String(s) => serde_json::Value::String(s.clone()),
            Value::Number(n) => match n {
                NumberValue::Int8(v) => serde_json::json!(v),
                NumberValue::Int16(v) => serde_json::json!(v),
                NumberValue::Int32(v) => serde_json::json!(v),
                NumberValue::Int64(v) => serde_json::json!(v),
                NumberValue::UInt8(v) => serde_json::json!(v),
                NumberValue::UInt16(v) => serde_json::json!(v),
                NumberValue::UInt32(v) => serde_json::json!(v),
                NumberValue::UInt64(v) => serde_json::json!(v),
                // JSON has no non-finite numbers. Bind their SQL castable text
                // instead of letting serde_json silently turn them into null.
                NumberValue::Float32(v) if !v.is_finite() => {
                    serde_json::Value::String(v.to_string())
                }
                NumberValue::Float64(v) if !v.is_finite() => {
                    serde_json::Value::String(v.to_string())
                }
                NumberValue::Float32(v) => serde_json::json!(v),
                NumberValue::Float64(v) => serde_json::json!(v),
                NumberValue::Decimal64(v, s) => {
                    serde_json::Value::String(display_decimal_128(*v as i128, s.scale))
                }
                NumberValue::Decimal128(v, s) => {
                    serde_json::Value::String(display_decimal_128(*v, s.scale))
                }
                NumberValue::Decimal256(v, s) => {
                    serde_json::Value::String(display_decimal_256(*v, s.scale))
                }
            },
            Value::Timestamp(dt) => serde_json::Value::String(timestamp_param(dt.fixed_offset())),
            Value::TimestampTz(dt) => serde_json::Value::String(timestamp_param(*dt)),
            Value::TimestampNtz(dt) => {
                serde_json::Value::String(dt.format(TIMESTAMP_FORMAT).to_string())
            }
            Value::Date(d) => match date_from_day_count(*d) {
                Some(date) => serde_json::Value::String(date.format("%Y-%m-%d").to_string()),
                // Out of range: emit the raw day count rather than a fake
                // 1970-01-01 so the server rejects the value instead of storing
                // a plausible-looking date.
                None => serde_json::Value::Number((*d).into()),
            },
            Value::Binary(b) => serde_json::Value::String(hex::encode(b)),
            Value::Array(arr) => {
                serde_json::Value::Array(arr.iter().map(|v| v.to_json_value()).collect())
            }
            Value::Map(map) => {
                let obj: serde_json::Map<String, serde_json::Value> = map
                    .iter()
                    .map(|(k, v)| {
                        let key = match k {
                            Value::String(s) => s.clone(),
                            other => other.to_sql_string(),
                        };
                        (key, v.to_json_value())
                    })
                    .collect();
                serde_json::Value::Object(obj)
            }
            Value::Tuple(tuple) => {
                serde_json::Value::Array(tuple.iter().map(|v| v.to_json_value()).collect())
            }
            Value::Bitmap(b) => serde_json::Value::String(b.clone()),
            Value::Variant(v) => serde_json::Value::String(v.clone()),
            Value::Geometry(g) => serde_json::Value::String(g.to_string().into_owned()),
            Value::Geography(g) => serde_json::Value::String(g.to_string().into_owned()),
            Value::Interval(i) => serde_json::Value::String(i.clone()),
            Value::Vector(v) => {
                serde_json::Value::Array(v.iter().map(|f| Value::from(f).to_json_value()).collect())
            }
        }
    }

    // Parameter binding uses to_json_value followed by the driver's SQL literal formatter.
    pub fn to_sql_string(&self) -> String {
        match self {
            Value::Null => "NULL".to_string(),
            Value::Boolean(b) => {
                if *b {
                    "TRUE".to_string()
                } else {
                    "FALSE".to_string()
                }
            }
            Value::String(s) => format!("'{}'", s),
            Value::Number(n) => n.to_string(),
            Value::Timestamp(dt) => format!("'{}'", timestamp_param(dt.fixed_offset())),
            Value::TimestampTz(dt) => format!("'{}'", timestamp_param(*dt)),
            Value::TimestampNtz(dt) => {
                format!("'{}'", dt.format(TIMESTAMP_FORMAT))
            }
            Value::Date(d) => match date_from_day_count(*d) {
                Some(date) => format!("'{}'", date.format("%Y-%m-%d")),
                // Out of range: emit the raw day count so the server rejects it
                // rather than silently storing a fake 1970-01-01.
                None => d.to_string(),
            },
            Value::Binary(b) => format!("'{}'", hex::encode(b)),
            Value::Array(arr) => {
                let items: Vec<String> = arr.iter().map(|v| v.to_sql_string()).collect();
                format!("[{}]", items.join(", "))
            }
            Value::Map(map) => {
                let items: Vec<String> = map
                    .iter()
                    .map(|(k, v)| format!("{}: {}", k.to_sql_string(), v.to_sql_string()))
                    .collect();
                format!("{{{}}}", items.join(", "))
            }
            Value::Tuple(tuple) => {
                let items: Vec<String> = tuple.iter().map(|v| v.to_sql_string()).collect();
                format!("({})", items.join(", "))
            }
            Value::Bitmap(b) => format!("'{}'", b),
            Value::Variant(v) => format!("'{}'", v),
            Value::Geometry(g) => format!("'{}'", g.to_string()),
            Value::Geography(g) => format!("'{}'", g.to_string()),
            Value::Interval(i) => format!("'{}'", i),
            Value::Vector(v) => {
                let items: Vec<String> = v.iter().map(|f| f.to_string()).collect();
                format!("[{}]", items.join(", "))
            }
            Value::EmptyArray => "[]".to_string(),
            Value::EmptyMap => "{}".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_client::schema::DecimalSize;
    use ethnum::i256;

    use crate::value::{NumberValue, Value};

    #[test]
    fn to_json_value_preserves_decimal_scale() {
        let size = DecimalSize {
            precision: 10,
            scale: 2,
        };

        assert_eq!(
            Value::Number(NumberValue::Decimal64(12345, size)).to_json_value(),
            serde_json::json!("123.45")
        );
        assert_eq!(
            Value::Number(NumberValue::Decimal128(-12345, size)).to_json_value(),
            serde_json::json!("-123.45")
        );
        assert_eq!(
            Value::Number(NumberValue::Decimal256(i256::from(12345), size)).to_json_value(),
            serde_json::json!("123.45")
        );
    }

    #[test]
    fn out_of_range_date_is_not_a_fake_date() {
        // A day count outside chrono's range must not silently become
        // 1970-01-01; the raw count is emitted instead so the server rejects it.
        let above = Value::Date(i32::MAX);
        assert_eq!(above.to_json_value(), serde_json::json!(i32::MAX));
        assert_eq!(above.to_sql_string(), i32::MAX.to_string());

        // The epoch offset addition must not overflow either.
        let below = Value::Date(i32::MIN);
        assert_eq!(below.to_json_value(), serde_json::json!(i32::MIN));
    }
}
