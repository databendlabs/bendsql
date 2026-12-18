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

use super::{Interval, NumberValue, Value};
use crate::error::{DecodeError, Error};
use crate::value::base::{date_from_day_count, GeoValue};
use arrow_array::{
    Array as ArrowArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    Decimal64Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, MapArray, StringArray,
    StringViewArray, StructArray, TimestampMicrosecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, TimeUnit};
use chrono::{DateTime, FixedOffset};
use databend_client::schema::{
    DecimalSize, ARROW_EXT_TYPE_BITMAP, ARROW_EXT_TYPE_EMPTY_ARRAY, ARROW_EXT_TYPE_EMPTY_MAP,
    ARROW_EXT_TYPE_GEOGRAPHY, ARROW_EXT_TYPE_GEOMETRY, ARROW_EXT_TYPE_INTERVAL,
    ARROW_EXT_TYPE_TIMESTAMP_NTZ, ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE, ARROW_EXT_TYPE_VARIANT,
    ARROW_EXT_TYPE_VECTOR, EXTENSION_KEY,
};
use databend_client::ResultFormatSettings;
use ethnum::i256;
use jsonb::RawJsonb;

/// The in-memory representation of the MonthDayMicros variant of the "Interval" logical type.
#[allow(non_camel_case_types)]
#[repr(C)]
struct months_days_micros(pub i128);

/// Mask for extracting the lower 64 bits (microseconds).
const MICROS_MASK: i128 = 0xFFFFFFFFFFFFFFFF;
/// Mask for extracting the middle 32 bits (days or months).
const DAYS_MONTHS_MASK: i128 = 0xFFFFFFFF;

impl months_days_micros {
    #[inline]
    pub fn months(&self) -> i32 {
        ((self.0 >> 96) & DAYS_MONTHS_MASK) as i32
    }

    #[inline]
    pub fn days(&self) -> i32 {
        ((self.0 >> 64) & DAYS_MONTHS_MASK) as i32
    }

    #[inline]
    pub fn microseconds(&self) -> i64 {
        (self.0 & MICROS_MASK) as i64
    }
}

impl
    TryFrom<(
        &ArrowField,
        &Arc<dyn ArrowArray>,
        usize,
        &ResultFormatSettings,
    )> for Value
{
    type Error = Error;
    fn try_from(
        (field, array, seq, settings): (
            &ArrowField,
            &Arc<dyn ArrowArray>,
            usize,
            &ResultFormatSettings,
        ),
    ) -> std::result::Result<Self, Self::Error> {
        Self::decode_arrow(field, array, seq, settings).map_err(Error::into_protocol)
    }
}

impl Value {
    fn decode_arrow(
        field: &ArrowField,
        array: &Arc<dyn ArrowArray>,
        seq: usize,
        settings: &ResultFormatSettings,
    ) -> std::result::Result<Self, Error> {
        if let Some(extend_type) = field.metadata().get(EXTENSION_KEY) {
            return match extend_type.as_str() {
                ARROW_EXT_TYPE_EMPTY_ARRAY => Ok(Value::EmptyArray),
                ARROW_EXT_TYPE_EMPTY_MAP => Ok(Value::EmptyMap),
                ARROW_EXT_TYPE_VARIANT => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.data_type() {
                        ArrowDataType::Utf8 => match array.as_any().downcast_ref::<StringArray>() {
                            Some(array) => Ok(Value::Variant(array.value(seq).to_string())),
                            None => Err(DecodeError::new("variant", format!("{array:?}")).into()),
                        },
                        ArrowDataType::LargeUtf8 => {
                            match array.as_any().downcast_ref::<LargeStringArray>() {
                                Some(array) => Ok(Value::Variant(array.value(seq).to_string())),
                                None => {
                                    Err(DecodeError::new("variant", format!("{array:?}")).into())
                                }
                            }
                        }
                        ArrowDataType::LargeBinary => {
                            match array.as_any().downcast_ref::<LargeBinaryArray>() {
                                Some(array) => {
                                    if settings.arrow_result_version.unwrap_or_default() > 1 {
                                        Ok(Value::Variant(
                                            String::from_utf8_lossy(array.value(seq)).into_owned(),
                                        ))
                                    } else {
                                        Ok(Value::Variant(
                                            RawJsonb::new(array.value(seq)).to_string(),
                                        ))
                                    }
                                }
                                None => {
                                    Err(DecodeError::new("variant", format!("{array:?}")).into())
                                }
                            }
                        }
                        _ => Err(DecodeError::new("variant", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.as_any().downcast_ref::<Decimal128Array>() {
                        Some(array) => {
                            let v = array.value(seq);
                            let unix_ts = v as u64 as i64;
                            let offset = (v >> 64) as i32;
                            let offset = FixedOffset::east_opt(offset).ok_or_else(|| {
                                Error::protocol(format!("invalid offset: {offset}"))
                            })?;
                            let timestamp =
                                DateTime::from_timestamp_micros(unix_ts).ok_or_else(|| {
                                    Error::protocol(format!("Invalid timestamp_micros {unix_ts}"))
                                })?;
                            Ok(Value::TimestampTz(timestamp.with_timezone(&offset)))
                        }
                        None => Err(DecodeError::new("Interval", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_TIMESTAMP_NTZ => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    // Civil microseconds: reading them as UTC applies no offset.
                    match array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                        Some(array) => {
                            let ts = array.value(seq);
                            let dt = DateTime::from_timestamp_micros(ts).ok_or_else(|| {
                                Error::protocol(format!("Invalid timestamp_micros {ts}"))
                            })?;
                            Ok(Value::TimestampNtz(dt.naive_utc()))
                        }
                        None => Err(DecodeError::new("timestamp_ntz", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_INTERVAL => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.as_any().downcast_ref::<Decimal128Array>() {
                        Some(array) => {
                            let res = months_days_micros(array.value(seq));
                            Ok(Value::Interval(
                                Interval {
                                    months: res.months(),
                                    days: res.days(),
                                    micros: res.microseconds(),
                                }
                                .to_string(),
                            ))
                        }
                        None => Err(DecodeError::new("Interval", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_BITMAP => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.as_any().downcast_ref::<LargeBinaryArray>() {
                        Some(array) => {
                            let rb = roaring::RoaringTreemap::deserialize_from(array.value(seq))
                                .map_err(|e| DecodeError::new("bitmap", e.to_string()))?;
                            let raw = rb.into_iter().collect::<Vec<_>>();
                            let s = itertools::join(raw.iter(), ",");
                            Ok(Value::Bitmap(s))
                        }
                        None => Err(DecodeError::new("bitmap", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_GEOMETRY => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.as_any().downcast_ref::<LargeBinaryArray>() {
                        Some(array) => Ok(Value::Geometry(GeoValue::from_binary(
                            array.value(seq).to_vec(),
                            settings.geometry_output_format,
                        )?)),
                        None => Err(DecodeError::new("geometry", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_GEOGRAPHY => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match array.as_any().downcast_ref::<LargeBinaryArray>() {
                        Some(array) => Ok(Value::Geography(GeoValue::from_binary(
                            array.value(seq).to_vec(),
                            settings.geometry_output_format,
                        )?)),
                        None => Err(DecodeError::new("geography", format!("{array:?}")).into()),
                    }
                }
                ARROW_EXT_TYPE_VECTOR => {
                    if field.is_nullable() && array.is_null(seq) {
                        return Ok(Value::Null);
                    }
                    match field.data_type() {
                        ArrowDataType::FixedSizeList(_, dimension) => {
                            match array
                                .as_any()
                                .downcast_ref::<arrow_array::FixedSizeListArray>()
                            {
                                Some(inner_array) => {
                                    match inner_array
                                        .value(seq)
                                        .as_any()
                                        .downcast_ref::<Float32Array>()
                                    {
                                        Some(inner_array) => {
                                            let dimension = *dimension as usize;
                                            let mut values = Vec::with_capacity(dimension);
                                            for i in 0..dimension {
                                                let value = inner_array.value(i);
                                                values.push(value);
                                            }
                                            Ok(Value::Vector(values))
                                        }
                                        None => Err(DecodeError::new(
                                            "vector float32",
                                            format!("{inner_array:?}"),
                                        )
                                        .into()),
                                    }
                                }
                                None => {
                                    Err(DecodeError::new("vector", format!("{array:?}")).into())
                                }
                            }
                        }
                        arrow_type => Err(DecodeError::new(
                            "vector",
                            format!("Unsupported Arrow type: {arrow_type:?}"),
                        )
                        .into()),
                    }
                }
                _ => Err(DecodeError::new(
                    "extension",
                    format!("Unsupported extension datatype for arrow field: {field:?}"),
                )
                .into()),
            };
        }

        if field.is_nullable() && array.is_null(seq) {
            return Ok(Value::Null);
        }
        match field.data_type() {
            ArrowDataType::Null => Ok(Value::Null),
            ArrowDataType::Boolean => match array.as_any().downcast_ref::<BooleanArray>() {
                Some(array) => Ok(Value::Boolean(array.value(seq))),
                None => Err(DecodeError::new("bool", format!("{array:?}")).into()),
            },
            ArrowDataType::Int8 => match array.as_any().downcast_ref::<Int8Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Int8(array.value(seq)))),
                None => Err(DecodeError::new("int8", format!("{array:?}")).into()),
            },
            ArrowDataType::Int16 => match array.as_any().downcast_ref::<Int16Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Int16(array.value(seq)))),
                None => Err(DecodeError::new("int16", format!("{array:?}")).into()),
            },
            ArrowDataType::Int32 => match array.as_any().downcast_ref::<Int32Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Int32(array.value(seq)))),
                None => Err(DecodeError::new("int64", format!("{array:?}")).into()),
            },
            ArrowDataType::Int64 => match array.as_any().downcast_ref::<Int64Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Int64(array.value(seq)))),
                None => Err(DecodeError::new("int64", format!("{array:?}")).into()),
            },
            ArrowDataType::UInt8 => match array.as_any().downcast_ref::<UInt8Array>() {
                Some(array) => Ok(Value::Number(NumberValue::UInt8(array.value(seq)))),
                None => Err(DecodeError::new("uint8", format!("{array:?}")).into()),
            },
            ArrowDataType::UInt16 => match array.as_any().downcast_ref::<UInt16Array>() {
                Some(array) => Ok(Value::Number(NumberValue::UInt16(array.value(seq)))),
                None => Err(DecodeError::new("uint16", format!("{array:?}")).into()),
            },
            ArrowDataType::UInt32 => match array.as_any().downcast_ref::<UInt32Array>() {
                Some(array) => Ok(Value::Number(NumberValue::UInt32(array.value(seq)))),
                None => Err(DecodeError::new("uint32", format!("{array:?}")).into()),
            },
            ArrowDataType::UInt64 => match array.as_any().downcast_ref::<UInt64Array>() {
                Some(array) => Ok(Value::Number(NumberValue::UInt64(array.value(seq)))),
                None => Err(DecodeError::new("uint64", format!("{array:?}")).into()),
            },
            ArrowDataType::Float32 => match array.as_any().downcast_ref::<Float32Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Float32(array.value(seq)))),
                None => Err(DecodeError::new("float32", format!("{array:?}")).into()),
            },
            ArrowDataType::Float64 => match array.as_any().downcast_ref::<Float64Array>() {
                Some(array) => Ok(Value::Number(NumberValue::Float64(array.value(seq)))),
                None => Err(DecodeError::new("float64", format!("{array:?}")).into()),
            },
            ArrowDataType::Decimal64(p, s) => {
                match array.as_any().downcast_ref::<Decimal64Array>() {
                    Some(array) => Ok(Value::Number(NumberValue::Decimal64(
                        array.value(seq),
                        DecimalSize {
                            precision: *p,
                            scale: *s as u8,
                        },
                    ))),
                    None => Err(DecodeError::new("Decimal64", format!("{array:?}")).into()),
                }
            }
            ArrowDataType::Decimal128(p, s) => {
                match array.as_any().downcast_ref::<Decimal128Array>() {
                    Some(array) => Ok(Value::Number(NumberValue::Decimal128(
                        array.value(seq),
                        DecimalSize {
                            precision: *p,
                            scale: *s as u8,
                        },
                    ))),
                    None => Err(DecodeError::new("Decimal128", format!("{array:?}")).into()),
                }
            }
            ArrowDataType::Decimal256(p, s) => {
                match array.as_any().downcast_ref::<Decimal256Array>() {
                    Some(array) => {
                        let v = array.value(seq);
                        let v = i256::from_le_bytes(v.to_le_bytes());
                        Ok(Value::Number(NumberValue::Decimal256(
                            v,
                            DecimalSize {
                                precision: *p,
                                scale: *s as u8,
                            },
                        )))
                    }
                    None => Err(DecodeError::new("Decimal256", format!("{array:?}")).into()),
                }
            }

            ArrowDataType::Binary => match array.as_any().downcast_ref::<BinaryArray>() {
                Some(array) => Ok(Value::Binary(array.value(seq).to_vec())),
                None => Err(DecodeError::new("binary", format!("{array:?}")).into()),
            },
            ArrowDataType::LargeBinary | ArrowDataType::FixedSizeBinary(_) => {
                match array.as_any().downcast_ref::<LargeBinaryArray>() {
                    Some(array) => Ok(Value::Binary(array.value(seq).to_vec())),
                    None => Err(DecodeError::new("large binary", format!("{array:?}")).into()),
                }
            }
            ArrowDataType::Utf8 => match array.as_any().downcast_ref::<StringArray>() {
                Some(array) => Ok(Value::String(array.value(seq).to_string())),
                None => Err(DecodeError::new("string", format!("{array:?}")).into()),
            },
            ArrowDataType::LargeUtf8 => match array.as_any().downcast_ref::<LargeStringArray>() {
                Some(array) => Ok(Value::String(array.value(seq).to_string())),
                None => Err(DecodeError::new("large string", format!("{array:?}")).into()),
            },
            ArrowDataType::Utf8View => match array.as_any().downcast_ref::<StringViewArray>() {
                Some(array) => Ok(Value::String(array.value(seq).to_string())),
                None => Err(DecodeError::new("string view", format!("{array:?}")).into()),
            },
            // we only support timestamp in microsecond in databend
            ArrowDataType::Timestamp(unit, tz) => {
                match array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                    Some(array) => {
                        if unit != &TimeUnit::Microsecond {
                            return Err(DecodeError::new("timestamp", format!("{array:?}"))
                                .with_message(format!(
                                    "unsupported timestamp unit: {unit:?}, only support microsecond"
                                ))
                                .into());
                        }
                        let ts = array.value(seq);
                        match tz {
                            None => {
                                let timestamp =
                                    DateTime::from_timestamp_micros(ts).ok_or_else(|| {
                                        Error::protocol(format!("Invalid timestamp_micros {ts}"))
                                    })?;
                                let dt = timestamp.with_timezone(&settings.timezone);
                                Ok(Value::Timestamp(dt))
                            }
                            Some(tz) => Err(DecodeError::new("timestamp", format!("{array:?}"))
                                .with_message(format!("non-UTC timezone not supported: {tz:?}"))
                                .into()),
                        }
                    }
                    None => Err(DecodeError::new("timestamp", format!("{array:?}")).into()),
                }
            }
            ArrowDataType::Date32 => match array.as_any().downcast_ref::<Date32Array>() {
                Some(array) => {
                    let days = array.value(seq);
                    // Accept only dates the value conversions can represent.
                    match date_from_day_count(days) {
                        Some(_) => Ok(Value::Date(days)),
                        None => Err(DecodeError::new("date", days.to_string())
                            .with_message("out of range".to_string())
                            .into()),
                    }
                }
                None => Err(DecodeError::new("date", format!("{array:?}")).into()),
            },
            ArrowDataType::List(f) => match array.as_any().downcast_ref::<ListArray>() {
                Some(array) => {
                    let inner_array = unsafe { array.value_unchecked(seq) };
                    let mut values = Vec::with_capacity(inner_array.len());
                    for i in 0..inner_array.len() {
                        let value = Value::try_from((f.as_ref(), &inner_array, i, settings))?;
                        values.push(value);
                    }
                    Ok(Value::Array(values))
                }
                None => Err(DecodeError::new("list", format!("{array:?}")).into()),
            },
            ArrowDataType::LargeList(f) => match array.as_any().downcast_ref::<LargeListArray>() {
                Some(array) => {
                    let inner_array = unsafe { array.value_unchecked(seq) };
                    let mut values = Vec::with_capacity(inner_array.len());
                    for i in 0..inner_array.len() {
                        let value = Value::try_from((f.as_ref(), &inner_array, i, settings))?;
                        values.push(value);
                    }
                    Ok(Value::Array(values))
                }
                None => Err(DecodeError::new("large list", format!("{array:?}")).into()),
            },
            ArrowDataType::Map(f, _) => match array.as_any().downcast_ref::<MapArray>() {
                Some(array) => {
                    if let ArrowDataType::Struct(fs) = f.data_type() {
                        if fs.len() < 2 {
                            return Err(DecodeError::new(
                                "map",
                                format!("map struct must have at least two fields: {array:?}"),
                            )
                            .into());
                        }
                        let inner_array = unsafe { array.value_unchecked(seq) };
                        let mut values = Vec::with_capacity(inner_array.len());
                        for i in 0..inner_array.len() {
                            let key = Value::try_from((
                                fs[0].as_ref(),
                                inner_array.column(0),
                                i,
                                settings,
                            ))?;
                            let val = Value::try_from((
                                fs[1].as_ref(),
                                inner_array.column(1),
                                i,
                                settings,
                            ))?;
                            values.push((key, val));
                        }
                        Ok(Value::Map(values))
                    } else {
                        Err(DecodeError::new("invalid map inner type", format!("{array:?}")).into())
                    }
                }
                None => Err(DecodeError::new("map", format!("{array:?}")).into()),
            },
            ArrowDataType::Struct(fs) => match array.as_any().downcast_ref::<StructArray>() {
                Some(array) => {
                    let mut values = Vec::with_capacity(array.len());
                    for (f, inner_array) in fs.iter().zip(array.columns().iter()) {
                        let value = Value::try_from((f.as_ref(), inner_array, seq, settings))?;
                        values.push(value);
                    }
                    Ok(Value::Tuple(values))
                }
                None => Err(DecodeError::new("struct", format!("{array:?}")).into()),
            },
            _ => Err(DecodeError::new("unsupported data type", format!("{array:?}")).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use std::collections::HashMap;

    fn variant_field(data_type: ArrowDataType) -> ArrowField {
        ArrowField::new("v", data_type, false).with_metadata(HashMap::from([(
            EXTENSION_KEY.to_string(),
            ARROW_EXT_TYPE_VARIANT.to_string(),
        )]))
    }

    #[test]
    fn negative_scale_decimal_fails_to_convert_without_panicking() {
        // Arrow allows negative scales; the decoder does not support them yet,
        // so converting such a value must return an error.
        let field = ArrowField::new("d", ArrowDataType::Decimal128(10, -1), false);
        let array: ArrayRef = Arc::new(
            Decimal128Array::from(vec![10])
                .with_precision_and_scale(10, -1)
                .unwrap(),
        );
        let settings = ResultFormatSettings::default();
        let value = Value::try_from((&field, &array, 0, &settings)).unwrap();
        for result in [
            f64::try_from(value.clone()).map(|_| ()),
            f32::try_from(value.clone()).map(|_| ()),
            i64::try_from(value).map(|_| ()),
        ] {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("unsupported decimal scale"), "{error}");
        }
    }

    #[test]
    fn decode_timestamp_ntz_ignores_session_timezone() {
        let field = ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )
        .with_metadata(HashMap::from([(
            EXTENSION_KEY.to_string(),
            ARROW_EXT_TYPE_TIMESTAMP_NTZ.to_string(),
        )]));
        // 2024-03-10 02:30:00.123456 in civil microseconds.
        let array: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
            Some(1_710_037_800_123_456),
            None,
        ]));
        let settings = ResultFormatSettings {
            timezone: "Asia/Shanghai".parse().unwrap(),
            ..ResultFormatSettings::default()
        };

        let value = Value::try_from((&field, &array, 0, &settings)).unwrap();
        assert_eq!(value.to_string(), "2024-03-10 02:30:00.123456");
        assert!(matches!(value, Value::TimestampNtz(_)));
        assert_eq!(
            Value::try_from((&field, &array, 1, &settings)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn decode_date_rejects_days_out_of_range() {
        let field = ArrowField::new("d", ArrowDataType::Date32, false);
        let array: ArrayRef = Arc::new(Date32Array::from(vec![19_000, i32::MAX]));
        let settings = ResultFormatSettings::default();

        let value = Value::try_from((&field, &array, 0, &settings)).unwrap();
        assert_eq!(value.to_string(), "2022-01-08");
        // A decoded Date always converts; a bad day count is the server's.
        let err = Value::try_from((&field, &array, 1, &settings)).unwrap_err();
        assert_eq!(err.sql_state(), "08P01", "{err}");
    }

    #[test]
    fn decode_variant_from_utf8_array() {
        let field = variant_field(ArrowDataType::Utf8);
        let array: ArrayRef = Arc::new(StringArray::from(vec!["{\"a\":1}"]));

        let value = Value::try_from((&field, &array, 0, &ResultFormatSettings::default())).unwrap();

        assert_eq!(value, Value::Variant("{\"a\":1}".to_string()));
    }

    #[test]
    fn decode_variant_from_large_utf8_array() {
        let field = variant_field(ArrowDataType::LargeUtf8);
        let array: ArrayRef = Arc::new(LargeStringArray::from(vec!["{\"b\":2}"]));

        let value = Value::try_from((&field, &array, 0, &ResultFormatSettings::default())).unwrap();

        assert_eq!(value, Value::Variant("{\"b\":2}".to_string()));
    }

    #[test]
    fn decode_variant_from_large_binary_array_for_v2() {
        let field = variant_field(ArrowDataType::LargeBinary);
        let array: ArrayRef = Arc::new(LargeBinaryArray::from(vec![b"{\"c\":3}".as_slice()]));
        let settings = ResultFormatSettings {
            arrow_result_version: Some(2),
            ..ResultFormatSettings::default()
        };

        let value = Value::try_from((&field, &array, 0, &settings)).unwrap();

        assert_eq!(value, Value::Variant("{\"c\":3}".to_string()));
    }
}
