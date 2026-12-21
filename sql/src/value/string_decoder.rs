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

use super::{NumberValue, Value, DAYS_FROM_CE, TIMESTAMP_FORMAT, TIMESTAMP_TIMEZONE_FORMAT};
use crate::_macro_internal::Error;
use crate::cursor_ext::{
    collect_number, BufferReadStringExt, ReadBytesExt, ReadCheckPointExt, ReadNumberExt,
};
use crate::error::{DecodeError, Result};
use crate::value::base::GeoValue;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use chrono::{DateTime, Datelike, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone as _};
use chrono_tz::{GapInfo, Tz as TimeZone};
use databend_client::schema::{DataType, DecimalDataType, DecimalSize, NumberDataType};
use databend_client::{BinaryFormat, ResultFormatSettings};
use ethnum::i256;
use hex;
use serde::Deserialize;
use serde_json::{value::RawValue, Deserializer};
use std::io::{BufRead, Cursor};
use std::str::FromStr;

const NULL_VALUE: &str = "NULL";
const TRUE_VALUE: &str = "1";
const FALSE_VALUE: &str = "0";

impl TryFrom<(&DataType, Option<String>, &ResultFormatSettings)> for Value {
    type Error = Error;

    fn try_from(
        (t, v, settings): (&DataType, Option<String>, &ResultFormatSettings),
    ) -> Result<Self> {
        match v {
            Some(v) => Self::try_from((t, v, settings)),
            None => match t {
                DataType::Null => Ok(Self::Null),
                DataType::Nullable(_) => Ok(Self::Null),
                _ => Err(Error::protocol("NULL value for non-nullable field")),
            },
        }
    }
}

impl TryFrom<(&DataType, String, &ResultFormatSettings)> for Value {
    type Error = Error;

    fn try_from((t, v, settings): (&DataType, String, &ResultFormatSettings)) -> Result<Self> {
        Self::decode_text(t, v, settings).map_err(Error::into_protocol)
    }
}

impl Value {
    fn decode_text(t: &DataType, v: String, settings: &ResultFormatSettings) -> Result<Self> {
        match t {
            DataType::Null => Ok(Self::Null),
            DataType::EmptyArray => Ok(Self::EmptyArray),
            DataType::EmptyMap => Ok(Self::EmptyMap),
            DataType::Boolean => Ok(Self::Boolean(v == "1")),
            DataType::Binary => Ok(Self::Binary(parse_binary_value(&v, settings)?)),
            DataType::String => Ok(Self::String(v)),
            DataType::Number(NumberDataType::Int8) => {
                Ok(Self::Number(NumberValue::Int8(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::Int16) => {
                Ok(Self::Number(NumberValue::Int16(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::Int32) => {
                Ok(Self::Number(NumberValue::Int32(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::Int64) => {
                Ok(Self::Number(NumberValue::Int64(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::UInt8) => {
                Ok(Self::Number(NumberValue::UInt8(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::UInt16) => {
                Ok(Self::Number(NumberValue::UInt16(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::UInt32) => {
                Ok(Self::Number(NumberValue::UInt32(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::UInt64) => {
                Ok(Self::Number(NumberValue::UInt64(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::Float32) => {
                Ok(Self::Number(NumberValue::Float32(parse_number(&v)?)))
            }
            DataType::Number(NumberDataType::Float64) => {
                Ok(Self::Number(NumberValue::Float64(parse_number(&v)?)))
            }
            DataType::Decimal(DecimalDataType::Decimal64(size)) => {
                let d = parse_decimal(v.as_str(), *size)?;
                Ok(Self::Number(d))
            }
            DataType::Decimal(DecimalDataType::Decimal128(size)) => {
                let d = parse_decimal(v.as_str(), *size)?;
                Ok(Self::Number(d))
            }
            DataType::Decimal(DecimalDataType::Decimal256(size)) => {
                let d = parse_decimal(v.as_str(), *size)?;
                Ok(Self::Number(d))
            }
            DataType::Timestamp => parse_timestamp(v.as_str(), &settings.timezone),
            DataType::TimestampTz => {
                let t = DateTime::parse_from_str(v.as_str(), TIMESTAMP_TIMEZONE_FORMAT)
                    .map_err(Error::protocol)?;
                Ok(Self::TimestampTz(t))
            }
            DataType::TimestampNtz => Ok(Self::TimestampNtz(
                NaiveDateTime::parse_from_str(v.as_str(), TIMESTAMP_FORMAT)
                    .map_err(Error::protocol)?,
            )),
            DataType::Date => Ok(Self::Date(
                NaiveDate::parse_from_str(v.as_str(), "%Y-%m-%d")
                    .map_err(Error::protocol)?
                    .num_days_from_ce()
                    - DAYS_FROM_CE,
            )),
            DataType::Bitmap => Ok(Self::Bitmap(v)),
            DataType::Variant => Ok(Self::Variant(v)),
            DataType::Geometry => Ok(Self::Geometry(GeoValue::from_string(
                v,
                settings.geometry_output_format,
            )?)),
            DataType::Geography => Ok(Self::Geography(GeoValue::from_string(
                v,
                settings.geometry_output_format,
            )?)),
            DataType::Interval => Ok(Self::Interval(v)),
            DataType::Array(_) | DataType::Map(_) | DataType::Tuple(_) | DataType::Vector(_) => {
                let mut reader = Cursor::new(v.as_str());
                let mut decoder = ValueDecoder::new(settings.clone());
                decoder.read_field(t, &mut reader)
            }
            DataType::Nullable(inner) => match inner.as_ref() {
                DataType::String => Ok(Self::String(v.to_string())),
                _ => {
                    // not string type, try to check if it is NULL
                    // for compatible with old version server
                    if v == NULL_VALUE {
                        Ok(Self::Null)
                    } else {
                        Self::try_from((inner.as_ref(), v, settings))
                    }
                }
            },
        }
    }
}

struct ValueDecoder {
    settings: ResultFormatSettings,
    scratch: Vec<u8>,
}

impl ValueDecoder {
    fn new(settings: ResultFormatSettings) -> Self {
        Self {
            settings,
            scratch: Vec::new(),
        }
    }

    pub(super) fn read_field<R: AsRef<[u8]>>(
        &mut self,
        ty: &DataType,
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        match ty {
            DataType::Null => self.read_null(reader),
            DataType::EmptyArray => self.read_empty_array(reader),
            DataType::EmptyMap => self.read_empty_map(reader),
            DataType::Boolean => self.read_bool(reader),
            DataType::Number(NumberDataType::Int8) => self.read_int8(reader),
            DataType::Number(NumberDataType::Int16) => self.read_int16(reader),
            DataType::Number(NumberDataType::Int32) => self.read_int32(reader),
            DataType::Number(NumberDataType::Int64) => self.read_int64(reader),
            DataType::Number(NumberDataType::UInt8) => self.read_uint8(reader),
            DataType::Number(NumberDataType::UInt16) => self.read_uint16(reader),
            DataType::Number(NumberDataType::UInt32) => self.read_uint32(reader),
            DataType::Number(NumberDataType::UInt64) => self.read_uint64(reader),
            DataType::Number(NumberDataType::Float32) => self.read_float32(reader),
            DataType::Number(NumberDataType::Float64) => self.read_float64(reader),
            DataType::Decimal(DecimalDataType::Decimal64(size)) => self.read_decimal(size, reader),
            DataType::Decimal(DecimalDataType::Decimal128(size)) => self.read_decimal(size, reader),
            DataType::Decimal(DecimalDataType::Decimal256(size)) => self.read_decimal(size, reader),
            DataType::String => self.read_string(reader),
            DataType::Binary => self.read_binary(reader),
            DataType::Timestamp => self.read_timestamp(reader),
            DataType::TimestampTz => self.read_timestamp_tz(reader),
            DataType::TimestampNtz => self.read_timestamp_ntz(reader),
            DataType::Date => self.read_date(reader),
            DataType::Bitmap => self.read_bitmap(reader),
            DataType::Variant => self.read_variant(reader),
            DataType::Geometry => self.read_geometry(reader),
            DataType::Interval => self.read_interval(reader),
            DataType::Geography => self.read_geography(reader),
            DataType::Array(inner_ty) => self.read_array(inner_ty.as_ref(), reader),
            DataType::Map(inner_ty) => self.read_map(inner_ty.as_ref(), reader),
            DataType::Tuple(inner_tys) => self.read_tuple(inner_tys.as_ref(), reader),
            DataType::Vector(dimension) => self.read_vector(*dimension as usize, reader),
            DataType::Nullable(inner_ty) => self.read_nullable(inner_ty.as_ref(), reader),
        }
    }

    fn match_bytes<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>, bs: &[u8]) -> bool {
        let pos = reader.checkpoint();
        if reader.ignore_bytes(bs) {
            true
        } else {
            reader.rollback(pos);
            false
        }
    }

    fn read_null<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        if self.match_bytes(reader, NULL_VALUE.as_bytes()) {
            Ok(Value::Null)
        } else {
            let buf = reader.fill_buf()?;
            Err(DecodeError::new("null", String::from_utf8_lossy(buf).to_string()).into())
        }
    }

    fn read_bool<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        if self.match_bytes(reader, TRUE_VALUE.as_bytes()) {
            Ok(Value::Boolean(true))
        } else if self.match_bytes(reader, FALSE_VALUE.as_bytes()) {
            Ok(Value::Boolean(false))
        } else {
            let buf = reader.fill_buf()?;
            Err(DecodeError::new("boolean", String::from_utf8_lossy(buf).to_string()).into())
        }
    }

    fn read_int8<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: i8 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::Int8(v)))
    }

    fn read_int16<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: i16 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::Int16(v)))
    }

    fn read_int32<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: i32 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::Int32(v)))
    }

    fn read_int64<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: i64 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::Int64(v)))
    }

    fn read_uint8<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: u8 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::UInt8(v)))
    }

    fn read_uint16<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: u16 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::UInt16(v)))
    }

    fn read_uint32<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: u32 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::UInt32(v)))
    }

    fn read_uint64<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: u64 = reader.read_int_text()?;
        Ok(Value::Number(NumberValue::UInt64(v)))
    }

    fn read_float32<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: f32 = reader.read_float_text()?;
        Ok(Value::Number(NumberValue::Float32(v)))
    }

    fn read_float64<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let v: f64 = reader.read_float_text()?;
        Ok(Value::Number(NumberValue::Float64(v)))
    }

    fn read_decimal<R: AsRef<[u8]>>(
        &self,
        size: &DecimalSize,
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        let buf = reader.fill_buf()?;
        // parser decimal need fractional part.
        // 10.00 and 10 is different value.
        let (n_in, _) = collect_number(buf);
        let v = std::str::from_utf8(&buf[..n_in]).map_err(Error::protocol)?;
        let d = parse_decimal(v, *size)?;
        reader.consume(n_in);
        Ok(Value::Number(d))
    }

    fn read_string<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let mut buf = Vec::new();
        if reader.read_quoted_text(&mut buf, b'"').is_err() {
            reader.read_quoted_text(&mut buf, b'\'')?;
        }
        Ok(Value::String(
            String::from_utf8(buf).map_err(Error::protocol)?,
        ))
    }

    fn read_binary<R: AsRef<[u8]>>(&mut self, reader: &mut Cursor<R>) -> Result<Value> {
        if let Some(quote @ (b'"' | b'\'')) = reader.peek_byte() {
            self.scratch.clear();
            reader.read_quoted_text(&mut self.scratch, quote)?;
            let text = std::str::from_utf8(&self.scratch).map_err(Error::protocol)?;
            return Ok(Value::Binary(parse_binary_value(text, &self.settings)?));
        }

        let buf = reader.fill_buf()?;
        let n = collect_binary_token(buf);
        // Databend v1.2.979-nightly still emits empty binary tokens (e.g. [,AB]).
        // Remove this case once all supported servers include databendlabs/databend#21522.
        // Leave the delimiter for the enclosing array, tuple or map to validate.
        if n == 0 && !buf.first().is_some_and(is_binary_delimiter) {
            return Err(DecodeError::new("binary", String::from_utf8_lossy(buf).into()).into());
        }
        let text = std::str::from_utf8(&buf[..n]).map_err(Error::protocol)?;
        let result = parse_binary_value(text, &self.settings);
        reader.consume(n);
        Ok(Value::Binary(result?))
    }

    fn read_quoted_text_into_scratch<R: AsRef<[u8]>>(
        &mut self,
        reader: &mut Cursor<R>,
    ) -> Result<()> {
        self.scratch.clear();
        if reader.read_quoted_text(&mut self.scratch, b'"').is_err() {
            reader.read_quoted_text(&mut self.scratch, b'\'')?;
        }
        Ok(())
    }

    fn read_date<R: AsRef<[u8]>>(&mut self, reader: &mut Cursor<R>) -> Result<Value> {
        self.read_quoted_text_into_scratch(reader)?;
        let v = std::str::from_utf8(&self.scratch).map_err(Error::protocol)?;
        let days = NaiveDate::parse_from_str(v, "%Y-%m-%d")
            .map_err(Error::protocol)?
            .num_days_from_ce()
            - DAYS_FROM_CE;
        Ok(Value::Date(days))
    }

    fn read_timestamp<R: AsRef<[u8]>>(&mut self, reader: &mut Cursor<R>) -> Result<Value> {
        self.read_quoted_text_into_scratch(reader)?;
        let v = std::str::from_utf8(&self.scratch).map_err(Error::protocol)?;
        parse_timestamp(v, &self.settings.timezone)
    }

    fn read_timestamp_tz<R: AsRef<[u8]>>(&mut self, reader: &mut Cursor<R>) -> Result<Value> {
        self.read_quoted_text_into_scratch(reader)?;
        let v = std::str::from_utf8(&self.scratch).map_err(Error::protocol)?;
        let t = DateTime::parse_from_str(v, TIMESTAMP_TIMEZONE_FORMAT).map_err(Error::protocol)?;
        Ok(Value::TimestampTz(t))
    }

    fn read_timestamp_ntz<R: AsRef<[u8]>>(&mut self, reader: &mut Cursor<R>) -> Result<Value> {
        self.read_quoted_text_into_scratch(reader)?;
        let v = std::str::from_utf8(&self.scratch).map_err(Error::protocol)?;
        Ok(Value::TimestampNtz(
            NaiveDateTime::parse_from_str(v, TIMESTAMP_FORMAT).map_err(Error::protocol)?,
        ))
    }

    fn read_interval<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let mut buf = Vec::new();
        if reader.read_quoted_text(&mut buf, b'"').is_err() {
            reader.read_quoted_text(&mut buf, b'\'')?;
        }
        Ok(Value::Interval(
            String::from_utf8(buf).map_err(Error::protocol)?,
        ))
    }

    fn read_bitmap<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        let mut buf = Vec::new();
        if reader.read_quoted_text(&mut buf, b'"').is_err() {
            reader.read_quoted_text(&mut buf, b'\'')?;
        }
        Ok(Value::Bitmap(
            String::from_utf8(buf).map_err(Error::protocol)?,
        ))
    }

    fn read_variant<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        if let Ok(val) = self.read_json(reader) {
            Ok(Value::Variant(val))
        } else {
            let mut buf = Vec::new();
            reader.read_quoted_text(&mut buf, b'\'')?;
            Ok(Value::Variant(
                String::from_utf8(buf).map_err(Error::protocol)?,
            ))
        }
    }

    fn read_geometry<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        Ok(Value::Geometry(self.read_geo(reader)?))
    }

    fn read_geo<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<GeoValue> {
        let mut buf = Vec::new();
        if reader.read_quoted_text(&mut buf, b'"').is_ok()
            || reader.read_quoted_text(&mut buf, b'\'').is_ok()
        {
            let s = String::from_utf8(buf).map_err(Error::protocol)?;
            GeoValue::from_string(s, self.settings.geometry_output_format)
        } else {
            let val = self.read_json(reader)?;
            Ok(GeoValue::String(val))
        }
    }
    fn read_geography<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        Ok(Value::Geography(self.read_geo(reader)?))
    }

    fn read_nullable<R: AsRef<[u8]>>(
        &mut self,
        ty: &DataType,
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        match self.read_null(reader) {
            Ok(val) => Ok(val),
            Err(_) => self.read_field(ty, reader),
        }
    }

    fn read_empty_array<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        reader.must_ignore_byte(b'[')?;
        reader.must_ignore_byte(b']')?;
        Ok(Value::EmptyArray)
    }

    fn read_empty_map<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<Value> {
        reader.must_ignore_byte(b'{')?;
        reader.must_ignore_byte(b'}')?;
        Ok(Value::EmptyArray)
    }

    fn read_array<R: AsRef<[u8]>>(
        &mut self,
        ty: &DataType,
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        let mut vals = Vec::new();
        reader.must_ignore_byte(b'[')?;
        for idx in 0.. {
            let _ = reader.ignore_white_spaces();
            if reader.ignore_byte(b']') {
                break;
            }
            if idx != 0 {
                reader.must_ignore_byte(b',')?;
            }
            let _ = reader.ignore_white_spaces();
            let val = self.read_field(ty, reader)?;
            vals.push(val);
        }
        Ok(Value::Array(vals))
    }

    fn read_vector<R: AsRef<[u8]>>(
        &self,
        dimension: usize,
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        let mut vals = Vec::with_capacity(dimension);
        reader.must_ignore_byte(b'[')?;
        for idx in 0..dimension {
            let _ = reader.ignore_white_spaces();
            if idx > 0 {
                reader.must_ignore_byte(b',')?;
            }
            let _ = reader.ignore_white_spaces();
            let val: f32 = reader.read_float_text()?;
            vals.push(val);
        }
        reader.must_ignore_byte(b']')?;
        Ok(Value::Vector(vals))
    }

    fn read_map<R: AsRef<[u8]>>(&mut self, ty: &DataType, reader: &mut Cursor<R>) -> Result<Value> {
        const KEY: usize = 0;
        const VALUE: usize = 1;
        let mut kvs = Vec::new();
        reader.must_ignore_byte(b'{')?;
        match ty {
            DataType::Tuple(inner_tys) => {
                for idx in 0.. {
                    let _ = reader.ignore_white_spaces();
                    if reader.ignore_byte(b'}') {
                        break;
                    }
                    if idx != 0 {
                        reader.must_ignore_byte(b',')?;
                    }
                    let _ = reader.ignore_white_spaces();
                    let key = self.read_field(&inner_tys[KEY], reader)?;
                    let _ = reader.ignore_white_spaces();
                    reader.must_ignore_byte(b':')?;
                    let _ = reader.ignore_white_spaces();
                    let val = self.read_field(&inner_tys[VALUE], reader)?;
                    kvs.push((key, val));
                }
                Ok(Value::Map(kvs))
            }
            _ => unreachable!(),
        }
    }

    fn read_tuple<R: AsRef<[u8]>>(
        &mut self,
        tys: &[DataType],
        reader: &mut Cursor<R>,
    ) -> Result<Value> {
        let mut vals = Vec::new();
        reader.must_ignore_byte(b'(')?;
        for (idx, ty) in tys.iter().enumerate() {
            let _ = reader.ignore_white_spaces();
            if idx != 0 {
                reader.must_ignore_byte(b',')?;
            }
            let _ = reader.ignore_white_spaces();
            let val = self.read_field(ty, reader)?;
            vals.push(val);
        }
        reader.must_ignore_byte(b')')?;
        Ok(Value::Tuple(vals))
    }

    fn read_json<R: AsRef<[u8]>>(&self, reader: &mut Cursor<R>) -> Result<String> {
        let start = reader.position() as usize;
        let data = reader.get_ref().as_ref();
        let mut deserializer = Deserializer::from_slice(&data[start..]);
        let raw: Box<RawValue> =
            Box::<RawValue>::deserialize(&mut deserializer).map_err(Error::protocol)?;
        reader.set_position((start + raw.get().len()) as u64);
        Ok(raw.to_string())
    }
}

fn parse_number<T>(value: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value.parse().map_err(Error::protocol)
}

fn parse_binary_value(value: &str, settings: &ResultFormatSettings) -> Result<Vec<u8>> {
    match settings.binary_output_format {
        BinaryFormat::Hex => Ok(hex::decode(value).map_err(Error::protocol)?),
        BinaryFormat::Base64 => BASE64_STANDARD
            .decode(value)
            .map_err(|error| Error::protocol(error.to_string())),
        BinaryFormat::Utf8 | BinaryFormat::Utf8Lossy => Ok(value.as_bytes().to_vec()),
    }
}

fn is_binary_delimiter(byte: &u8) -> bool {
    matches!(byte, b',' | b']' | b')' | b'}' | b':')
}

fn collect_binary_token(buffer: &[u8]) -> usize {
    buffer
        .iter()
        .position(|byte| is_binary_delimiter(byte) || byte.is_ascii_whitespace())
        .unwrap_or(buffer.len())
}

fn parse_timestamp(ts_string: &str, tz: &TimeZone) -> Result<Value> {
    let local =
        NaiveDateTime::parse_from_str(ts_string, TIMESTAMP_FORMAT).map_err(Error::protocol)?;
    // Preserve Jiff's compatible disambiguation: choose the earlier instant in
    // a fold, and shift forward by the offset change in a gap (not necessarily
    // one hour). HTTP timestamps have no offset to distinguish a fold.
    let dt = match tz.from_local_datetime(&local) {
        LocalResult::Single(dt) | LocalResult::Ambiguous(dt, _) => Some(dt),
        LocalResult::None => GapInfo::new(&local, tz)
            .and_then(|gap| gap.begin)
            .and_then(|(_, offset)| offset.fix().from_local_datetime(&local).single())
            .map(|dt| dt.with_timezone(tz)),
    }
    .ok_or_else(|| Error::protocol(format!("time {ts_string} not exists in timezone {tz}")))?;
    Ok(Value::Timestamp(dt))
}

fn parse_decimal(text: &str, size: DecimalSize) -> Result<NumberValue> {
    let mut start = 0;
    let bytes = text.as_bytes();
    let mut is_negative = false;

    // Reject empty input instead of indexing past the end.
    let Some(&first) = bytes.first() else {
        return Err(DecodeError::new("decimal", "empty string".to_string()).into());
    };
    // Check if the number is negative
    if first == b'-' {
        is_negative = true;
        start += 1;
    }
    // A lone sign has no digits to parse.
    if start >= text.len() {
        return Err(DecodeError::new("decimal", format!("{text:?}")).into());
    }

    while start < text.len() && bytes[start] == b'0' {
        start += 1
    }
    let text = &text[start..];
    let point_pos = text.find('.');
    let e_pos = text.find(|c| ['E', 'e'].contains(&c));
    let (i_part, f_part, e_part) = match (point_pos, e_pos) {
        (Some(p1), Some(p2)) => (&text[..p1], &text[(p1 + 1)..p2], Some(&text[(p2 + 1)..])),
        (Some(p), None) => (&text[..p], &text[(p + 1)..], None),
        (None, Some(p)) => (&text[..p], "", Some(&text[(p + 1)..])),
        (None, None) => (text, "", None),
    };
    let exp = match e_part {
        Some(s) => s.parse::<i32>().map_err(Error::protocol)?,
        None => 0,
    };
    if i_part.len() as i32 + exp > 76 {
        Err(DecodeError::new("decimal", format!("{text:?}")).into())
    } else {
        let mut digits = Vec::with_capacity(76);
        digits.extend_from_slice(i_part.as_bytes());
        digits.extend_from_slice(f_part.as_bytes());
        if digits.is_empty() {
            digits.push(b'0')
        }
        let scale = f_part.len() as i32 - exp;
        if scale < 0 {
            // e.g 123.1e3
            for _ in 0..(-scale) {
                digits.push(b'0')
            }
        };

        let precision = std::cmp::min(digits.len(), 76);
        let digits = std::str::from_utf8(&digits[..precision]).map_err(Error::protocol)?;

        let result = if size.precision > 38 {
            NumberValue::Decimal256(i256::from_str(digits).map_err(Error::protocol)?, size)
        } else if size.precision > 18 {
            NumberValue::Decimal128(digits.parse::<i128>().map_err(Error::protocol)?, size)
        } else {
            NumberValue::Decimal64(digits.parse::<i64>().map_err(Error::protocol)?, size)
        };

        // If the number was negative, negate the result
        if is_negative {
            match result {
                NumberValue::Decimal256(val, size) => Ok(NumberValue::Decimal256(-val, size)),
                NumberValue::Decimal128(val, size) => Ok(NumberValue::Decimal128(-val, size)),
                NumberValue::Decimal64(val, size) => Ok(NumberValue::Decimal64(-val, size)),
                _ => Ok(result),
            }
        } else {
            Ok(result)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use databend_client::schema::DataType;

    #[test]
    fn decode_decimal19_without_i64_overflow() {
        let settings = ResultFormatSettings::default();
        for (scale, text) in [
            (0, "9223372036854775808"),
            (0, "-9223372036854775808"),
            (2, "99999999999999999.99"),
            (19, "0.9999999999999999999"),
        ] {
            let ty = DataType::Decimal(DecimalDataType::Decimal128(DecimalSize {
                precision: 19,
                scale,
            }));
            let value = Value::try_from((&ty, text.to_string(), &settings)).unwrap();
            assert_eq!(value.to_string(), text);

            let array = DataType::Array(Box::new(ty));
            let nested = Value::try_from((&array, format!("[{text}]"), &settings)).unwrap();
            assert_eq!(nested, Value::Array(vec![value]));
        }
    }

    #[test]
    fn parse_decimal_rejects_empty_and_sign_only_input() {
        let size = || DecimalSize {
            precision: 10,
            scale: 2,
        };
        assert!(parse_decimal("", size()).is_err());
        assert!(parse_decimal("-", size()).is_err());
        assert_eq!(
            parse_decimal("0", size()).unwrap(),
            NumberValue::Decimal64(0, size())
        );
    }

    #[test]
    fn decode_timestamp_ntz_ignores_session_timezone() {
        let expected =
            NaiveDateTime::parse_from_str("2024-03-10 02:30:00.123456", "%Y-%m-%d %H:%M:%S%.6f")
                .unwrap();
        // 02:30 does not exist in New York on this day, but the wall clock does.
        let settings = ResultFormatSettings {
            timezone: "America/New_York".parse().unwrap(),
            ..ResultFormatSettings::default()
        };

        let top = Value::try_from((
            &DataType::TimestampNtz,
            "2024-03-10 02:30:00.123456".to_string(),
            &settings,
        ))
        .unwrap();
        assert_eq!(top, Value::TimestampNtz(expected));
        assert_eq!(top.to_string(), "2024-03-10 02:30:00.123456");
        assert_eq!(NaiveDateTime::try_from(top).unwrap(), expected);

        let nested = Value::try_from((
            &DataType::Array(Box::new(DataType::Nullable(Box::new(
                DataType::TimestampNtz,
            )))),
            r#"["2024-03-10 02:30:00.123456",NULL]"#.to_string(),
            &settings,
        ))
        .unwrap();
        assert_eq!(
            nested,
            Value::Array(vec![Value::TimestampNtz(expected), Value::Null])
        );
    }

    fn settings(binary_output_format: BinaryFormat) -> ResultFormatSettings {
        ResultFormatSettings {
            binary_output_format,
            ..ResultFormatSettings::default()
        }
    }

    #[test]
    fn decode_top_level_binary_formats() {
        for (format, encoded, expected) in [
            (BinaryFormat::Hex, "78797A", b"xyz".as_slice()),
            (BinaryFormat::Base64, "eHl6", b"xyz".as_slice()),
            (BinaryFormat::Utf8, "xyz", b"xyz".as_slice()),
            (
                BinaryFormat::Utf8Lossy,
                "xy\u{FFFD}",
                "xy\u{FFFD}".as_bytes(),
            ),
        ] {
            let value =
                Value::try_from((&DataType::Binary, encoded.to_string(), &settings(format)))
                    .unwrap();
            assert_eq!(value, Value::Binary(expected.to_vec()));
        }
    }

    #[test]
    fn display_empty_binary_array() {
        let ty = DataType::Array(Box::new(DataType::Binary));
        let settings = settings(BinaryFormat::Hex);
        for encoded in ["[]", r#"[""]"#, r#"["",AB,""]"#] {
            let value = Value::try_from((&ty, encoded.to_string(), &settings)).unwrap();
            assert_eq!(value.to_string(), encoded);
        }
        assert_eq!(Value::Binary(vec![]).to_string(), "");
    }

    #[test]
    fn decode_legacy_empty_binary() {
        let settings = settings(BinaryFormat::Hex);
        let array = DataType::Array(Box::new(DataType::Binary));
        let tuple = DataType::Tuple(vec![DataType::Binary, DataType::Binary]);
        let map = DataType::Map(Box::new(tuple.clone()));
        for (ty, legacy, quoted) in [
            (&array, "[,]", r#"["",""]"#),
            (&array, "[,AB,]", r#"["",AB,""]"#),
            (&tuple, "(,)", r#"("","")"#),
            (&map, "{:}", r#"{"":""}"#),
        ] {
            let decode = |text: &str| Value::try_from((ty, text.to_string(), &settings)).unwrap();
            assert_eq!(decode(legacy), decode(quoted));
        }
        for invalid in ["[AB,", "[AB,}", "[ZZ]"] {
            assert!(Value::try_from((&array, invalid.to_string(), &settings)).is_err());
        }
    }

    #[test]
    fn decode_nested_empty_binary() {
        let ty = DataType::Array(Box::new(DataType::Nullable(Box::new(DataType::Binary))));
        for (format, encoded, expected) in [
            (BinaryFormat::Hex, r#"["",AB,NULL,""]"#, vec![0xab]),
            (
                BinaryFormat::Base64,
                r#"["","NULL",NULL,""]"#,
                vec![0x35, 0x42, 0xcb],
            ),
            (
                BinaryFormat::Utf8,
                r#"["","a,]""\\n",NULL,""]"#,
                b"a,]\"\\n".to_vec(),
            ),
        ] {
            let value = Value::try_from((&ty, encoded.to_string(), &settings(format))).unwrap();
            assert_eq!(
                value,
                Value::Array(vec![
                    Value::Binary(vec![]),
                    Value::Binary(expected),
                    Value::Null,
                    Value::Binary(vec![]),
                ])
            );
        }
    }

    #[test]
    fn decode_nested_base64_map_binary_key() {
        let mut decoder = ValueDecoder::new(settings(BinaryFormat::Base64));
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::Binary,
            DataType::Number(NumberDataType::Int32),
        ])));
        let mut reader = Cursor::new(br"{eHl6:42}");
        let value = decoder.read_field(&map_ty, &mut reader).unwrap();
        assert_eq!(
            value,
            Value::Map(vec![(
                Value::Binary(b"xyz".to_vec()),
                Value::Number(NumberValue::Int32(42)),
            )])
        );
    }

    #[test]
    fn decode_nested_map_binary_key_and_nullable_binary() {
        let mut decoder = ValueDecoder::new(settings(BinaryFormat::Hex));
        let map_ty = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::Binary,
            DataType::Number(NumberDataType::Int32),
        ])));
        let mut map_reader = Cursor::new(br"{78797A:42}");
        let map = decoder.read_field(&map_ty, &mut map_reader).unwrap();
        assert_eq!(
            map,
            Value::Map(vec![(
                Value::Binary(b"xyz".to_vec()),
                Value::Number(NumberValue::Int32(42)),
            )])
        );

        let nullable_ty = DataType::Nullable(Box::new(DataType::Binary));
        let mut nullable_reader = Cursor::new(br"78797A");
        let value = decoder
            .read_field(&nullable_ty, &mut nullable_reader)
            .unwrap();
        assert_eq!(value, Value::Binary(b"xyz".to_vec()));
    }
}
