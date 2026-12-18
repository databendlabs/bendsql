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

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime};
use chrono_tz::Tz;
use std::collections::HashMap;
use std::hash::Hash;

use databend_client::schema::DecimalSize;
use ethnum::i256;

use crate::error::{conversion_cause, Error, FromValueError, Result};

use super::{date_from_day_count, NumberValue, Value, DAYS_FROM_CE};

// Numeric conversions succeed only when the target type can hold the value:
// integers must be in range, and a float or decimal read as an integer must
// have no fractional part. A value in a float target's range is rounded once,
// directly to the target type; a value too small for it rounds to zero.

const OUT_OF_RANGE: &str = "out of range";
const FRACTIONAL: &str = "has a fractional part";
const UNSUPPORTED_SCALE: &str = "has an unsupported decimal scale";

type Reason = &'static str;

fn conversion_error(target: &'static str, val: &Value, reason: Option<Reason>) -> Error {
    let error = FromValueError::new(target, format!("{val:?}"));
    match reason {
        Some(reason) => error.with_message(reason.to_owned()).into(),
        None => error.into(),
    }
}

/// A decimal's unscaled value and scale. The scale must fit the backing type
/// (`max_scale` digits). The Arrow decoder stores negative scales, which it
/// does not support, as large `u8` values, so they are rejected here.
fn decimal(v: i256, size: DecimalSize, max_scale: u8) -> std::result::Result<(i256, u32), Reason> {
    if size.scale > max_scale {
        return Err(UNSUPPORTED_SCALE);
    }
    Ok((v, size.scale.into()))
}

/// The exact integer that `n` holds, or why it holds none.
fn exact_integer(n: &NumberValue) -> std::result::Result<i128, Reason> {
    match *n {
        NumberValue::Int8(v) => Ok(v.into()),
        NumberValue::Int16(v) => Ok(v.into()),
        NumberValue::Int32(v) => Ok(v.into()),
        NumberValue::Int64(v) => Ok(v.into()),
        NumberValue::UInt8(v) => Ok(v.into()),
        NumberValue::UInt16(v) => Ok(v.into()),
        NumberValue::UInt32(v) => Ok(v.into()),
        NumberValue::UInt64(v) => Ok(v.into()),
        NumberValue::Float32(v) => float_integer(v.into()),
        NumberValue::Float64(v) => float_integer(v),
        NumberValue::Decimal64(v, size) => decimal_integer(decimal(i256::new(v.into()), size, 38)?),
        NumberValue::Decimal128(v, size) => decimal_integer(decimal(i256::new(v), size, 38)?),
        NumberValue::Decimal256(v, size) => decimal_integer(decimal(v, size, 76)?),
    }
}

fn float_integer(v: f64) -> std::result::Result<i128, Reason> {
    // 2^127 is exactly representable, so every integral float below it fits.
    let limit = 2f64.powi(127);
    if !v.is_finite() {
        Err("is not finite")
    } else if v.fract() != 0.0 {
        Err(FRACTIONAL)
    } else if (-limit..limit).contains(&v) {
        Ok(v as i128)
    } else {
        Err(OUT_OF_RANGE)
    }
}

/// `v / 10^scale` if it is an integer. `scale` is at most 76, so `10^scale`
/// fits an `i256`.
fn decimal_integer((v, scale): (i256, u32)) -> std::result::Result<i128, Reason> {
    let factor = i256::new(10).pow(scale);
    if v % factor != i256::ZERO {
        return Err(FRACTIONAL);
    }
    i128::try_from(v / factor).map_err(|_| OUT_OF_RANGE)
}

/// `f32::MAX` as an exact integer: (2^24 - 1) * 2^104.
fn f32_max() -> i256 {
    i256::new((1 << 24) - 1) << 104
}

/// Whether `v / 10^scale` lies within `[-max, max]`, compared exactly.
fn decimal_within((v, scale): (i256, u32), max: i256) -> bool {
    match max.checked_mul(i256::new(10).pow(scale)) {
        Some(limit) => -limit <= v && v <= limit,
        // The limit exceeds every i256, so every unscaled value is within it.
        None => true,
    }
}

// Each float target converts its source directly, so the result is rounded
// once. `$max` is the target's largest finite value as an exact integer, or
// `None` if every decimal is within range.
macro_rules! impl_try_from_value_for_float {
    ($t:ty, $max:expr) => {
        impl TryFrom<Value> for $t {
            type Error = Error;
            fn try_from(val: Value) -> Result<Self> {
                let error = |reason| conversion_error(stringify!($t), &val, reason);
                let from_decimal = |parts: std::result::Result<(i256, u32), Reason>| {
                    let parts = parts.map_err(|reason| error(Some(reason)))?;
                    let max: Option<i256> = $max;
                    if max.is_some_and(|max| !decimal_within(parts, max)) {
                        return Err(error(Some(OUT_OF_RANGE)));
                    }
                    // The exact decimal text parses to the correctly rounded value.
                    let (v, scale) = parts;
                    Ok(format!("{v}e-{scale}")
                        .parse::<$t>()
                        .expect("decimal text is a number"))
                };
                let n = match &val {
                    Value::Number(n) => n,
                    // A date is its day count since 1970-01-01.
                    Value::Date(d) => return Ok(*d as $t),
                    _ => return Err(error(None)),
                };
                Ok(match *n {
                    NumberValue::Int8(v) => v as $t,
                    NumberValue::Int16(v) => v as $t,
                    NumberValue::Int32(v) => v as $t,
                    NumberValue::Int64(v) => v as $t,
                    NumberValue::UInt8(v) => v as $t,
                    NumberValue::UInt16(v) => v as $t,
                    NumberValue::UInt32(v) => v as $t,
                    NumberValue::UInt64(v) => v as $t,
                    NumberValue::Float32(v) => v as $t,
                    NumberValue::Float64(v) => {
                        // NaN and infinities carry over; finite values must not
                        // exceed the target's range. Tiny values round to zero.
                        if v.is_finite() && v.abs() > <$t>::MAX as f64 {
                            return Err(error(Some(OUT_OF_RANGE)));
                        }
                        v as $t
                    }
                    NumberValue::Decimal64(v, size) => {
                        from_decimal(decimal(i256::new(v.into()), size, 38))?
                    }
                    NumberValue::Decimal128(v, size) => {
                        from_decimal(decimal(i256::new(v), size, 38))?
                    }
                    NumberValue::Decimal256(v, size) => from_decimal(decimal(v, size, 76))?,
                })
            }
        }
    };
}

impl_try_from_value_for_float!(f32, Some(f32_max()));
impl_try_from_value_for_float!(f64, None);

impl TryFrom<Value> for bool {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match &val {
            Value::Boolean(b) => Ok(*b),
            // Integer columns, such as a UInt8 flag, hold 0 or 1.
            Value::Number(
                n @ (NumberValue::Int8(_)
                | NumberValue::Int16(_)
                | NumberValue::Int32(_)
                | NumberValue::Int64(_)
                | NumberValue::UInt8(_)
                | NumberValue::UInt16(_)
                | NumberValue::UInt32(_)
                | NumberValue::UInt64(_)),
            ) => match exact_integer(n) {
                Ok(0) => Ok(false),
                Ok(1) => Ok(true),
                _ => Err(conversion_error("bool", &val, Some("expected 0 or 1"))),
            },
            _ => Err(conversion_error("bool", &val, None)),
        }
    }
}

macro_rules! impl_try_from_value_for_integer {
    ($($t:ty),*) => {
        $(
            impl TryFrom<Value> for $t {
                type Error = Error;
                fn try_from(val: Value) -> Result<Self> {
                    let integer = match &val {
                        Value::Number(n) => exact_integer(n),
                        // A date is its day count since 1970-01-01.
                        Value::Date(d) => Ok((*d).into()),
                        _ => return Err(conversion_error(stringify!($t), &val, None)),
                    };
                    integer
                        .and_then(|i| <$t>::try_from(i).map_err(|_| OUT_OF_RANGE))
                        .map_err(|reason| conversion_error(stringify!($t), &val, Some(reason)))
                }
            }
        )*
    };
}

impl_try_from_value_for_integer!(u8, u16, u32, u64, i8, i16, i32, i64);

impl TryFrom<Value> for NaiveDateTime {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Timestamp(dt) => Ok(dt.naive_local()),
            Value::TimestampNtz(dt) => Ok(dt),
            _ => Err(FromValueError::new("NaiveDateTime", format!("{val}")).into()),
        }
    }
}

impl TryFrom<Value> for DateTime<chrono::Utc> {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Timestamp(dt) => Ok(dt.to_utc()),
            Value::TimestampTz(dt) => Ok(dt.to_utc()),
            _ => Err(FromValueError::new("DateTime<Utc>", format!("{val}")).into()),
        }
    }
}

impl TryFrom<Value> for DateTime<Tz> {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Timestamp(dt) => Ok(dt),
            _ => Err(FromValueError::new("DateTime", format!("{val}")).into()),
        }
    }
}

impl TryFrom<Value> for DateTime<FixedOffset> {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::TimestampTz(dt) => Ok(dt),
            _ => Err(FromValueError::new("DateTime<FixedOffset>", format!("{val}")).into()),
        }
    }
}

impl TryFrom<Value> for NaiveDate {
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Date(i) => date_from_day_count(i).ok_or_else(|| {
                FromValueError::new("NaiveDate", format!("invalid date value: {i}")).into()
            }),
            _ => Err(FromValueError::new("NaiveDate", format!("{val}")).into()),
        }
    }
}

impl<V> TryFrom<Value> for Vec<V>
where
    V: TryFrom<Value, Error = Error>,
{
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Binary(vals) => vals
                .into_iter()
                .map(|v| V::try_from(Value::Number(NumberValue::UInt8(v))))
                .collect(),
            Value::Array(vals) => vals.into_iter().map(V::try_from).collect(),
            Value::EmptyArray => Ok(vec![]),
            _ => Err(FromValueError::new("Vec", format!("{val}")).into()),
        }
    }
}

impl<K, V> TryFrom<Value> for HashMap<K, V>
where
    K: TryFrom<Value, Error = Error> + Eq + Hash,
    V: TryFrom<Value, Error = Error>,
{
    type Error = Error;
    fn try_from(val: Value) -> Result<Self> {
        match val {
            Value::Map(kvs) => {
                let mut map = HashMap::new();
                for (k, v) in kvs {
                    let k = K::try_from(k)?;
                    let v = V::try_from(v)?;
                    map.insert(k, v);
                }
                Ok(map)
            }
            Value::EmptyMap => Ok(HashMap::new()),
            _ => Err(FromValueError::new("HashMap", format!("{val}")).into()),
        }
    }
}

macro_rules! replace_expr {
    ($_t:tt $sub:expr) => {
        $sub
    };
}

// This macro implements TryFrom for tuple of types
macro_rules! impl_tuple_from_value {
    ( $($Ti:tt),+ ) => {
        impl<$($Ti),+> TryFrom<Value> for ($($Ti,)+)
        where
            $($Ti: TryFrom<Value>, $Ti::Error: std::fmt::Display + 'static),+
        {
            type Error = Error;
            fn try_from(val: Value) -> Result<Self> {
                // It is not possible yet to get the number of metavariable repetitions
                // ref: https://github.com/rust-lang/lang-team/issues/28#issue-644523674
                // This is a workaround
                let expected_len = <[()]>::len(&[$(replace_expr!(($Ti) ())),*]);
                let target = std::any::type_name::<Self>();

                match val {
                    Value::Tuple(vals) => {
                        if expected_len != vals.len() {
                            return Err(FromValueError::new(target, "tuple".to_string())
                                .with_message(format!("expected {} elements, got {}", expected_len, vals.len()))
                                .into());
                        }
                        let mut vals_iter = vals.into_iter().enumerate();

                        Ok((
                            $(
                                {
                                    // The length is checked above.
                                    let (ix, value) = vals_iter.next().unwrap();
                                    let ty = value.get_type();
                                    $Ti::try_from(value).map_err(|e| {
                                        FromValueError::new(
                                            std::any::type_name::<$Ti>(),
                                            format!("tuple element {ix} ({ty:?})"),
                                        )
                                        .with_message(conversion_cause(&e))
                                    })?
                                }
                            ,)+
                        ))
                    }
                    _ => Err(FromValueError::new(target, format!("{val}")).into()),
                }
            }
        }
    }
}

// Implement From Value for tuples of size up to 16
impl_tuple_from_value!(T1);
impl_tuple_from_value!(T1, T2);
impl_tuple_from_value!(T1, T2, T3);
impl_tuple_from_value!(T1, T2, T3, T4);
impl_tuple_from_value!(T1, T2, T3, T4, T5);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16);
impl_tuple_from_value!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17);
impl_tuple_from_value!(
    T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18
);
impl_tuple_from_value!(
    T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19
);
impl_tuple_from_value!(
    T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19, T20
);
impl_tuple_from_value!(
    T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19, T20, T21
);
impl_tuple_from_value!(
    T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16, T17, T18, T19, T20, T21,
    T22
);

// Nullable column conversions. Keep these concrete: a recursive blanket
// `From<&Option<T>>` can overflow trait resolution at `Value::from` call sites.
macro_rules! impl_nullable_conversions {
    ($($t:ty),*) => {
        $(
            impl TryFrom<Value> for Option<$t> {
                type Error = Error;
                fn try_from(val: Value) -> Result<Self> {
                    match val {
                        Value::Null => Ok(None),
                        _ => {
                            let inner: $t = val.try_into()?;
                            Ok(Some(inner))
                        },
                    }
                }
            }

            impl From<&Option<$t>> for Value {
                fn from(value: &Option<$t>) -> Self {
                    match value {
                        Some(value) => value.into(),
                        None => Value::Null,
                    }
                }
            }
        )*
    };
}

impl_nullable_conversions!(
    String,
    bool,
    u8,
    u16,
    u32,
    u64,
    i8,
    i16,
    i32,
    i64,
    f32,
    f64,
    NaiveDateTime,
    NaiveDate,
    DateTime<Tz>,
    DateTime<chrono::Utc>,
    DateTime<FixedOffset>
);

impl From<&String> for Value {
    fn from(s: &String) -> Self {
        Value::String(s.clone())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::String(s)
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::String(s.to_string())
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Value::Boolean(b)
    }
}

impl From<&bool> for Value {
    fn from(b: &bool) -> Self {
        Value::Boolean(*b)
    }
}

impl From<u8> for Value {
    fn from(n: u8) -> Self {
        Value::Number(NumberValue::UInt8(n))
    }
}

impl From<&u8> for Value {
    fn from(n: &u8) -> Self {
        Value::Number(NumberValue::UInt8(*n))
    }
}

impl From<u16> for Value {
    fn from(n: u16) -> Self {
        Value::Number(NumberValue::UInt16(n))
    }
}

impl From<&u16> for Value {
    fn from(n: &u16) -> Self {
        Value::Number(NumberValue::UInt16(*n))
    }
}

impl From<u32> for Value {
    fn from(n: u32) -> Self {
        Value::Number(NumberValue::UInt32(n))
    }
}

impl From<&u32> for Value {
    fn from(n: &u32) -> Self {
        Value::Number(NumberValue::UInt32(*n))
    }
}

impl From<u64> for Value {
    fn from(n: u64) -> Self {
        Value::Number(NumberValue::UInt64(n))
    }
}

impl From<&u64> for Value {
    fn from(n: &u64) -> Self {
        Value::Number(NumberValue::UInt64(*n))
    }
}

impl From<i8> for Value {
    fn from(n: i8) -> Self {
        Value::Number(NumberValue::Int8(n))
    }
}

impl From<&i8> for Value {
    fn from(n: &i8) -> Self {
        Value::Number(NumberValue::Int8(*n))
    }
}

impl From<i16> for Value {
    fn from(n: i16) -> Self {
        Value::Number(NumberValue::Int16(n))
    }
}

impl From<&i16> for Value {
    fn from(n: &i16) -> Self {
        Value::Number(NumberValue::Int16(*n))
    }
}

impl From<i32> for Value {
    fn from(n: i32) -> Self {
        Value::Number(NumberValue::Int32(n))
    }
}

impl From<&i32> for Value {
    fn from(n: &i32) -> Self {
        Value::Number(NumberValue::Int32(*n))
    }
}

impl From<i64> for Value {
    fn from(n: i64) -> Self {
        Value::Number(NumberValue::Int64(n))
    }
}

impl From<&i64> for Value {
    fn from(n: &i64) -> Self {
        Value::Number(NumberValue::Int64(*n))
    }
}

impl From<f32> for Value {
    fn from(n: f32) -> Self {
        Value::Number(NumberValue::Float32(n))
    }
}

impl From<&f32> for Value {
    fn from(n: &f32) -> Self {
        Value::Number(NumberValue::Float32(*n))
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        Value::Number(NumberValue::Float64(n))
    }
}

impl From<NaiveDate> for Value {
    fn from(date: NaiveDate) -> Self {
        let days = date.num_days_from_ce() - DAYS_FROM_CE;
        Value::Date(days)
    }
}

impl From<&NaiveDate> for Value {
    fn from(date: &NaiveDate) -> Self {
        let days = date.num_days_from_ce() - DAYS_FROM_CE;
        Value::Date(days)
    }
}

impl From<NaiveDateTime> for Value {
    fn from(naive_dt: NaiveDateTime) -> Self {
        Value::TimestampNtz(naive_dt)
    }
}

impl From<&NaiveDateTime> for Value {
    fn from(naive_dt: &NaiveDateTime) -> Self {
        (*naive_dt).into()
    }
}

impl From<&DateTime<Tz>> for Value {
    fn from(dt: &DateTime<Tz>) -> Self {
        Value::Timestamp(*dt)
    }
}

impl From<&DateTime<FixedOffset>> for Value {
    fn from(dt: &DateTime<FixedOffset>) -> Self {
        Value::TimestampTz(*dt)
    }
}

impl From<&DateTime<chrono::Utc>> for Value {
    fn from(dt: &DateTime<chrono::Utc>) -> Self {
        Value::Timestamp(dt.with_timezone(&Tz::UTC))
    }
}

impl From<&f64> for Value {
    fn from(n: &f64) -> Self {
        Value::Number(NumberValue::Float64(*n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(n: NumberValue) -> Value {
        Value::Number(n)
    }

    fn decimal128(v: i128, scale: u8) -> Value {
        number(NumberValue::Decimal128(
            v,
            DecimalSize {
                precision: 38,
                scale,
            },
        ))
    }

    fn decimal256(v: i256, scale: u8) -> Value {
        number(NumberValue::Decimal256(
            v,
            DecimalSize {
                precision: 76,
                scale,
            },
        ))
    }

    fn rejects<T>(val: Value, reason: &str)
    where
        T: TryFrom<Value, Error = Error> + std::fmt::Debug,
    {
        let text = format!("{val:?}");
        let error = T::try_from(val).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains(std::any::type_name::<T>()) && message.contains(reason),
            "{text}: {message}"
        );
    }

    #[test]
    fn integers_must_be_in_range() {
        assert_eq!(
            i8::try_from(number(NumberValue::Int8(i8::MIN))).unwrap(),
            i8::MIN
        );
        assert_eq!(
            u64::try_from(number(NumberValue::UInt64(u64::MAX))).unwrap(),
            u64::MAX
        );
        assert_eq!(
            i64::try_from(number(NumberValue::UInt32(u32::MAX))).unwrap(),
            i64::from(u32::MAX)
        );
        assert_eq!(u8::try_from(number(NumberValue::Int64(255))).unwrap(), 255);

        rejects::<i32>(number(NumberValue::Int64(3_000_000_000)), OUT_OF_RANGE);
        rejects::<u32>(number(NumberValue::Int32(-1)), OUT_OF_RANGE);
        rejects::<i64>(number(NumberValue::UInt64(u64::MAX)), OUT_OF_RANGE);
        rejects::<u8>(number(NumberValue::UInt16(256)), OUT_OF_RANGE);
    }

    #[test]
    fn floats_become_integers_only_when_integral() {
        assert_eq!(
            i32::try_from(number(NumberValue::Float64(-3.0))).unwrap(),
            -3
        );
        assert_eq!(u8::try_from(number(NumberValue::Float32(2.0))).unwrap(), 2);

        rejects::<u8>(number(NumberValue::Float64(-1.9)), FRACTIONAL);
        rejects::<i64>(number(NumberValue::Float64(3.5)), FRACTIONAL);
        rejects::<u8>(number(NumberValue::Float64(-1.0)), OUT_OF_RANGE);
        rejects::<i64>(number(NumberValue::Float64(1e20)), OUT_OF_RANGE);
        rejects::<i64>(number(NumberValue::Float64(1e300)), OUT_OF_RANGE);
        rejects::<i64>(number(NumberValue::Float64(f64::NAN)), "is not finite");
        rejects::<i32>(number(NumberValue::Float32(f32::INFINITY)), "is not finite");
    }

    #[test]
    fn decimals_become_integers_only_when_integral() {
        assert_eq!(i64::try_from(decimal128(12300, 2)).unwrap(), 123);
        assert_eq!(i32::try_from(decimal128(-500, 1)).unwrap(), -50);
        assert_eq!(u8::try_from(decimal128(0, 38)).unwrap(), 0);
        let digits = i256::from_str_radix("1".repeat(40).as_str(), 10).unwrap();
        assert_eq!(
            u64::try_from(decimal256(i256::new(42) * i256::new(10).pow(30), 30)).unwrap(),
            42
        );

        rejects::<i64>(decimal128(12345, 2), FRACTIONAL);
        rejects::<i64>(decimal128(1, 38), FRACTIONAL);
        rejects::<i8>(decimal128(12800, 2), OUT_OF_RANGE);
        rejects::<u64>(decimal256(digits, 0), OUT_OF_RANGE);
        rejects::<u64>(decimal256(digits, 1), FRACTIONAL);
    }

    #[test]
    fn numbers_become_floats() {
        assert_eq!(f64::try_from(number(NumberValue::Int32(-7))).unwrap(), -7.0);
        // Integers above 2^53 round instead of failing.
        assert_eq!(
            f64::try_from(number(NumberValue::UInt64(u64::MAX))).unwrap(),
            u64::MAX as f64
        );
        assert_eq!(f64::try_from(decimal128(12345, 2)).unwrap(), 123.45);
        assert_eq!(f32::try_from(decimal128(-25, 1)).unwrap(), -2.5);
        assert_eq!(
            f32::try_from(number(NumberValue::Float64(1.5))).unwrap(),
            1.5
        );
        assert!(f32::try_from(number(NumberValue::Float64(f64::NAN)))
            .unwrap()
            .is_nan());
        assert_eq!(
            f32::try_from(number(NumberValue::Float64(f64::NEG_INFINITY))).unwrap(),
            f32::NEG_INFINITY
        );

        // Values too small for f32 round to the nearest f32, which is zero.
        assert_eq!(
            f32::try_from(number(NumberValue::Float64(1e-60))).unwrap(),
            0.0
        );
        let tiny = f32::try_from(decimal256(i256::new(-1), 75)).unwrap();
        assert!(tiny == 0.0 && tiny.is_sign_negative());

        rejects::<f32>(number(NumberValue::Float64(1e39)), OUT_OF_RANGE);
        rejects::<f32>(decimal256(i256::new(10).pow(40), 0), OUT_OF_RANGE);
        rejects::<f64>(Value::String("1".into()), "String");
    }

    #[test]
    fn floats_are_rounded_once() {
        // 2^60 + 2^36 is halfway between two adjacent f32 values. Rounding the
        // neighbors through f64 first would round both to the lower f32.
        let midpoint: u64 = (1 << 60) + (1 << 36);
        for x in [midpoint - 1, midpoint, midpoint + 1] {
            assert_eq!(f32::try_from(Value::from(x)).unwrap(), x as f32, "{x}");
            assert_eq!(f64::try_from(Value::from(x)).unwrap(), x as f64, "{x}");
            let signed = -(x as i64);
            assert_eq!(f32::try_from(Value::from(signed)).unwrap(), signed as f32);
            let exact = i128::from(x);
            assert_eq!(f32::try_from(decimal128(exact, 0)).unwrap(), x as f32);
            assert_eq!(f32::try_from(decimal128(-exact, 0)).unwrap(), signed as f32);
        }
        assert_ne!(
            ((midpoint + 1) as f64) as f32,
            (midpoint + 1) as f32,
            "the case above must be one where rounding twice differs"
        );
        // Cases from review: both used to round to the lower f32.
        let v: u64 = 18_014_399_583_223_809;
        assert_eq!(
            f32::try_from(Value::from(v)).unwrap().to_bits(),
            0x5a80_0001
        );
        let d = decimal128(10_000_000_596_046_448, 16);
        assert_eq!(f32::try_from(d).unwrap(), 1.000_000_1_f32);
        // 1 / 3 to 38 digits rounds correctly in both float types.
        let third = decimal128("3".repeat(38).parse().unwrap(), 38);
        assert_eq!(f64::try_from(third.clone()).unwrap(), 1.0 / 3.0);
        assert_eq!(f32::try_from(third).unwrap(), 1.0f32 / 3.0);
    }

    #[test]
    fn decimal_f32_range_is_exact() {
        let max = f32_max();
        assert_eq!(max.to_string(), format!("{:.0}", f32::MAX));
        for (unscaled, scale, ok) in [
            (max, 0, true),
            (max + 1, 0, false),
            (-max, 0, true),
            (-max - 1, 0, false),
            (max * 10, 1, true),
            (max * 10 + 1, 1, false),
            (-max * 10 - 1, 1, false),
        ] {
            let value = decimal256(unscaled, scale);
            match f32::try_from(value.clone()) {
                Ok(v) if ok => assert_eq!(v.abs(), f32::MAX, "{value:?}"),
                Ok(v) => panic!("{value:?} converted to {v}"),
                Err(_) if ok => panic!("{value:?} was rejected"),
                Err(_) => rejects::<f32>(value, OUT_OF_RANGE),
            }
        }
        // Every decimal is within the f64 range.
        assert_eq!(
            f64::try_from(decimal256(max + 1, 0)).unwrap(),
            f64::from(f32::MAX)
        );
    }

    #[test]
    fn unsupported_decimal_scales_are_errors() {
        // Scale 255 is how the Arrow decoder stores a negative scale of -1.
        let cases = [
            number(NumberValue::Decimal64(
                10,
                DecimalSize {
                    precision: 18,
                    scale: 39,
                },
            )),
            decimal128(10, 39),
            decimal128(10, 255),
            decimal256(i256::new(10), 77),
            decimal256(i256::new(10), 255),
        ];
        for value in cases {
            rejects::<f64>(value.clone(), UNSUPPORTED_SCALE);
            rejects::<f32>(value.clone(), UNSUPPORTED_SCALE);
            rejects::<i64>(value, UNSUPPORTED_SCALE);
        }
        // The largest supported scales still convert.
        assert_eq!(f64::try_from(decimal128(1, 38)).unwrap(), 1e-38);
        assert_eq!(f64::try_from(decimal256(i256::new(1), 76)).unwrap(), 1e-76);
        assert_eq!(i64::try_from(decimal256(i256::ZERO, 76)).unwrap(), 0);
    }

    #[test]
    fn bools_accept_only_booleans_and_integer_flags() {
        assert!(bool::try_from(Value::Boolean(true)).unwrap());
        assert!(!bool::try_from(number(NumberValue::UInt8(0))).unwrap());
        assert!(!bool::try_from(number(NumberValue::Int32(0))).unwrap());
        assert!(bool::try_from(number(NumberValue::UInt64(1))).unwrap());

        rejects::<bool>(number(NumberValue::UInt8(2)), "expected 0 or 1");
        rejects::<bool>(number(NumberValue::Int8(-1)), "expected 0 or 1");
        rejects::<bool>(number(NumberValue::Float64(0.0)), "Float64");
        rejects::<bool>(decimal128(1, 0), "Decimal128");
    }

    #[test]
    fn dates_are_day_counts() {
        assert_eq!(i32::try_from(Value::Date(19444)).unwrap(), 19444);
        assert_eq!(f64::try_from(Value::Date(-1)).unwrap(), -1.0);
        rejects::<u8>(Value::Date(19444), OUT_OF_RANGE);
        rejects::<u32>(Value::Date(-1), OUT_OF_RANGE);
    }

    #[test]
    fn nested_values_use_the_same_checks() {
        assert_eq!(
            Vec::<u8>::try_from(Value::Binary(vec![200])).unwrap(),
            [200]
        );
        assert_eq!(Option::<i32>::try_from(Value::Null).unwrap(), None);
        for message in [
            Vec::<i8>::try_from(Value::Binary(vec![200]))
                .unwrap_err()
                .to_string(),
            Option::<i32>::try_from(number(NumberValue::Int64(i64::MAX)))
                .unwrap_err()
                .to_string(),
        ] {
            assert!(message.contains(OUT_OF_RANGE), "{message}");
        }
    }
}
