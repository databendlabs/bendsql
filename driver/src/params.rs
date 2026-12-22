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

use std::collections::HashMap;
use std::fmt::Debug;

use databend_common_ast::ast::Statement;
use databend_common_ast::parser::{parse_sql, tokenize_sql, Dialect};
use databend_driver_core::error::{Error, Result};

pub trait Param: Debug {
    fn as_json_value(&self) -> serde_json::Value;
}

/// Parameters for one statement. Construct with `params!`, a tuple, or JSON.
#[derive(Debug)]
pub struct Params(ParamsInner);

#[derive(Debug)]
enum ParamsInner {
    Positional(Vec<serde_json::Value>),
    Named(HashMap<String, serde_json::Value>),
}

impl Default for Params {
    fn default() -> Self {
        Self::positional(Vec::new())
    }
}

/// Convert a `serde_json::Value` to a SQL string representation for client-side binding.
pub fn json_value_to_sql_string(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Bool(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => quote_sql_string(s),
        serde_json::Value::Array(arr) => {
            let items: Vec<String> = arr.iter().map(json_value_to_sql_string).collect();
            format!("[{}]", items.join(", "))
        }
        serde_json::Value::Object(_) => {
            // Serialize the whole object as JSON text inside a single SQL
            // string literal. Recursively emitting SQL literals for each value
            // would break the surrounding literal, e.g. {"a":"b"} would become
            // '{"a": 'b'}'::JSON.
            format!("{}::JSON", quote_sql_string(&v.to_string()))
        }
    }
}

fn quote_sql_string(value: &str) -> String {
    // Databend string literals interpret backslashes as well as doubled quotes.
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

impl Params {
    pub fn positional(values: Vec<serde_json::Value>) -> Self {
        Self(ParamsInner::Positional(values))
    }

    pub fn named(values: HashMap<String, serde_json::Value>) -> Self {
        Self(ParamsInner::Named(values))
    }

    pub fn len(&self) -> usize {
        match &self.0 {
            ParamsInner::Positional(vec) => vec.len(),
            ParamsInner::Named(map) => map.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn has_positional_values(&self) -> bool {
        matches!(&self.0, ParamsInner::Positional(values) if !values.is_empty())
    }

    // index based from 1
    pub fn get_by_index(&self, index: usize) -> Option<&serde_json::Value> {
        if index == 0 {
            return None;
        }
        match &self.0 {
            ParamsInner::Positional(vec) => vec.get(index - 1),
            _ => None,
        }
    }

    pub fn get_by_name(&self, name: &str) -> Option<&serde_json::Value> {
        match &self.0 {
            ParamsInner::Named(map) => map.get(name),
            _ => None,
        }
    }

    /// Merge `other` into `self`.
    ///
    /// Returns an invalid-argument error (SQLSTATE `22023`) when the two
    /// params use different binding styles.
    pub fn try_merge(&mut self, other: Params) -> Result<()> {
        match (&mut self.0, other.0) {
            (ParamsInner::Positional(vec1), ParamsInner::Positional(vec2)) => {
                vec1.extend(vec2);
                Ok(())
            }
            (ParamsInner::Named(map1), ParamsInner::Named(map2)) => {
                map1.extend(map2);
                Ok(())
            }
            _ => Err(Error::bad_argument(
                "Cannot merge positional and named parameters",
            )),
        }
    }

    /// Convert params to a JSON value suitable for server-side parameter binding.
    pub fn to_json_value(&self) -> serde_json::Value {
        match &self.0 {
            ParamsInner::Positional(vec) => serde_json::Value::Array(vec.clone()),
            ParamsInner::Named(map) => {
                let obj: serde_json::Map<String, serde_json::Value> =
                    map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                serde_json::Value::Object(obj)
            }
        }
    }

    /// Render a complete client-side binding or return SQLSTATE `22023`.
    pub fn replace(&self, sql: &str) -> Result<String> {
        crate::placeholder::Bindings::new(parse_statement(sql).as_ref(), self)?.render(sql)
    }
}

pub(crate) fn parse_statement(sql: &str) -> Option<Statement> {
    let tokens = tokenize_sql(sql).ok()?;
    parse_sql(&tokens, Dialect::PostgreSQL)
        .ok()
        .map(|(stmt, _)| stmt)
}

// Implement Param for numeric types that fit in serde_json::Number
macro_rules! impl_param_for_json_number {
    ($($t:ty)*) => ($(
        impl Param for $t {
            fn as_json_value(&self) -> serde_json::Value {
                serde_json::json!(self)
            }
        }
    )*)
}

impl_param_for_json_number! { i8 i16 i32 i64 isize u8 u16 u32 u64 usize }

// i128/u128 cannot be represented in JSON numbers, store as string
impl Param for i128 {
    fn as_json_value(&self) -> serde_json::Value {
        // If it fits in i64, use a number; otherwise use a string to avoid precision loss
        if *self >= i128::from(i64::MIN) && *self <= i128::from(i64::MAX) {
            serde_json::json!(*self as i64)
        } else {
            serde_json::Value::String(self.to_string())
        }
    }
}

impl Param for u128 {
    fn as_json_value(&self) -> serde_json::Value {
        // If it fits in u64, use a number; otherwise use a string to avoid precision loss
        if *self <= u128::from(u64::MAX) {
            serde_json::json!(*self as u64)
        } else {
            serde_json::Value::String(self.to_string())
        }
    }
}

// Keep ordinary binds and ToRow inserts on the same encoder.
macro_rules! impl_param_via_value {
    ($($ty:ty),+ $(,)?) => {$(
        impl Param for $ty {
            fn as_json_value(&self) -> serde_json::Value {
                crate::Value::from(self).to_json_value()
            }
        }
    )+};
}

impl_param_via_value!(
    f32,
    f64,
    chrono::NaiveDate,
    chrono::NaiveDateTime,
    chrono::DateTime<chrono::Utc>,
    chrono::DateTime<chrono::FixedOffset>,
    chrono::DateTime<chrono_tz::Tz>,
);

impl Param for bool {
    fn as_json_value(&self) -> serde_json::Value {
        serde_json::Value::Bool(*self)
    }
}

impl Param for String {
    fn as_json_value(&self) -> serde_json::Value {
        serde_json::Value::String(self.clone())
    }
}

impl Param for &str {
    fn as_json_value(&self) -> serde_json::Value {
        serde_json::Value::String(self.to_string())
    }
}

impl Param for () {
    fn as_json_value(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

impl<T> Param for Option<T>
where
    T: Param,
{
    fn as_json_value(&self) -> serde_json::Value {
        match self {
            Some(s) => s.as_json_value(),
            None => serde_json::Value::Null,
        }
    }
}

impl Param for serde_json::Value {
    fn as_json_value(&self) -> serde_json::Value {
        self.clone()
    }
}

/// Construct positional or named parameters.
/// ```
/// use databend_driver::params;
/// assert_eq!(params![42].replace("SELECT ?").unwrap(), "SELECT 42");
/// assert_eq!(params!{id => 42}.replace("SELECT :id").unwrap(), "SELECT 42");
/// ```
#[macro_export]
macro_rules! params {
    // Handle named parameters
    () => {
        $crate::Params::default()
    };
    ($($key:ident => $value:expr),* $(,)?) => {
        $crate::Params::named({
            let mut map = ::std::collections::HashMap::new();

            $(
                map.insert(stringify!($key).to_string(), $crate::Param::as_json_value(&$value));
            )*
            map
        })
    };
    // Handle positional parameters
    ($($value:expr),* $(,)?) => {
        $crate::Params::positional(vec![
            $(
                $crate::Param::as_json_value(&$value),
            )*
        ])
    };
}

impl From<()> for Params {
    fn from(_: ()) -> Self {
        Params::default()
    }
}

// impl From Tuple(A, B, C, D....) for Params where A, B, C, D: Param
macro_rules! impl_from_tuple_for_params {
    // empty tuple
    () => {};

    // recursive impl
    ($head:ident, $($tail:ident),*) => {
	#[allow(non_snake_case)]
        impl<$head: Param, $($tail: Param),*> From<($head, $($tail),*)> for Params {
            fn from(tuple: ($head, $($tail),*)) -> Self {
                let (h, $($tail),*) = tuple;
                Params::positional(vec![h.as_json_value(), $($tail.as_json_value()),*])
            }
        }

        impl_from_tuple_for_params!($($tail),*);
    };

    // single element tuple
    ($last:ident) => {
        impl<$last: Param> From<($last,)> for Params {
            fn from(tuple: ($last,)) -> Self {
                Params::positional(vec![tuple.0.as_json_value()])
            }
        }
    };
}

impl_from_tuple_for_params! { T1, T2, T3, T4, T5, T6, T7, T8, T9, T10 }

impl From<Option<serde_json::Value>> for Params {
    fn from(value: Option<serde_json::Value>) -> Self {
        match value {
            Some(v) => v.into(),
            None => Params::default(),
        }
    }
}

impl From<serde_json::Value> for Params {
    fn from(value: serde_json::Value) -> Self {
        match value {
            serde_json::Value::Array(arr) => Params::positional(arr),
            serde_json::Value::Object(obj) => Params::named(obj.into_iter().collect()),
            other => Params::positional(vec![other]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use databend_common_ast::ast::{Expr, Literal};
    use databend_common_ast::parser::parse_expr;
    use serde_json::json;

    #[test]
    fn non_finite_floats_bind_as_text_not_null() {
        let positional = params![
            f32::NAN,
            f64::INFINITY,
            Some(f32::NEG_INFINITY),
            None::<f64>
        ];
        assert_eq!(
            positional.to_json_value(),
            json!(["NaN", "inf", "-inf", null])
        );
        assert_eq!(
            positional.replace("SELECT ?, ?, ?, ?").unwrap(),
            "SELECT 'NaN', 'inf', '-inf', NULL"
        );
        let named = params! { n => f64::NAN, p => f32::INFINITY, m => f64::NEG_INFINITY };
        assert_eq!(
            named.to_json_value(),
            json!({"n": "NaN", "p": "inf", "m": "-inf"})
        );
        let finite = Params::from((f32::MAX, f64::MIN, -0.0_f64));
        assert_eq!(finite.to_json_value(), json!([f32::MAX, f64::MIN, -0.0]));
    }

    #[test]
    fn temporal_params_preserve_wall_clock_and_offsets() {
        let dt = chrono::DateTime::parse_from_rfc3339("2025-01-01T12:00:00.123456+05:30").unwrap();
        let local = dt.naive_local();
        let params = Params::from((
            local.date(),
            local,
            Some(dt),
            dt.to_utc(),
            dt.with_timezone(&chrono_tz::Asia::Shanghai),
            None::<chrono::NaiveDateTime>,
            "2025-01-01 12:00:00",
        ));
        assert_eq!(
            params.to_json_value(),
            json!([
                "2025-01-01",
                "2025-01-01 12:00:00.123456",
                "2025-01-01 12:00:00.123456+05:30",
                "2025-01-01 06:30:00.123456+00:00",
                "2025-01-01 14:30:00.123456+08:00",
                null,
                "2025-01-01 12:00:00"
            ])
        );
        assert_eq!(params.replace("SELECT ?, ?, ?, ?, ?, ?, ?").unwrap(),
            "SELECT '2025-01-01', '2025-01-01 12:00:00.123456', '2025-01-01 12:00:00.123456+05:30', '2025-01-01 06:30:00.123456+00:00', '2025-01-01 14:30:00.123456+08:00', NULL, '2025-01-01 12:00:00'");
    }

    fn bound_expr(params: Params, query: &str) -> Expr {
        let sql = params.replace(query).unwrap();
        let tokens = tokenize_sql(sql.strip_prefix("SELECT ").unwrap()).unwrap();
        parse_expr(&tokens, Dialect::PostgreSQL).unwrap()
    }

    fn string_literal(expr: Expr) -> String {
        match expr {
            Expr::Literal {
                value: Literal::String(value),
                ..
            } => value,
            other => panic!("expected one string literal, got {other:?}"),
        }
    }

    #[test]
    fn test_bound_strings_preserve_backslashes_and_quotes() {
        for value in ["O'Reilly", r"C:\new\temp", r"C:\temp\", r"C:\O'Reilly"] {
            for placeholder in ["?", "$1", ":path"] {
                let params = if placeholder == ":path" {
                    params! {path => value}
                } else {
                    params! {value}
                };
                let query = format!("SELECT {placeholder}");
                assert_eq!(string_literal(bound_expr(params, &query)), value);
            }
        }
    }

    #[test]
    fn test_bound_json_preserves_escapes() {
        let value = json!({"quoted\"key": {"paths": [r"C:\new\temp", r"C:\O'Reilly\"]}});
        let params = Params::positional(vec![value.clone()]);
        let Expr::Cast { expr, .. } = bound_expr(params, "SELECT ?") else {
            panic!("expected a JSON cast");
        };
        let decoded: serde_json::Value = serde_json::from_str(&string_literal(*expr)).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn test_bound_array_stays_a_sql_array() {
        let values = [r"C:\new\temp", "O'Reilly"];
        let params = Params::positional(vec![json!(values)]);
        let Expr::Array { exprs, .. } = bound_expr(params, "SELECT ?") else {
            panic!("expected a SQL array");
        };
        assert_eq!(
            exprs.into_iter().map(string_literal).collect::<Vec<_>>(),
            values
        );
    }

    #[test]
    fn test_object_param_is_valid_json_literal() {
        // Object params must be emitted as JSON text inside one SQL string
        // literal, not as recursively-generated SQL literals which would close
        // the surrounding string early.
        let value = serde_json::json!({"a": "b", "n": 1});
        assert_eq!(
            json_value_to_sql_string(&value),
            "'{\"a\":\"b\",\"n\":1}'::JSON"
        );
    }

    #[test]
    fn test_params() {
        // Test named parameters
        {
            let name = "d";
            let age = 4;
            let params = params! {a => 1, b => age, c => name};
            assert_eq!(params.to_json_value(), json!({"a": 1, "b": 4, "c": "d"}));
            let params = params! {};
            assert!(params.is_empty());
        }

        // Test positional parameters
        {
            let name = "d";
            let age = 4;
            let params = params! {name, age, 33u64};
            assert_eq!(params.to_json_value(), json!(["d", 4, 33u64]));
        }

        // Test into params for tuple
        {
            let params: Params = (1, "44", 2, 3, "55", "66").into();
            assert_eq!(params.to_json_value(), json!([1, "44", 2, 3, "55", "66"]));
        }

        // Test Option<T>
        {
            let params: Params = (Some(1), None::<()>, Some("44"), None::<()>).into();
            assert_eq!(params.to_json_value(), json!([1, null, "44", null]));
        }

        // Test into params for serde_json
        {
            let params: Params = serde_json::json!({
            "a": 1,
            "b": "44",
            "c": 2,
            "d": 3,
            "e": "55",
            "f": "66",
            })
            .into();
            assert_eq!(
                params.to_json_value(),
                json!({"a": 1, "b": "44", "c": 2, "d": 3, "e": "55", "f": "66"})
            );
        }

        // Test into params for serde_json::Value::Array
        {
            let params: Params =
                serde_json::json!([1, "44", 2, serde_json::json!({"a" : 1}), "55", "66"]).into();
            assert_eq!(
                params.to_json_value(),
                json!([1, "44", 2, {"a": 1}, "55", "66"])
            );
        }
    }

    #[test]
    fn test_to_json_value() {
        // Test positional params
        let params = params! {1, "hello", 9.99};
        let json = params.to_json_value();
        assert_eq!(json, serde_json::json!([1, "hello", 9.99]));

        // Test named params
        let params = params! {a => 1, b => "hello", c => true};
        let json = params.to_json_value();
        let obj = json.as_object().unwrap();
        assert_eq!(obj.get("a").unwrap(), &serde_json::json!(1));
        assert_eq!(obj.get("b").unwrap(), &serde_json::json!("hello"));
        assert_eq!(obj.get("c").unwrap(), &serde_json::json!(true));

        // Test NULL
        let params = params! {()};
        let json = params.to_json_value();
        assert_eq!(json, serde_json::json!([null]));

        // Test Option<T>
        let params: Params = (Some(42), None::<()>, Some("world")).into();
        let json = params.to_json_value();
        assert_eq!(json, serde_json::json!([42, null, "world"]));

        // Test lowercase bool (from serde_json::Value::Bool)
        let params: Params = serde_json::json!([true, false]).into();
        let json = params.to_json_value();
        assert_eq!(json, serde_json::json!([true, false]));

        // Test large u64 above i64::MAX
        let big: u64 = u64::MAX;
        let params: Params = (big,).into();
        let json = params.to_json_value();
        assert_eq!(json, serde_json::json!([big]));
    }

    #[test]
    fn bind_timestamp_ntz_casts() {
        let ts = "2025-01-01 12:00:00.123456";
        assert_eq!(
            params! {ts, 7}
                .replace("SELECT CAST(? AS TIMESTAMP_NTZ), '?' AS `a``?`, ? /* ? */")
                .unwrap(),
            format!("SELECT CAST('{ts}' AS TIMESTAMP_NTZ), '?' AS `a``?`, 7 /* ? */")
        );
        assert_eq!(
            params! {ts}.replace("SELECT ?::TIMESTAMP_NTZ").unwrap(),
            format!("SELECT '{ts}'::TIMESTAMP_NTZ")
        );
        assert_eq!(
            params! {ts => ts, n => 7}
                .replace("SELECT :ts::TIMESTAMP_NTZ, CAST(:ts AS TIMESTAMP_NTZ), :n, ':ts' -- :n")
                .unwrap(),
            format!("SELECT '{ts}'::TIMESTAMP_NTZ, CAST('{ts}' AS TIMESTAMP_NTZ), 7, ':ts' -- :n")
        );
    }

    #[test]
    fn repeated_parameters_and_merging() {
        let mut params = params!["你好"];
        params.try_merge(params![2]).unwrap();
        assert_eq!(
            params.replace("SELECT $2, $1, $2").unwrap(),
            "SELECT 2, '你好', 2"
        );
        assert_eq!(
            params.try_merge(params! {id => 1}).unwrap_err().sql_state(),
            "22023"
        );
        let mut named = params! {id => 1};
        named.try_merge(params! {other => 2}).unwrap();
        assert_eq!(
            named.replace("SELECT :id, :other, :id").unwrap(),
            "SELECT 1, 2, 1"
        );
        assert_eq!(named.replace("SELECT (").unwrap_err().sql_state(), "22023");
        for (sql, params) in [
            (
                "SELECT array_map(a, x -> x + ? + ?), ? FROM t",
                params![1, 2, 1],
            ),
            (
                "SELECT array_map(a, x -> x + $1 + $2), $1 FROM t",
                params![1, 2],
            ),
            (
                "SELECT array_map(a, x -> x + :id + :other), :id FROM t",
                named,
            ),
        ] {
            assert_eq!(
                params.replace(sql).unwrap(),
                "SELECT array_map(a, x -> x + 1 + 2), 1 FROM t"
            );
        }
    }

    #[test]
    fn test_replace() {
        let params = params! {1, "44", 2, 3, "55", "66"};
        let sql =
            "SELECT * FROM table WHERE a = ? AND '?' = cj AND b = ? AND c = ? AND d = ? AND e = ? AND f = ?";
        let replaced_sql = params.replace(sql).unwrap();
        assert_eq!(replaced_sql, "SELECT * FROM table WHERE a = 1 AND '?' = cj AND b = '44' AND c = 2 AND d = 3 AND e = '55' AND f = '66'");

        let params = params! {a => 1, b => "44", c => 2, d => 3, e => "55", f => "66"};

        {
            let sql = "SELECT * FROM table WHERE a = :a AND '?' = cj AND b = :b AND c = :c AND d = :d AND e = :e AND f = :f";
            let replaced_sql = params.replace(sql).unwrap();
            assert_eq!(replaced_sql, "SELECT * FROM table WHERE a = 1 AND '?' = cj AND b = '44' AND c = 2 AND d = 3 AND e = '55' AND f = '66'");
        }

        {
            let sql = "SELECT b = :b, a = :a FROM table WHERE a = :a AND '?' = cj AND b = :b AND c = :c AND d = :d AND e = :e AND f = :f";
            let replaced_sql = params.replace(sql).unwrap();
            assert_eq!(replaced_sql, "SELECT b = '44', a = 1 FROM table WHERE a = 1 AND '?' = cj AND b = '44' AND c = 2 AND d = 3 AND e = '55' AND f = '66'");
        }

        {
            let params = params! {1, "44", 2, 3, "55", "66"};
            let sql = "SELECT $3, $2, $1 FROM table WHERE a = $1 AND '?' = cj AND b = $2 AND c = $3 AND d = $4 AND e = $5 AND f = $6";
            let replaced_sql = params.replace(sql).unwrap();
            assert_eq!(replaced_sql, "SELECT 2, '44', 1 FROM table WHERE a = 1 AND '?' = cj AND b = '44' AND c = 2 AND d = 3 AND e = '55' AND f = '66'");
        }
    }
}
