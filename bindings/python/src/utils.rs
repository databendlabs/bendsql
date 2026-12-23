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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::str::FromStr;

use crate::types::get_decimal_cls;
use databend_driver::{Param, Params};
use pyo3::exceptions::PyAttributeError;
use pyo3::types::{PyDate, PyDateTime, PyInt, PyTuple};
use pyo3::{
    prelude::*,
    types::{PyDict, PyList},
};

#[ctor::ctor]
pub(crate) static RUNTIME: tokio::runtime::Runtime = tokio::runtime::Builder::new_multi_thread()
    .enable_all()
    .build()
    .unwrap();

/// Utility to collect rust futures with GIL released
pub(crate) fn wait_for_future<F>(py: Python, f: F) -> F::Output
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    py.detach(|| RUNTIME.block_on(f))
}

pub(crate) fn to_sql_params(v: Option<Bound<PyAny>>) -> PyResult<Option<Params>> {
    let Some(v) = v else { return Ok(None) };
    let params = if let Ok(v) = v.cast::<PyDict>() {
        let mut params = HashMap::new();
        for (k, v) in v.iter() {
            let k = k.extract::<String>()?;
            let v = py_to_json(v)?;
            params.insert(k, v);
        }
        Params::named(params)
    } else if let Ok(v) = v.cast::<PyList>() {
        Params::positional(v.iter().map(py_to_json).collect::<PyResult<_>>()?)
    } else if let Ok(v) = v.cast::<PyTuple>() {
        Params::positional(v.iter().map(py_to_json).collect::<PyResult<_>>()?)
    } else {
        Params::positional(vec![py_to_json(v)?])
    };
    Ok((!params.is_empty()).then_some(params))
}

// datetime subclasses date. Let Python resolve the offset (including DST fold)
// without treating a naive datetime as local machine time.
pub(crate) fn temporal_text(v: &Bound<PyAny>) -> PyResult<Option<String>> {
    if v.is_instance_of::<PyDateTime>() {
        return v
            .call_method1("isoformat", (" ", "microseconds"))?
            .extract()
            .map(Some);
    }
    if v.is_instance_of::<PyDate>() {
        return v.call_method0("isoformat")?.extract().map(Some);
    }
    Ok(None)
}

/// Maximum precision of Databend's `DECIMAL` type.
const MAX_DECIMAL_PRECISION: i64 = 76;

/// Decimal digits as written, never rounded through a binary float.
/// Non-finite values bind like `float`: `NaN`, `inf` and `-inf`.
/// Calls `Decimal` methods directly, so subclass overrides cannot change the value.
pub(crate) fn decimal_text(v: &Bound<PyAny>) -> PyResult<Option<String>> {
    let cls = get_decimal_cls(v.py())?;
    if !v.is_instance(cls)? {
        return Ok(None);
    }
    let test = |name: &str| -> PyResult<bool> { cls.getattr(name)?.call1((v,))?.extract() };
    if test("is_finite")? {
        // Fixed-point notation, so `1E+3` binds as the integer literal `1000`
        // rather than a DOUBLE exponent literal.
        let (_, digits, exponent): (Bound<PyAny>, Bound<PyTuple>, i64) =
            cls.getattr("as_tuple")?.call1((v,))?.extract()?;
        let digits = digits.len() as i64;
        let padding = exponent.max(0) + (-exponent - digits).max(0);
        // Fixed-point text of `1E-1000000000` would take a billion characters.
        // A value that needs more zeros than Databend's widest DECIMAL cannot be
        // exact anyway, so keep the compact scientific form, which binds as DOUBLE.
        let method = if padding <= MAX_DECIMAL_PRECISION {
            cls.getattr("__format__")?.call1((v, "f"))?
        } else if test("is_zero")? {
            // Databend rejects zero with a large exponent, such as `0E-400`.
            return Ok(Some("0".to_string()));
        } else {
            cls.getattr("__str__")?.call1((v,))?
        };
        return method.extract().map(Some);
    }
    let text = if test("is_nan")? {
        "NaN"
    } else if test("is_signed")? {
        "-inf"
    } else {
        "inf"
    };
    Ok(Some(text.to_string()))
}

/// Digits of an `int`, including subclasses such as `Enum` members, whose
/// `__str__` may return a label or another number. `int.__repr__` formats the
/// integer value itself. Callers try the 64-bit fast paths first.
pub(crate) fn int_text(v: &Bound<PyAny>) -> PyResult<Option<String>> {
    if !v.is_instance_of::<PyInt>() {
        return Ok(None);
    }
    let py = v.py();
    py.get_type::<PyInt>()
        .getattr(pyo3::intern!(py, "__repr__"))?
        .call1((v,))?
        .extract()
        .map(Some)
}

/// A JSON number with the exact digits, so client-side binding renders a
/// numeric literal. Requires serde_json's `arbitrary_precision` feature, which
/// keeps the text instead of rounding it to f64. Non-finite values stay text.
fn exact_number(text: String) -> serde_json::Value {
    serde_json::Number::from_str(&text)
        .map_or(serde_json::Value::String(text), serde_json::Value::Number)
}

fn py_to_json(v: Bound<PyAny>) -> PyResult<serde_json::Value> {
    if v.is_none() {
        return Ok(serde_json::Value::Null);
    }
    // Check bool before int (bool is a subclass of int in Python)
    if let Ok(v) = v.extract::<bool>() {
        return Ok(serde_json::Value::Bool(v));
    }
    if let Ok(v) = v.extract::<i64>() {
        return Ok(serde_json::json!(v));
    }
    if let Ok(v) = v.extract::<u64>() {
        return Ok(serde_json::json!(v));
    }
    // Beyond 64 bits, and Decimal, which converts to float losing digits.
    if let Some(text) = int_text(&v)? {
        return Ok(exact_number(text));
    }
    if let Some(text) = decimal_text(&v)? {
        return Ok(exact_number(text));
    }
    if let Ok(v) = v.extract::<f64>() {
        return Ok(v.as_json_value());
    }
    if let Ok(v) = v.extract::<String>() {
        return Ok(serde_json::Value::String(v));
    }
    if let Some(text) = temporal_text(&v)? {
        return Ok(serde_json::Value::String(text));
    }
    Err(PyAttributeError::new_err(format!(
        "Invalid parameter type for: {v:?}, expected str, bool, int, float, decimal.Decimal, date or datetime"
    )))
}

pub(super) fn options_as_ref(
    format_options: &Option<BTreeMap<String, String>>,
) -> Option<BTreeMap<&str, &str>> {
    format_options
        .as_ref()
        .map(|opts| opts.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect())
}
