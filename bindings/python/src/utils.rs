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
use pyo3::exceptions::{PyAttributeError, PyValueError};
use pyo3::types::{PyDate, PyDateTime, PyInt, PyString, PyTuple};
use pyo3::{
    intern,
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

/// Widest precision of Databend's `DECIMAL`. Numeric literals that need more
/// digits parse as `DOUBLE`.
const MAX_DECIMAL_PRECISION: i128 = 76;

/// Fixed-point digits of an `int` or finite `Decimal` that fits `DECIMAL(76, s)`,
/// so it can bind exactly. The literal `1.23` needs precision 3 and scale 2, and
/// `Decimal("1E+3")` binds as `1000` rather than a `DOUBLE` exponent literal.
///
/// Other values return `None` and keep the float conversion: they cannot be
/// exact in Databend anyway, and this avoids expanding `Decimal("1E-1000000000")`
/// to a billion digits. Non-finite values thus bind like `float`.
///
/// Calls `int` and `Decimal` methods directly, so subclasses such as `Enum`
/// members bind their value rather than their `str()` text. Callers try the
/// 64-bit integer fast paths first.
pub(crate) fn exact_numeric_text(v: &Bound<PyAny>) -> PyResult<Option<String>> {
    let py = v.py();
    if v.is_instance_of::<PyInt>() {
        let int = py.get_type::<PyInt>();
        // 76 digits need at most 253 bits; skip formatting larger integers.
        let bits: u64 = int
            .getattr(intern!(py, "bit_length"))?
            .call1((v,))?
            .extract()?;
        if bits > 253 {
            return Ok(None);
        }
        let text: String = int
            .getattr(intern!(py, "__repr__"))?
            .call1((v,))?
            .extract()?;
        let digits = text.trim_start_matches('-').len() as i128;
        return Ok((digits <= MAX_DECIMAL_PRECISION).then_some(text));
    }
    let cls = get_decimal_cls(py)?;
    if !v.is_instance(cls)? {
        return Ok(None);
    }
    let test =
        |name: &Bound<PyString>| -> PyResult<bool> { cls.getattr(name)?.call1((v,))?.extract() };
    // `-0` has no digits to lose; the float path keeps its sign.
    if !test(intern!(py, "is_finite"))?
        || (test(intern!(py, "is_zero"))? && test(intern!(py, "is_signed"))?)
    {
        return Ok(None);
    }
    let (sign, digits, exponent): (u8, Vec<u8>, i64) = cls
        .getattr(intern!(py, "as_tuple"))?
        .call1((v,))?
        .extract()?;
    let precision = |digits: usize, exponent: i128| {
        let digits = digits as i128;
        if exponent >= 0 {
            digits + exponent
        } else {
            digits.max(-exponent)
        }
    };
    let exponent = exponent as i128;
    if precision(digits.len(), exponent) <= MAX_DECIMAL_PRECISION {
        return cls
            .getattr(intern!(py, "__format__"))?
            .call1((v, "f"))?
            .extract()
            .map(Some);
    }
    // Trailing fractional zeros change only the scale, so `99…9.0` with 76 nines
    // still fits DECIMAL(76, 0). Rebuild from the tuple, which is exact, rather
    // than `normalize()`, which rounds to the context precision.
    let zeros = digits.iter().rev().take_while(|&&d| d == 0).count();
    let strip = zeros.min(digits.len() - 1).min((-exponent).max(0) as usize);
    let (digits, exponent) = (&digits[..digits.len() - strip], exponent + strip as i128);
    if strip == 0 || precision(digits.len(), exponent) > MAX_DECIMAL_PRECISION {
        return Ok(None);
    }
    let reduced = cls.call1(((sign, PyTuple::new(py, digits)?, exponent as i64),))?;
    cls.getattr(intern!(py, "__format__"))?
        .call1((reduced, "f"))?
        .extract()
        .map(Some)
}

/// A JSON number with the exact digits, so client-side binding renders a
/// numeric literal. Requires serde_json's `arbitrary_precision` feature, which
/// keeps the text instead of rounding it to f64.
fn exact_number(text: &str) -> PyResult<serde_json::Value> {
    serde_json::Number::from_str(text)
        .map(serde_json::Value::Number)
        .map_err(|e| PyValueError::new_err(format!("invalid number {text}: {e}")))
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
    if let Some(text) = exact_numeric_text(&v)? {
        return exact_number(&text);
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
