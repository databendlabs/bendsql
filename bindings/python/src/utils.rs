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

use databend_driver::{Param, Params};
use pyo3::exceptions::PyAttributeError;
use pyo3::types::{PyDate, PyDateTime, PyTuple};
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

pub(crate) fn to_sql_params(v: Option<Bound<PyAny>>) -> PyResult<Params> {
    Ok(match v {
        Some(v) => {
            if let Ok(v) = v.cast::<PyDict>() {
                let mut params = HashMap::new();
                for (k, v) in v.iter() {
                    let k = k.extract::<String>()?;
                    let v = py_to_json(v)?;
                    params.insert(k, v);
                }
                Params::NamedParams(params)
            } else if let Ok(v) = v.cast::<PyList>() {
                Params::QuestionParams(v.iter().map(py_to_json).collect::<PyResult<_>>()?)
            } else if let Ok(v) = v.cast::<PyTuple>() {
                Params::QuestionParams(v.iter().map(py_to_json).collect::<PyResult<_>>()?)
            } else {
                Params::QuestionParams(vec![py_to_json(v)?])
            }
        }
        None => Params::default(),
    })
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
        "Invalid parameter type for: {v:?}, expected str, bool, int, float, date or datetime"
    )))
}

pub(super) fn options_as_ref(
    format_options: &Option<BTreeMap<String, String>>,
) -> Option<BTreeMap<&str, &str>> {
    format_options
        .as_ref()
        .map(|opts| opts.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect())
}
