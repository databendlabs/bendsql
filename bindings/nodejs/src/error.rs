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

use databend_driver::{Error as DriverError, Result as DriverResult};
use napi::{bindgen_prelude::*, Env, JsError, JsObject};

/// A driver result for an async method: rejects with a JS `Error` that
/// carries `code`/`sqlState`, `errorCode`, `queryId` and `attempts`.
///
/// The JS object can only be built on the JS thread, where napi-rs converts
/// the return value. An `Err` already converted to `napi::Error` could not
/// carry these properties.
pub struct DriverOutcome<T>(DriverResult<T>);

impl<T> From<DriverResult<T>> for DriverOutcome<T> {
    fn from(result: DriverResult<T>) -> Self {
        Self(result)
    }
}

impl<T: ToNapiValue> ToNapiValue for DriverOutcome<T> {
    unsafe fn to_napi_value(env: sys::napi_env, outcome: Self) -> Result<sys::napi_value> {
        match outcome.0 {
            Ok(value) => unsafe { T::to_napi_value(env, value) },
            // napi-rs rejects with this exact JS object.
            Err(error) => {
                let object = error_object(Env::from(env), &error)?;
                Err(Error::from(object.into_unknown()))
            }
        }
    }
}

/// Like [`DriverOutcome`], but resolves to the JS `Error` instead of
/// rejecting, as `RowIterator.next()` does.
pub struct DriverItem<T>(DriverResult<T>);

impl<T> From<DriverResult<T>> for DriverItem<T> {
    fn from(result: DriverResult<T>) -> Self {
        Self(result)
    }
}

impl<T: ToNapiValue> ToNapiValue for DriverItem<T> {
    unsafe fn to_napi_value(env: sys::napi_env, item: Self) -> Result<sys::napi_value> {
        match item.0 {
            Ok(value) => unsafe { T::to_napi_value(env, value) },
            Err(error) => {
                let object = error_object(Env::from(env), &error)?;
                unsafe { JsObject::to_napi_value(env, object) }
            }
        }
    }
}

fn error_object(env: Env, error: &DriverError) -> Result<JsObject> {
    // The Error object napi-rs creates for a reason, with napi-rs's generic
    // `code: "GenericFailure"` replaced by the SQLSTATE, as node-postgres does.
    let mut object = JsError::from(Error::from_reason(error.to_string()))
        .into_unknown(env)
        .coerce_to_object()?;
    let sql_state = error.sql_state();
    object.set_named_property("code", sql_state)?;
    object.set_named_property("sqlState", sql_state)?;
    if let Some(code) = error.code() {
        object.set_named_property("errorCode", u32::from(code))?;
    }
    if let Some(query_id) = error.query_id() {
        object.set_named_property("queryId", query_id)?;
    }
    object.set_named_property("attempts", error.attempts())?;
    Ok(object)
}
