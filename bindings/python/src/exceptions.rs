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

use databend_driver::Error as DriverError;

use crate::async_runtime::attach_guarded;
use pyo3::{create_exception, exceptions::PyException, prelude::*};

// PEP-249 compliant exception hierarchy

// Base exceptions
create_exception!(databend_driver, Warning, PyException);
create_exception!(databend_driver, Error, PyException);

// Interface errors
create_exception!(databend_driver, InterfaceError, Error);

// Database errors
create_exception!(databend_driver, DatabaseError, Error);

// Specific database error types
create_exception!(databend_driver, DataError, DatabaseError);
create_exception!(databend_driver, OperationalError, DatabaseError);
create_exception!(databend_driver, IntegrityError, DatabaseError);
create_exception!(databend_driver, InternalError, DatabaseError);
create_exception!(databend_driver, ProgrammingError, DatabaseError);
create_exception!(databend_driver, NotSupportedError, DatabaseError);

/// The PEP-249 exception for a SQLSTATE, by its class (first two
/// characters), as psycopg does.
fn exception_for_sql_state(sql_state: &str, msg: String) -> PyErr {
    match sql_state {
        // The driver cannot understand what the server sent.
        "08P01" => return InterfaceError::new_err(msg),
        // An invalid argument passed to the driver, such as a malformed DSN.
        "22023" => return ProgrammingError::new_err(msg),
        _ => {}
    }
    match sql_state.get(..2).unwrap_or_default() {
        // Feature not supported
        "0A" => NotSupportedError::new_err(msg),
        // Data exception
        "22" => DataError::new_err(msg),
        // Integrity constraint violation
        "23" => IntegrityError::new_err(msg),
        // Cardinality violation, invalid catalog name, syntax error or access rule violation
        "21" | "3D" | "42" => ProgrammingError::new_err(msg),
        // Invalid transaction state, internal error
        "25" | "XX" => InternalError::new_err(msg),
        // Connection exception, invalid authorization, transaction rollback,
        // insufficient resources, program limit exceeded, object not in
        // prerequisite state, operator intervention, system error
        "08" | "28" | "40" | "53" | "54" | "55" | "57" | "58" => OperationalError::new_err(msg),
        _ => DatabaseError::new_err(msg),
    }
}

/// Map a driver error to a PEP-249 exception carrying `code`, `sqlstate`
/// `query_id` and `attempts` attributes. The class follows the SQLSTATE.
pub fn map_error_to_exception(error: DriverError) -> PyErr {
    let exception = exception_for_sql_state(error.sql_state(), error.to_string());
    let set_attributes = |py: Python<'_>| {
        let value = exception.value(py);
        // Setting attributes on a fresh exception instance cannot fail.
        let _ = value.setattr("code", error.code());
        let _ = value.setattr("sqlstate", error.sql_state());
        let _ = value.setattr("query_id", error.query_id());
        let _ = value.setattr("attempts", error.attempts());
    };
    if tokio::runtime::Handle::try_current().is_ok() {
        // Async calls convert errors on a Tokio worker: attach only while
        // the interpreter is not shutting down. The attributes are then
        // skipped, and the result is not delivered anyway.
        attach_guarded(set_attributes);
    } else {
        // Blocking calls convert on the calling Python thread, after the
        // runtime returned, so attaching is always safe, even in an exit
        // hook that runs after the driver's.
        Python::attach(set_attributes);
    }
    exception
}

/// Register all exceptions with the Python module
pub fn register_exceptions(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("Warning", py.get_type::<Warning>())?;
    m.add("Error", py.get_type::<Error>())?;
    m.add("InterfaceError", py.get_type::<InterfaceError>())?;
    m.add("DatabaseError", py.get_type::<DatabaseError>())?;
    m.add("DataError", py.get_type::<DataError>())?;
    m.add("OperationalError", py.get_type::<OperationalError>())?;
    m.add("IntegrityError", py.get_type::<IntegrityError>())?;
    m.add("InternalError", py.get_type::<InternalError>())?;
    m.add("ProgrammingError", py.get_type::<ProgrammingError>())?;
    m.add("NotSupportedError", py.get_type::<NotSupportedError>())?;
    Ok(())
}
