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

use std::any::Any;
use std::sync::LazyLock;

use databend_client::ErrorKind;

pub use databend_client::FromValueError;

static ERROR_VERSION_SUFFIX: LazyLock<bool> =
    LazyLock::new(|| std::env::var("BENDSQL_ERROR_NO_VERSION").is_err());

/// An error from the driver.
///
/// [`Error::sql_state`] classifies it, [`Error::code`] gives the Databend
/// error code of server errors, and [`Error::query_id`] finds the query on
/// the server.
pub struct Error(databend_client::Error);

impl Error {
    /// An invalid argument passed by the caller.
    pub fn bad_argument(msg: impl std::fmt::Display) -> Self {
        Error(databend_client::Error::bad_argument(msg.to_string()))
    }

    /// Data from the server that the client cannot understand.
    pub fn protocol(msg: impl std::fmt::Display) -> Self {
        Error(databend_client::Error::protocol(msg.to_string()))
    }

    /// A failed local read or write.
    pub fn io(msg: impl std::fmt::Display) -> Self {
        Error(databend_client::Error::io(msg.to_string()))
    }

    /// The Databend error code, for errors the server reported.
    pub fn code(&self) -> Option<u16> {
        self.0.code()
    }

    /// The SQLSTATE of this error. Server errors use the one the server
    /// sent, or the one of their Databend error code for older servers.
    pub fn sql_state(&self) -> &str {
        self.0.sql_state()
    }

    /// The ID of the query the error belongs to, if known, to look the
    /// query up on the server. Whether it is set says nothing about whether
    /// the request reached the server: an error raised before sending, such
    /// as an invalid argument, can name the ID the operation would have
    /// sent. Use [`Error::sql_state`] to decide on a retry. See
    /// `databend_client::Error::query_id`.
    pub fn query_id(&self) -> Option<&str> {
        self.0.query_id()
    }

    /// How many times the driver sent the request that failed, including
    /// the first time: more than 1 if it retried it, and at least the DSN's
    /// `max_attempts` once it gave up. `0` if no request was sent, such as for
    /// an invalid argument or a result conversion.
    pub fn attempts(&self) -> u32 {
        self.0.attempts()
    }

    /// Record the query the error belongs to, if known and none is yet. For
    /// the driver's result conversions; not part of the public API.
    #[doc(hidden)]
    pub fn with_query_id(self, query_id: Option<&str>) -> Self {
        match query_id {
            Some(id) if self.0.query_id().is_none() => Error(self.0.with_query_id(id)),
            _ => self,
        }
    }

    /// For data the driver itself asked the server for: a failed in-memory
    /// read or conversion there means the server sent malformed data.
    #[doc(hidden)]
    pub fn into_protocol(self) -> Self {
        match self.0.kind() {
            ErrorKind::IO { message, .. } => Error::protocol(message),
            ErrorKind::FromValue(e) => Error::protocol(e),
            _ => self,
        }
    }

    /// The message to nest in another error: no kind prefix or version.
    fn cause_message(&self) -> String {
        match self.0.kind() {
            ErrorKind::FromValue(e) => e.to_string(),
            _ => self.0.to_string(),
        }
    }
}

/// Why converting a value failed, to nest in the error for its column.
pub(crate) fn conversion_cause<E: std::fmt::Display + 'static>(e: &E) -> String {
    match (e as &dyn Any).downcast_ref::<Error>() {
        Some(e) => e.cause_message(),
        None => e.to_string(),
    }
}

/// The error for a row that cannot become a `T`. Errors of the driver's own
/// conversions are kept; other `TryFrom<Row>` errors become a
/// [`FromValueError`].
#[doc(hidden)]
pub fn from_row_error<T, E: std::fmt::Display + 'static>(e: E) -> Error {
    let e: Box<dyn Any> = Box::new(e);
    match e.downcast::<Error>() {
        Ok(e) => *e,
        Err(e) => {
            let e = e.downcast::<E>().expect("boxed from E");
            FromValueError::new(std::any::type_name::<T>(), "row".to_string())
                .with_message(e.to_string())
                .into()
        }
    }
}

/// A value from the server that cannot be decoded as its column type.
/// Converts into a protocol error.
pub(crate) struct DecodeError {
    target: &'static str,
    data: String,
    message: Option<String>,
}

impl DecodeError {
    pub(crate) fn new(target: &'static str, data: String) -> Self {
        Self {
            target,
            data,
            message: None,
        }
    }

    pub(crate) fn with_message(mut self, message: String) -> Self {
        self.message = Some(message);
        self
    }
}

impl From<DecodeError> for Error {
    fn from(e: DecodeError) -> Self {
        Error::protocol(match e.message {
            Some(message) => format!("cannot decode {} as {}: {message}", e.data, e.target),
            None => format!("cannot decode {} as {}", e.data, e.target),
        })
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if *ERROR_VERSION_SUFFIX {
            write!(f, "{} [v{}]", self.0, env!("CARGO_PKG_VERSION"))
        } else {
            write!(f, "{}", self.0)
        }
    }
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // The wrapped client error is the same failure: expose its source.
        std::error::Error::source(&self.0)
    }
}

pub type Result<T, E = Error> = core::result::Result<T, E>;

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::io(e)
    }
}

impl From<glob::GlobError> for Error {
    fn from(e: glob::GlobError) -> Self {
        Error::io(e)
    }
}

/// Arrow errors come from decoding Arrow results sent by the server.
impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Error(databend_client::Error::protocol_with_source(
            format!("cannot decode Arrow data: {e}"),
            e,
        ))
    }
}

impl From<databend_client::Error> for Error {
    fn from(e: databend_client::Error) -> Self {
        Error(e)
    }
}

impl From<FromValueError> for Error {
    fn from(e: FromValueError) -> Self {
        Error(databend_client::Error::from_value(e))
    }
}
