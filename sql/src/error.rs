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

    /// The ID of the query the error belongs to, if known.
    pub fn query_id(&self) -> Option<&str> {
        self.0.query_id()
    }

    /// Record the query the error belongs to, unless one is known.
    #[doc(hidden)]
    pub fn with_query_id(self, query_id: &str) -> Self {
        if self.0.query_id().is_some() {
            self
        } else {
            Error(self.0.with_query_id(query_id))
        }
    }

    /// Used at the result decoders: they read data sent by the server from
    /// memory, so a failed read there means the data is malformed.
    pub(crate) fn into_protocol(self) -> Self {
        match self.0.kind() {
            ErrorKind::IO { message, .. } => Error::protocol(message),
            _ => self,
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
