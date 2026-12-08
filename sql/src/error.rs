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

use databend_client::sql_state;
use databend_client::Error as ApiError;

static ERROR_VERSION_SUFFIX: LazyLock<bool> =
    LazyLock::new(|| std::env::var("BENDSQL_ERROR_NO_VERSION").is_err());

#[derive(Debug)]
pub struct ConvertError {
    target: &'static str,
    data: String,
    message: Option<String>,
}

impl ConvertError {
    pub fn new(target: &'static str, data: String) -> Self {
        ConvertError {
            target,
            data,
            message: None,
        }
    }

    pub fn with_message(mut self, message: String) -> Self {
        self.message = Some(message);
        self
    }
}

/// An error from the driver.
///
/// Use [`Error::kind`] to tell what went wrong, [`Error::code`] and
/// [`Error::sql_state`] to identify it, and [`Error::query_id`] to find
/// the query on the server.
pub struct Error(Box<Repr>);

#[derive(Debug)]
enum Repr {
    Protocol(String),
    IO(String),
    BadArgument(String),
    Api(databend_client::Error),
    Arrow(arrow_schema::ArrowError),
    Convert(ConvertError),
}

/// What went wrong.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// The caller passed an invalid argument, such as a malformed DSN,
    /// header value, file path or pattern.
    BadArgument,
    /// The connection could not be established, so the request never
    /// reached the server.
    ConnectFailed,
    /// The request may have reached the server, but no complete response
    /// arrived. The server may or may not have processed it.
    OutcomeUnknown,
    /// The server sent data the client cannot understand. This points to a
    /// bug or a client/server version mismatch, not to bad user input.
    Protocol,
    /// A local file or network read or write failed.
    Io,
    /// A row cannot be converted into the requested type.
    Convert,
    /// The server rejected the credentials.
    Authentication,
    /// The server reported an error with a Databend error code, such as a
    /// SQL error.
    Server,
    /// The server answered with an HTTP error status and no Databend error
    /// code, including a query that no longer exists.
    Response,
}

impl Error {
    /// An invalid argument passed by the caller.
    pub fn bad_argument(msg: impl std::fmt::Display) -> Self {
        Repr::BadArgument(msg.to_string()).into()
    }

    /// Data from the server that the client cannot understand.
    pub fn protocol(msg: impl std::fmt::Display) -> Self {
        Repr::Protocol(msg.to_string()).into()
    }

    /// A failed local read or write.
    pub fn io(msg: impl std::fmt::Display) -> Self {
        Repr::IO(msg.to_string()).into()
    }

    pub fn kind(&self) -> ErrorKind {
        match &*self.0 {
            Repr::Protocol(_) | Repr::Arrow(_) => ErrorKind::Protocol,
            Repr::IO(_) => ErrorKind::Io,
            Repr::BadArgument(_) => ErrorKind::BadArgument,
            Repr::Convert(_) => ErrorKind::Convert,
            Repr::Api(e) => match e.innermost() {
                ApiError::BadArgument(_) => ErrorKind::BadArgument,
                ApiError::IO(_) => ErrorKind::Io,
                ApiError::ConnectFailed { .. } => ErrorKind::ConnectFailed,
                ApiError::OutcomeUnknown { .. } => ErrorKind::OutcomeUnknown,
                ApiError::Protocol(_) => ErrorKind::Protocol,
                ApiError::AuthFailure(_) => ErrorKind::Authentication,
                ApiError::QueryFailed(_) | ApiError::Logic(..) => ErrorKind::Server,
                ApiError::Response { .. } | ApiError::QueryNotFound(_) => ErrorKind::Response,
                ApiError::WithContext { .. } => unreachable!("innermost has no context"),
            },
        }
    }

    /// The Databend error code, for errors the server reported.
    pub fn code(&self) -> Option<u16> {
        self.api().and_then(databend_client::Error::code)
    }

    /// The SQLSTATE of this error. Server errors use the one the server
    /// sent, or the one of their Databend error code for older servers.
    pub fn sql_state(&self) -> &str {
        match &*self.0 {
            Repr::Api(e) => e.sql_state(),
            Repr::Protocol(_) | Repr::Arrow(_) => sql_state::PROTOCOL_VIOLATION,
            Repr::IO(_) => sql_state::IO_ERROR,
            Repr::BadArgument(_) => sql_state::INVALID_PARAMETER_VALUE,
            Repr::Convert(_) => sql_state::DATA_EXCEPTION,
        }
    }

    /// The ID of the query the error belongs to, if known.
    pub fn query_id(&self) -> Option<&str> {
        self.api().and_then(databend_client::Error::query_id)
    }

    /// The HTTP status of the response that reported the error, if any.
    pub fn http_status(&self) -> Option<u16> {
        self.api()
            .and_then(databend_client::Error::status_code)
            .map(|status| status.as_u16())
    }

    fn api(&self) -> Option<&databend_client::Error> {
        match &*self.0 {
            Repr::Api(e) => Some(e),
            _ => None,
        }
    }

    /// Used at the result decoders: they only read data sent by the server,
    /// so a failed conversion or an in-memory read error there means the
    /// server sent malformed data.
    pub(crate) fn into_protocol(self) -> Self {
        match *self.0 {
            Repr::Convert(e) => Error::protocol(match e.message {
                Some(message) => format!("cannot decode {} as {}: {message}", e.data, e.target),
                None => format!("cannot decode {} as {}", e.data, e.target),
            }),
            Repr::IO(msg) => Error::protocol(msg),
            other => other.into(),
        }
    }

    fn formatted_message(&self) -> String {
        match &*self.0 {
            Repr::Protocol(msg) => format!("ProtocolError: {msg}"),
            Repr::IO(msg) => format!("IOError: {msg}"),
            Repr::BadArgument(msg) => format!("BadArgument: {msg}"),
            Repr::Arrow(e) => {
                let msg = match e {
                    arrow_schema::ArrowError::IoError(msg, _) => {
                        static START: &str = "Code:";
                        static END: &str = ". at";

                        let message_index = msg.find(START).unwrap_or(0);
                        let message_end_index = msg.find(END).unwrap_or(msg.len());
                        match msg.get(message_index..message_end_index) {
                            Some(message) => message.replace("\\n", "\n"),
                            None => msg.replace("\\n", "\n"),
                        }
                    }
                    other => format!("{other}"),
                };
                format!("ArrowError: {msg}")
            }
            Repr::Convert(e) => format!(
                "ConvertError: cannot convert {} to {}: {:?}",
                e.data, e.target, e.message
            ),
            Repr::Api(e) => format!("APIError: {e}"),
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let msg = self.formatted_message();
        if *ERROR_VERSION_SUFFIX {
            write!(f, "{msg} [v{}]", env!("CARGO_PKG_VERSION"))
        } else {
            write!(f, "{msg}")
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
        match &*self.0 {
            // `Api` only wraps the client error, so expose its source directly.
            Repr::Api(e) => std::error::Error::source(e),
            Repr::Arrow(e) => Some(e),
            _ => None,
        }
    }
}

impl From<Repr> for Error {
    fn from(repr: Repr) -> Self {
        Error(Box::new(repr))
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

impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Repr::Arrow(e).into()
    }
}

impl From<databend_client::Error> for Error {
    fn from(e: databend_client::Error) -> Self {
        Repr::Api(e).into()
    }
}

impl From<ConvertError> for Error {
    fn from(e: ConvertError) -> Self {
        Repr::Convert(e).into()
    }
}
