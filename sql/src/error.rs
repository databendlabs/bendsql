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

#[derive(Debug)]
pub enum Error {
    /// The server sent data the client cannot understand, such as a result
    /// value that does not match its declared type. This points to a bug or a
    /// client/server version mismatch, not to bad user input.
    Protocol(String),
    IO(String),
    /// The caller passed an invalid argument, such as a malformed DSN,
    /// file path or pattern.
    BadArgument(String),
    Api(databend_client::Error),
    Arrow(arrow_schema::ArrowError),
    Convert(ConvertError),
}

impl Error {
    /// Wraps an error raised while decoding data the server sent.
    pub(crate) fn protocol(e: impl std::fmt::Display) -> Self {
        Error::Protocol(e.to_string())
    }

    /// Used at the result decoders: they only read data sent by the server,
    /// so a failed conversion or an in-memory read error there means the
    /// server sent malformed data.
    pub(crate) fn into_protocol(self) -> Self {
        match self {
            Error::Convert(e) => Error::Protocol(match e.message {
                Some(message) => format!("cannot decode {} as {}: {message}", e.data, e.target),
                None => format!("cannot decode {} as {}", e.data, e.target),
            }),
            Error::IO(msg) => Error::Protocol(msg),
            other => other,
        }
    }

    fn formatted_message(&self) -> String {
        match self {
            Error::Protocol(msg) => format!("ProtocolError: {msg}"),
            Error::IO(msg) => format!("IOError: {msg}"),
            Error::BadArgument(msg) => format!("BadArgument: {msg}"),
            Error::Arrow(e) => {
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
            Error::Convert(e) => format!(
                "ConvertError: cannot convert {} to {}: {:?}",
                e.data, e.target, e.message
            ),
            Error::Api(e) => format!("APIError: {e}"),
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

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            // `Api` only wraps the client error, so expose its source directly.
            Error::Api(e) => std::error::Error::source(e),
            Error::Arrow(e) => Some(e),
            _ => None,
        }
    }
}

pub type Result<T, E = Error> = core::result::Result<T, E>;

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::IO(e.to_string())
    }
}

impl From<glob::GlobError> for Error {
    fn from(e: glob::GlobError) -> Self {
        Error::IO(e.to_string())
    }
}

impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Error::Arrow(e)
    }
}

impl From<databend_client::Error> for Error {
    fn from(e: databend_client::Error) -> Self {
        Error::Api(e)
    }
}

impl From<ConvertError> for Error {
    fn from(e: ConvertError) -> Self {
        Error::Convert(e)
    }
}
