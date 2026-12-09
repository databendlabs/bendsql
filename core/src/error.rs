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

use crate::error_code::ErrorCode;
use crate::sql_state;
use reqwest::StatusCode;
use std::error::Error as StdError;

const SSLMODE_DISABLE_HINT: &str = "the server may be using plain HTTP; if TLS is not enabled on the server, set sslmode=disable in the DSN";

pub(crate) fn suggests_sslmode_disable(e: &reqwest::Error) -> bool {
    let mut current = e.source();
    while let Some(source) = current {
        if is_plain_http_tls_error(&source.to_string()) {
            return true;
        }
        current = source.source();
    }
    false
}

/// Whether a TLS error message indicates that the peer answered with plain HTTP.
fn is_plain_http_tls_error(message: &str) -> bool {
    let rustls_plain_http =
        message.contains("InvalidContentType") && message.contains("received corrupt message");
    // OpenSSL reads the "HTTP/1.1 ..." response bytes as a TLS record header.
    // Depending on the version, it rejects the version field ("HTTP" -> 0x5454)
    // or the length field ("P/" -> 0x502F) first, and the function name in the
    // message changes across versions:
    // - 1.1.1 to 3.1: `ssl3_get_record:wrong version number`
    // - 3.2 to 3.5.5 and 3.6.0 to 3.6.1: `tls_get_more_records:packet length too long`
    // - 3.5.6, 3.6.2 and later: `tls_validate_record_header:wrong version number`
    let openssl_plain_http = message.contains("SSL routines")
        && (message.contains(":wrong version number")
            || message.contains(":packet length too long"));
    // Secure Transport (native-tls on macOS).
    let secure_transport_plain_http = message == "record overflow";
    rustls_plain_http || openssl_plain_http || secure_transport_plain_http
}

#[derive(Debug, Clone)]
pub enum RequestKind {
    QueryStart,
    QueryPage,
    QueryKill,
    QueryFinal,
    UploadToStage,
    StreamingLoad,
    Login,
    Heartbeat,
    Other(String),
}

impl RequestKind {
    fn as_str(&self) -> &str {
        match self {
            Self::QueryStart => "query/start",
            Self::QueryPage => "query/page",
            Self::QueryKill => "query/kill",
            Self::QueryFinal => "query/final",
            Self::UploadToStage => "upload_to_stage",
            Self::StreamingLoad => "streaming_load",
            Self::Login => "login",
            Self::Heartbeat => "heartbeat",
            Self::Other(v) => v.as_str(),
        }
    }
}

impl std::fmt::Display for RequestKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl From<&str> for RequestKind {
    fn from(value: &str) -> Self {
        match value {
            "query/start" => Self::QueryStart,
            "query/page" => Self::QueryPage,
            "query/kill" => Self::QueryKill,
            "query/final" => Self::QueryFinal,
            "upload_to_stage" => Self::UploadToStage,
            "streaming_load" => Self::StreamingLoad,
            "login" => Self::Login,
            "heartbeat" => Self::Heartbeat,
            other => Self::Other(other.to_string()),
        }
    }
}

impl From<String> for RequestKind {
    fn from(value: String) -> Self {
        Self::from(value.as_str())
    }
}

/// An error from the HTTP client, with optional request metadata.
#[derive(Debug)]
pub struct Error(Box<ErrorData>);

#[derive(Debug)]
struct ErrorData {
    kind: ErrorKind,
    request_kind: Option<RequestKind>,
    query_id: Option<String>,
    retry_times: Option<u32>,
}

/// The underlying failure, independent of any request metadata.
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// errors detected before sending request.
    /// e.g. invalid DSN, header value, stage name.
    BadArgument(String),
    /// Local I/O or credential preparation failed. HTTP transport errors,
    /// including requests to presigned URLs, use separate variants.
    IO {
        message: String,
        source: Option<std::io::Error>,
    },

    /// The connection could not be established (DNS, TCP, TLS handshake or
    /// connect timeout), so the request never reached the server and can be
    /// retried safely. `source` keeps the underlying error for
    /// `Error::source()`; the message already includes the source chain.
    ConnectFailed {
        message: String,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// The request may have reached the server, but no complete response
    /// arrived: a timeout, a dropped connection or a failed body read. The
    /// server may or may not have processed it; whether a retry is safe
    /// depends on the kind of request.
    OutcomeUnknown {
        message: String,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// The server sent data the client cannot understand: an invalid JSON or
    /// Arrow body, an unknown type, or a missing or malformed protocol header.
    /// This points to a bug or a client/server version mismatch, not to bad
    /// user input.
    Protocol(String),

    /// http handler return 200, but query failed (.error != null)
    QueryFailed(ErrorCode),

    /// http handler return non-200, with JSON body of type QueryError.
    Logic(StatusCode, ErrorCode),

    /// other non-200 response
    Response {
        status: StatusCode,
        msg: String,
    },

    /// the following are more detail type of Logic
    ///
    /// possible reasons:
    ///  - expired: if you have not polled the next_page_uri for too long, the session will be expired, you'll get a 404
    ///    on accessing this next page uri.
    ///  - routed to another server
    ///  - server restarted
    ///
    /// TODO: try to distinguish them
    QueryNotFound(String),
    AuthFailure(ErrorCode),
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self(Box::new(ErrorData {
            kind,
            request_kind: None,
            query_id: None,
            retry_times: None,
        }))
    }
}

impl Error {
    pub(crate) fn bad_argument(message: String) -> Self {
        ErrorKind::BadArgument(message).into()
    }

    pub(crate) fn io(message: String) -> Self {
        ErrorKind::IO {
            message,
            source: None,
        }
        .into()
    }

    pub(crate) fn file_io(operation: &str, path: &std::path::Path, source: std::io::Error) -> Self {
        ErrorKind::IO {
            message: format!("cannot {operation} {}: {source}", path.display()),
            source: Some(source),
        }
        .into()
    }

    pub(crate) fn protocol(message: String) -> Self {
        ErrorKind::Protocol(message).into()
    }

    pub fn response_error(status: StatusCode, body: &[u8]) -> Self {
        ErrorKind::Response {
            status,
            msg: String::from_utf8_lossy(body).to_string(),
        }
        .into()
    }

    /// Set the request that failed, replacing any previous request kind.
    pub fn with_request_kind(mut self, request_kind: RequestKind) -> Self {
        self.0.request_kind = Some(request_kind);
        self
    }

    pub fn with_query_id(mut self, query_id: impl Into<String>) -> Self {
        self.0.query_id = Some(query_id.into());
        self
    }

    pub fn with_retry_times(mut self, retry_times: u32) -> Self {
        self.0.retry_times = Some(retry_times);
        self
    }

    /// The failure category, without request metadata.
    pub fn kind(&self) -> &ErrorKind {
        &self.0.kind
    }

    pub(crate) fn kind_mut(&mut self) -> &mut ErrorKind {
        &mut self.0.kind
    }

    /// The request operation that failed, if known.
    pub fn request_kind(&self) -> Option<&RequestKind> {
        self.0.request_kind.as_ref()
    }

    /// The number of retries after the first attempt, if recorded.
    pub fn retry_times(&self) -> Option<u32> {
        self.0.retry_times
    }

    /// The Databend error code, for errors the server reported.
    pub fn code(&self) -> Option<u16> {
        self.server_error().map(|ec| ec.code)
    }

    /// The SQLSTATE of this error. Server errors use the one the server
    /// sent, or the one of their code for older servers. Errors raised by
    /// the client use the constants in [`crate::sql_state`].
    pub fn sql_state(&self) -> &str {
        if let Some(ec) = self.server_error() {
            let state = ec.sql_state();
            // Some login failures use codes outside the server's table.
            if state == sql_state::INTERNAL_ERROR
                && ec.sql_state.is_none()
                && matches!(self.kind(), ErrorKind::AuthFailure(_))
            {
                return sql_state::INVALID_AUTHORIZATION;
            }
            return state;
        }
        match self.kind() {
            ErrorKind::BadArgument(_) => sql_state::INVALID_PARAMETER_VALUE,
            ErrorKind::IO { .. } => sql_state::IO_ERROR,
            ErrorKind::ConnectFailed { .. } => sql_state::CONNECTION_NOT_ESTABLISHED,
            ErrorKind::OutcomeUnknown { .. } => sql_state::OUTCOME_UNKNOWN,
            ErrorKind::Protocol(_) => sql_state::PROTOCOL_VIOLATION,
            ErrorKind::QueryNotFound(_) => sql_state::OBJECT_NOT_IN_PREREQUISITE_STATE,
            ErrorKind::Response { status, .. }
                if *status == StatusCode::UNAUTHORIZED || *status == StatusCode::FORBIDDEN =>
            {
                sql_state::INVALID_AUTHORIZATION
            }
            ErrorKind::Response { .. } => sql_state::SYSTEM_ERROR,
            ErrorKind::QueryFailed(_) | ErrorKind::Logic(..) | ErrorKind::AuthFailure(_) => {
                sql_state::INTERNAL_ERROR
            }
        }
    }

    /// The ID of the query the error belongs to, if known.
    pub fn query_id(&self) -> Option<&str> {
        self.0.query_id.as_deref()
    }

    /// The error the server reported, with its code and message.
    pub fn server_error(&self) -> Option<&ErrorCode> {
        match self.kind() {
            ErrorKind::QueryFailed(ec) | ErrorKind::Logic(_, ec) | ErrorKind::AuthFailure(ec) => {
                Some(ec)
            }
            _ => None,
        }
    }

    pub fn status_code(&self) -> Option<StatusCode> {
        match self.kind() {
            ErrorKind::Logic(status, ..) | ErrorKind::Response { status, .. } => Some(*status),
            _ => None,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut separator = "[";
        if let Some(kind) = self.request_kind() {
            write!(f, "{separator}request_kind={kind}")?;
            separator = " ";
        }
        if let Some(id) = self.query_id() {
            write!(f, "{separator}query_id={id}")?;
            separator = " ";
        }
        if let Some(retries) = self.retry_times().filter(|n| *n > 1) {
            write!(f, "{separator}retry_times={retries}")?;
            separator = " ";
        }
        if separator == " " {
            write!(f, "]: ")?;
        }
        match self.kind() {
            ErrorKind::Protocol(msg) => write!(f, "ProtocolError: {msg}"),
            ErrorKind::BadArgument(msg) => write!(f, "BadArgument: {msg}"),
            ErrorKind::ConnectFailed { message, .. } => write!(f, "ConnectFailed: {message}"),
            ErrorKind::OutcomeUnknown { message, .. } => write!(f, "OutcomeUnknown: {message}"),
            ErrorKind::Response { msg, status } => write!(f, "ResponseError: ({status}){msg}"),
            ErrorKind::IO { message, .. } => write!(f, "IOError: {message}"),
            ErrorKind::Logic(status_code, ec) => write!(f, "BadRequest:({status_code}){ec}"),
            ErrorKind::QueryNotFound(msg) => write!(f, "QueryNotFound: {msg}"),
            ErrorKind::QueryFailed(ec) => write!(f, "QueryFailed: {ec}"),
            ErrorKind::AuthFailure(ec) => write!(f, "AuthFailure: {ec}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.kind() {
            ErrorKind::IO {
                source: Some(source),
                ..
            } => Some(source),
            ErrorKind::ConnectFailed { source, .. } | ErrorKind::OutcomeUnknown { source, .. } => {
                source
                    .as_deref()
                    .map(|e| e as &(dyn std::error::Error + 'static))
            }
            _ => None,
        }
    }
}

pub type Result<T, E = Error> = core::result::Result<T, E>;

impl Error {
    /// Building a request or an HTTP client failed. Only values the caller
    /// supplied reach the builder: server values are validated when the
    /// response arrives.
    pub(crate) fn from_build(e: reqwest::Error) -> Self {
        Error::bad_argument(describe_reqwest_error(&e.without_url()))
    }

    /// Sending a request failed. `maybe_sent` says whether this or an
    /// earlier attempt of the same request may have reached the server.
    pub(crate) fn from_send(e: reqwest::Error, maybe_sent: bool) -> Self {
        let e = e.without_url();
        let message = describe_reqwest_error(&e);
        if !maybe_sent && e.is_builder() {
            ErrorKind::BadArgument(message)
        } else if !maybe_sent && e.is_connect() {
            ErrorKind::ConnectFailed {
                message,
                source: Some(Box::new(e)),
            }
        } else {
            // Includes builder errors raised after a request may have reached the server.
            ErrorKind::OutcomeUnknown {
                message,
                source: Some(Box::new(e)),
            }
        }
        .into()
    }

    /// Reading a response body failed: the request was sent.
    pub(crate) fn from_body(e: reqwest::Error) -> Self {
        let e = e.without_url();
        ErrorKind::OutcomeUnknown {
            message: describe_reqwest_error(&e),
            source: Some(Box::new(e)),
        }
        .into()
    }
}

fn describe_reqwest_error(e: &reqwest::Error) -> String {
    let add_sslmode_hint = suggests_sslmode_disable(e);
    let mut source_chain = String::new();
    let mut current = e.source();
    if current.is_some() {
        source_chain.push_str(", source_chain=");
    }
    let mut first = true;
    while let Some(source) = current {
        if !first {
            source_chain.push_str(" -> ");
        }
        first = false;
        source_chain.push_str(&source.to_string());
        current = source.source();
    }
    let hint = if add_sslmode_hint {
        format!(", hint={SSLMODE_DISABLE_HINT}")
    } else {
        String::new()
    };
    format!("reqwest::Error: {}{}{}", e, source_chain, hint)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_metadata_updates_independently_of_the_error_kind() {
        let error = Error::from(ErrorKind::Logic(
            StatusCode::BAD_REQUEST,
            ErrorCode {
                code: 1025,
                message: "Unknown table".into(),
                detail: None,
                sql_state: Some("42P01".into()),
            },
        ))
        .with_query_id("statement-id")
        .with_retry_times(2)
        .with_request_kind(RequestKind::QueryStart)
        .with_request_kind(RequestKind::QueryKill)
        .with_query_id("target-id");

        assert!(matches!(error.kind(), ErrorKind::Logic(..)));
        assert_eq!(error.code(), Some(1025));
        assert_eq!(error.sql_state(), "42P01");
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.query_id(), Some("target-id"));
        assert_eq!(error.retry_times(), Some(2));
        assert_eq!(
            error.to_string(),
            "[request_kind=query/kill query_id=target-id retry_times=2]: BadRequest:(400 Bad Request)[1025]Unknown table"
        );
    }

    #[test]
    fn connection_error_keeps_its_source_with_request_metadata() {
        let source = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        let error = Error::from(ErrorKind::ConnectFailed {
            message: "connection failed".into(),
            source: Some(Box::new(source)),
        })
        .with_request_kind(RequestKind::Login)
        .with_retry_times(1);

        assert_eq!(error.sql_state(), sql_state::CONNECTION_NOT_ESTABLISHED);
        let source = error
            .source()
            .unwrap()
            .downcast_ref::<std::io::Error>()
            .unwrap();
        assert_eq!(source.kind(), std::io::ErrorKind::ConnectionRefused);
        assert_eq!(error.retry_times(), Some(1));
        assert_eq!(
            error.to_string(),
            "[request_kind=login]: ConnectFailed: connection failed"
        );
    }

    #[test]
    fn detects_plain_http_tls_errors() {
        let messages = [
            // rustls
            "received corrupt message of type InvalidContentType",
            // OpenSSL 1.1.1
            "error:1408F10B:SSL routines:ssl3_get_record:wrong version number:ssl/record/ssl3_record.c:332:",
            // OpenSSL 3.0
            "error:0A00010B:SSL routines:ssl3_get_record:wrong version number:../ssl/record/ssl3_record.c:354:",
            // OpenSSL 3.2 to 3.5.5, 3.6.0 to 3.6.1
            "error:0A0000C6:SSL routines:tls_get_more_records:packet length too long:../ssl/record/methods/tls_common.c:660:, error:0A000139:SSL routines::record layer failure:../ssl/record/rec_layer_s3.c:698:",
            // OpenSSL 3.5.6, 3.6.2 and later
            "error:0A00010B:SSL routines:tls_validate_record_header:wrong version number:ssl/record/methods/tlsany_meth.c:78:",
            // Secure Transport
            "record overflow",
        ];
        for message in messages {
            assert!(is_plain_http_tls_error(message), "{message}");
        }
    }

    #[test]
    fn ignores_other_tls_errors() {
        let messages = [
            "error:0A000086:SSL routines:tls_post_process_server_certificate:certificate verify failed:../ssl/statem/statem_clnt.c:2102:",
            "invalid peer certificate: UnknownIssuer",
            "connection refused",
        ];
        for message in messages {
            assert!(!is_plain_http_tls_error(message), "{message}");
        }
    }
}
