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

use crate::error_code::{ErrorCode, ErrorOrigin, ResponseWithErrorCode};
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

/// The request that failed, shown as the stage of a request error.
#[derive(Debug, Clone)]
pub enum RequestKind {
    /// Submitting a statement, up to its first response.
    QueryStart,
    /// Fetching a later result page.
    QueryPage,
    QueryKill,
    /// Releasing a result on the server.
    QueryFinal,
    UploadToStage,
    /// Downloading a stage file with a presigned URL.
    DownloadFromStage,
    StreamingLoad,
    Login,
    Heartbeat,
    Other(String),
}

impl RequestKind {
    fn as_str(&self) -> &str {
        match self {
            Self::QueryStart => "submit",
            Self::QueryPage => "fetch",
            Self::QueryKill => "kill",
            Self::QueryFinal => "close",
            Self::UploadToStage => "upload",
            Self::DownloadFromStage => "download",
            Self::StreamingLoad => "load",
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
        // The names before 0.35 are still accepted.
        match value {
            "submit" | "query/start" => Self::QueryStart,
            "fetch" | "query/page" => Self::QueryPage,
            "kill" | "query/kill" => Self::QueryKill,
            "close" | "query/final" => Self::QueryFinal,
            "upload" | "upload_to_stage" => Self::UploadToStage,
            "download" => Self::DownloadFromStage,
            "load" | "streaming_load" => Self::StreamingLoad,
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
    /// How many times the request that failed was sent; 0 if none was.
    attempts: u32,
    /// The request may have reached the server and taken effect: the error
    /// does not tell whether it did.
    maybe_sent: bool,
    /// Why the outcome is unknown, shown before the error.
    unknown_outcome: Option<&'static str>,
}

/// Where the failure happened.
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A value the caller supplied is invalid, detected before sending: a
    /// DSN, option, header value or stage name, or an unsupported operation.
    BadArgument(String),
    /// Local I/O or credential preparation failed.
    IO {
        message: String,
        source: Option<std::io::Error>,
    },
    /// Sending the request or reading its response failed. Use
    /// [`Error::sql_state`], [`Error::is_connect_failed`] and
    /// [`Error::is_outcome_unknown`] to tell the cases apart.
    Request(RequestError),
    /// A response arrived, but the client cannot understand it: an invalid
    /// JSON or Arrow body, a value that does not match its column type, an
    /// unknown type, or a missing or malformed protocol header. This points
    /// to a bug or a version mismatch.
    Protocol {
        message: String,
        source: Option<Box<dyn StdError + Send + Sync>>,
    },
    /// A value decoded from a valid response cannot be converted into the
    /// type the caller asked for, such as a string column read as `i64`.
    FromValue(FromValueError),
    /// A non-2xx response. `error` is set when the body is an error from
    /// Databend or the Cloud gateway; `body` is the raw body either way.
    HttpStatus {
        status: StatusCode,
        error: Option<ErrorCode>,
        body: String,
    },
    /// A 2xx response whose body reports an error, such as a failed query.
    QueryFailed(ErrorCode),
}

/// A [`Value`](https://docs.rs/databend-driver/latest/databend_driver/enum.Value.html)
/// that cannot be converted into the requested type.
#[derive(Debug)]
pub struct FromValueError {
    target: &'static str,
    value: String,
    message: Option<String>,
}

impl FromValueError {
    /// `value` describes the value that could not become a `target`.
    pub fn new(target: &'static str, value: String) -> Self {
        Self {
            target,
            value,
            message: None,
        }
    }

    pub fn with_message(mut self, message: String) -> Self {
        self.message = Some(message);
        self
    }
}

impl FromValueError {
    fn map_text(&mut self, f: &dyn Fn(&mut String)) {
        f(&mut self.value);
        if let Some(message) = &mut self.message {
            f(message);
        }
    }
}

impl std::fmt::Display for FromValueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot convert {} to {}", self.value, self.target)?;
        match &self.message {
            Some(message) => write!(f, ": {message}"),
            None => Ok(()),
        }
    }
}

/// A failure of the HTTP client, from `reqwest`.
#[derive(Debug)]
pub struct RequestError(reqwest::Error);

impl RequestError {
    /// The connection could not be established: DNS, TCP, TLS handshake or
    /// connect timeout.
    pub fn is_connect(&self) -> bool {
        self.0.is_connect()
    }

    /// The request timed out.
    pub fn is_timeout(&self) -> bool {
        self.0.is_timeout()
    }

    /// The request could not be built from the values supplied.
    pub fn is_builder(&self) -> bool {
        self.0.is_builder()
    }
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&describe_reqwest_error(&self.0))
    }
}

impl Error {
    pub(crate) fn new(kind: ErrorKind) -> Self {
        Self(Box::new(ErrorData {
            kind,
            request_kind: None,
            query_id: None,
            attempts: 0,
            maybe_sent: false,
            unknown_outcome: None,
        }))
    }

    /// A value the caller supplied is invalid.
    pub fn bad_argument(message: String) -> Self {
        Self::new(ErrorKind::BadArgument(message))
    }

    /// A local read or write failed.
    pub fn io(message: String) -> Self {
        Self::new(ErrorKind::IO {
            message,
            source: None,
        })
    }

    pub(crate) fn file_io(operation: &str, path: &std::path::Path, source: std::io::Error) -> Self {
        Self::new(ErrorKind::IO {
            message: format!("cannot {operation} {}: {source}", path.display()),
            source: Some(source),
        })
    }

    /// Data from the server that the client cannot understand.
    pub fn protocol(message: String) -> Self {
        Self::new(ErrorKind::Protocol {
            message,
            source: None,
        })
    }

    /// Like [`Error::protocol`], keeping the underlying error as the source.
    pub fn protocol_with_source(
        message: String,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self::new(ErrorKind::Protocol {
            message,
            source: Some(Box::new(source)),
        })
    }

    pub fn from_value(error: FromValueError) -> Self {
        Self::new(ErrorKind::FromValue(error))
    }

    /// A non-2xx response. A body with a Databend or gateway error is
    /// decoded; a gateway error is recognized by its `kind`.
    pub fn http_status(status: StatusCode, body: &[u8]) -> Self {
        Self::http_status_from(status, body, false)
    }

    /// Like [`Error::http_status`]; `from_gateway` marks a response the
    /// gateway answered itself (`X-Databend-Query-Source: gateway`).
    pub(crate) fn http_status_from(status: StatusCode, body: &[u8], from_gateway: bool) -> Self {
        let error = serde_json::from_slice::<ResponseWithErrorCode>(body)
            .ok()
            .map(|resp| resp.error.with_origin(from_gateway));
        Self::new(ErrorKind::HttpStatus {
            status,
            error,
            body: String::from_utf8_lossy(body).to_string(),
        })
    }

    /// A non-2xx response described by the client instead of its body.
    pub(crate) fn http_status_message(status: StatusCode, message: String) -> Self {
        Self::new(ErrorKind::HttpStatus {
            status,
            error: None,
            body: message,
        })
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

    /// Record how many times the request that failed was sent, unless the
    /// innermost request already did.
    pub(crate) fn with_attempts(mut self, attempts: u32) -> Self {
        if self.0.attempts == 0 {
            self.0.attempts = attempts;
        }
        self
    }

    /// Count `earlier` attempts the driver made of the same request before
    /// the call that failed, such as before resending it with new
    /// credentials.
    pub(crate) fn add_attempts(mut self, earlier: u32) -> Self {
        self.0.attempts = self.0.attempts.saturating_add(earlier);
        self
    }

    /// Mark that the request may have taken effect although it failed.
    pub(crate) fn with_unknown_outcome(mut self, reason: &'static str) -> Self {
        self.0.maybe_sent = true;
        self.0.unknown_outcome = Some(reason);
        self
    }

    /// Where the failure happened, without request metadata.
    pub fn kind(&self) -> &ErrorKind {
        &self.0.kind
    }

    /// The request operation that failed, if known.
    pub fn request_kind(&self) -> Option<&RequestKind> {
        self.0.request_kind.as_ref()
    }

    /// How many times the driver sent the request that failed, including
    /// the first time: more than 1 if it retried it. `0` if no request was
    /// sent, such as for an invalid argument. It reaches the DSN's
    /// `max_attempts` once the driver gave up retrying.
    pub fn attempts(&self) -> u32 {
        self.0.attempts
    }

    /// The ID of the query the error belongs to, if known, to look the
    /// query up on the server.
    ///
    /// Errors of an operation carry the ID of the query it was about: the
    /// submitted one, or the server's replacement, for a query; the target
    /// for a kill; the load for a streaming load. That includes an error
    /// raised before the request was sent, such as an invalid argument, with
    /// the ID the operation would have sent: the server then never saw it.
    /// Errors converting a result carry it when the result knows it; errors
    /// outside an operation carry none.
    ///
    /// Whether it is set says nothing about whether the request reached the
    /// server: use [`Error::sql_state`] to decide on a retry.
    pub fn query_id(&self) -> Option<&str> {
        self.0.query_id.as_deref()
    }

    /// The request never reached a server that could run it, so it can be
    /// retried safely: SQLSTATE `08001`. This includes a gateway that had no
    /// warehouse to forward it to.
    ///
    /// The SQLSTATE of a server or gateway error is trusted as sent, like
    /// the gateway's own answer that it did not forward a request. So a
    /// server or gateway must send `08001` only when the request did not run,
    /// never for a failure after forwarding or one of its own connections.
    /// Neither sends it today: no Databend error code maps to `08001`
    /// (`test_connection_sqlstates` pins the `08` codes), and the gateway
    /// sends no `sql_state`; the client maps only its not-forwarded kinds
    /// to `08001`. The driver's own replay of a submission is stricter: it
    /// requires a not-forwarded gateway kind, whatever the SQLSTATE.
    pub fn is_connect_failed(&self) -> bool {
        self.sql_state() == sql_state::CONNECTION_NOT_ESTABLISHED
    }

    /// The request may have reached the server, but no complete answer
    /// arrived, so whether it took effect is unknown: SQLSTATE `08007`. This
    /// includes a gateway that lost the warehouse's response.
    pub fn is_outcome_unknown(&self) -> bool {
        self.sql_state() == sql_state::OUTCOME_UNKNOWN
    }

    /// An error of a request made after the server accepted a statement:
    /// that request failing to arrive does not make resubmitting the
    /// statement safe.
    pub(crate) fn after_acceptance(self) -> Self {
        if self.is_connect_failed() {
            self.with_unknown_outcome("the statement was accepted, but a later request failed")
        } else {
            self
        }
    }

    /// Set the query ID unless one is known.
    pub(crate) fn or_query_id(self, query_id: Option<&str>) -> Self {
        match query_id {
            Some(id) if self.0.query_id.is_none() => self.with_query_id(id),
            _ => self,
        }
    }

    /// Apply `f` to every text the error reports, such as to redact
    /// credentials the server echoed.
    pub(crate) fn map_text(&mut self, f: &dyn Fn(&mut String)) {
        if let Some(query_id) = &mut self.0.query_id {
            f(query_id);
        }
        let map_code = |ec: &mut ErrorCode| {
            f(&mut ec.message);
            for text in [&mut ec.detail, &mut ec.kind, &mut ec.sql_state]
                .into_iter()
                .flatten()
            {
                f(text);
            }
        };
        match &mut self.0.kind {
            ErrorKind::BadArgument(message)
            | ErrorKind::IO { message, .. }
            | ErrorKind::Protocol { message, .. } => f(message),
            ErrorKind::HttpStatus { error, body, .. } => {
                f(body);
                if let Some(ec) = error {
                    map_code(ec);
                }
            }
            ErrorKind::QueryFailed(ec) => map_code(ec),
            ErrorKind::FromValue(e) => e.map_text(f),
            // `reqwest` errors carry no URL; the request kind is static.
            ErrorKind::Request(_) => {}
        }
    }

    /// The error reported in the response body, by Databend or the gateway.
    pub fn server_error(&self) -> Option<&ErrorCode> {
        match self.kind() {
            ErrorKind::QueryFailed(ec)
            | ErrorKind::HttpStatus {
                error: Some(ec), ..
            } => Some(ec),
            _ => None,
        }
    }

    /// The Databend error code. `None` for gateway errors, whose codes are
    /// numbered separately, and for the HTTP status that Databend reports
    /// in the `code` field of errors outside a query.
    pub fn code(&self) -> Option<u16> {
        let ec = self.server_error()?;
        if ec.origin != ErrorOrigin::Databend || self.code_is_http_status(ec) {
            return None;
        }
        ec.code
    }

    fn code_is_http_status(&self, ec: &ErrorCode) -> bool {
        ec.origin == ErrorOrigin::Databend
            && matches!(self.kind(), ErrorKind::HttpStatus { status, .. }
                if !ec.sql_state.as_deref().is_some_and(sql_state::is_valid)
                    && ec.code == Some(status.as_u16()))
    }

    pub fn status_code(&self) -> Option<StatusCode> {
        match self.kind() {
            ErrorKind::HttpStatus { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// A registration race may be retried only for the pending query. A
    /// different query's 404 or a gateway routing error is definitive.
    pub(crate) fn is_registration_miss(&self, query_id: &str) -> bool {
        let ErrorKind::HttpStatus {
            status: StatusCode::NOT_FOUND,
            error,
            body,
        } = self.kind()
        else {
            return false;
        };
        let message = match error {
            Some(ec) if ec.origin == ErrorOrigin::Databend => &ec.message,
            Some(_) => return false,
            // The ID-less QueryNotFound marker refers to the /kill target.
            None if self.is_query_not_found() => return true,
            None => body,
        };
        message
            .strip_prefix("Query ID ")
            .and_then(|s| s.strip_prefix(query_id))
            .is_some_and(|s| s == " not found" || s.starts_with(" not found on node "))
    }

    /// A query endpoint reported that the query ID is unknown: it expired,
    /// the request reached another node, or the server restarted.
    pub(crate) fn is_query_not_found(&self) -> bool {
        let ErrorKind::HttpStatus {
            status: StatusCode::NOT_FOUND,
            error,
            body,
        } = self.kind()
        else {
            return false;
        };
        match error {
            Some(ec) if ec.origin == ErrorOrigin::Databend => {
                matches!(self.request_kind(), Some(RequestKind::QueryPage))
                    || is_query_not_found_message(&ec.message)
            }
            Some(_) => false,
            // Native Cloud `/kill` answers `{"error":"QueryNotFound"}`.
            None => serde_json::from_str::<serde_json::Value>(body).is_ok_and(|v| {
                v.get("error").and_then(serde_json::Value::as_str) == Some("QueryNotFound")
            }),
        }
    }

    /// The SQLSTATE of this error. Server errors use the one the server
    /// sent, or the one of their code or gateway kind. Other errors use the
    /// constants in [`crate::sql_state`].
    pub fn sql_state(&self) -> &str {
        if self.0.maybe_sent {
            return sql_state::OUTCOME_UNKNOWN;
        }
        let status = self.status_code();
        match self.kind() {
            ErrorKind::BadArgument(_) => sql_state::INVALID_PARAMETER_VALUE,
            ErrorKind::IO { .. } => sql_state::IO_ERROR,
            ErrorKind::Request(e) if e.is_connect() => sql_state::CONNECTION_NOT_ESTABLISHED,
            ErrorKind::Request(e) if e.is_builder() => sql_state::INVALID_PARAMETER_VALUE,
            ErrorKind::Request(_) => sql_state::OUTCOME_UNKNOWN,
            ErrorKind::Protocol { .. } => sql_state::PROTOCOL_VIOLATION,
            ErrorKind::FromValue(_) => sql_state::DATA_EXCEPTION,
            // Reported as sent; see `is_connect_failed` for what an `08001`
            // from a server or gateway must mean.
            ErrorKind::QueryFailed(_) | ErrorKind::HttpStatus { .. } => {
                self.server_sql_state(status)
            }
        }
    }

    /// The gateway answered that it had no warehouse to forward the request
    /// to, so the request did not run.
    pub(crate) fn is_not_forwarded(&self) -> bool {
        matches!(
            self.kind(),
            ErrorKind::HttpStatus {
                status: StatusCode::SERVICE_UNAVAILABLE,
                error: Some(ec),
                ..
            } if ec.proves_not_forwarded()
        )
    }

    /// The SQLSTATE of a server or gateway error, as its sender reports it.
    fn server_sql_state(&self, status: Option<StatusCode>) -> &str {
        let ec = self.server_error();
        if let Some(state) = ec
            .and_then(|ec| ec.sql_state.as_deref())
            .filter(|s| sql_state::is_valid(s))
        {
            return state;
        }
        if self.is_query_not_found() {
            return sql_state::OBJECT_NOT_IN_PREREQUISITE_STATE;
        }
        if let Some(state) = ec
            .filter(|ec| !self.code_is_http_status(ec))
            .and_then(ErrorCode::sql_state)
        {
            return state;
        }
        // Some login failures use codes outside the server's table:
        // a 401 or 403, or the error in a login response.
        let login_rejected = matches!(self.kind(), ErrorKind::QueryFailed(_))
            && matches!(self.request_kind(), Some(RequestKind::Login));
        if login_rejected
            || matches!(
                status,
                Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
            )
        {
            return sql_state::INVALID_AUTHORIZATION;
        }
        if ec.is_some() {
            sql_state::INTERNAL_ERROR
        } else {
            sql_state::SYSTEM_ERROR
        }
    }
}

/// The server answers `Query ID <id> not found on node <node>`.
fn is_query_not_found_message(message: &str) -> bool {
    message.starts_with("Query ID ") && message.contains(" not found")
}

/// `[<SQLSTATE> query_id=… attempts=…]: <label>: <text>`. The label says
/// which layer failed; a failed request, or a response that cannot be read,
/// names its stage, such as `HttpError(fetch)`. A query's own error has no
/// stage: whether it arrives with the submission or a later page depends
/// only on timing.
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}", self.sql_state())?;
        if let Some(id) = self.query_id() {
            write!(f, " query_id={id}")?;
        }
        if self.attempts() > 1 {
            write!(f, " attempts={}", self.attempts())?;
        }
        write!(f, "]: ")?;
        if self.0.maybe_sent {
            write!(f, "OutcomeUnknown: ")?;
            if let Some(reason) = self.0.unknown_outcome {
                write!(f, "{reason}: ")?;
            }
        }
        let stage = Stage(self.request_kind());
        match self.kind() {
            ErrorKind::Protocol { message, .. } => write!(f, "ProtocolError{stage}: {message}"),
            ErrorKind::FromValue(e) => write!(f, "FromValueError: {e}"),
            ErrorKind::BadArgument(msg) => write!(f, "BadArgument: {msg}"),
            ErrorKind::IO { message, .. } => write!(f, "IOError: {message}"),
            ErrorKind::Request(e) if e.is_connect() => write!(f, "ConnectFailed{stage}: {e}"),
            ErrorKind::Request(e) => write!(f, "RequestError{stage}: {e}"),
            ErrorKind::HttpStatus {
                status,
                error: Some(ec),
                ..
            } if self.code_is_http_status(ec) => {
                write!(f, "HttpError{stage}: ({status}) {}", ec.message)
            }
            ErrorKind::HttpStatus {
                status,
                error: Some(ec),
                ..
            } => write!(f, "HttpError{stage}: ({status}) {ec}"),
            ErrorKind::HttpStatus { status, body, .. } => {
                write!(f, "HttpError{stage}: ({status}) {body}")
            }
            ErrorKind::QueryFailed(ec) => write!(f, "QueryFailed: {ec}"),
        }
    }
}

/// The stage of a failed request, after its label: `(fetch)`.
struct Stage<'a>(Option<&'a RequestKind>);

impl std::fmt::Display for Stage<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(kind) => write!(f, "({kind})"),
            None => Ok(()),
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
            ErrorKind::Request(e) => Some(&e.0),
            ErrorKind::Protocol {
                source: Some(source),
                ..
            } => Some(source.as_ref()),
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
        Self::new(ErrorKind::Request(RequestError(e.without_url())))
    }

    /// Sending a request failed. `maybe_sent` says whether this or an
    /// earlier attempt of the same request may have reached the server.
    pub(crate) fn from_send(e: reqwest::Error, maybe_sent: bool) -> Self {
        let e = e.without_url();
        // Only connect and builder failures prove the request was not sent.
        let maybe_sent = maybe_sent || !(e.is_connect() || e.is_builder());
        let mut error = Error::new(ErrorKind::Request(RequestError(e)));
        error.0.maybe_sent = maybe_sent;
        error
    }

    /// Reading a response body failed: the request was sent.
    pub(crate) fn from_body(e: reqwest::Error) -> Self {
        let mut error = Error::new(ErrorKind::Request(RequestError(e.without_url())));
        error.0.maybe_sent = true;
        error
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
        let error = Error::http_status(
            StatusCode::BAD_REQUEST,
            br#"{"error":{"code":1025,"message":"Unknown table","sql_state":"42P01"}}"#,
        )
        .with_query_id("statement-id")
        .with_attempts(2)
        .with_attempts(3)
        .with_request_kind(RequestKind::QueryStart)
        .with_request_kind(RequestKind::QueryKill)
        .with_query_id("target-id");

        assert_eq!(error.code(), Some(1025));
        assert_eq!(error.sql_state(), "42P01");
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.query_id(), Some("target-id"));
        // The innermost request's count is kept.
        assert_eq!(error.attempts(), 2);
        assert_eq!(
            error.to_string(),
            "[42P01 query_id=target-id attempts=2]: HttpError(kill): (400 Bad Request) [1025]Unknown table"
        );
    }

    #[test]
    fn registration_miss_matches_only_the_target() {
        let structured = br#"{"error":{"code":404,"message":"Query ID q1 not found on node n"}}"#;
        let missing = |body: &[u8]| Error::http_status(StatusCode::NOT_FOUND, body);
        assert!(missing(structured).is_registration_miss("q1"));
        assert!(!missing(structured).is_registration_miss("q"));
        assert!(
            !Error::http_status_from(StatusCode::NOT_FOUND, structured, true)
                .is_registration_miss("q1")
        );
        assert!(missing(b"Query ID q1 not found on node n").is_registration_miss("q1"));
        assert!(missing(br#"{"error":"QueryNotFound"}"#).is_registration_miss("q1"));
        assert!(!missing(b"Not Found").is_registration_miss("q1"));
        assert!(!Error::http_status(StatusCode::BAD_REQUEST, structured).is_registration_miss("q1"));
    }

    #[test]
    fn http_status_errors_by_origin() {
        let state = |status: StatusCode, body: &str, kind: Option<RequestKind>| {
            let mut error = Error::http_status(status, body.as_bytes());
            if let Some(kind) = kind {
                error = error.with_request_kind(kind);
            }
            (error.code(), error.sql_state().to_string())
        };
        let not_found = StatusCode::NOT_FOUND;
        // Databend reports HTTP errors outside a query with the status as code.
        let page_gone = r#"{"error":{"code":404,"message":"Query ID q not found on node n"}}"#;
        assert_eq!(state(not_found, page_gone, None), (None, "55000".into()));
        let page_404 = r#"{"error":{"code":404,"message":"expired"}}"#;
        assert_eq!(
            state(not_found, page_404, Some(RequestKind::QueryPage)),
            (None, "55000".into())
        );
        assert_eq!(state(not_found, page_404, None), (None, "XX000".into()));
        // Old servers send no SQLSTATE: map the code.
        let old = r#"{"error":{"code":1025,"message":"Unknown table"}}"#;
        assert_eq!(
            state(StatusCode::BAD_REQUEST, old, None),
            (Some(1025), "42P01".into())
        );
        // Login failures with codes outside the server's table.
        let cloud = r#"{"error":{"code":3900,"message":"unauthorized"}}"#;
        assert_eq!(
            state(StatusCode::UNAUTHORIZED, cloud, None),
            (Some(3900), "28000".into())
        );
        // Gateway errors: no Databend code, SQLSTATE from the kind.
        let gateway = r#"{"error":{"kind":"NoAvailableInstance","message":"busy"}}"#;
        assert_eq!(
            state(StatusCode::SERVICE_UNAVAILABLE, gateway, None),
            (None, "08001".into())
        );
        let error = Error::http_status(StatusCode::SERVICE_UNAVAILABLE, gateway.as_bytes());
        assert!(error.is_connect_failed() && !error.is_outcome_unknown());
        // Errors raised before a handler, such as a request body that does
        // not parse, carry the HTTP status as `code` and no SQLSTATE
        // (`json_response` in the server's HTTP middleware).
        let before_handler = r#"{"error":{"code":400,"message":"parse error"}}"#;
        assert_eq!(
            state(StatusCode::BAD_REQUEST, before_handler, None),
            (None, "XX000".into())
        );
        let error = Error::http_status(StatusCode::BAD_REQUEST, before_handler.as_bytes());
        assert_eq!(
            error.to_string(),
            "[XX000]: HttpError: (400 Bad Request) parse error"
        );
        // An HTTP status in `code`, even with a malformed SQLSTATE.
        let status_code = r#"{"error":{"code":401,"message":"m","sql_state":"invalid"}}"#;
        assert_eq!(
            state(StatusCode::UNAUTHORIZED, status_code, None),
            (None, "28000".into())
        );
        // Malformed server SQLSTATEs are ignored.
        let bad = r#"{"error":{"code":1025,"message":"Unknown table","sql_state":"42 01"}}"#;
        assert_eq!(
            state(StatusCode::BAD_REQUEST, bad, None),
            (Some(1025), "42P01".into())
        );
        let gateway = r#"{"error":{"kind":"Something","message":"new"}}"#;
        assert_eq!(
            state(StatusCode::FORBIDDEN, gateway, None),
            (None, "28000".into())
        );
        // Not an error body, such as a proxy page.
        assert_eq!(
            state(StatusCode::BAD_GATEWAY, "<html>", None),
            (None, "58000".into())
        );
        assert_eq!(
            state(not_found, r#"{"error":"QueryNotFound"}"#, None),
            (None, "55000".into())
        );
    }

    #[test]
    fn login_failures_outside_the_server_table() {
        let ec: ErrorCode =
            serde_json::from_str(r#"{"code":3900,"message":"unauthorized"}"#).unwrap();
        let error = Error::new(ErrorKind::QueryFailed(ec)).with_request_kind(RequestKind::Login);
        assert_eq!(error.sql_state(), "28000");
        // A login request that failed for another reason is not one.
        let error = Error::http_status(
            StatusCode::NOT_FOUND,
            br#"{"error":{"code":404,"message":"not found"}}"#,
        )
        .with_request_kind(RequestKind::Login);
        assert_eq!(error.sql_state(), "XX000");
    }

    #[test]
    fn outcome_predicates_follow_the_sql_state() {
        let gateway = |kind: &str| {
            Error::http_status(
                StatusCode::SERVICE_UNAVAILABLE,
                format!(r#"{{"error":{{"kind":"{kind}","message":"m"}}}}"#).as_bytes(),
            )
        };
        // Forwarded to the warehouse, then the response was lost.
        let interrupted = gateway("RequestInterrupted");
        assert!(interrupted.is_outcome_unknown());
        assert!(!interrupted.is_connect_failed());
        // Never forwarded.
        let unavailable = gateway("NoAvailableInstance");
        assert!(unavailable.is_connect_failed());
        assert!(!unavailable.is_outcome_unknown());
        // Databend reports an unknown submission outcome itself.
        let databend = Error::http_status(
            StatusCode::CONFLICT,
            br#"{"error":{"code":1136,"message":"m","sql_state":"08007"}}"#,
        );
        assert!(databend.is_outcome_unknown());
    }

    #[test]
    fn gateway_management_sql_codes_are_not_databend_codes() {
        let ec: ErrorCode =
            serde_json::from_str(r#"{"code":1004,"message":"Syntax error"}"#).unwrap();
        let error = Error::new(ErrorKind::QueryFailed(ec.with_origin(true)));
        assert_eq!(error.code(), None);
        assert_eq!(error.sql_state(), "XX000");
    }

    #[test]
    fn unknown_outcome_overrides_the_error() {
        let error = Error::http_status(
            StatusCode::BAD_GATEWAY,
            br#"{"error":{"code":1025,"message":"Unknown table"}}"#,
        )
        .with_unknown_outcome("password change outcome is unknown");
        assert!(error.is_outcome_unknown());
        assert_eq!(error.sql_state(), sql_state::OUTCOME_UNKNOWN);
        assert_eq!(
            error.to_string(),
            "[08007]: OutcomeUnknown: password change outcome is unknown: HttpError: (502 Bad Gateway) [1025]Unknown table"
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
