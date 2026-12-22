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

use crate::auth::{
    looks_like_alter_user, AccessTokenAuth, AccessTokenFileAuth, Auth, BasicAuth, KeyPairAuth,
    SensitiveString,
};
use crate::capability::Capability;
use crate::client_mgr::{GLOBAL_CLIENT_MANAGER, GLOBAL_RUNTIME};
use crate::cloud_api::{is_cloud_webapi_host, CloudApiAuth, DEFAULT_CLOUD_WEBAPI_HOST};
use crate::error_code::ErrorCode;
use crate::login::{decode_login_version, LoginRequest};
use crate::presign::{presign_upload_to_stage, PresignMode, PresignedResponse, Reader};
use crate::response::LoadResponse;
use crate::stage::StageLocation;
use crate::transport::{Transport, UploadKind};
use crate::{
    error::{suggests_sslmode_disable, Error, ErrorKind, RequestKind, Result},
    request::{PaginationConfig, QueryRequest, StageAttachmentConfig},
    response::QueryResponse,
    session::SessionState,
    QueryStats,
};
use crate::{Page, Pages};
use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use base64::engine::general_purpose::URL_SAFE;
use base64::Engine;
use bytes::Bytes;
use log::{debug, error, info, warn};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use percent_encoding::percent_decode_str;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, CONTENT_TYPE, LOCATION};
use reqwest::multipart::{Form, Part};
use reqwest::{
    Body, Client as HttpClient, Error as ReqwestError, Request, RequestBuilder, StatusCode,
};
use semver::Version;
use serde::{de, Deserialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::io::ErrorKind as IoErrorKind;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tokio_retry::strategy::jitter;
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;
use url::Url;

const HEADER_QUERY_ID: &str = "X-DATABEND-QUERY-ID";
const HEADER_QUERY_ATTEMPT: &str = "X-DATABEND-QUERY-ATTEMPT";
/// Extra time beyond `wait_time_secs` for retrying `/kill` before registration.
const KILL_REGISTRATION_SLACK: Duration = Duration::from_secs(2);
const HEADER_TENANT: &str = "X-DATABEND-TENANT";
const HEADER_STICKY_NODE: &str = "X-DATABEND-STICKY-NODE";
const HEADER_STAGE_NAME: &str = "X-DATABEND-STAGE-NAME";
const HEADER_ROUTE_HINT: &str = "X-DATABEND-ROUTE-HINT";
const HEADER_QUERY_SOURCE: &str = "X-DATABEND-QUERY-SOURCE";
const TXN_STATE_ACTIVE: &str = "Active";
const HEADER_SQL: &str = "X-DATABEND-SQL";
const HEADER_QUERY_CONTEXT: &str = "X-DATABEND-QUERY-CONTEXT";
const HEADER_SESSION_ID: &str = "X-DATABEND-SESSION-ID";
const CONTENT_TYPE_ARROW: &str = "application/vnd.apache.arrow.stream";
const CONTENT_TYPE_ARROW_OR_JSON: &str = "application/vnd.apache.arrow.stream";
const DEFAULT_USERNAME: &str = "root";

#[cfg(test)]
mod cloud_api_tests;
mod owned_queries;
#[cfg(test)]
mod query_id_tests;

use owned_queries::{FirstOutcome, OwnedQueries};

static VERSION: Lazy<String> = Lazy::new(|| {
    let version = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
    version.to_string()
});

#[derive(Clone)]
pub(crate) struct QueryState {
    pub node_id: String,
    pub last_access_time: Arc<Mutex<Instant>>,
    pub timeout_secs: u64,
}

impl QueryState {
    pub fn need_heartbeat(&self, now: Instant) -> bool {
        let t = *self.last_access_time.lock();
        // Keep subsecond precision so short TTLs leave time for the next scan and request.
        now.duration_since(t) >= Duration::from_secs(self.timeout_secs) / 2
    }
}

struct HttpResponseData {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    /// How many times the request was sent to get this response.
    attempts: u32,
    /// The request this answers, the stage of an error it carries.
    kind: RequestKind,
}

impl HttpResponseData {
    /// Name how many times the request was sent on an error decoding this
    /// response.
    fn with_attempts<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|error| error.with_attempts(self.attempts))
    }
}

#[derive(Deserialize)]
struct DetachedQueryState {
    state: String,
    error: Option<ErrorCode>,
}

#[derive(Default)]
struct LastQueryId {
    current: Option<String>,
    // Rollback snapshots exist only for live submission guards. Keep them under
    // the same lock as current so invalidating an unsent ID updates every snapshot.
    pending: HashMap<String, Option<String>>,
}

// Restore the previous ID only when no attempt could have reached the server.
// In particular, dropping a submission while execute() is pending must retain
// the new ID so callers can cancel a query before its first response.
struct QuerySubmission<'a> {
    client: &'a APIClient,
    query_id: String,
    may_have_reached_server: bool,
    password_change_sent: Option<&'a mut bool>,
}

impl<'a> QuerySubmission<'a> {
    fn new(client: &'a APIClient, query_id: String) -> Self {
        // Own the ID before publishing it, so a kill_query that observes it via
        // last_query_id always takes the query-session path.
        client.owned_queries.lock().submission_started(&query_id);
        // Snapshot and publish under one lock so rollback cannot restore a value
        // older than a response received immediately before publication.
        {
            let mut state = client.last_query_id.lock();
            let previous_id = state.current.replace(query_id.clone());
            state.pending.insert(query_id.clone(), previous_id);
        }
        Self {
            client,
            query_id,
            may_have_reached_server: false,
            password_change_sent: None,
        }
    }

    fn begin_attempt(&mut self) -> bool {
        let previous = self.may_have_reached_server;
        // Retain the ID if cancellation drops the request while execute() is pending.
        self.may_have_reached_server = true;
        previous
    }

    fn attempt_not_sent(&mut self, previous: bool) {
        // A connect failure rules out only this attempt, not an earlier retry.
        self.may_have_reached_server = previous;
    }
}

impl Drop for QuerySubmission<'_> {
    fn drop(&mut self) {
        if let Some(sent) = self.password_change_sent.take() {
            *sent = self.may_have_reached_server;
        }
        self.rollback_query_id();
        // Release ownership only after an unsent ID is no longer visible.
        self.client
            .owned_queries
            .lock()
            .submission_ended(&self.query_id, self.may_have_reached_server);
    }
}

impl QuerySubmission<'_> {
    fn rollback_query_id(&self) {
        let mut state = self.client.last_query_id.lock();
        let Some(previous_id) = state.pending.remove(&self.query_id) else {
            return;
        };
        if !self.may_have_reached_server {
            // Remove this unsent ID from every live rollback chain, even if a
            // later query is current. Otherwise its guard could resurrect this ID.
            for snapshot in state.pending.values_mut() {
                if snapshot.as_ref() == Some(&self.query_id) {
                    *snapshot = previous_id.clone();
                }
            }
            // Restore only if no later submission or response has replaced our ID.
            if state.current.as_ref() == Some(&self.query_id) {
                state.current = previous_id;
            }
        }
    }
}

#[derive(Default)]
enum PasswordChangeState {
    #[default]
    Idle,
    InFlight,
    Unknown,
}

const PASSWORD_CHANGE_UNKNOWN: &str =
    "password change outcome is unknown; reconnect with the current password";

/// Held from before submission until the server confirms the outcome. Dropping a
/// possibly sent change without confirmation must not let a second ALTER race it.
pub(crate) struct PasswordChange {
    client: Arc<APIClient>,
    password: SensitiveString,
    may_have_reached_server: bool,
}

impl PasswordChange {
    fn begin(client: Arc<APIClient>, password: SensitiveString) -> Result<Self> {
        {
            let mut state = client.password_change_state.lock();
            match *state {
                PasswordChangeState::Idle => *state = PasswordChangeState::InFlight,
                PasswordChangeState::InFlight => {
                    return Err(Error::bad_argument(
                        "another password change is already in progress on this connection".into(),
                    ));
                }
                PasswordChangeState::Unknown => {
                    return Err(Error::bad_argument(PASSWORD_CHANGE_UNKNOWN.into()));
                }
            }
        }
        Ok(Self {
            client,
            password,
            may_have_reached_server: false,
        })
    }

    pub(crate) fn password(&self) -> &SensitiveString {
        &self.password
    }

    pub(crate) fn succeed(mut self) {
        if let Some(auth) = self.client.auth.as_basic() {
            auth.set_password(std::mem::take(&mut self.password));
        }
        self.may_have_reached_server = false;
    }

    pub(crate) fn finish_error(mut self, error: Error) -> Error {
        if error.is_outcome_unknown() {
            // The server or transport says the change may have run.
            self.may_have_reached_server = true;
        } else if matches!(error.kind(), ErrorKind::QueryFailed(_)) {
            // The server answered that the statement failed.
            self.may_have_reached_server = false;
        }
        if self.may_have_reached_server {
            error.with_unknown_outcome(PASSWORD_CHANGE_UNKNOWN)
        } else {
            error
        }
    }
}

impl Drop for PasswordChange {
    fn drop(&mut self) {
        *self.client.password_change_state.lock() = if self.may_have_reached_server {
            PasswordChangeState::Unknown
        } else {
            PasswordChangeState::Idle
        };
    }
}

pub struct APIClient {
    pub(crate) session_id: String,
    cli: HttpClient,
    scheme: String,
    host: String,
    port: u16,

    endpoint: Url,

    auth: Arc<dyn Auth>,
    password_change_state: Mutex<PasswordChangeState>,
    transport: Transport,

    /// Tenant ID used only in Databend Cloud management mode.
    /// This is NOT for specifying tenant in normal usage.
    tenant: Option<String>,
    warehouse: Mutex<Option<String>>,
    session_state: Mutex<SessionState>,
    route_hint: RouteHintGenerator,

    disable_login: bool,
    query_result_format: String,
    disable_server_side_params: bool,

    closed: AtomicBool,

    server_version: Option<Version>,

    wait_time_secs: Option<i64>,
    max_rows_in_buffer: Option<i64>,
    max_rows_per_page: Option<i64>,

    connect_timeout: Duration,
    page_request_timeout: Duration,

    tls_ca_file: Option<String>,

    presign: Mutex<PresignMode>,
    last_node_id: Mutex<Option<String>>,
    /// The server sent an invalid node id. A sticky session can then no
    /// longer be routed to its node, so sticky requests fail locally until the
    /// caller reconnects. A later node id cannot clear this: a late response
    /// to an earlier query may carry the node of a previous transaction.
    sticky_node_invalid: AtomicBool,
    last_query_id: Mutex<LastQueryId>,
    owned_queries: Mutex<OwnedQueries>,

    capability: Capability,

    queries_need_heartbeat: Mutex<HashMap<String, QueryState>>,

    /// The most times a request is sent, including the first: the DSN's
    /// `max_attempts`, or its deprecated alias `retry_count`. At least 1.
    max_attempts: u32,
    retry_delay_secs: u64,
}

impl Drop for APIClient {
    fn drop(&mut self) {
        self.close_with_spawn()
    }
}

impl APIClient {
    /// Builds a request URL from the endpoint parsed out of the DSN.
    fn join_endpoint(&self, path: &str) -> Result<Url> {
        self.endpoint
            .join(path)
            .map_err(|e| Error::bad_argument(format!("invalid endpoint URL for {path}: {e}")))
    }

    fn has_transient_io_source(mut source: Option<&(dyn StdError + 'static)>) -> bool {
        while let Some(err) = source {
            if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
                match io_err.kind() {
                    IoErrorKind::TimedOut
                    | IoErrorKind::UnexpectedEof
                    | IoErrorKind::ConnectionReset
                    | IoErrorKind::ConnectionAborted
                    | IoErrorKind::BrokenPipe
                    | IoErrorKind::NotConnected
                    | IoErrorKind::WouldBlock
                    | IoErrorKind::Interrupted => return true,
                    _ => {}
                }
            }
            source = err.source();
        }
        false
    }

    fn retry_reason_for_reqwest(err: &ReqwestError) -> Option<&'static str> {
        if suggests_sslmode_disable(err) {
            None
        } else if err.is_timeout() {
            Some("request timeout")
        } else if err.is_connect() {
            Some("connection error")
        } else if err.is_request() {
            Some("request error")
        } else if err.is_body() || err.is_decode() {
            if Self::has_transient_io_source(err.source()) {
                Some("response read transient I/O error")
            } else {
                None
            }
        } else {
            None
        }
    }

    /// Name the request that failed and how many times it was sent. The
    /// operation names its query; see `finish`.
    fn with_request_context(
        &self,
        error: Error,
        request_kind: &RequestKind,
        attempts: u32,
    ) -> Error {
        let error = error
            .with_request_kind(request_kind.clone())
            .with_attempts(attempts);
        self.auth.sanitize_error(error)
    }

    /// The error of a non-2xx response. A response the gateway answered
    /// itself, by its headers, has no Databend code in its body.
    fn status_error(&self, response: &HttpResponseData) -> Error {
        let (status, body) = (response.status, &response.body[..]);
        let error = if self.transport.is_org_not_found(status, body) {
            Error::http_status_message(
                status,
                "Organization ID does not exist or has been changed; check org in your DSN or --org <ORG>".into(),
            )
        } else {
            let from_gateway = is_gateway_response(&response.headers);
            self.auth
                .sanitize_error(Error::http_status_from(status, body, from_gateway))
        };
        error
            .with_attempts(response.attempts)
            .with_request_kind(response.kind.clone())
    }

    /// The exit of every public operation: name the operation, if given,
    /// over the request that failed inside it, and the operation's query,
    /// unless a server response named one; then redact credentials, which
    /// the metadata may carry too. Requests name only themselves, and a
    /// response only the query it names; no other code attaches a query ID.
    ///
    /// The ID is attached whether or not the request was sent, so an error
    /// raised before sending, such as an invalid argument, names an ID the
    /// server never saw. This is deliberate: telling the two apart would
    /// need the send state of every step (the first response's checks fail
    /// after sending with no attempt recorded), for a field that does not
    /// decide retries. `Error::query_id` documents it.
    fn finish<T>(
        &self,
        result: Result<T>,
        kind: Option<RequestKind>,
        query_id: Option<&str>,
    ) -> Result<T> {
        result.map_err(|error| {
            let error = match kind {
                Some(kind) => error.with_request_kind(kind),
                None => error,
            };
            self.auth.sanitize_error(error.or_query_id(query_id))
        })
    }

    /// Remove credentials from an error the server's data went into.
    pub(crate) fn sanitize_error(&self, error: Error) -> Error {
        self.auth.sanitize_error(error)
    }

    /// A text from the server, with Cloud credentials redacted.
    pub(crate) fn redacted(&self, text: &str) -> String {
        let mut text = text.to_string();
        self.auth.redact(&mut text);
        text
    }

    fn decode_response<'a, T: Deserialize<'a>>(&self, body: &'a [u8]) -> Result<T> {
        json_from_slice(body).map_err(|error| self.auth.sanitize_error(error))
    }

    pub async fn new(dsn: &str, name: Option<String>) -> Result<Arc<Self>> {
        let mut client = Self::from_dsn(dsn).await?;
        client.build_client(name).await?;
        if !client.disable_login {
            client.login().await?;
        }
        if client.session_id.is_empty() {
            client.session_id = format!("no_login_{}", uuid::Uuid::new_v4());
        }
        let client = Arc::new(client);
        client.check_presign().await?;
        GLOBAL_CLIENT_MANAGER.register_client(client.clone()).await;
        Ok(client)
    }

    pub fn capability(&self) -> &Capability {
        &self.capability
    }

    fn capability_for(&self, server_version: &Version) -> Capability {
        let mut capability = Capability::from_server_version(server_version);
        if self.disable_server_side_params {
            capability.server_side_params = false;
        }
        capability
    }

    fn set_presign_mode(&self, mode: PresignMode) {
        *self.presign.lock() = mode
    }
    fn get_presign_mode(&self) -> PresignMode {
        *self.presign.lock()
    }

    async fn from_dsn(dsn: &str) -> Result<Self> {
        let u = Url::parse(dsn).map_err(|e| Error::bad_argument(format!("invalid DSN: {e}")))?;
        let mut client = Self::default();
        if let Some(host) = u.host_str() {
            client.host = host.to_string();
        }

        let mut cloud_token = None;
        let mut org = None;
        let mut conflicting_auth = false;
        for (key, value) in u.query_pairs() {
            let slot = match key.as_ref() {
                "cloud_api_token" => &mut cloud_token,
                "org" => &mut org,
                "access_token"
                | "access_token_file"
                | "private_key_file"
                | "private_key_passphrase_file" => {
                    conflicting_auth = true;
                    continue;
                }
                _ => continue,
            };
            if slot.replace(value.into_owned()).is_some() {
                return Err(Error::bad_argument(
                    "cloud_api_token and org must each be specified only once".into(),
                ));
            }
        }
        if org.is_some() && conflicting_auth {
            return Err(Error::bad_argument(
                "cloud_api_token cannot be combined with Access Token or Key Pair credentials"
                    .into(),
            ));
        }
        if org.is_none()
            && (cloud_token.is_some() || u.host_str().is_some_and(is_cloud_webapi_host))
        {
            return Err(Error::bad_argument(
                "Cloud WebAPI requires org (Organization ID); cloud_api_token alone does not select Cloud mode".into(),
            ));
        }
        if org
            .as_deref()
            .is_some_and(|org| org.is_empty() || org.trim() != org)
        {
            return Err(Error::bad_argument(
                "org requires a valid Organization ID".into(),
            ));
        }
        if org.is_some() && cloud_token.is_none() {
            return Err(Error::bad_argument("org requires cloud_api_token".into()));
        }
        if org.is_some() && u.host_str().is_none() {
            client.host = DEFAULT_CLOUD_WEBAPI_HOST.into();
        }
        let username = u.username().to_string();
        if org.is_none() && !username.is_empty() {
            let password = u.password().unwrap_or_default();
            let password = percent_decode_str(password)
                .decode_utf8()
                .map_err(|e| Error::bad_argument(format!("invalid password in DSN: {e}")))?;
            client.auth = Arc::new(BasicAuth::new(&username, password));
        }

        let mut session_state = SessionState::default();

        let database = u.path().trim_start_matches('/');
        if !database.is_empty() {
            session_state.set_database(database);
        }

        let mut private_key_file: Option<String> = None;
        let mut private_key_passphrase_file: Option<String> = None;
        // `max_attempts`, or its deprecated alias `retry_count`, which also
        // counts every attempt despite its name.
        let mut max_attempts: Option<(&'static str, u32)> = None;

        let mut scheme = "https";
        for (k, v) in u.query_pairs() {
            match k.as_ref() {
                "wait_time_secs" => {
                    client.wait_time_secs = Some(parse_dsn_option("wait_time_secs", &v)?);
                }
                "max_rows_in_buffer" => {
                    client.max_rows_in_buffer = Some(parse_dsn_option("max_rows_in_buffer", &v)?);
                }
                "max_rows_per_page" => {
                    client.max_rows_per_page = Some(parse_dsn_option("max_rows_per_page", &v)?);
                }
                "connect_timeout" => {
                    client.connect_timeout =
                        Duration::from_secs(parse_dsn_option("connect_timeout", &v)?)
                }
                "page_request_timeout_secs" => {
                    client.page_request_timeout = {
                        let secs: u64 = parse_dsn_option("page_request_timeout_secs", &v)?;
                        Duration::from_secs(secs)
                    };
                }
                "presign" => {
                    let presign_mode = match v.as_ref() {
                        "auto" => PresignMode::Auto,
                        "detect" => PresignMode::Detect,
                        "on" => PresignMode::On,
                        "off" => PresignMode::Off,
                        _ => {
                            return Err(Error::bad_argument(format!(
                            "Invalid value for presign: {v}, should be one of auto/detect/on/off"
                        )))
                        }
                    };
                    client.set_presign_mode(presign_mode);
                }
                // NOTE: `tenant` is only used in Databend Cloud management mode.
                // It is not intended for daily use to specify a tenant.
                "tenant" => {
                    client.tenant = Some(v.to_string());
                }
                "warehouse" => {
                    client.warehouse = Mutex::new(Some(v.to_string()));
                }
                "catalog" => {
                    if !v.is_empty() {
                        session_state.set_catalog(v);
                    }
                }
                "role" => session_state.set_role(v),
                "sslmode" => match v.as_ref() {
                    "disable" => scheme = "http",
                    "require" | "enable" => scheme = "https",
                    _ => {
                        return Err(Error::bad_argument(format!(
                            "Invalid value for sslmode: {v}"
                        )))
                    }
                },
                "tls_ca_file" => {
                    client.tls_ca_file = Some(v.to_string());
                }
                "cloud_api_token" | "org" => {}
                "org_slug" if cloud_token.is_some() => {
                    return Err(Error::bad_argument(
                        "org_slug is not supported; use org (Organization ID)".into(),
                    ));
                }
                "access_token" => {
                    client.auth = Arc::new(AccessTokenAuth::new(v));
                }
                "access_token_file" => {
                    client.auth = Arc::new(AccessTokenFileAuth::new(v));
                }
                "private_key_file" => {
                    private_key_file = Some(v.to_string());
                }
                "private_key_passphrase_file" => {
                    private_key_passphrase_file = Some(v.to_string());
                }
                "login" => {
                    client.disable_login = match v.as_ref() {
                        "disable" => true,
                        "enable" => false,
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for login: {v}"
                            )))
                        }
                    }
                }
                "server_side_params" => {
                    client.disable_server_side_params = match v.as_ref() {
                        "disable" => true,
                        "enable" => false,
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for server_side_params: {v}"
                            )))
                        }
                    }
                }
                "body_format" | "query_result_format" => {
                    let v = v.to_string().to_lowercase();
                    match v.as_str() {
                        "json" | "arrow" => client.query_result_format = v.to_string(),
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for query_result_format: {v}"
                            )))
                        }
                    }
                }
                key @ ("max_attempts" | "retry_count") => {
                    let key = if key == "max_attempts" {
                        "max_attempts"
                    } else {
                        "retry_count"
                    };
                    if let Some((other, _)) = max_attempts.filter(|(other, _)| *other != key) {
                        return Err(Error::bad_argument(format!(
                            "set either {other} or {key}, not both: retry_count is a deprecated alias of max_attempts"
                        )));
                    }
                    max_attempts = Some((key, parse_dsn_option(key, &v)?));
                }
                "retry_delay_secs" => {
                    client.retry_delay_secs = parse_dsn_option("retry_delay_secs", &v)?;
                }
                _ => {
                    session_state.set(k, v);
                }
            }
        }
        // 0 still sends a request once.
        if let Some((_, n)) = max_attempts {
            client.max_attempts = n.max(1);
        }
        // If private_key_file is specified, use KeyPairAuth.
        if let Some(key_file) = private_key_file {
            if username.is_empty() {
                return Err(Error::bad_argument(
                    "username is required for key-pair authentication".to_string(),
                ));
            }
            client.auth = Arc::new(KeyPairAuth::new(
                &username,
                &key_file,
                private_key_passphrase_file.as_deref(),
            )?);
        }
        client.port = match u.port() {
            Some(p) => p,
            None => match scheme {
                "http" => 80,
                "https" => 443,
                _ => unreachable!(),
            },
        };
        client.scheme = scheme.to_string();
        client.endpoint = Url::parse(&format!("{}://{}:{}", scheme, client.host, client.port))
            .map_err(|e| Error::bad_argument(format!("invalid host or port in DSN: {e}")))?;
        client.session_state = Mutex::new(session_state);
        if let Some(token) = cloud_token {
            if u.scheme() == "databend+http" {
                return Err(Error::bad_argument("cloud_api_token requires HTTPS".into()));
            }
            let org =
                org.ok_or_else(|| Error::bad_argument("cloud_api_token requires org".into()))?;
            client.auth = Arc::new(CloudApiAuth::new(client.endpoint.clone(), token, org)?);
            client.transport = Transport::cloud();
            // Cloud login reaches manage service, whose version does not describe
            // the query warehouse. Ignore even an explicit login=enable.
            client.disable_login = true;
            if client.tenant.is_some() {
                return Err(Error::bad_argument(
                    "Cloud WebAPI selects its tenant using org, not tenant".into(),
                ));
            }
            if client.query_result_format != "json" {
                return Err(Error::bad_argument(
                    "Cloud WebAPI does not support Arrow".into(),
                ));
            }
            client.set_presign_mode(PresignMode::Off);
        }

        Ok(client)
    }

    pub fn host(&self) -> &str {
        self.host.as_str()
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn scheme(&self) -> &str {
        self.scheme.as_str()
    }

    async fn build_client(&mut self, name: Option<String>) -> Result<()> {
        let ua = match name {
            Some(n) => n,
            None => format!("databend-client-rust/{}", VERSION.as_str()),
        };
        let mut cli_builder = HttpClient::builder()
            .user_agent(ua)
            .connect_timeout(self.connect_timeout)
            .pool_idle_timeout(Duration::from_secs(1));
        #[cfg(any(feature = "rustls", feature = "native-tls"))]
        if self.scheme == "https" {
            if let Some(ref ca_file) = self.tls_ca_file {
                // tls_ca_file comes from the DSN, so a missing or invalid file
                // is a bad argument.
                let cert_pem = tokio::fs::read(ca_file).await.map_err(|e| {
                    Error::bad_argument(format!("cannot read tls_ca_file {ca_file}: {e}"))
                })?;
                let cert = reqwest::Certificate::from_pem(&cert_pem).map_err(|e| {
                    Error::bad_argument(format!(
                        "invalid certificate in tls_ca_file {ca_file}: {e}"
                    ))
                })?;
                cli_builder = cli_builder.add_root_certificate(cert);
            }
        }
        self.cli = self
            .transport
            .configure_client(cli_builder)
            .build()
            .map_err(Error::from_build)?;
        Ok(())
    }

    async fn check_presign(self: &Arc<Self>) -> Result<()> {
        if !self.transport.supports_presign() {
            self.set_presign_mode(PresignMode::Off);
            return Ok(());
        }
        let mode = match self.get_presign_mode() {
            PresignMode::Auto => {
                if self.host.ends_with(".databend.com")
                    || self.host.ends_with(".databend.cn")
                    || self.host.ends_with(".tidbcloud.com")
                {
                    PresignMode::On
                } else {
                    PresignMode::Off
                }
            }
            PresignMode::Detect => match self.get_presigned_upload_url("@~/.bendsql/check").await {
                Ok(_) => PresignMode::On,
                Err(e) => {
                    warn!("presign mode off with error detected: {e}");
                    PresignMode::Off
                }
            },
            mode => mode,
        };
        self.set_presign_mode(mode);
        Ok(())
    }

    pub fn current_warehouse(&self) -> Option<String> {
        let guard = self.warehouse.lock();
        guard.clone()
    }

    pub fn current_catalog(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.catalog.clone()
    }

    pub fn current_database(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.database.clone()
    }

    pub fn set_warehouse(&self, warehouse: impl Into<String>) {
        let mut guard = self.warehouse.lock();
        *guard = Some(warehouse.into());
    }

    pub fn set_database(&self, database: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set_database(database);
    }

    pub fn set_role(&self, role: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set_role(role);
    }

    pub fn set_session(&self, key: impl Into<String>, value: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set(key, value);
    }

    pub async fn current_role(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.role.clone()
    }

    fn in_active_transaction(&self) -> bool {
        let guard = self.session_state.lock();
        guard
            .txn_state
            .as_ref()
            .map(|s| s.eq_ignore_ascii_case(TXN_STATE_ACTIVE))
            .unwrap_or(false)
    }

    /// Whether the connection uses Cloud account authentication and WebAPI routing.
    pub fn is_cloud_webapi(&self) -> bool {
        self.transport.is_cloud_webapi()
    }

    pub fn username(&self) -> String {
        self.auth.username()
    }

    fn gen_query_id(&self) -> String {
        uuid::Uuid::now_v7().simple().to_string()
    }

    async fn handle_session(&self, session: &Option<SessionState>) {
        let session = match session {
            Some(session) => session,
            None => return,
        };

        let session = without_invalid_warehouse(session.clone());
        // save the updated session state from the server side
        {
            let mut session_state = self.session_state.lock();
            *session_state = session.clone();
        }

        // process warehouse changed via session settings
        if let Some(settings) = session.settings.as_ref() {
            if let Some(v) = settings.get("warehouse") {
                let mut warehouse = self.warehouse.lock();
                *warehouse = Some(v.clone());
            }
        }
    }

    pub fn set_last_node_id(&self, node_id: String) {
        *self.last_node_id.lock() = Some(node_id);
    }

    /// The sticky node header for this session. Never falls back to an older
    /// node after the server sent an invalid one.
    fn sticky_node(&self) -> Result<Option<HeaderValue>> {
        if self.sticky_node_invalid.load(Ordering::Relaxed) {
            return Err(Error::protocol(
                "the server sent an invalid node id for a sticky session; reconnect to continue"
                    .to_string(),
            ));
        }
        self.last_node_id()
            .map(|node_id| sticky_node_header(&node_id))
            .transpose()
    }

    pub fn set_last_query_id(&self, query_id: Option<String>) {
        self.last_query_id.lock().current = query_id
    }

    /// Return the latest query ID, available before the first response arrives.
    /// The response ID takes precedence even when the query fails with a SQL error.
    /// A submission proven not to have been sent restores the previous ID,
    /// skipping other submissions also proven unsent.
    pub fn last_query_id(&self) -> Option<String> {
        self.last_query_id.lock().current.clone()
    }

    fn last_node_id(&self) -> Option<String> {
        self.last_node_id.lock().clone()
    }

    fn handle_warnings(&self, resp: &QueryResponse) {
        if let Some(warnings) = &resp.warnings {
            for w in warnings {
                warn!(target: "server_warnings", "server warning: {w}");
            }
        }
    }

    pub async fn start_query(
        self: &Arc<Self>,
        sql: &str,
        need_progress: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Pages> {
        info!("start query: {}", crate::mask::mask_secrets(sql));
        self.start_query_pages(sql, false, need_progress, params)
            .await
    }

    pub fn finalize_query(self: &Arc<Self>, query_id: &str) {
        let state = self.queries_need_heartbeat.lock().remove(query_id);
        if let Some(state) = state {
            self.final_query_in_background(query_id, Some(state.node_id));
        }
    }

    /// Release a server result without waiting, whether or not the query was
    /// registered for heartbeats.
    pub(crate) fn final_query_in_background(
        self: &Arc<Self>,
        query_id: &str,
        node_id: Option<String>,
    ) {
        let client = self.clone();
        let query_id = query_id.to_owned();
        GLOBAL_RUNTIME.spawn(async move {
            if let Err(e) = client.end_query(&query_id, false, node_id.as_deref()).await {
                error!("failed to final query {query_id}: {e}");
            }
        });
    }

    async fn start_query_pages(
        self: &Arc<Self>,
        sql: &str,
        force_json_body: bool,
        need_progress: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Pages> {
        let pending_password = self
            .auth
            .as_basic()
            .filter(|_| looks_like_alter_user(sql))
            .and_then(|auth| {
                let dialect = self
                    .session_state
                    .lock()
                    .settings
                    .as_ref()
                    .and_then(|s| s.get("sql_dialect"))
                    .cloned();
                auth.password_change(sql, dialect.as_deref())
            });
        let mut change = pending_password
            .map(|password| PasswordChange::begin(self.clone(), password))
            .transpose()?;
        let query_id = self.gen_query_id();
        let result = match self
            .submit_query(
                &query_id,
                sql,
                None,
                force_json_body,
                params,
                change.as_mut(),
            )
            .await
        {
            Ok((resp, batches, accept_arrow)) => Pages::new_for_submission(
                self.clone(),
                resp,
                batches,
                need_progress,
                accept_arrow,
                change,
            ),
            Err(error) => Err(match change {
                Some(change) => change.finish_error(error),
                None => error,
            }),
        };
        // The server's ID, if its response named a usable one, else ours.
        self.finish(result, None, Some(&query_id))
    }

    #[cfg(test)]
    async fn start_query_inner(
        &self,
        sql: &str,
        stage_attachment_config: Option<StageAttachmentConfig<'_>>,
        force_json_body: bool,
        params: Option<serde_json::Value>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let query_id = self.gen_query_id();
        let result = async {
            let (response, batches, _) = self
                .submit_query(
                    &query_id,
                    sql,
                    stage_attachment_config,
                    force_json_body,
                    params,
                    None,
                )
                .await?;
            self.check_response_fields(&response)?;
            Ok((response, batches))
        }
        .await;
        // Like `start_query_pages`, the boundary it stands in for.
        self.finish(result, None, Some(&query_id))
    }

    async fn submit_query(
        &self,
        query_id: &str,
        sql: &str,
        stage_attachment_config: Option<StageAttachmentConfig<'_>>,
        force_json_body: bool,
        params: Option<serde_json::Value>,
        password_change: Option<&mut PasswordChange>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>, bool)> {
        self.transport
            .validate_query_payload(stage_attachment_config.is_some(), params.is_some())?;
        if !self.in_active_transaction() {
            self.route_hint.next();
        }
        let endpoint = self.join_endpoint("v1/query")?;

        // body
        let session_state = self.session_state();
        let need_sticky = session_state.need_sticky.unwrap_or(false);
        let mut req = QueryRequest::new(sql)
            .with_pagination(self.make_pagination())
            .with_session(Some(session_state))
            .with_stage_attachment(stage_attachment_config)
            .with_params(params);

        // headers
        let mut submission = QuerySubmission::new(self, query_id.to_string());
        let is_password_change = password_change.is_some();
        submission.password_change_sent =
            password_change.map(|change| &mut change.may_have_reached_server);
        let mut headers = self.make_headers(Some(query_id))?;
        let accept_arrow = self.accepts_arrow() && !force_json_body;
        if accept_arrow {
            debug!("accept arrow data");
            headers.insert(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_ARROW_OR_JSON));
            req = req.with_arrow();
        }

        if need_sticky {
            if let Some(node) = self.sticky_node()? {
                headers.insert(HEADER_STICKY_NODE, node);
            }
        }
        let builder = self.cli.post(endpoint).json(&req);
        let request = self
            .auth
            .wrap(builder)?
            .headers(headers)
            .timeout(self.page_request_timeout)
            .build()
            .map_err(Error::from_build)?;
        let response = self
            .query_request_helper_with_replay(
                request,
                // A 503 that proves the submission did not run is retried on
                // the native transport; password changes are never replayed.
                !is_password_change && !self.transport.is_cloud_webapi(),
                RequestKind::QueryStart,
                Some(&mut submission),
                self.transport.allow_replay(&RequestKind::QueryStart),
                0,
            )
            .await?;
        // Without a decoded response the query stays owned under this ID.
        let (response, batches) = self.handle_page(response, Some(query_id)).await?;
        Ok((response, batches, accept_arrow))
    }

    fn is_arrow_data(headers: &HeaderMap) -> bool {
        if let Some(typ) = headers.get(CONTENT_TYPE) {
            if let Ok(t) = typ.to_str() {
                return t == CONTENT_TYPE_ARROW;
            }
        }
        false
    }

    /// Decode a query page. `submitted_id` is set for the first response of a
    /// submission, which also settles the query's ownership for `kill_query`.
    async fn handle_page(
        &self,
        response: HttpResponseData,
        submitted_id: Option<&str>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let (attempts, kind) = (response.attempts, response.kind.clone());
        // The response is consumed: carry its count and stage over.
        self.handle_page_inner(response, submitted_id)
            .await
            .map_err(|error| error.with_attempts(attempts).with_request_kind(kind))
    }

    async fn handle_page_inner(
        &self,
        response: HttpResponseData,
        submitted_id: Option<&str>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let is_first = submitted_id.is_some();
        let status = response.status;
        if status != StatusCode::OK {
            // A 404 on a page means the query is gone; see `is_query_not_found`.
            return Err(self.status_error(&response));
        }
        let is_arrow_data = Self::is_arrow_data(&response.headers);
        if is_first {
            if let Some(route_hint) = response.headers.get(HEADER_ROUTE_HINT) {
                self.route_hint.set(route_hint.to_str().unwrap_or_default());
            }
        }
        let from_gateway = is_gateway_response(&response.headers);
        let body = response.body;
        let mut reader = None;
        // Decode the response header first: it carries the server-side ID,
        // which must be recorded even if a record batch turns out corrupt.
        let resp: QueryResponse = if is_arrow_data {
            if is_first {
                debug!("received arrow data");
            }
            let cursor = std::io::Cursor::new(body.as_ref());
            let stream = StreamReader::try_new(cursor, None)
                .map_err(|e| Error::protocol(format!("failed to decode arrow stream: {e}")))?;
            let Some(json_resp) = stream.schema().metadata.get("response_header").cloned() else {
                return Err(Error::protocol(
                    "missing response_header metadata in arrow payload".to_string(),
                ));
            };
            reader = Some(stream);
            self.decode_response(json_resp.as_bytes())?
        } else {
            self.decode_response(&body)?
        };
        // Values that later requests send back are recorded only if valid.
        // The error for an invalid one is raised by the caller through
        // `check_response_fields`, after the state that depends on this
        // response (ownership, session, node id, password change) is applied.
        // An empty ID cannot identify the query either: it is neither
        // published nor named in errors, where the caller falls back to the
        // submitted ID.
        let id_valid = is_query_id(&resp.id);
        let error_id = id_valid.then(|| resp.id.clone());
        let node_id = resp.node_id.clone().filter(|n| is_header_value(n));
        if let (Some(submitted_id), true) = (submitted_id, id_valid) {
            let outcome = if resp.error.is_none() && resp.next_uri.is_some() {
                FirstOutcome::Running {
                    query_id: &resp.id,
                    node_id: node_id.clone(),
                }
            } else {
                FirstOutcome::Finished
            };
            // Settle ownership before publishing the server-side ID, so a
            // kill_query that observes it always finds this query.
            self.owned_queries
                .lock()
                .first_response(submitted_id, outcome);
            // The server or a gateway may replace the ID, including on SQL errors.
            self.set_last_query_id(Some(resp.id.clone()));
        }
        let mut batches = vec![];
        if let Some(reader) = reader {
            for batch in reader {
                match batch {
                    Ok(batch) => batches.push(batch),
                    Err(e) => {
                        if is_first {
                            // No `Pages` will be built for this response, so
                            // release the reading mark set above; the query
                            // stays owned since it may still run.
                            self.owned_queries.lock().result_released(&resp.id);
                        }
                        let error = Error::protocol(format!("failed to decode arrow batch: {e}"));
                        return Err(error.or_query_id(error_id.as_deref()));
                    }
                }
            }
        }
        if is_first && resp.node_id.is_some() && node_id.is_none() {
            // Do not keep routing this session to the previous node. Set this
            // before the new session is published: a request that reads the
            // new session under its lock then always sees the guard.
            self.sticky_node_invalid.store(true, Ordering::Relaxed);
        }
        if is_first && resp.error.is_none() {
            // Likewise publish a valid new node before the session that needs
            // it, so no request pairs the new transaction with the old node.
            if let Some(node_id) = &node_id {
                self.set_last_node_id(node_id.clone());
            }
        }
        self.handle_session(&resp.session).await;
        // A definitive SQL error wins over a malformed routing field.
        if let Some(err) = &resp.error {
            let error = Error::new(ErrorKind::QueryFailed(
                err.clone().with_origin(from_gateway),
            ));
            return Err(error.or_query_id(error_id.as_deref()));
        }
        if is_first {
            self.handle_warnings(&resp);
        }
        Ok((resp, batches))
    }

    /// Report a query response field that later requests cannot send back.
    /// The message names the field but not its value, which may echo
    /// credentials.
    pub(crate) fn check_response_fields(&self, resp: &QueryResponse) -> Result<()> {
        self.check_fields(resp, true)
    }

    fn check_fields(&self, resp: &QueryResponse, uses_session: bool) -> Result<()> {
        match self.invalid_response_field(resp, uses_session) {
            Some(field) => Err(Error::protocol(format!(
                "invalid {field} in query response"
            ))),
            None => Ok(()),
        }
    }

    /// The first query response field that later requests cannot send back:
    /// the query id, node id or warehouse as a header, or `next_uri` as an
    /// HTTP(S) URL. The warehouse matters only if the response session is
    /// applied.
    fn invalid_response_field(
        &self,
        resp: &QueryResponse,
        uses_session: bool,
    ) -> Option<&'static str> {
        let warehouse = resp
            .session
            .as_ref()
            .and_then(|session| session.settings.as_ref())
            .and_then(|settings| settings.get("warehouse"));
        if !is_query_id(&resp.id) {
            Some("id")
        } else if resp.node_id.as_deref().is_some_and(|n| !is_header_value(n)) {
            Some("node_id")
        } else if uses_session && warehouse.is_some_and(|w| !is_header_value(w)) {
            Some("warehouse")
        } else if let Some(Err(_)) = resp.next_uri.as_deref().map(|u| self.page_endpoint(u)) {
            Some("next_uri")
        } else {
            None
        }
    }

    fn page_endpoint(&self, next_uri: &str) -> std::result::Result<Url, String> {
        let endpoint = self.endpoint.join(next_uri).map_err(|e| e.to_string())?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err(format!("unsupported scheme {}", endpoint.scheme()));
        }
        Ok(endpoint)
    }

    pub(crate) fn accepts_arrow(&self) -> bool {
        self.capability.arrow_data && self.query_result_format == "arrow"
    }

    pub async fn query_page(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let result = self
            .query_page_inner(query_id, next_uri, node_id, self.accepts_arrow(), None)
            .await
            .and_then(|(resp, batches)| {
                self.check_response_fields(&resp)?;
                Ok((resp, batches))
            })
            .map_err(Error::after_acceptance);
        self.finish(result, None, Some(query_id).filter(|id| is_query_id(id)))
    }

    pub(crate) async fn query_page_inner(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
        accept_arrow: bool,
        pending_password: Option<&SensitiveString>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let response = self
            .send_page_request(query_id, next_uri, node_id, accept_arrow, pending_password)
            .await?;
        self.handle_page(response, None).await
    }

    async fn send_page_request(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
        accept_arrow: bool,
        pending_password: Option<&SensitiveString>,
    ) -> Result<HttpResponseData> {
        info!("query page: {next_uri}");
        // Values from responses were checked when they arrived, so a failure
        // here comes from a caller of the public page API.
        let endpoint = self
            .page_endpoint(next_uri)
            .map_err(|e| Error::bad_argument(format!("invalid next_uri: {e}")))?;
        let mut headers = self.make_headers(None)?;
        headers.insert(HEADER_QUERY_ID, header_value(HEADER_QUERY_ID, query_id)?);
        if accept_arrow {
            headers.insert(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_ARROW_OR_JSON));
        }
        if let Some(node_id) = node_id {
            headers.insert(HEADER_STICKY_NODE, sticky_node_header(node_id)?);
        }
        let builder = || {
            self.cli
                .get(endpoint.clone())
                .headers(headers.clone())
                .timeout(self.page_request_timeout)
        };
        let request = self
            .auth
            .wrap(builder())?
            .build()
            .map_err(Error::from_build)?;
        let mut response = self
            .query_request_helper(
                request,
                self.transport.retry_page_503(),
                RequestKind::QueryPage,
            )
            .await?;
        // The server may have changed the password before we receive the Succeeded page.
        // In that case, retry only this poll with the pending password, never the ALTER itself.
        if let (StatusCode::UNAUTHORIZED, Some(password), Some(auth)) =
            (response.status, pending_password, self.auth.as_basic())
        {
            if endpoint.origin() == self.endpoint.origin() {
                let request = auth
                    .wrap_with_password(builder(), password)
                    .build()
                    .map_err(Error::from_build)?;
                // One poll, sent again: count the attempts of both sends.
                let earlier = response.attempts;
                response = self
                    .query_request_helper_with_replay(
                        request,
                        false,
                        RequestKind::QueryPage,
                        None,
                        self.transport.allow_replay(&RequestKind::QueryPage),
                        earlier,
                    )
                    .await
                    .map_err(|error| error.add_attempts(earlier))?;
                response.attempts = response.attempts.saturating_add(earlier);
            }
        }
        Ok(response)
    }

    /// Kill a query by ID.
    ///
    /// A query started by this connection is cancelled through its own HTTP
    /// query session (`/v1/query/{id}/kill`), which every server version
    /// supports. Without a usable first response, a query-not-found answer is
    /// retried with backoff for up to `wait_time_secs` plus a short slack, even
    /// if a possibly sent submission was dropped. A retry uses the same ID
    /// and picks up the query's node once known. The result is the server's
    /// actual answer; nothing is sent later on the caller's behalf.
    ///
    /// Any other ID runs `KILL QUERY '<id>'` in a request detached from this
    /// connection's transaction, route hint and `last_query_id`. The server
    /// then decides: users may kill their own queries from any session, and
    /// global `SUPER` may kill other users' queries. This requires a server
    /// that supports killing by query ID (newer than v1.2.965); with an older
    /// server version the call fails before sending anything.
    pub async fn kill_query(&self, query_id: &str) -> Result<()> {
        // Name the target, not a statement sent to kill it, unless it is
        // rejected as invalid: do not echo it then.
        let target =
            Some(query_id).filter(|id| !id.is_empty() && !id.chars().any(char::is_control));
        let result = self.kill_query_inner(query_id).await;
        self.finish(result, Some(RequestKind::QueryKill), target)
    }

    async fn kill_query_inner(&self, query_id: &str) -> Result<()> {
        if query_id.is_empty() {
            return Err(Error::bad_argument("query id must not be empty".into()));
        }
        let target = self.owned_queries.lock().kill_target(query_id);
        let Some(mut target) = target else {
            return self.kill_query_by_sql(query_id).await;
        };
        // `None` if the deadline does not fit in an `Instant`: no deadline.
        let deadline = Instant::now().checked_add(self.kill_registration_wait());
        let mut delay = Duration::from_millis(50);
        // One kill, sent again while the query registers: an error counts
        // the attempts of every send.
        let mut earlier = 0;
        loop {
            let result = self
                .end_query_inner(query_id, true, target.node_id.as_deref())
                .await
                .map_err(|error| error.add_attempts(earlier));
            let error = match result {
                Err(e) if target.retry_not_found && e.is_registration_miss(query_id) => e,
                result => return result,
            };
            earlier = error.attempts();
            let now = Instant::now();
            if deadline.is_some_and(|deadline| now >= deadline) {
                return Err(error);
            }
            // The last attempt runs at the deadline.
            let left = deadline.map_or(delay, |deadline| deadline - now);
            sleep(delay.min(left)).await;
            delay = (delay * 2).min(Duration::from_secs(1));
            // The first response may have supplied the query's node. If we
            // no longer track this ID, return the last server error.
            match self.owned_queries.lock().kill_target(query_id) {
                Some(next) => target = next,
                None => return Err(error),
            }
        }
    }

    /// Allow the server's first-page wait plus slack for registration and
    /// receipt of the response, if the submission is still being polled.
    fn kill_registration_wait(&self) -> Duration {
        // The server accepts any u32 value, so honor what was configured.
        let wait = self.wait_time_secs.unwrap_or(10).clamp(0, u32::MAX as i64) as u64;
        Duration::from_secs(wait) + KILL_REGISTRATION_SLACK
    }

    async fn kill_query_by_sql(&self, query_id: &str) -> Result<()> {
        // Reject an invalid target first, so no message echoes it.
        let sql = format!("KILL QUERY {}", sql_string_literal(query_id)?);
        if let Some(version) = &self.server_version {
            if !self.capability.kill_query_by_id {
                return Err(Error::bad_argument(format!(
                    "query {query_id} was not started by this connection; killing it requires a Databend server newer than v1.2.965 (server is v{version})"
                )));
            }
        }
        self.exec_detached(&sql).await
    }

    /// Reuse the transport's client session (native cookie or Cloud
    /// `X-DATABEND-SESSION`) to identify the client. Transaction continuation
    /// uses the SQL request's JSON session state instead.
    ///
    /// Copy only the current roles into the JSON session for privilege checks,
    /// so the statement cannot join the caller's transaction. Do not apply the
    /// returned SQL session state or update the caller's `last_query_id` or
    /// query tracking.
    ///
    /// The statement is retried only after errors proven to precede sending
    /// (connect errors), never once the server may have run it: a replayed
    /// `KILL QUERY` would report 1053 for a kill that already succeeded.
    async fn exec_detached(&self, sql: &str) -> Result<()> {
        let session = {
            let state = self.session_state.lock();
            let mut session = SessionState::default();
            session.role = state.role.clone();
            session.secondary_roles = state.secondary_roles.clone();
            session
        };
        let req = QueryRequest::new(sql).with_session(Some(session));
        let query_id = self.gen_query_id();
        let headers = self.make_headers(Some(&query_id))?;
        let builder = self.cli.post(self.join_endpoint("v1/query")?).json(&req);
        let request = self
            .auth
            .wrap(builder)?
            .headers(headers)
            .timeout(self.page_request_timeout)
            .build()
            .map_err(Error::from_build)?;
        let response = self
            .query_request_helper_with_replay(
                request,
                true,
                RequestKind::QueryStart,
                None,
                false,
                0,
            )
            .await?;
        let (mut resp, mut attempts) = self.decode_detached_query_page(response)?;
        loop {
            let Some(next_uri) = resp.next_uri else {
                return detached_outcome(&resp.state).map_err(|e| e.with_attempts(attempts));
            };
            if resp.stats_uri.as_deref() == Some(&next_uri) {
                // The stats URI returns state, not a full query page.
                tokio::time::timeout(
                    self.page_request_timeout,
                    self.wait_for_detached_query(&resp.id, &next_uri, &resp.node_id),
                )
                .await
                .map_err(|elapsed| {
                    Error::io(elapsed.to_string())
                        .with_unknown_outcome("timed out waiting for KILL QUERY status")
                })?
                .map_err(Error::after_acceptance)?;
            } else if resp.final_uri.as_deref() == Some(&next_uri) || next_uri.ends_with("/final") {
                detached_outcome(&resp.state).map_err(|e| e.with_attempts(attempts))?;
            } else {
                (resp, attempts) = self
                    .send_page_request(&resp.id, &next_uri, &resp.node_id, false, None)
                    .await
                    .and_then(|response| self.decode_detached_query_page(response))
                    .map_err(Error::after_acceptance)?;
                continue;
            }
            // Finalization only releases results; it cannot change the outcome.
            if let Err(e) = self.final_query(&resp.id, resp.node_id.as_deref()).await {
                debug!("failed to final detached query {}: {e}", resp.id);
            }
            return Ok(());
        }
    }

    async fn wait_for_detached_query(
        &self,
        query_id: &str,
        state_uri: &str,
        node_id: &Option<String>,
    ) -> Result<()> {
        let mut delay = Duration::from_millis(50);
        loop {
            let response = self
                .send_page_request(query_id, state_uri, node_id, false, None)
                .await?;
            let status: DetachedQueryState = self.decode_detached_page(&response)?;
            if let Some(error) = status.error {
                return Err(self.detached_query_error(error, &response));
            }
            match status.state.as_str() {
                "Running" | "Starting" => sleep(delay).await,
                _ => return response.with_attempts(detached_outcome(&status.state)),
            }
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    fn decode_detached_query_page(
        &self,
        response: HttpResponseData,
    ) -> Result<(QueryResponse, u32)> {
        let page: QueryResponse = self.decode_detached_page(&response)?;
        if let Some(error) = page.error {
            return Err(self.detached_query_error(error, &response));
        }
        // Check only what later requests send back. The detached session is never applied.
        if page.next_uri.is_some() {
            response.with_attempts(self.check_fields(&page, false))?;
        }
        Ok((page, response.attempts))
    }

    fn detached_query_error(&self, error: ErrorCode, response: &HttpResponseData) -> Error {
        let error = Error::new(ErrorKind::QueryFailed(
            error.with_origin(is_gateway_response(&response.headers)),
        ));
        self.auth
            .sanitize_error(error)
            .with_attempts(response.attempts)
    }

    fn decode_detached_page<T: for<'a> Deserialize<'a>>(
        &self,
        response: &HttpResponseData,
    ) -> Result<T> {
        if response.status != StatusCode::OK {
            return Err(self.status_error(response));
        }
        response.with_attempts(self.decode_response(&response.body))
    }

    pub async fn final_query(&self, query_id: &str, node_id: Option<&str>) -> Result<()> {
        self.end_query(query_id, false, node_id).await
    }

    pub async fn end_query(
        &self,
        query_id: &str,
        is_kill: bool,
        node_id: Option<&str>,
    ) -> Result<()> {
        let request_kind = if is_kill {
            RequestKind::QueryKill
        } else {
            RequestKind::QueryFinal
        };
        // Every error names the target, including a send or body-read
        // failure that leaves the outcome unknown.
        let result = self.end_query_inner(query_id, is_kill, node_id).await;
        self.finish(result, Some(request_kind), Some(query_id))
    }

    async fn end_query_inner(
        &self,
        query_id: &str,
        is_kill: bool,
        node_id: Option<&str>,
    ) -> Result<()> {
        let (method, request_kind) = if is_kill {
            ("kill", RequestKind::QueryKill)
        } else {
            ("final", RequestKind::QueryFinal)
        };
        // Encode the id as one path segment, so `/` or `?` in it cannot
        // change the target.
        let mut endpoint = self.join_endpoint("/v1/query/")?;
        endpoint
            .path_segments_mut()
            .map_err(|_| Error::bad_argument("endpoint URL cannot have a path".to_string()))?
            .pop_if_empty()
            .push(query_id)
            .push(method);
        let headers = self.make_headers(Some(query_id))?;

        info!("{method} query: {}", endpoint.path());

        let mut builder = self
            .cli
            .request(self.transport.end_query_method(is_kill), endpoint.clone());
        if let Some(node_id) = node_id {
            builder = builder.header(HEADER_STICKY_NODE, sticky_node_header(node_id)?)
        }
        let builder = self.auth.wrap(builder)?;
        if self.transport.retry_query_termination() {
            let request = builder
                .headers(headers)
                .timeout(self.page_request_timeout)
                .build()
                .map_err(Error::from_build)?;
            let response = self
                .query_request_helper(request, true, request_kind.clone())
                .await?;
            if response.status != StatusCode::OK {
                return Err(self.status_error(&response));
            }
            return Ok(());
        }
        // One attempt from here: sent once, never retried.
        let result = async {
            let resp = builder
                .headers(headers)
                .send()
                .await
                .map_err(|e| Error::from_send(e, false))?;
            check_redirect(&resp)?;
            if resp.status() != 200 {
                let status = resp.status();
                let from_gateway = is_gateway_response(resp.headers());
                let body = resp.bytes().await.map_err(Error::from_body)?;
                return Err(Error::http_status_from(status, &body, from_gateway));
            }
            Ok(())
        }
        .await;
        result.map_err(|error| error.with_attempts(1))
    }

    pub async fn query_all(
        self: &Arc<Self>,
        sql: &str,
        params: Option<serde_json::Value>,
    ) -> Result<Page> {
        self.query_all_inner(sql, false, params).await
    }

    pub async fn query_all_inner(
        self: &Arc<Self>,
        sql: &str,
        force_json_body: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Page> {
        Ok(self
            .query_all_with_id(sql, force_json_body, params)
            .await?
            .0)
    }

    /// All pages of `sql`, with the ID to name the query in an error about
    /// its result.
    async fn query_all_with_id(
        self: &Arc<Self>,
        sql: &str,
        force_json_body: bool,
        params: Option<serde_json::Value>,
    ) -> Result<(Page, Option<String>)> {
        let mut pages = self
            .start_query_pages(sql, force_json_body, false, params)
            .await?;
        let query_id = pages.error_query_id();
        let mut all = Page::default();
        while let Some(page) = pages.next().await {
            all.update(page?);
        }
        Ok((all, query_id))
    }

    fn session_state(&self) -> SessionState {
        self.session_state.lock().clone()
    }

    fn make_pagination(&self) -> Option<PaginationConfig> {
        if self.wait_time_secs.is_none()
            && self.max_rows_in_buffer.is_none()
            && self.max_rows_per_page.is_none()
        {
            return None;
        }
        let mut pagination = PaginationConfig {
            wait_time_secs: None,
            max_rows_in_buffer: None,
            max_rows_per_page: None,
        };
        if let Some(wait_time_secs) = self.wait_time_secs {
            pagination.wait_time_secs = Some(wait_time_secs);
        }
        if let Some(max_rows_in_buffer) = self.max_rows_in_buffer {
            pagination.max_rows_in_buffer = Some(max_rows_in_buffer);
        }
        if let Some(max_rows_per_page) = self.max_rows_per_page {
            pagination.max_rows_per_page = Some(max_rows_per_page);
        }
        Some(pagination)
    }

    fn make_headers(&self, query_id: Option<&str>) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        if let Some(tenant) = &self.tenant {
            headers.insert(HEADER_TENANT, header_value(HEADER_TENANT, tenant)?);
        }
        let warehouse = self.warehouse.lock().clone();
        if let Some(warehouse) = warehouse {
            headers.insert(
                self.transport.warehouse_header(),
                header_value("warehouse", &warehouse)?,
            );
        }
        let route_hint = self.route_hint.current();
        headers.insert(
            HEADER_ROUTE_HINT,
            header_value(HEADER_ROUTE_HINT, &route_hint)?,
        );
        if let Some(query_id) = query_id {
            headers.insert(HEADER_QUERY_ID, header_value(HEADER_QUERY_ID, query_id)?);
        }
        Ok(headers)
    }

    pub async fn insert_with_stage(
        self: &Arc<Self>,
        sql: &str,
        stage: &str,
        file_format_options: BTreeMap<&str, &str>,
        copy_options: BTreeMap<&str, &str>,
    ) -> Result<QueryStats> {
        info!(
            "insert with stage: {}, format: {file_format_options:?}, copy: {copy_options:?}",
            crate::mask::mask_secrets(sql)
        );
        let stage_attachment = Some(StageAttachmentConfig {
            location: stage,
            file_format_options: Some(file_format_options),
            copy_options: Some(copy_options),
        });
        let query_id = self.gen_query_id();
        let result = async {
            let (resp, batches, accept_arrow) = self
                .submit_query(&query_id, sql, stage_attachment, true, None, None)
                .await?;
            let mut pages =
                Pages::new_for_submission(self.clone(), resp, batches, false, accept_arrow, None)?;
            let mut all = Page::default();
            while let Some(page) = pages.next().await {
                all.update(page?);
            }
            Ok(all.stats)
        }
        .await;
        self.finish(result, None, Some(&query_id))
    }

    async fn get_presigned_upload_url(self: &Arc<Self>, stage: &str) -> Result<PresignedResponse> {
        info!("get presigned upload url: {stage}");
        let sql = format!("PRESIGN UPLOAD {stage}");
        // Name this query, not the connection's latest one, in an error
        // about its result.
        let (resp, query_id) = self.query_all_with_id(&sql, true, None).await?;
        self.finish(
            Self::presigned_upload_from_page(resp),
            None,
            query_id.as_deref(),
        )
    }

    fn presigned_upload_from_page(resp: Page) -> Result<PresignedResponse> {
        if resp.data.len() != 1 {
            return Err(Error::protocol(
                "Empty response from server for presigned request".to_string(),
            ));
        }
        if resp.data[0].len() != 3 {
            return Err(Error::protocol(
                "Invalid response from server for presigned request".to_string(),
            ));
        }
        // resp.data[0]: [ "PUT", "{\"host\":\"s3.us-east-2.amazonaws.com\"}", "https://s3.us-east-2.amazonaws.com/query-storage-xxxxx/tnxxxxx/stage/user/xxxx/xxx?" ]
        let method = resp.data[0][0].clone().unwrap_or_default();
        if method != "PUT" {
            return Err(Error::protocol(format!(
                "Invalid method for presigned upload request: {method}"
            )));
        }
        let headers: BTreeMap<String, String> =
            serde_json::from_str(resp.data[0][1].clone().unwrap_or("{}".to_string()).as_str())
                .map_err(|e| {
                    Error::protocol(format!("invalid headers for presigned upload request: {e}"))
                })?;
        let url = resp.data[0][2].clone().unwrap_or_default();
        let presigned = PresignedResponse {
            method,
            headers,
            url,
        };
        presigned.validate_from_server(true)?;
        Ok(presigned)
    }

    pub async fn upload_to_stage(
        self: &Arc<Self>,
        stage: &str,
        data: Reader,
        size: u64,
    ) -> Result<()> {
        self.transport.validate_upload(UploadKind::Stage)?;
        match self.get_presign_mode() {
            PresignMode::Off => self.upload_to_stage_with_stream(stage, data, size).await,
            PresignMode::On => {
                let presigned = self.get_presigned_upload_url(stage).await?;
                presign_upload_to_stage(presigned, data, size).await
            }
            PresignMode::Auto => {
                unreachable!("PresignMode::Auto should be handled during client initialization")
            }
            PresignMode::Detect => {
                unreachable!("PresignMode::Detect should be handled during client initialization")
            }
        }
    }

    /// Upload data to stage with stream api, should not be used directly, use `upload_to_stage` instead.
    async fn upload_to_stage_with_stream(
        &self,
        stage: &str,
        data: Reader,
        size: u64,
    ) -> Result<()> {
        info!("upload to stage with stream: {stage}, size: {size}");
        let query_id = self.gen_query_id();
        let result = self
            .upload_to_stage_with_id(stage, data, size, &query_id)
            .await;
        self.finish(result, Some(RequestKind::UploadToStage), Some(&query_id))
    }

    async fn upload_to_stage_with_id(
        &self,
        stage: &str,
        data: Reader,
        size: u64,
        query_id: &str,
    ) -> Result<()> {
        let endpoint = self.join_endpoint("v1/upload_to_stage")?;
        let location = StageLocation::try_from(stage)?;
        let mut headers = self.make_headers(Some(query_id))?;
        headers.insert(
            HEADER_STAGE_NAME,
            header_value(HEADER_STAGE_NAME, &location.name)?,
        );
        let stream = Body::wrap_stream(ReaderStream::new(data));
        let part = Part::stream_with_length(stream, size).file_name(location.path);
        let form = Form::new().part("upload", part);
        let builder = self.auth.wrap(self.cli.put(endpoint))?;
        // One attempt from here: sent once, never retried.
        let result = async {
            let resp = builder
                .headers(headers)
                .multipart(form)
                .send()
                .await
                .map_err(|e| Error::from_send(e, false))?;
            check_redirect(&resp)?;
            let status = resp.status();
            if status != 200 {
                let from_gateway = is_gateway_response(resp.headers());
                let body = resp.bytes().await.map_err(Error::from_body)?;
                return Err(Error::http_status_from(status, &body, from_gateway));
            }
            Ok(())
        }
        .await;
        result.map_err(|error| error.with_attempts(1))
    }

    // use base64 encode whenever possible for safety
    // but also accept raw JSON for test/debug/one-shot operations
    pub fn decode_json_header<T>(key: &str, value: &str) -> Result<T, String>
    where
        T: de::DeserializeOwned,
    {
        if value.starts_with("{") {
            serde_json::from_slice(value.as_bytes())
                .map_err(|e| format!("Invalid value {value} for {key} JSON decode error: {e}",))?
        } else {
            let json = URL_SAFE.decode(value).map_err(|e| {
                format!(
                    "Invalid value {} for {key}, base64 decode error: {}",
                    value, e
                )
            })?;
            serde_json::from_slice(&json).map_err(|e| {
                format!(
                    "Invalid value {value} for {key}, JSON value {},  decode error: {e}",
                    String::from_utf8_lossy(&json)
                )
            })
        }
    }

    pub async fn streaming_load(
        &self,
        sql: &str,
        data: Reader,
        file_name: &str,
    ) -> Result<LoadResponse> {
        self.transport.validate_upload(UploadKind::Streaming)?;
        let query_id = self.gen_query_id();
        // Every error names the load: the caller needs it most when the
        // outcome is unknown.
        let result = self
            .streaming_load_with_id(sql, data, file_name, &query_id)
            .await;
        self.finish(result, Some(RequestKind::StreamingLoad), Some(&query_id))
    }

    async fn streaming_load_with_id(
        &self,
        sql: &str,
        data: Reader,
        file_name: &str,
        query_id: &str,
    ) -> Result<LoadResponse> {
        let body = Body::wrap_stream(ReaderStream::new(data));
        let part = Part::stream(body).file_name(file_name.to_string());
        let endpoint = self.join_endpoint("v1/streaming_load")?;
        let builder = self.auth.wrap(self.cli.put(endpoint))?;
        let mut headers = self.make_headers(Some(query_id))?;
        headers.insert(HEADER_SQL, header_value(HEADER_SQL, sql)?);
        let session = serde_json::to_string(&*self.session_state.lock())
            .expect("serialize session state should not fail");
        headers.insert(
            HEADER_QUERY_CONTEXT,
            header_value(HEADER_QUERY_CONTEXT, &session)?,
        );
        let form = Form::new().part("upload", part);
        // One attempt from here: sent once, never retried.
        let result = async {
            let resp = builder
                .headers(headers)
                .multipart(form)
                .send()
                .await
                .map_err(|e| Error::from_send(e, false))?;
            check_redirect(&resp)?;
            let status = resp.status();
            if let Some(value) = resp.headers().get(HEADER_QUERY_CONTEXT) {
                let decoded = value
                    .to_str()
                    .map_err(|e| format!("session header is not valid utf-8: {e}"))
                    .and_then(|value| {
                        Self::decode_json_header::<SessionState>(HEADER_QUERY_CONTEXT, value)
                            .map_err(|e| e.to_string())
                    });
                match decoded {
                    Ok(session) => *self.session_state.lock() = without_invalid_warehouse(session),
                    Err(e) => {
                        error!("Error decoding session state when loading data: {e}");
                    }
                }
            };
            if status != 200 {
                let from_gateway = is_gateway_response(resp.headers());
                let body = resp.bytes().await.map_err(Error::from_body)?;
                return Err(Error::http_status_from(status, &body, from_gateway));
            }
            // A failed body read means the outcome is unknown; an undecodable
            // body is a protocol error. The message leaves out the body.
            let body = resp.bytes().await.map_err(Error::from_body)?;
            serde_json::from_slice(&body).map_err(|e| {
                Error::protocol(format!(
                    "fail to decode streaming load response: {:?} error at line {} column {}",
                    e.classify(),
                    e.line(),
                    e.column()
                ))
            })
        }
        .await;
        result.map_err(|error| error.with_attempts(1))
    }

    async fn login(&mut self) -> Result<()> {
        if self.transport.is_cloud_webapi() {
            return Ok(());
        }
        let endpoint = self.join_endpoint("/v1/session/login")?;
        let headers = self.make_headers(None)?;
        let body = LoginRequest::from(&*self.session_state.lock());
        // Keep capability negotiation without asking the server to issue tokens.
        let builder = self
            .cli
            .post(endpoint)
            .json(&body)
            .query(&[("disable_session_token", true)]);
        let request = self
            .auth
            .wrap(builder)?
            .headers(headers)
            .timeout(self.connect_timeout.saturating_add(Duration::from_secs(10)))
            .build()
            .map_err(Error::from_build)?;
        let response = self
            .query_request_helper(request, true, RequestKind::Login)
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            info!("login return 404, skip login on the old version server");
            return Ok(());
        }
        if response.status != StatusCode::OK {
            return Err(self.status_error(&response));
        }
        let server_version =
            decode_login_version(&response.body, is_gateway_response(&response.headers)).map_err(
                |error| {
                    self.auth
                        .sanitize_error(error)
                        .with_request_kind(RequestKind::Login)
                        .with_attempts(response.attempts)
                },
            )?;
        if let Some(session_id) = response
            .headers
            .get(HEADER_SESSION_ID)
            .and_then(|value| value.to_str().ok())
        {
            self.session_id = session_id.to_string();
        }
        self.capability = self.capability_for(&server_version);
        info!(
            "[session {}] login success, version = {server_version}",
            self.session_id
        );
        self.server_version = Some(server_version);
        Ok(())
    }

    pub(crate) async fn try_heartbeat(&self) -> Result<()> {
        if !self.transport.can_use_session_lifecycle() {
            return Ok(());
        }
        let endpoint = self.join_endpoint("/v1/session/heartbeat")?;
        let queries = self.queries_need_heartbeat.lock().clone();
        let mut node_to_queries = HashMap::<String, Vec<String>>::new();
        let now = Instant::now();

        let mut query_ids = Vec::new();
        for (qid, state) in queries {
            if state.need_heartbeat(now) {
                query_ids.push(qid.to_string());
                if let Some(arr) = node_to_queries.get_mut(&state.node_id) {
                    arr.push(qid);
                } else {
                    node_to_queries.insert(state.node_id, vec![qid]);
                }
            }
        }

        if node_to_queries.is_empty() && !self.session_state.lock().need_sticky.unwrap_or_default()
        {
            return Ok(());
        }

        let body = json!({
           "node_to_queries": node_to_queries
        });
        let mut headers = self.make_headers(None)?;
        // Sticky Cloud sessions (temporary tables) must reach their warehouse
        // node even when there are no active queries in the heartbeat body.
        if self.transport.is_cloud_webapi()
            && self.session_state.lock().need_sticky.unwrap_or(false)
        {
            if let Some(node) = self.sticky_node()? {
                headers.insert(HEADER_STICKY_NODE, node);
            }
        }
        let builder = self.cli.post(endpoint).json(&body).headers(headers);
        let builder = if self.transport.is_cloud_webapi() {
            builder.timeout(self.page_request_timeout)
        } else {
            builder
        };
        let request = self
            .auth
            .wrap(builder)?
            .build()
            .map_err(Error::from_build)?;
        let response = self
            .query_request_helper(request, true, RequestKind::Heartbeat)
            .await?;
        if response.status != StatusCode::OK {
            return Err(self.status_error(&response));
        }
        let json: Value = response.with_attempts(self.decode_response(&response.body))?;
        if self.transport.is_cloud_webapi() {
            // Do not log arbitrary Cloud response fields or session values.
            info!("Cloud heartbeat success");
        } else {
            let session_id = self.session_id.as_str();
            info!("[session {session_id}] heartbeat request={body}, response={json}");
        }
        if let Some(queries_to_remove) = json.get("queries_to_remove") {
            if let Some(arr) = queries_to_remove.as_array() {
                if !arr.is_empty() {
                    let mut queries = self.queries_need_heartbeat.lock();
                    for q in arr {
                        if let Some(q) = q.as_str() {
                            queries.remove(q);
                        }
                    }
                }
            }
        }
        let now = Instant::now();
        let mut queries = self.queries_need_heartbeat.lock();
        for qid in query_ids {
            if let Some(state) = queries.get_mut(&qid) {
                *state.last_access_time.lock() = now;
            }
        }
        Ok(())
    }

    fn build_log_out_request(&self) -> Result<Request> {
        let endpoint = self.join_endpoint("/v1/session/logout")?;

        let session_state = self.session_state();
        let need_sticky = session_state.need_sticky.unwrap_or(false);
        let mut headers = self.make_headers(None)?;
        // Logout is best effort: without a usable sticky node, send it
        // unpinned rather than leave the session to the server timeout.
        if need_sticky {
            if let Ok(Some(node)) = self.sticky_node() {
                headers.insert(HEADER_STICKY_NODE, node);
            }
        }
        let builder = self.cli.post(endpoint).headers(headers);
        let builder = if self.transport.is_cloud_webapi() {
            builder.timeout(self.page_request_timeout)
        } else {
            builder
        };
        let mut req = self
            .auth
            .wrap(builder)?
            .build()
            .map_err(Error::from_build)?;
        // Logout uses the existing direct-send close path rather than the query
        // helper, so attach the current opaque Cloud session explicitly.
        self.transport.prepare_request(&mut req, &self.endpoint)?;
        Ok(req)
    }

    pub(crate) fn need_logout(&self) -> bool {
        if !self.transport.can_use_session_lifecycle() {
            return false;
        }
        self.session_state.lock().need_keep_alive.unwrap_or(false)
    }

    /// Send a request with the transport's default retry policy.
    async fn query_request_helper(
        &self,
        request: Request,
        retry_if_503: bool,
        request_kind: RequestKind,
    ) -> Result<HttpResponseData> {
        let allow_replay = self.transport.allow_replay(&request_kind);
        self.query_request_helper_with_replay(
            request,
            retry_if_503,
            request_kind,
            None,
            allow_replay,
            0,
        )
        .await
    }

    /// `query_request_helper` with an explicit policy for replay after ambiguous
    /// failures. Connect failures and authentication rejections may still be retried.
    async fn query_request_helper_with_replay(
        &self,
        mut request: Request,
        retry_if_503: bool,
        request_kind: RequestKind,
        mut submission: Option<&mut QuerySubmission<'_>>,
        allow_replay: bool,
        earlier_page_sends: u32,
    ) -> Result<HttpResponseData> {
        let mut attempts = 0;
        let max_attempts = self.max_attempts;
        let retry_delay = Duration::from_secs(self.retry_delay_secs);
        // Whether an earlier attempt of this request may have reached the
        // server; a final connect failure then does not make it safe.
        let mut maybe_sent = false;
        let is_submission = matches!(request_kind, RequestKind::QueryStart);
        if is_submission {
            // We only resend a submission when no earlier send was dispatched.
            // It is still attempt 0, even when the HTTP send count increases.
            request
                .headers_mut()
                .insert(HEADER_QUERY_ATTEMPT, HeaderValue::from_static("0"));
        }

        // A next_uri can also point to /final, which is not a page or poll.
        let is_page = matches!(request_kind, RequestKind::QueryPage)
            && !request.url().path().ends_with("/final");
        loop {
            if is_page {
                // Each new page or poll starts at zero, including repeated URLs.
                request.headers_mut().insert(
                    HEADER_QUERY_ATTEMPT,
                    HeaderValue::from(earlier_page_sends.saturating_add(attempts)),
                );
            }
            attempts += 1;
            // Use the latest Cloud session header on retries, even if the
            // previous response body could not be read.
            self.transport
                .prepare_request(&mut request, &self.endpoint)?;
            let req = request.try_clone().expect("request not cloneable");
            let sent_before = maybe_sent;
            let previously_may_have_reached_server = submission
                .as_deref_mut()
                .map(QuerySubmission::begin_attempt)
                .unwrap_or(false);
            let response = match self.cli.execute(req).await {
                Ok(response) => {
                    maybe_sent = true;
                    response
                }
                Err(err) => {
                    if err.is_connect() {
                        if let Some(state) = submission.as_mut() {
                            state.attempt_not_sent(previously_may_have_reached_server);
                        }
                    } else if !err.is_builder() {
                        maybe_sent = true;
                    }
                    if let Some(reason) = Self::retry_reason_for_reqwest(&err)
                        .filter(|_| allow_replay || err.is_connect())
                    {
                        if attempts >= max_attempts {
                            return Err(self.with_request_context(
                                Error::from_send(err, maybe_sent),
                                &request_kind,
                                attempts,
                            ));
                        }
                        warn!(
                            "attempt {attempts}/{max_attempts} for {} failed: {reason} (error: {err}), retrying after {} seconds",
                            request.url(),
                            retry_delay.as_secs(),
                        );
                        sleep(jitter(retry_delay)).await;
                        continue;
                    }
                    return Err(self.with_request_context(
                        Error::from_send(err, maybe_sent),
                        &request_kind,
                        attempts,
                    ));
                }
            };

            let status = response.status();
            let headers = response.headers().clone();
            if let Some(err) = redirect_error(request.url(), status, &headers) {
                return Err(self.with_request_context(err, &request_kind, attempts));
            }
            self.transport
                .observe_response(&headers)
                .map_err(|error| self.with_request_context(error, &request_kind, attempts))?;
            let body = match response.bytes().await {
                Ok(body) => body,
                // The status alone establishes the rejection; the body only
                // describes it.
                Err(_) if status == StatusCode::UNAUTHORIZED => Bytes::new(),
                Err(err) => {
                    if let Some(reason) = Self::retry_reason_for_reqwest(&err)
                        .or_else(|| self.transport.body_error_fallback())
                        .filter(|_| self.transport.allow_replay_body(&request_kind))
                    {
                        if attempts >= max_attempts {
                            return Err(self.with_request_context(
                                Error::from_body(err),
                                &request_kind,
                                attempts,
                            ));
                        }
                        warn!(
                            "attempt {attempts}/{max_attempts} for {} failed: {reason} (error: {err}), retrying after {} seconds",
                            request.url(),
                            retry_delay.as_secs(),
                        );
                        sleep(jitter(retry_delay)).await;
                        continue;
                    }
                    return Err(self.with_request_context(
                        Error::from_body(err),
                        &request_kind,
                        attempts,
                    ));
                }
            };

            // Some answers prove that this attempt did not run: an
            // authentication rejection, or a gateway with no warehouse to
            // forward it to. It then adds no uncertainty to earlier attempts.
            let not_run = status == StatusCode::UNAUTHORIZED
                || gateway_did_not_forward(status, &body, is_gateway_response(&headers));
            if not_run {
                maybe_sent = sent_before;
                if let Some(state) = submission.as_mut() {
                    state.attempt_not_sent(previously_may_have_reached_server);
                }
            }

            // A submission is replayed only on proof that it did not run; any
            // other 503 may come from a proxy after the server ran it.
            if retry_if_503
                && status == StatusCode::SERVICE_UNAVAILABLE
                && (allow_replay || is_submission && not_run)
            {
                if attempts >= max_attempts {
                    return Ok(HttpResponseData {
                        status,
                        headers,
                        body,
                        attempts,
                        kind: request_kind,
                    });
                }
                warn!(
                    "attempt {attempts}/{max_attempts} for {} failed: service unavailable (503), retrying after {} seconds",
                    request.url(),
                    retry_delay.as_secs()
                );
                sleep(jitter(retry_delay)).await;
                continue;
            }

            if status == StatusCode::UNAUTHORIZED
                && self.auth.can_reload()
                && attempts < max_attempts
            {
                request.headers_mut().remove(reqwest::header::AUTHORIZATION);
                let builder = RequestBuilder::from_parts(self.cli.clone(), request);
                request = self
                    .auth
                    .wrap(builder)?
                    .build()
                    .map_err(Error::from_build)?;
                warn!(
                    "attempt {attempts}/{max_attempts} for {} failed: authentication token reloaded, retrying after {} seconds",
                    request.url(),
                    retry_delay.as_secs()
                );
                sleep(jitter(retry_delay)).await;
                continue;
            }

            self.transport
                .validate_query_session(status, &request_kind, &body)
                .map_err(|error| self.with_request_context(error, &request_kind, attempts))?;
            return Ok(HttpResponseData {
                status,
                headers,
                body,
                attempts,
                kind: request_kind,
            });
        }
    }

    pub async fn logout(http_client: HttpClient, request: Request, session_id: &str) {
        if let Err(err) = http_client.execute(request).await {
            error!("[session {session_id}] logout request failed: {err}");
        } else {
            info!("[session {session_id}] logout success");
        };
    }

    async fn logout_cloud(http_client: HttpClient, request: Request) {
        // Like native close, logout is best effort and sent once. Do not log a
        // Cloud response body, credentials, or opaque session state on failure.
        match http_client.execute(request).await {
            Ok(response) if response.status().is_success() => info!("Cloud logout success"),
            Ok(response) => error!("Cloud logout failed (HTTP {})", response.status()),
            Err(_) => error!("Cloud logout request failed"),
        }
    }

    pub async fn close(&self) {
        let session_id = &self.session_id;
        info!("[session {session_id}] try closing now");
        if self
            .closed
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            GLOBAL_CLIENT_MANAGER.unregister_client(&self.session_id);
            if self.need_logout() {
                let cli = self.cli.clone();
                let req = match self.build_log_out_request() {
                    Ok(req) => req,
                    Err(e) => {
                        warn!("[session {session_id}] skip logout, cannot build request: {e}");
                        return;
                    }
                };
                if self.transport.is_cloud_webapi() {
                    Self::logout_cloud(cli, req).await;
                } else {
                    Self::logout(cli, req, &self.session_id).await;
                }
            }
        }
    }
    pub fn close_with_spawn(&self) {
        let session_id = &self.session_id;
        info!("[session {session_id}]: try closing with spawn");
        if self
            .closed
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            GLOBAL_CLIENT_MANAGER.unregister_client(&self.session_id);
            if self.need_logout() {
                let cli = self.cli.clone();
                let cloud = self.transport.is_cloud_webapi();
                let req = match self.build_log_out_request() {
                    Ok(req) => req,
                    Err(e) => {
                        warn!("[session {session_id}] skip logout, cannot build request: {e}");
                        return;
                    }
                };
                let session_id = self.session_id.clone();
                GLOBAL_RUNTIME.spawn(async move {
                    if cloud {
                        Self::logout_cloud(cli, req).await;
                    } else {
                        Self::logout(cli, req, session_id.as_str()).await;
                    }
                });
            }
        }
    }

    pub(crate) fn register_query_for_heartbeat(&self, query_id: &str, state: QueryState) {
        let mut queries = self.queries_need_heartbeat.lock();
        queries.insert(query_id.to_string(), state);
    }

    pub(crate) fn unregister_query_for_heartbeat(&self, query_id: &str) {
        self.queries_need_heartbeat.lock().remove(query_id);
    }

    /// The query has finished or its result was released; later `kill_query`
    /// calls for this ID no longer use this connection's query session.
    pub(crate) fn forget_owned_query(&self, query_id: &str) {
        self.owned_queries.lock().finished(query_id);
    }

    /// The query's result handle was dropped before it finished.
    pub(crate) fn release_owned_query(&self, query_id: &str) {
        self.owned_queries.lock().result_released(query_id);
    }
}

#[cfg(test)]
mod tracking_tests;

fn detached_outcome(state: &str) -> Result<()> {
    if state == "Succeeded" {
        Ok(())
    } else {
        Err(Error::protocol(
            "KILL QUERY did not complete successfully".into(),
        ))
    }
}

/// The Cloud gateway answered management SQL itself: its error codes are not
/// Databend codes.
fn is_gateway_response(headers: &HeaderMap) -> bool {
    headers
        .get(HEADER_QUERY_SOURCE)
        .is_some_and(|source| source.as_bytes().eq_ignore_ascii_case(b"gateway"))
}

/// Quote a value as a Databend string literal. Databend treats backslash as an
/// escape character, so both `\` and `'` must be escaped to keep the value
/// inside the literal.
fn sql_string_literal(value: &str) -> Result<String> {
    if value.chars().any(char::is_control) {
        return Err(Error::bad_argument(
            "value must not contain control characters".into(),
        ));
    }
    Ok(format!(
        "'{}'",
        value.replace('\\', "\\\\").replace('\'', "''")
    ))
}

/// Header values built from what the caller supplied: DSN, SQL, stage
/// names or ids generated by the client.
fn header_value(name: &str, value: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(value)
        .map_err(|e| Error::bad_argument(format!("invalid value for header {name}: {e}")))
}

/// Redirects are not followed, so a direct request fails on any of them.
fn check_redirect(resp: &reqwest::Response) -> Result<()> {
    match redirect_error(resp.url(), resp.status(), resp.headers()) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// The error for a redirect, which is not followed. A redirect from plain
/// HTTP to HTTPS on the same host means the server requires TLS. For other
/// redirects, name the target origin so the user can see where the server
/// wanted to send them.
fn redirect_error(url: &Url, status: StatusCode, headers: &HeaderMap) -> Option<Error> {
    if !status.is_redirection() {
        return None;
    }
    let target = headers
        .get(LOCATION)
        .and_then(|location| location.to_str().ok())
        .and_then(|location| url.join(location).ok());
    Some(match target {
        Some(target)
            if url.scheme() == "http"
                && target.scheme() == "https"
                && target.host_str() == url.host_str() =>
        {
            Error::bad_argument(
                "the server redirects plain HTTP to HTTPS; connect with TLS \
                 (remove sslmode=disable, or use databend+https:// instead of databend+http://)"
                    .to_string(),
            )
        }
        Some(target) => Error::http_status_message(
            status,
            format!(
                "redirect to {} is not followed",
                target.origin().ascii_serialization()
            ),
        ),
        None => Error::http_status_message(status, "redirect is not followed".to_string()),
    })
}

pub(crate) fn is_header_value(value: &str) -> bool {
    HeaderValue::from_str(value).is_ok()
}

/// A query ID that can identify the query in an error and in later requests.
pub(crate) fn is_query_id(value: &str) -> bool {
    !value.is_empty() && is_header_value(value)
}

/// A 503 from the gateway saying it forwarded the request to no warehouse.
/// Only this, not the SQLSTATE of a body, proves a submission did not run.
/// Only a 503 body is decoded: successful pages are never errors.
fn gateway_did_not_forward(status: StatusCode, body: &[u8], from_gateway: bool) -> bool {
    status == StatusCode::SERVICE_UNAVAILABLE
        && Error::http_status_from(status, body, from_gateway).is_not_forwarded()
}

/// Drop a session warehouse that cannot be sent back as a header, so the
/// rejected value is neither cached nor echoed in later request bodies.
fn without_invalid_warehouse(mut session: SessionState) -> SessionState {
    if let Some(settings) = session.settings.as_mut() {
        if settings
            .get("warehouse")
            .is_some_and(|w| !is_header_value(w))
        {
            settings.remove("warehouse");
        }
    }
    session
}

/// Node ids reach this point only after `invalid_response_field` accepted
/// them, or from a caller of the public API.
fn sticky_node_header(node_id: &str) -> Result<HeaderValue> {
    header_value(HEADER_STICKY_NODE, node_id)
}

fn parse_dsn_option<T>(key: &str, value: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .parse()
        .map_err(|e| Error::bad_argument(format!("invalid value for DSN option {key}: {e}")))
}

fn json_from_slice<'a, T>(body: &'a [u8]) -> Result<T>
where
    T: Deserialize<'a>,
{
    serde_json::from_slice::<T>(body).map_err(|e| {
        Error::protocol(format!(
            "fail to decode JSON response: {e}, body: {}",
            String::from_utf8_lossy(body)
        ))
    })
}

impl Default for APIClient {
    fn default() -> Self {
        Self {
            session_id: Default::default(),
            cli: HttpClient::new(),
            scheme: "http".to_string(),
            endpoint: Url::parse("http://localhost:8080").unwrap(),
            host: "localhost".to_string(),
            port: 8000,
            tenant: None,
            warehouse: Mutex::new(None),
            auth: Arc::new(BasicAuth::new(DEFAULT_USERNAME, "")) as Arc<dyn Auth>,
            password_change_state: Default::default(),
            transport: Transport::default(),
            session_state: Mutex::new(SessionState::default()),
            wait_time_secs: None,
            max_rows_in_buffer: None,
            max_rows_per_page: None,
            connect_timeout: Duration::from_secs(10),
            page_request_timeout: Duration::from_secs(300),
            tls_ca_file: None,
            presign: Mutex::new(PresignMode::Auto),
            route_hint: RouteHintGenerator::new(),
            last_node_id: Default::default(),
            sticky_node_invalid: AtomicBool::new(false),
            disable_server_side_params: false,
            disable_login: false,
            query_result_format: "json".to_string(),
            closed: AtomicBool::new(false),
            last_query_id: Default::default(),
            owned_queries: Default::default(),
            server_version: None,
            capability: Default::default(),
            queries_need_heartbeat: Default::default(),
            max_attempts: 3,
            retry_delay_secs: 10,
        }
    }
}

struct RouteHintGenerator {
    nonce: AtomicU64,
    current: std::sync::Mutex<String>,
}

impl RouteHintGenerator {
    fn new() -> Self {
        let gen = Self {
            nonce: AtomicU64::new(0),
            current: std::sync::Mutex::new("".to_string()),
        };
        gen.next();
        gen
    }

    fn current(&self) -> String {
        let guard = self.current.lock().unwrap();
        guard.clone()
    }

    fn set(&self, hint: &str) {
        let mut guard = self.current.lock().unwrap();
        *guard = hint.to_string();
    }

    fn next(&self) -> String {
        let nonce = self.nonce.fetch_add(1, Ordering::AcqRel);
        let uuid = uuid::Uuid::new_v4();
        let current = format!("rh:{uuid}:{nonce:06}");
        let mut guard = self.current.lock().unwrap();
        guard.clone_from(&current);
        current
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn heartbeat_is_due_at_half_the_result_ttl() {
        let start = Instant::now();
        for ttl in [3, 6] {
            let state = QueryState {
                node_id: "n1".into(),
                last_access_time: Arc::new(Mutex::new(start)),
                timeout_secs: ttl,
            };
            let half = Duration::from_secs(ttl) / 2;
            assert!(!state.need_heartbeat(start + half - Duration::from_millis(1)));
            assert!(state.need_heartbeat(start + half));
            assert!(state.need_heartbeat(start + half + Duration::from_millis(999)));
        }
    }

    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    #[tokio::test]
    async fn plain_http_endpoint_suggests_disabling_sslmode() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });

        let dsn =
            format!("databend://root:@127.0.0.1:{port}/default?retry_count=3&retry_delay_secs=0");
        let err = match APIClient::new(&dsn, None).await {
            Ok(_) => panic!("expected TLS connection to the plain HTTP endpoint to fail"),
            Err(err) => err,
        };
        server.abort();
        let message = err.to_string();

        assert!(
            message.contains("set sslmode=disable in the DSN"),
            "{message}"
        );
        assert!(!message.contains("attempts="), "{message}");
    }

    #[tokio::test]
    async fn redirects_are_reported_not_followed() {
        async fn connect_with_redirect(location: &'static str) -> String {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = [0_u8; 4096];
                    let _ = stream.read(&mut request).await;
                    let location = location.replace("{port}", &port.to_string());
                    let response = format!(
                        "HTTP/1.1 308 Permanent Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                }
            });
            let dsn =
                format!("databend://root:@127.0.0.1:{port}/default?sslmode=disable&login=enable");
            let err = match APIClient::new(&dsn, None).await {
                Ok(_) => panic!("expected the redirect to fail"),
                Err(err) => err,
            };
            server.abort();
            err.to_string()
        }

        let message = connect_with_redirect("https://127.0.0.1:{port}/v1/session/login").await;
        assert!(
            message.contains("redirects plain HTTP to HTTPS"),
            "{message}"
        );
        let message = connect_with_redirect("http://other.example/v1/session/login?x=1").await;
        assert!(
            message.contains("redirect to http://other.example is not followed"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn parse_dsn() -> Result<()> {
        let dsn = "databend://username:password@app.databend.com/test?wait_time_secs=10&max_rows_in_buffer=5000000&max_rows_per_page=10000&warehouse=wh&sslmode=disable";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host, "app.databend.com");
        assert_eq!(
            client.endpoint,
            Url::parse("http://app.databend.com:80").unwrap()
        );
        assert_eq!(client.wait_time_secs, Some(10));
        assert_eq!(client.max_rows_in_buffer, Some(5000000));
        assert_eq!(client.max_rows_per_page, Some(10000));
        assert_eq!(client.tenant, None);
        assert_eq!(
            *client.warehouse.try_lock().unwrap(),
            Some("wh".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_max_attempts() {
        async fn attempts(query: &str) -> Result<u32> {
            APIClient::from_dsn(&format!("databend://app.databend.com/db1?{query}"))
                .await
                .map(|client| client.max_attempts)
        }
        assert_eq!(attempts("").await.unwrap(), 3);
        assert_eq!(attempts("max_attempts=5").await.unwrap(), 5);
        // The deprecated alias counts every attempt too.
        assert_eq!(attempts("retry_count=1").await.unwrap(), 1);
        // A request is always sent once.
        assert_eq!(attempts("max_attempts=0").await.unwrap(), 1);
        let err = attempts("max_attempts=2&retry_count=2").await.unwrap_err();
        assert_eq!(err.sql_state(), "22023", "{err}");
    }

    #[tokio::test]
    async fn parse_dsn_with_catalog() -> Result<()> {
        let dsn =
            "databend://username:password@app.databend.com/db1?catalog=iceberg&sslmode=disable";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.current_catalog(), Some("iceberg".to_string()));
        assert_eq!(client.current_database(), Some("db1".to_string()));
        let session_state = client.session_state();
        assert!(session_state.settings.is_none());
        let request = serde_json::to_value(&session_state).unwrap();
        assert_eq!(request["catalog"], "iceberg");
        assert_eq!(request["database"], "db1");

        let client = APIClient::from_dsn("databend://app.databend.com/db1").await?;
        assert_eq!(client.current_catalog(), None);
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_with_server_side_params() -> Result<()> {
        let version = Version::new(1, 2, 901);

        let client = APIClient::from_dsn("databend://app.databend.com/db1").await?;
        assert!(!client.disable_server_side_params);
        assert!(client.capability_for(&version).server_side_params);

        let client =
            APIClient::from_dsn("databend://app.databend.com/db1?server_side_params=enable")
                .await?;
        assert!(client.capability_for(&version).server_side_params);

        let client =
            APIClient::from_dsn("databend://app.databend.com/db1?server_side_params=disable")
                .await?;
        assert!(client.disable_server_side_params);
        assert!(!client.capability_for(&version).server_side_params);
        assert!(client.session_state().settings.is_none());

        assert!(
            APIClient::from_dsn("databend://app.databend.com/db1?server_side_params=off")
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_with_private_key_uses_keypair_auth() -> Result<(), Box<dyn std::error::Error>>
    {
        let output = std::process::Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
            ])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return Ok(()),
        };

        let mut key_file = NamedTempFile::new()?;
        key_file.write_all(&output.stdout)?;

        let dsn = format!(
            "databend://username:password@app.databend.com/test?private_key_file={}&sslmode=disable",
            url::form_urlencoded::byte_serialize(key_file.path().to_string_lossy().as_bytes())
                .collect::<String>()
        );
        let client = APIClient::from_dsn(&dsn).await?;
        assert_eq!(client.auth.username(), "username");
        assert!(client.auth.can_reload());

        let request = client
            .auth
            .wrap(client.cli.get(client.endpoint.join("v1/query").unwrap()))?
            .build()
            .map_err(Error::from_build)?;
        assert_eq!(
            request
                .headers()
                .get("X-DATABEND-AUTH-METHOD")
                .and_then(|value| value.to_str().ok()),
            Some("keypair")
        );
        let authorization = request
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        assert!(authorization.starts_with("Bearer "));
        assert_eq!(authorization["Bearer ".len()..].split('.').count(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_with_private_key_requires_user() -> Result<(), Box<dyn std::error::Error>> {
        let output = std::process::Command::new("openssl")
            .args([
                "genpkey",
                "-algorithm",
                "RSA",
                "-pkeyopt",
                "rsa_keygen_bits:2048",
            ])
            .output();
        let output = match output {
            Ok(o) if o.status.success() => o,
            _ => return Ok(()),
        };

        let mut key_file = NamedTempFile::new()?;
        key_file.write_all(&output.stdout)?;

        let dsn = format!(
            "databend://app.databend.com/test?private_key_file={}&sslmode=disable",
            url::form_urlencoded::byte_serialize(key_file.path().to_string_lossy().as_bytes())
                .collect::<String>()
        );
        let err = APIClient::from_dsn(&dsn)
            .await
            .err()
            .expect("key-pair authentication should require an explicit username");
        assert!(
            err.to_string()
                .contains("username is required for key-pair authentication"),
            "unexpected error: {err}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn parse_encoded_password() -> Result<()> {
        let dsn = "databend://username:3a%40SC(nYE1k%3D%7B%7BR@localhost";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host(), "localhost");
        assert_eq!(client.port(), 443);
        Ok(())
    }

    #[tokio::test]
    async fn parse_special_chars_password() -> Result<()> {
        let dsn = "databend://username:3a@SC(nYE1k={{R@localhost:8000";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host(), "localhost");
        assert_eq!(client.port(), 8000);
        Ok(())
    }
}
