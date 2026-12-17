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

use std::io;
use std::sync::{Arc, Mutex};

use base64::prelude::{Engine, BASE64_STANDARD};
use databend_client::{APIClient, Error, ErrorKind, RequestKind};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use uuid::Uuid;

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    authorization: Option<String>,
    accept: Option<String>,
    query_id: Option<String>,
    query_attempt: Option<String>,
}

type ResponseHandler = dyn Fn(usize, &RecordedRequest) -> (u16, &'static str, String) + Send + Sync;

fn ok_query_response(value: &str) -> String {
    format!(
        r#"{{
  "id": "query-id",
  "node_id": null,
  "session_id": null,
  "session": null,
  "schema": [{{"name":"c1","type":"String"}}],
  "data": [["{value}"]],
  "state": "Succeeded",
  "settings": null,
  "error": null,
  "warnings": null,
  "stats": {{
    "scan_progress": {{"rows":0,"bytes":0}},
    "write_progress": {{"rows":0,"bytes":0}},
    "result_progress": {{"rows":0,"bytes":0}},
    "spill_progress": {{"file_nums":0,"bytes":0}},
    "running_time_ms": 0.0,
    "total_scan": null
  }},
  "result_timeout_secs": null,
  "stats_uri": null,
  "final_uri": null,
  "next_uri": null,
  "kill_uri": null
}}"#
    )
}

fn password_change_response(state: &str, next_uri: Option<&str>) -> Value {
    let mut response: Value = serde_json::from_str(&ok_query_response("")).unwrap();
    response["schema"] = json!([]);
    response["data"] = json!([]);
    response["state"] = json!(state);
    response["next_uri"] = json!(next_uri);
    response
}

fn unauthorized_json_body() -> String {
    r#"{"error":{"code":3900,"message":"unauthorized","detail":null}}"#.to_string()
}

fn logic_error_json_body(code: u16, message: &str) -> String {
    format!(r#"{{"error":{{"code":{code},"message":"{message}","detail":null}}}}"#)
}

fn query_response_with_next_uri(value: &str, next_uri: &str) -> String {
    format!(
        r#"{{
  "id": "query-id",
  "node_id": null,
  "session_id": null,
  "session": null,
  "schema": [{{"name":"c1","type":"String"}}],
  "data": [["{value}"]],
  "state": "Running",
  "settings": null,
  "error": null,
  "warnings": null,
  "stats": {{
    "scan_progress": {{"rows":0,"bytes":0}},
    "write_progress": {{"rows":0,"bytes":0}},
    "result_progress": {{"rows":0,"bytes":0}},
    "spill_progress": {{"file_nums":0,"bytes":0}},
    "running_time_ms": 0.0,
    "total_scan": null
  }},
  "result_timeout_secs": null,
  "stats_uri": null,
  "final_uri": null,
  "next_uri": "{next_uri}",
  "kill_uri": null
}}"#
    )
}

fn build_dsn(port: u16, retry_count: u32, extra: &str) -> String {
    if extra.is_empty() {
        format!(
            "databend://127.0.0.1:{port}/default?sslmode=disable&login=disable&retry_delay_secs=0&retry_count={retry_count}"
        )
    } else {
        format!(
            "databend://127.0.0.1:{port}/default?sslmode=disable&login=disable&retry_delay_secs=0&retry_count={retry_count}&{extra}"
        )
    }
}

fn spawn_test_server(
    handler: Arc<ResponseHandler>,
) -> (u16, Arc<Mutex<Vec<RecordedRequest>>>, JoinHandle<()>) {
    spawn_test_server_with_headers(handler, vec![])
}

/// `headers` are added to every response.
fn spawn_test_server_with_headers(
    handler: Arc<ResponseHandler>,
    headers: Vec<(&'static str, &'static str)>,
) -> (u16, Arc<Mutex<Vec<RecordedRequest>>>, JoinHandle<()>) {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let port = std_listener.local_addr().unwrap().port();
    let listener = TcpListener::from_std(std_listener).unwrap();

    let requests = Arc::new(Mutex::new(Vec::<RecordedRequest>::new()));
    let requests_for_task = Arc::clone(&requests);
    let handle = tokio::spawn(async move {
        let mut idx = 0usize;
        while let Ok((mut stream, _)) = listener.accept().await {
            let req = match read_request(&mut stream).await {
                Ok(req) => req,
                Err(_) => continue,
            };
            requests_for_task.lock().unwrap().push(req.clone());
            let (status, content_type, body) = handler(idx, &req);
            idx += 1;
            let _ = write_response(&mut stream, status, content_type, &body, &headers).await;
        }
    });

    (port, requests, handle)
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

async fn read_request(stream: &mut TcpStream) -> io::Result<RecordedRequest> {
    let mut buf = Vec::<u8>::new();
    let mut chunk = [0u8; 1024];

    let header_end = loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before request headers",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request headers too large",
            ));
        }
    };

    let headers_end = header_end + 4;
    let headers_bytes = &buf[..header_end];
    let headers_str = std::str::from_utf8(headers_bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid request headers"))?;

    let mut lines = headers_str.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request line"))?;
    let mut request_line_parts = request_line.split_whitespace();
    let method = request_line_parts.next().unwrap_or_default().to_string();
    let path = request_line_parts.next().unwrap_or_default().to_string();

    let mut content_length = 0usize;
    let mut chunked = false;
    let mut authorization = None::<String>;
    let mut accept = None;
    let mut query_id = None;
    let mut query_attempt = None;

    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let value = v.trim().to_string();
        if key == "content-length" {
            content_length = value.parse::<usize>().unwrap_or(0);
        }
        if key == "transfer-encoding" && value.eq_ignore_ascii_case("chunked") {
            chunked = true;
        }
        if key == "authorization" {
            authorization = Some(value);
        } else if key == "accept" {
            accept = Some(value);
        } else if key == "x-databend-query-id" {
            query_id = Some(value);
        } else if key == "x-databend-query-attempt" {
            assert!(query_attempt.replace(value).is_none());
        }
    }

    let already_read_body = buf.len().saturating_sub(headers_end);
    if chunked {
        // Read up to the last chunk, so the response is not cut off by a
        // reset for unread data.
        let mut body = buf[headers_end..].to_vec();
        while !body.ends_with(b"0\r\n\r\n") {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
        }
    } else if content_length > already_read_body {
        let mut remaining = vec![0u8; content_length - already_read_body];
        stream.read_exact(&mut remaining).await?;
    }

    Ok(RecordedRequest {
        method,
        path,
        authorization,
        accept,
        query_id,
        query_attempt,
    })
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        503 => "Service Unavailable",
        _ => "Unknown",
    };
    let body_bytes = body.as_bytes();
    let extra: String = headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
        body_bytes.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body_bytes).await?;
    stream.shutdown().await
}

fn create_temp_token_file(initial_token: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "databend-client-retry-token-{}-{}.txt",
        std::process::id(),
        Uuid::new_v4()
    ));
    std::fs::write(&path, initial_token).unwrap();
    path
}

fn password_change_dsn(port: u16) -> String {
    let mut dsn = url::Url::parse(&build_dsn(port, 1, "")).unwrap();
    dsn.set_username("alice").unwrap();
    dsn.set_password(Some("old")).unwrap();
    dsn.into()
}

fn assert_basic_password(request: &RecordedRequest, expected: &str) {
    let credentials = BASE64_STANDARD.encode(format!("alice:{expected}"));
    assert_eq!(request.authorization, Some(format!("Basic {credentials}")));
}

#[tokio::test]
async fn password_change_updates_auth_before_final_and_next_query() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| {
        let (method, path, password, body) = match idx {
            0 => (
                "POST",
                "/v1/query",
                "old",
                password_change_response("Succeeded", Some("/v1/query/query-id/final")).to_string(),
            ),
            1 => (
                "GET",
                "/v1/query/query-id/final",
                "new",
                password_change_response("Succeeded", None).to_string(),
            ),
            2 => ("POST", "/v1/query", "new", ok_query_response("1")),
            _ => panic!("unexpected request index: {idx}"),
        };
        assert_eq!(req.method, method);
        assert_eq!(req.path, path);
        assert_eq!(
            req.query_attempt.as_deref(),
            (method == "POST").then_some("0")
        );
        assert_basic_password(req, password);
        (200, "application/json", body)
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();

    let mut pages = client
        .start_query("ALTER USER USER() IDENTIFIED BY 'new'", true, None)
        .await
        .unwrap();
    while let Some(page) = pages.next().await {
        page.unwrap();
    }
    client.query_all("SELECT 1", None).await.unwrap();
    assert_eq!(requests.lock().unwrap().len(), 3);
    server.abort();
}

#[tokio::test]
async fn password_change_poll_retries_with_new_password_after_401() {
    let poll_uri = "/v1/query/query-id/page/1";
    let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
        let (method, path, password, status, body) = match idx {
            0 => (
                "POST",
                "/v1/query",
                "old",
                200,
                password_change_response("Running", Some(poll_uri)).to_string(),
            ),
            1 => ("GET", poll_uri, "old", 401, unauthorized_json_body()),
            2 => (
                "GET",
                poll_uri,
                "new",
                200,
                password_change_response("Succeeded", None).to_string(),
            ),
            3 => ("POST", "/v1/query", "new", 200, ok_query_response("1")),
            _ => panic!("unexpected request index: {idx}"),
        };
        assert_eq!(req.method, method);
        assert_eq!(req.path, path);
        assert_basic_password(req, password);
        assert_eq!(
            req.query_attempt.as_deref(),
            Some(if idx == 2 { "1" } else { "0" })
        );
        (status, "application/json", body)
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();

    let mut pages = client
        .start_query("ALTER USER 'alice' IDENTIFIED BY 'new'", false, None)
        .await
        .unwrap();
    // Even the same target password is rejected before sending a second ALTER.
    let overlap = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await;
    assert!(
        matches!(overlap.as_ref().map_err(Error::kind), Err(ErrorKind::BadArgument(message)) if message.contains("already in progress"))
    );
    assert_eq!(requests.lock().unwrap().len(), 1);

    while let Some(page) = pages.next().await {
        page.unwrap();
    }
    client.query_all("SELECT 1", None).await.unwrap();
    assert_eq!(requests.lock().unwrap().len(), 4);
    server.abort();
}

#[tokio::test]
async fn a_failed_password_change_poll_counts_both_sends() {
    let poll_uri = "/v1/query/query-id/page/1";
    let handler: Arc<ResponseHandler> = Arc::new(move |idx, _| match idx {
        0 => (
            200,
            "application/json",
            password_change_response("Running", Some(poll_uri)).to_string(),
        ),
        // The old password is rejected, and the poll with the new one fails.
        1 => (401, "application/json", unauthorized_json_body()),
        _ => (
            500,
            "application/json",
            r#"{"error":{"code":1001,"message":"boom"}}"#.to_string(),
        ),
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();
    let err = client
        .query_all("ALTER USER 'alice' IDENTIFIED BY 'new'", None)
        .await
        .err()
        .unwrap();
    assert_eq!(requests.lock().unwrap().len(), 3);
    assert_eq!(err.attempts(), 2, "{err}");
    server.abort();
}

#[tokio::test]
async fn password_change_failure_and_other_user_keep_old_credentials() {
    let poll_uri = "/v1/query/query-id/page/1";
    let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
        assert_basic_password(req, if idx < 4 { "old" } else { "new" });
        let body = match idx {
            0 => password_change_response("Running", Some(poll_uri)).to_string(),
            1 => {
                assert_eq!(req.path, poll_uri);
                let mut response = password_change_response("Failed", None);
                response["error"] = json!({"code": 1006, "message": "password rejected"});
                // A malformed routing field must not hide the rejection.
                response["node_id"] = json!("bad\nnode");
                response.to_string()
            }
            2 | 3 => password_change_response("Succeeded", None).to_string(),
            4 => ok_query_response("1"),
            _ => panic!("unexpected request index: {idx}"),
        };
        (200, "application/json", body)
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();

    let result = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'bad'", None)
        .await;
    assert!(matches!(
        result.as_ref().map_err(Error::kind),
        Err(ErrorKind::QueryFailed(_))
    ));
    client
        .query_all("ALTER USER bob IDENTIFIED BY 'new'", None)
        .await
        .unwrap();
    client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .unwrap();
    client.query_all("SELECT 1", None).await.unwrap();
    assert_eq!(requests.lock().unwrap().len(), 5);
    server.abort();
}

#[tokio::test]
async fn confirmed_password_change_survives_invalid_routing_field() {
    let poll_uri = "/v1/query/query-id/page/1";
    for on_first_page in [true, false] {
        let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
            let mut succeeded = password_change_response("Succeeded", None);
            succeeded["node_id"] = json!("bad\nnode");
            let (password, body) = match (on_first_page, idx) {
                (true, 0) => ("old", succeeded),
                (false, 0) => ("old", password_change_response("Running", Some(poll_uri))),
                (false, 1) => ("old", succeeded),
                _ => return (200, "application/json", ok_query_response("1")),
            };
            assert_basic_password(req, password);
            (200, "application/json", body.to_string())
        });
        let (port, requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&password_change_dsn(port), None)
            .await
            .unwrap();
        let result = client
            .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
            .await;
        let err = result.err().unwrap();
        assert!(matches!(err.kind(), ErrorKind::Protocol { .. }), "{err:?}");
        // The change was confirmed, so the next statement uses the new password.
        client.query_all("SELECT 1", None).await.unwrap();
        let requests = requests.lock().unwrap();
        assert_basic_password(requests.last().unwrap(), "new");
        drop(requests);
        server.abort();
    }
}

fn query_response(node_id: Option<&str>, session: Value, next_uri: Option<&str>) -> Value {
    let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
    response["node_id"] = json!(node_id);
    response["session"] = session;
    response["next_uri"] = json!(next_uri);
    if next_uri.is_some() {
        response["state"] = json!("Running");
    }
    response
}

#[tokio::test]
async fn invalid_sticky_node_never_routes_a_transaction_to_the_old_node() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, _| {
        let body = match idx {
            0 => query_response(Some("old-node"), Value::Null, None),
            1 => query_response(
                Some("bad\nnode"),
                json!({"txn_state": "Active", "need_sticky": true}),
                None,
            ),
            _ => panic!("a sticky request without a trusted node must not be sent"),
        };
        (200, "application/json", body.to_string())
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    client.query_all("SELECT 1", None).await.unwrap();
    let err = client.query_all("BEGIN", None).await.err().unwrap();
    assert!(matches!(err.kind(), ErrorKind::Protocol { .. }), "{err:?}");
    // The response ID is valid, so the error still names the query.
    assert!(err.query_id().is_some(), "{err:?}");
    let err = client.query_all("SELECT 2", None).await.err().unwrap();
    assert!(err.to_string().contains("reconnect"), "{err}");
    assert_eq!(requests.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn dropping_unconfirmed_password_change_requires_reconnect_before_another_change() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| {
        assert_eq!(idx, 0);
        assert_eq!(req.path, "/v1/query");
        assert_basic_password(req, "old");
        let response = password_change_response("Running", Some("/v1/query/query-id/page/1"));
        (200, "application/json", response.to_string())
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();

    let pages = client
        .start_query("ALTER USER USER() IDENTIFIED BY 'new'", false, None)
        .await
        .unwrap();
    drop(pages);

    let result = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'other'", None)
        .await;
    assert!(
        matches!(result.as_ref().map_err(Error::kind), Err(ErrorKind::BadArgument(message)) if message.contains("reconnect"))
    );
    assert_eq!(requests.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn cancelling_password_change_before_first_response_leaves_outcome_unknown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = APIClient::new(
        &password_change_dsn(listener.local_addr().unwrap().port()),
        None,
    )
    .await
    .unwrap();
    let submitting_client = client.clone();
    let submission = tokio::spawn(async move {
        submitting_client
            .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
            .await
    });

    // Read the submission, but leave the socket open without responding.
    let (mut stream, _) =
        tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
    assert_basic_password(&read_request(&mut stream).await.unwrap(), "old");
    submission.abort();
    assert!(matches!(submission.await, Err(error) if error.is_cancelled()));

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.query_all("ALTER USER USER() IDENTIFIED BY 'other'", None),
    )
    .await
    .unwrap();
    assert!(
        matches!(result.as_ref().map_err(Error::kind), Err(ErrorKind::BadArgument(message)) if message.contains("reconnect"))
    );
}

#[tokio::test]
async fn native_login_ignores_session_tokens_and_does_not_refresh_on_401() {
    for need_keep_alive in [false, true] {
        let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
            assert_eq!(req.method, "POST");
            assert_basic_password(req, "old");
            let (path, status, body) = match idx {
                0 => (
                    "/v1/session/login?disable_session_token=true",
                    200,
                    json!({
                        "version": "1.2.970",
                        "tokens": {
                            "session_token": "mock-session",
                            "refresh_token": "mock-refresh"
                        }
                    })
                    .to_string(),
                ),
                1 => {
                    let mut response: Value =
                        serde_json::from_str(&ok_query_response("1")).unwrap();
                    response["session"] = json!({"need_keep_alive": need_keep_alive});
                    ("/v1/query", 200, response.to_string())
                }
                2 => ("/v1/query", 401, logic_error_json_body(5101, "expired")),
                3 if need_keep_alive => ("/v1/session/logout", 200, "{}".into()),
                _ => panic!("unexpected request: {}", req.path),
            };
            assert_eq!(req.path, path);
            (status, "application/json", body)
        });
        let (port, requests, server) = spawn_test_server(handler);
        let dsn = format!(
            "databend://alice:old@127.0.0.1:{port}/default?sslmode=disable&retry_delay_secs=0"
        );
        let client = APIClient::new(&dsn, None).await.unwrap();
        assert!(client.capability().server_side_params);

        let result = client.query_all("SELECT 1", None).await.unwrap();
        assert_eq!(result.data, vec![vec![Some("1".to_string())]]);
        let result = client.query_all("SELECT 1", None).await;
        assert!(
            matches!(&result, Err(error) if error.code() == Some(5101) && error.sql_state() == "28000")
        );

        client.close().await;
        assert_eq!(
            requests.lock().unwrap().len(),
            3 + usize::from(need_keep_alive)
        );
        server.abort();
    }
}

#[tokio::test]
async fn page_attempt_resets_after_a_retry() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| {
        let page = "/v1/query/query-id/page/1";
        let next = "/v1/query/query-id/page/2";
        match idx {
            0 => (
                200,
                "application/json",
                query_response_with_next_uri("first", page),
            ),
            1 if req.path == page => (401, "application/json", unauthorized_json_body()),
            2 if req.path == page => (
                200,
                "application/json",
                query_response_with_next_uri("middle", next),
            ),
            3 if req.path == next => (200, "application/json", ok_query_response("last")),
            _ => panic!("unexpected request: {req:?}"),
        }
    });
    let (port, requests, server) = spawn_test_server(handler);
    let token_file = create_temp_token_file("test-token");
    let dsn = build_dsn(
        port,
        2,
        &format!("access_token_file={}", token_file.display()),
    );
    let client = APIClient::new(&dsn, None).await.unwrap();
    client.query_all("SELECT 1", None).await.unwrap();
    server.abort();
    std::fs::remove_file(token_file).unwrap();
    let sent = requests.lock().unwrap();
    assert_eq!(
        sent.iter()
            .map(|r| r.query_attempt.as_deref())
            .collect::<Vec<_>>(),
        [Some("0"), Some("0"), Some("1"), Some("0")]
    );
}

#[tokio::test]
async fn pagination_keeps_the_result_format_used_at_submission() {
    let page_uri = "/v1/query/query-id/page/1";
    let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
        let ((method, path), body) = match idx {
            0 => (
                ("POST", "/v1/session/login?disable_session_token=true"),
                json!({"version": "1.2.970"}).to_string(),
            ),
            1 | 3 | 5 => (
                ("POST", "/v1/query"),
                query_response_with_next_uri("first", page_uri),
            ),
            2 | 4 | 6 => (("GET", page_uri), ok_query_response("last")),
            _ => panic!("unexpected request: {req:?}"),
        };
        assert_eq!((req.method.as_str(), req.path.as_str()), (method, path));
        // Even a query that negotiated Arrow can start with a JSON response.
        (200, "application/json", body)
    });
    let (port, requests, server) = spawn_test_server(handler);
    let dsn = format!(
        "databend://127.0.0.1:{port}/default?sslmode=disable&presign=off&query_result_format=arrow"
    );
    let client = APIClient::new(&dsn, None).await.unwrap();
    assert!(client.capability().arrow_data);

    client.query_all("SELECT 1", None).await.unwrap();
    client
        .query_all_inner("PRESIGN UPLOAD @~/file.csv", true, None)
        .await
        .unwrap();
    client
        .insert_with_stage(
            "INSERT INTO t VALUES (?)",
            "@~/file.csv",
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    for (req, expect_arrow) in requests[1..]
        .iter()
        .zip([true, true, false, false, false, false])
    {
        assert_eq!(
            req.accept.as_deref() == Some("application/vnd.apache.arrow.stream"),
            expect_arrow,
            "{req:?}"
        );
    }
    server.abort();
}

fn gateway_error_body(kind: &str) -> String {
    format!(r#"{{"error":{{"kind":"{kind}","message":"gateway"}}}}"#)
}

#[tokio::test]
async fn opaque_503_does_not_replay_a_submission() {
    // A plain 503 may come from a proxy after the server ran the statement:
    // only a gateway that says it forwarded nothing makes a retry safe.
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/v1/query");
        if idx == 0 {
            (503, "text/plain", "service unavailable".to_string())
        } else {
            (200, "application/json", ok_query_response("42"))
        }
    });
    let (port, requests, server) = spawn_test_server(handler);

    let client = APIClient::new(&build_dsn(port, 2, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert_eq!(
        err.status_code(),
        Some(reqwest::StatusCode::SERVICE_UNAVAILABLE)
    );
    assert_eq!(requests.lock().unwrap().len(), 1);
    // The error names the submission.
    assert!(err.query_id().is_some(), "{err}");
    server.abort();
}

#[tokio::test]
async fn start_query_is_not_replayed_after_an_unknown_outcome() {
    // The gateway forwarded the first attempt, then lost the answer: the
    // submission must not run again, and a later answer cannot settle it.
    let handler: Arc<ResponseHandler> = Arc::new(|idx, _| match idx {
        0 => (
            503,
            "application/json",
            gateway_error_body("RequestInterrupted"),
        ),
        _ => (
            503,
            "application/json",
            gateway_error_body("NoAvailableInstance"),
        ),
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 3, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08007", "{err}");
    assert!(
        err.is_outcome_unknown() && !err.is_connect_failed(),
        "{err}"
    );
    assert!(err.query_id().is_some(), "{err}");
    assert_eq!(requests.lock().unwrap().len(), 1);
    server.abort();

    // Never forwarded: retried, and still safe to retry at the end.
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        (
            503,
            "application/json",
            gateway_error_body("NoAvailableInstance"),
        )
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 2, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08001", "{err}");
    assert!(err.is_connect_failed(), "{err}");
    assert_eq!(requests.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn start_query_is_not_replayed_after_the_connection_drops() {
    // Each attempt is read in full, then closed without an answer: the first
    // one may have run, so the native transport must not send it again.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let attempts = Arc::new(Mutex::new(0usize));
    let seen = attempts.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            if read_request(&mut stream).await.is_ok() {
                *seen.lock().unwrap() += 1;
            }
        }
    });
    let client = APIClient::new(&build_dsn(port, 3, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    assert_eq!(*attempts.lock().unwrap(), 1);
    server.abort();
}

#[tokio::test]
async fn unforwarded_attempt_then_refused_connection_is_safe_to_retry() {
    // The gateway forwarded nothing, then the next connection is refused:
    // neither attempt ran.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_request(&mut stream).await.unwrap();
        let body = gateway_error_body("NoAvailableInstance");
        write_response(&mut stream, 503, "application/json", &body, &[])
            .await
            .unwrap();
        // Dropping the listener refuses the retry.
    });
    let client = APIClient::new(&build_dsn(port, 2, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08001", "{err}");
    server.await.unwrap();
}

#[tokio::test]
async fn password_change_guard_follows_the_submission_outcome() {
    // The server reports an unknown outcome: another change must wait.
    let handler: Arc<ResponseHandler> = Arc::new(|idx, _| {
        assert_eq!(idx, 0);
        let mut response = password_change_response("Failed", None);
        response["error"] =
            json!({"code": 1136, "message": "outcome unknown", "sql_state": "08007"});
        (200, "application/json", response.to_string())
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();
    let err = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .err()
        .unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    let err = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'other'", None)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("reconnect"), "{err}");
    assert_eq!(requests.lock().unwrap().len(), 1);
    server.abort();

    // The gateway forwarded nothing: the next change may proceed.
    let handler: Arc<ResponseHandler> = Arc::new(|idx, _| match idx {
        0 => (
            503,
            "application/json",
            gateway_error_body("NoAvailableInstance"),
        ),
        _ => (
            200,
            "application/json",
            password_change_response("Succeeded", None).to_string(),
        ),
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();
    let err = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08001", "{err}");
    client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .unwrap();
    assert_eq!(requests.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn malformed_password_change_response_names_the_query() {
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let response = password_change_response("Running", None);
        (200, "application/json", response.to_string())
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();
    let err = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .err()
        .unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    assert_eq!(err.query_id(), Some("query-id"), "{err}");
    server.abort();
}

#[tokio::test]
async fn only_gateway_kinds_prove_a_submission_did_not_run() {
    for body in [
        // Forwarded, whatever SQLSTATE the body claims.
        r#"{"error":{"kind":"RequestInterrupted","message":"m","sql_state":"08001"}}"#,
        // A SQLSTATE alone does not say who did not run it.
        r#"{"error":{"code":1001,"message":"m","sql_state":"08001"}}"#,
    ] {
        let handler: Arc<ResponseHandler> =
            Arc::new(move |_, _| (503, "application/json", body.to_string()));
        let (port, requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&build_dsn(port, 3, ""), None).await.unwrap();
        let err = client
            .query_all("INSERT INTO t VALUES (1)", None)
            .await
            .err()
            .unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1, "{body}: {err}");
        server.abort();
    }
}

#[tokio::test]
async fn truncated_401_still_rejects_a_password_change() {
    // A 401 whose body is cut short: the status alone proves the rejection.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let posts = Arc::new(Mutex::new(0usize));
    let seen = posts.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            if read_request(&mut stream).await.is_err() {
                continue;
            }
            let first = {
                let mut posts = seen.lock().unwrap();
                *posts += 1;
                *posts == 1
            };
            if first {
                let head = "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"error\"";
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.shutdown().await;
            } else {
                let body = password_change_response("Succeeded", None).to_string();
                let _ = write_response(&mut stream, 200, "application/json", &body, &[]).await;
            }
        }
    });
    let client = APIClient::new(&password_change_dsn(port), None)
        .await
        .unwrap();
    let err = client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .err()
        .unwrap();
    assert!(!err.is_outcome_unknown(), "{err}");
    assert_eq!(err.sql_state(), "28000", "{err}");
    // The connection is not locked against another change.
    client
        .query_all("ALTER USER USER() IDENTIFIED BY 'new'", None)
        .await
        .unwrap();
    assert_eq!(*posts.lock().unwrap(), 2);
    server.abort();
}

#[tokio::test]
async fn unusable_server_ids_fall_back_to_the_submitted_id() {
    for id in ["bad\nid", ""] {
        let handler: Arc<ResponseHandler> = Arc::new(move |_, _| {
            let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
            response["id"] = json!(id);
            if id.is_empty() {
                response["state"] = json!("Failed");
                response["error"] = json!({"code": 1025, "message": "Unknown table"});
            }
            (200, "application/json", response.to_string())
        });
        let (port, requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
        let err = client.query_all("SELECT 1", None).await.err().unwrap();
        let submitted = requests.lock().unwrap()[0].query_id.clone();
        assert!(submitted.is_some());
        assert_eq!(err.query_id(), submitted.as_deref(), "{id:?}: {err}");
        server.abort();
    }
    // An empty ID on a running first page is not published or followed.
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
        response["id"] = json!("");
        response["state"] = json!("Running");
        response["next_uri"] = json!("/v1/query/x/page/1");
        (200, "application/json", response.to_string())
    });
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client.query_all("SELECT 1", None).await.err().unwrap();
    let requests = requests.lock().unwrap().clone();
    assert_eq!(err.sql_state(), "08P01", "{err}");
    assert_eq!(err.query_id(), requests[0].query_id.as_deref(), "{err}");
    assert!(
        requests.iter().all(|r| !r.path.contains("/page/")),
        "{requests:?}"
    );
    assert_ne!(client.last_query_id().as_deref(), Some(""));
    server.abort();
    // A usable server ID still wins.
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
        response["state"] = json!("Failed");
        response["error"] = json!({"code": 1025, "message": "Unknown table"});
        (200, "application/json", response.to_string())
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client.query_all("SELECT 1", None).await.err().unwrap();
    assert_eq!(err.query_id(), Some("query-id"), "{err}");
    server.abort();
}

#[tokio::test]
async fn a_failed_page_leaves_the_accepted_statement_unknown() {
    let unavailable = r#"{"error":{"kind":"NoAvailableInstance","message":"busy"}}"#;
    let handler: Arc<ResponseHandler> = Arc::new(move |idx, _| {
        if idx == 0 {
            let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
            response["id"] = json!("server-q");
            response["state"] = json!("Running");
            response["next_uri"] = json!("/v1/query/server-q/page/1");
            (200, "application/json", response.to_string())
        } else {
            (503, "application/json", unavailable.to_string())
        }
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    assert_eq!(err.query_id(), Some("server-q"), "{err}");
    server.abort();
    // The same answer to the submission itself proves it did not run.
    let handler: Arc<ResponseHandler> =
        Arc::new(move |_, _| (503, "application/json", unavailable.to_string()));
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client
        .query_all("INSERT INTO t VALUES (1)", None)
        .await
        .err()
        .unwrap();
    assert!(err.is_connect_failed(), "{err}");
    server.abort();
}

#[tokio::test]
async fn presign_result_errors_name_the_presign_query() {
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let mut response: Value = serde_json::from_str(&ok_query_response("")).unwrap();
        response["data"] = json!([]);
        (200, "application/json", response.to_string())
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, "presign=on"), None)
        .await
        .unwrap();
    let err = client
        .upload_to_stage("@~/f", Box::new(std::io::Cursor::new(vec![1])), 1)
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08P01", "{err}");
    assert_eq!(err.query_id(), Some("query-id"), "{err}");
    server.abort();
}

fn reader() -> Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin> {
    Box::new(std::io::Cursor::new(vec![1u8]))
}

#[tokio::test]
async fn loads_report_errors_like_queries() {
    let body = r#"{"error":{"code":1004,"message":"m"}}"#;
    for (gateway, code) in [(true, None), (false, Some(1004))] {
        let headers = if gateway {
            vec![("X-Databend-Query-Source", "gateway")]
        } else {
            vec![]
        };
        let handler: Arc<ResponseHandler> =
            Arc::new(move |_, _| (400, "application/json", body.to_string()));
        let (port, requests, server) = spawn_test_server_with_headers(handler, headers);
        let client = APIClient::new(&build_dsn(port, 1, "presign=off"), None)
            .await
            .unwrap();
        let query = client.query_all("SELECT 1", None).await.err().unwrap();
        let upload = client
            .upload_to_stage("@~/f", reader(), 1)
            .await
            .err()
            .unwrap();
        let load = client
            .streaming_load("INSERT INTO t VALUES", reader(), "f")
            .await
            .err()
            .unwrap();
        let sent = requests.lock().unwrap().clone();
        for (i, err) in [query, upload, load].iter().enumerate() {
            assert_eq!(err.code(), code, "{gateway}: {err}");
            assert_eq!(err.sql_state(), if gateway { "XX000" } else { "3D000" });
            if i > 0 {
                assert_eq!(err.query_id(), sent[i].query_id.as_deref(), "{err}");
            }
        }
        server.abort();
    }
}

#[tokio::test]
async fn load_body_errors_keep_the_load_id() {
    // A complete but undecodable body.
    let handler: Arc<ResponseHandler> =
        Arc::new(|_, _| (200, "application/json", "not json".to_string()));
    let (port, requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client
        .streaming_load("INSERT INTO t VALUES", reader(), "f")
        .await
        .err()
        .unwrap();
    assert_eq!(err.sql_state(), "08P01", "{err}");
    let sent = requests.lock().unwrap()[0].query_id.clone();
    assert!(sent.is_some());
    assert_eq!(err.query_id(), sent.as_deref(), "{err}");
    server.abort();

    // A body cut short.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let sent = Arc::new(Mutex::new(None));
    let seen = sent.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let Ok(request) = read_request(&mut stream).await else {
                continue;
            };
            *seen.lock().unwrap() = request.query_id;
            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"id\"";
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client
        .streaming_load("INSERT INTO t VALUES", reader(), "f")
        .await
        .err()
        .unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    let sent = sent.lock().unwrap().clone();
    assert!(sent.is_some());
    assert_eq!(err.query_id(), sent.as_deref(), "{err}");
    server.abort();
}

fn running_response(id: &str) -> String {
    let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
    response["id"] = json!(id);
    response["state"] = json!("Running");
    response["next_uri"] = json!(format!("/v1/query/{id}/page/1"));
    response.to_string()
}

#[tokio::test]
async fn a_failed_page_leaves_a_detached_kill_unknown() {
    let unavailable = r#"{"error":{"kind":"NoAvailableInstance","message":"busy"}}"#;
    for accepted in [true, false] {
        let handler: Arc<ResponseHandler> = Arc::new(move |idx, _| {
            if accepted && idx == 0 {
                (200, "application/json", running_response("kill-q"))
            } else {
                (503, "application/json", unavailable.to_string())
            }
        });
        let (port, _requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
        let err = client.kill_query("external-q").await.err().unwrap();
        // Only a failed submission proves the kill did not run.
        assert_eq!(err.is_connect_failed(), !accepted, "{err}");
        assert_eq!(err.is_outcome_unknown(), accepted, "{err}");
        assert_eq!(err.query_id(), Some("external-q"), "{err}");
        assert!(matches!(err.request_kind(), Some(RequestKind::QueryKill)));
        server.abort();
    }
}

#[tokio::test]
async fn kill_and_login_errors_honor_the_gateway_header() {
    let body = r#"{"error":{"code":1004,"message":"m"}}"#;
    for (gateway, code, state) in [(true, None, "XX000"), (false, Some(1004), "3D000")] {
        let headers = if gateway {
            vec![("X-Databend-Query-Source", "gateway")]
        } else {
            vec![]
        };
        // A native kill of an owned query.
        let handler: Arc<ResponseHandler> = Arc::new(move |_, request| {
            if request.path.ends_with("/kill") {
                (400, "application/json", body.to_string())
            } else {
                (200, "application/json", running_response("server-q"))
            }
        });
        let (port, _requests, server) = spawn_test_server_with_headers(handler, headers.clone());
        let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
        let _pages = client.start_query("SELECT 1", false, None).await.unwrap();
        let err = client.kill_query("server-q").await.err().unwrap();
        assert_eq!((err.code(), err.sql_state()), (code, state), "{err}");
        server.abort();
        // A login whose 200 response is an error.
        let handler: Arc<ResponseHandler> =
            Arc::new(move |_, _| (200, "application/json", body.to_string()));
        let (port, _requests, server) = spawn_test_server_with_headers(handler, headers);
        let dsn = format!("databend://u@127.0.0.1:{port}/default?sslmode=disable&retry_count=1");
        let err = APIClient::new(&dsn, None).await.err().unwrap();
        // A gateway login rejection has no Databend code to map.
        let state = if gateway { "28000" } else { state };
        assert_eq!((err.code(), err.sql_state()), (code, state), "{err}");
        server.abort();
    }
}

#[tokio::test]
async fn gateway_login_kind_wins_when_its_code_matches_the_http_status() {
    let body = r#"{"error":{"code":503,"kind":"NoAvailableInstance","message":"busy"}}"#;
    let handler: Arc<ResponseHandler> =
        Arc::new(move |_, _| (503, "application/json", body.into()));
    let (port, _requests, server) = spawn_test_server(handler);
    let dsn = format!("databend://u@127.0.0.1:{port}/default?sslmode=disable&retry_count=1");
    let err = APIClient::new(&dsn, None).await.err().unwrap();
    assert_eq!((err.code(), err.sql_state()), (None, "08001"), "{err}");
    assert!(matches!(err.request_kind(), Some(RequestKind::Login)));
    server.abort();
}

#[tokio::test]
async fn a_cut_kill_response_keeps_its_target() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let kills = Arc::new(Mutex::new(0usize));
    let seen = kills.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let Ok(request) = read_request(&mut stream).await else {
                continue;
            };
            if request.path.ends_with("/kill") {
                *seen.lock().unwrap() += 1;
                let head = "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"error\"";
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.shutdown().await;
            } else {
                let body = running_response("server-q");
                let _ = write_response(&mut stream, 200, "application/json", &body, &[]).await;
            }
        }
    });
    let client = APIClient::new(&build_dsn(port, 3, ""), None).await.unwrap();
    let _pages = client.start_query("SELECT 1", false, None).await.unwrap();
    let err = client.kill_query("server-q").await.err().unwrap();
    assert!(err.is_outcome_unknown(), "{err}");
    assert_eq!(err.query_id(), Some("server-q"), "{err}");
    assert!(matches!(err.request_kind(), Some(RequestKind::QueryKill)));
    assert_eq!(*kills.lock().unwrap(), 1);
    server.abort();
}

#[tokio::test]
async fn direct_page_errors_name_the_requested_query() {
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let body = r#"{"error":{"code":404,"message":"Query ID direct-q not found on node n"}}"#;
        (404, "application/json", body.to_string())
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    let err = client
        .query_page("direct-q", "/v1/query/direct-q/page/1", &None)
        .await
        .err()
        .unwrap();
    assert_eq!(
        (err.sql_state(), err.query_id()),
        ("55000", Some("direct-q"))
    );
    server.abort();
}

#[tokio::test]
async fn direct_page_connect_failure_cannot_make_the_submission_safe_to_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
    drop(listener);
    let err = client
        .query_page("direct-q", "/v1/query/direct-q/page/1", &None)
        .await
        .unwrap_err();
    assert_eq!(
        (err.sql_state(), err.query_id()),
        ("08007", Some("direct-q")),
        "{err}"
    );
    assert!(matches!(err.request_kind(), Some(RequestKind::QueryPage)));
}

#[tokio::test]
async fn a_kill_rejected_locally_names_its_target() {
    // A server too old to kill by ID.
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        (
            200,
            "application/json",
            json!({"version": "1.2.900"}).to_string(),
        )
    });
    let (port, requests, server) = spawn_test_server(handler);
    let dsn = format!("databend://127.0.0.1:{port}/default?sslmode=disable&retry_count=1");
    let client = APIClient::new(&dsn, None).await.unwrap();
    let err = client.kill_query("external-q").await.err().unwrap();
    assert_eq!(
        (err.sql_state(), err.query_id()),
        ("22023", Some("external-q"))
    );
    assert!(matches!(err.request_kind(), Some(RequestKind::QueryKill)));
    // An invalid target is not echoed.
    let err = client.kill_query("line1\nline2").await.err().unwrap();
    assert_eq!((err.sql_state(), err.query_id()), ("22023", None));
    assert!(matches!(err.request_kind(), Some(RequestKind::QueryKill)));
    assert!(!err.to_string().contains('\n'), "{err}");
    // Only the login was sent.
    assert_eq!(requests.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn errors_count_every_attempt_of_the_failed_request() {
    let unavailable = r#"{"error":{"kind":"NoAvailableInstance","message":"busy"}}"#;
    // Retried until the DSN's retry_count, the deprecated alias of max_attempts.
    for retry_count in [1u32, 3] {
        let handler: Arc<ResponseHandler> =
            Arc::new(move |_, _| (503, "application/json", unavailable.to_string()));
        let (port, requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&build_dsn(port, retry_count, ""), None)
            .await
            .unwrap();
        let err = client.query_all("SELECT 1", None).await.err().unwrap();
        assert_eq!(requests.lock().unwrap().len(), retry_count as usize);
        assert_eq!(err.attempts(), retry_count, "{err}");
        server.abort();
    }
    // A SQL error and a load: sent once.
    let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
        let body = r#"{"error":{"code":1025,"message":"Unknown table"}}"#;
        (400, "application/json", body.to_string())
    });
    let (port, _requests, server) = spawn_test_server(handler);
    let client = APIClient::new(&build_dsn(port, 3, ""), None).await.unwrap();
    let err = client.query_all("SELECT 1", None).await.err().unwrap();
    assert_eq!(err.attempts(), 1, "{err}");
    let err = client
        .streaming_load("INSERT INTO t VALUES", reader(), "f")
        .await
        .err()
        .unwrap();
    assert_eq!(err.attempts(), 1, "{err}");
    // Nothing sent.
    let err = client.kill_query("").await.err().unwrap();
    assert_eq!(err.attempts(), 0, "{err}");
    server.abort();
}

#[tokio::test]
async fn request_errors_name_their_stage() {
    let page = "/v1/query/server-q/page/1";
    // (first response, page response, expected text)
    let unavailable = r#"{"error":{"kind":"NoAvailableInstance","message":"busy"}}"#;
    let failed = {
        let mut response: Value = serde_json::from_str(&ok_query_response("1")).unwrap();
        response["id"] = json!("server-q");
        response["state"] = json!("Failed");
        response["error"] = json!({"code": 1025, "message": "Unknown table"});
        response.to_string()
    };
    let cases: Vec<(u16, String, u16, String, &str)> = vec![
        (
            503,
            unavailable.to_string(),
            0,
            String::new(),
            "]: HttpError(submit): (503",
        ),
        (
            200,
            running_response("server-q"),
            200,
            "not json".into(),
            "]: ProtocolError(fetch): ",
        ),
        // A query's own error has no stage, wherever it arrives.
        (
            200,
            running_response("server-q"),
            200,
            failed.clone(),
            "]: QueryFailed: [1025]",
        ),
        (200, failed, 0, String::new(), "]: QueryFailed: [1025]"),
    ];
    for (first_status, first, page_status, page_body, expected) in cases {
        let handler: Arc<ResponseHandler> = Arc::new(move |_, req| {
            if req.path == page {
                (page_status, "application/json", page_body.clone())
            } else {
                (first_status, "application/json", first.clone())
            }
        });
        let (port, _requests, server) = spawn_test_server(handler);
        let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
        let err = client.query_all("SELECT 1", None).await.err().unwrap();
        assert!(err.to_string().contains(expected), "{expected}: {err}");
        server.abort();
    }
}

#[tokio::test]
async fn gateway_codes_in_http_errors_are_not_databend_codes() {
    for (gateway, code, state) in [(true, None, "XX000"), (false, Some(1004), "3D000")] {
        let handler: Arc<ResponseHandler> = Arc::new(|_, _| {
            (
                400,
                "application/json",
                logic_error_json_body(1004, "Syntax error"),
            )
        });
        let (port, _requests, server) = spawn_test_server_with_headers(
            handler,
            if gateway {
                vec![("X-Databend-Query-Source", "gateway")]
            } else {
                vec![]
            },
        );
        let client = APIClient::new(&build_dsn(port, 1, ""), None).await.unwrap();
        let err = client
            .query_all("CREATE WAREHOUSE w", None)
            .await
            .err()
            .unwrap();
        assert_eq!((err.code(), err.sql_state()), (code, state), "{err}");
        server.abort();
    }
}

#[tokio::test]
async fn retry_401_with_access_token_file_reload_then_success() {
    let token_file = create_temp_token_file("old-token");
    let token_file_for_server = token_file.clone();

    let handler: Arc<ResponseHandler> = Arc::new(move |idx, req| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/v1/query");
        if idx == 0 {
            assert_eq!(
                req.authorization.as_deref(),
                Some("Bearer old-token"),
                "first request should use token before reload"
            );
            std::fs::write(&token_file_for_server, "new-token").unwrap();
            (401, "application/json", unauthorized_json_body())
        } else {
            assert_eq!(
                req.authorization.as_deref(),
                Some("Bearer new-token"),
                "second request should use reloaded token file value"
            );
            (200, "application/json", ok_query_response("reloaded"))
        }
    });
    let (port, requests, server) = spawn_test_server(handler);

    let dsn = build_dsn(
        port,
        3,
        &format!("access_token_file={}", token_file.to_string_lossy()),
    );
    let client = APIClient::new(&dsn, None).await.unwrap();
    let result = client.query_all("select 'reloaded'", None).await.unwrap();

    assert_eq!(result.data, vec![vec![Some("reloaded".to_string())]]);
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].query_id.as_deref().is_some_and(|id| !id.is_empty()));
    assert_eq!(sent[0].query_id, sent[1].query_id);
    for request in sent.iter() {
        assert_eq!(request.query_attempt.as_deref(), Some("0"));
    }

    server.abort();
    let _ = std::fs::remove_file(&token_file);
}

#[tokio::test]
async fn retry_401_auth_reload_stops_at_max_retries() {
    let token_file = create_temp_token_file("still-invalid-token");
    let handler: Arc<ResponseHandler> = Arc::new(|_idx, req| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/v1/query");
        (401, "application/json", unauthorized_json_body())
    });
    let (port, requests, server) = spawn_test_server(handler);

    let retry_count = 3u32;
    let dsn = build_dsn(
        port,
        retry_count,
        &format!("access_token_file={}", token_file.to_string_lossy()),
    );
    let client = APIClient::new(&dsn, None).await.unwrap();
    let err = match client.query_all("select 1", None).await {
        Ok(_) => panic!("expected unauthorized error"),
        Err(err) => err,
    };

    assert_eq!(err.code(), Some(3900), "{err}");
    assert_eq!(err.sql_state(), "28000", "{err}");
    assert_eq!(requests.lock().unwrap().len(), retry_count as usize);
    assert_eq!(err.attempts(), retry_count, "{err}");

    server.abort();
    let _ = std::fs::remove_file(&token_file);
}

#[tokio::test]
async fn start_query_404_keeps_logic_error() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| {
        assert_eq!(idx, 0);
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/v1/query");
        (
            404,
            "application/json",
            logic_error_json_body(2001, "route /v1/query not found"),
        )
    });
    let (port, _requests, server) = spawn_test_server(handler);

    let dsn = build_dsn(port, 2, "");
    let client = APIClient::new(&dsn, None).await.unwrap();
    let err = match client.query_all("select 1", None).await {
        Ok(_) => panic!("expected logic error"),
        Err(err) => err,
    };
    assert_eq!(err.status_code(), Some(reqwest::StatusCode::NOT_FOUND));
    assert_eq!(err.code(), Some(2001), "{err}");
    assert_eq!(
        err.server_error().map(|ec| ec.message.as_str()),
        Some("route /v1/query not found")
    );

    server.abort();
}

#[tokio::test]
async fn query_page_404_maps_to_query_not_found() {
    let handler: Arc<ResponseHandler> = Arc::new(|idx, req| match idx {
        0 => {
            assert_eq!(req.method, "POST");
            assert_eq!(req.path, "/v1/query");
            (
                200,
                "application/json",
                query_response_with_next_uri("first-page", "/v1/query/page/1"),
            )
        }
        1 => {
            assert_eq!(req.method, "GET");
            assert_eq!(req.path, "/v1/query/page/1");
            (
                404,
                "application/json",
                logic_error_json_body(1003, "query no longer exists"),
            )
        }
        _ => panic!("unexpected request index: {idx}"),
    });
    let (port, _requests, server) = spawn_test_server(handler);

    let dsn = build_dsn(port, 2, "");
    let client = APIClient::new(&dsn, None).await.unwrap();
    let err = match client.query_all("select 1", None).await {
        Ok(_) => panic!("expected QueryNotFound"),
        Err(err) => err,
    };
    assert_eq!(err.sql_state(), "55000", "{err}");
    assert!(err.to_string().contains("query no longer exists"), "{err}");
    assert_eq!(err.query_id(), Some("query-id"), "{err}");

    server.abort();
}
