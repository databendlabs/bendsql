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

//! `kill_query` routing: session-bound `/kill` for this connection's queries,
//! detached `KILL QUERY` SQL for everything else.

use super::*;

fn running_reply(id: &str) -> Value {
    let mut reply = query_reply();
    reply["id"] = json!(id);
    reply["node_id"] = json!("n1");
    reply["state"] = json!("Running");
    reply["next_uri"] = json!(format!("/v1/query/{id}/page/1"));
    reply
}

fn kill_statement_reply(error: Option<Value>) -> Value {
    let mut reply = query_reply();
    reply["id"] = json!("k1");
    reply["data"] = json!([]);
    reply["schema"] = json!([]);
    // Must not leak into the connection's session.
    reply["session"] = json!({"database": "other", "txn_state": "AutoCommit"});
    match error {
        Some(error) => {
            reply["state"] = json!("Failed");
            reply["error"] = error;
            reply["next_uri"] = Value::Null;
        }
        None => reply["next_uri"] = json!("/v1/query/k1/final"),
    }
    reply
}

fn ok_reply() -> MockReply {
    MockReply::json(json!({}))
}

fn not_found_reply(request: &MockRequest) -> MockReply {
    let id = &request.headers["x-databend-query-id"];
    let mut reply = MockReply::json(
        json!({"error": {"code": 404, "message": format!("Query ID {id} not found on node n1")}}),
    );
    reply.status = 404;
    reply
}

fn query_failed_code(error: &Error) -> Option<u16> {
    match error.kind() {
        ErrorKind::QueryFailed(code) => code.code,
        _ => None,
    }
}

fn requests(server: &MockServer) -> Vec<(String, String)> {
    server
        .requests
        .lock()
        .iter()
        .map(|r| (r.method.clone(), r.path.clone()))
        .collect()
}

#[tokio::test]
async fn owned_query_is_killed_through_its_session_on_its_node() {
    for cloud in [false, true] {
        let server = MockServer::new(|request| match request.path.as_str() {
            "/v1/query" => MockReply::json(running_reply("q1")),
            "/v1/query/q1/kill" => ok_reply(),
            path => panic!("unexpected {path}"),
        })
        .await;
        let client = query_id_client(&server, cloud).await;
        let pages = client.start_query("SELECT 1", false, None).await.unwrap();
        client.kill_query("q1").await.unwrap();

        let recorded = server.requests.lock();
        assert_eq!(recorded.len(), 2, "no KILL statement is submitted");
        assert_eq!(
            (recorded[1].method.as_str(), recorded[1].path.as_str()),
            ("POST", "/v1/query/q1/kill")
        );
        assert_eq!(recorded[1].headers["x-databend-sticky-node"], "n1");
        drop(recorded);
        drop(pages);
    }
}

#[tokio::test]
async fn kill_retries_after_the_submission_is_dropped_before_registration() {
    for cloud in [false, true] {
        let kills = AtomicUsize::new(0);
        let server = MockServer::with_query_gate(
            move |request| match request.path.as_str() {
                "/v1/query" => {
                    MockReply::json(running_reply(&request.headers["x-databend-query-id"]))
                }
                path if path.ends_with("/kill") => {
                    // Simulate registration between the first and second attempts.
                    if kills.fetch_add(1, Ordering::SeqCst) == 0 {
                        not_found_reply(request)
                    } else {
                        ok_reply()
                    }
                }
                path => panic!("unexpected {path}"),
            },
            Some(Arc::new(Notify::new())),
        )
        .await;
        let client = query_id_client(&server, cloud).await;
        let (query, sent_id) = pending_submission(&server, &client).await;
        // Ctrl-C drops the query future before calling kill_query.
        query.abort();
        assert!(query.await.is_err_and(|e| e.is_cancelled()));
        assert_eq!(client.last_query_id().as_deref(), Some(sent_id.as_str()));

        client.kill_query(&sent_id).await.unwrap();
        let expected = ("POST".to_string(), format!("/v1/query/{sent_id}/kill"));
        assert_eq!(requests(&server)[1..], [expected.clone(), expected]);
    }
}

#[tokio::test]
async fn other_query_is_killed_by_detached_sql() {
    for cloud in [false, true] {
        let server = MockServer::new(|request| match request.path.as_str() {
            "/v1/query" => MockReply::json(kill_statement_reply(None)),
            "/v1/query/k1/final" => ok_reply(),
            path => panic!("unexpected {path}"),
        })
        .await;
        let client = query_id_client(&server, cloud).await;
        {
            let mut state = client.session_state.lock();
            state.txn_state = Some(TXN_STATE_ACTIVE.into());
            state.need_sticky = Some(true);
            state.role = Some("r1".into());
            state.secondary_roles = Some(vec!["r2".into()]);
            state.set_database("db1");
        }
        client.set_last_node_id("txn-node".into());
        client.set_last_query_id(Some("previous-query".into()));
        let route_hint = client.route_hint.current();

        client.kill_query(r"it's\x").await.unwrap();

        let recorded = server.requests.lock();
        assert_eq!(recorded.len(), 2);
        let body: Value = serde_json::from_slice(&recorded[0].body).unwrap();
        assert_eq!(body["sql"], r"KILL QUERY 'it''s\\x'");
        // Only roles travel; never the transaction or the sticky node.
        assert_eq!(
            body["session"],
            json!({"role": "r1", "secondary_roles": ["r2"]})
        );
        assert!(!recorded[0].headers.contains_key("x-databend-sticky-node"));
        assert_eq!(recorded[0].headers["x-databend-route-hint"], route_hint);
        assert_ne!(recorded[0].headers["x-databend-query-id"], "previous-query");
        assert_eq!(recorded[1].path, "/v1/query/k1/final");
        drop(recorded);

        assert_eq!(client.last_query_id().as_deref(), Some("previous-query"));
        assert_eq!(client.route_hint.current(), route_hint);
        assert_eq!(client.last_node_id().as_deref(), Some("txn-node"));
        let state = client.session_state();
        assert_eq!(state.txn_state.as_deref(), Some(TXN_STATE_ACTIVE));
        assert_eq!(state.database.as_deref(), Some("db1"));
    }
}

#[tokio::test]
async fn detached_kill_returns_server_error_codes() {
    for code in [1053, 1063] {
        let server = MockServer::new(move |_| {
            MockReply::json(kill_statement_reply(Some(
                json!({"code": code, "message": "denied"}),
            )))
        })
        .await;
        let client = query_id_client(&server, false).await;
        let err = client.kill_query("other").await.unwrap_err();
        assert_eq!(query_failed_code(&err), Some(code), "{err:?}");
        assert!(format!("{err}").contains("other"), "{err}");
        assert_eq!(requests(&server).len(), 1);
    }
}

#[tokio::test]
async fn detached_kill_errors_redact_an_echoed_target_id() {
    let server = MockServer::new(|_| {
        MockReply::json(kill_statement_reply(Some(
            json!({"code": 1053, "message": "denied"}),
        )))
    })
    .await;
    let client = query_id_client(&server, true).await;
    let err = client.kill_query(TOKEN).await.unwrap_err();
    assert_eq!(err.query_id(), Some("**REDACTED**"), "{err}");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains(TOKEN), "{text}");
    }
    // The statement still names the real target.
    let body: Value = serde_json::from_slice(&server.requests.lock()[0].body).unwrap();
    assert_eq!(body["sql"], format!("KILL QUERY '{TOKEN}'"));
}

#[tokio::test]
async fn finished_query_is_no_longer_killed_through_its_session() {
    let server = MockServer::new(|request| {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        if body["sql"] == "SELECT 1" {
            let mut reply = running_reply("q1");
            reply["state"] = json!("Succeeded");
            reply["next_uri"] = Value::Null;
            MockReply::json(reply)
        } else {
            MockReply::json(kill_statement_reply(Some(
                json!({"code": 1053, "message": "not found"}),
            )))
        }
    })
    .await;
    let client = query_id_client(&server, false).await;
    client.query_all("SELECT 1", None).await.unwrap();
    assert!(client.kill_query("q1").await.is_err());
    let recorded = server.requests.lock();
    assert_eq!(recorded.len(), 2);
    let body: Value = serde_json::from_slice(&recorded[1].body).unwrap();
    assert_eq!(body["sql"], "KILL QUERY 'q1'");
}

#[tokio::test]
async fn dropped_result_stays_owned_and_fully_read_one_is_forgotten() {
    let server =
        MockServer::new(
            |request| match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/v1/query") => {
                    let body: Value = serde_json::from_slice(&request.body).unwrap();
                    if body["sql"].as_str().unwrap().starts_with("KILL") {
                        MockReply::json(kill_statement_reply(None))
                    } else {
                        MockReply::json(running_reply("q1"))
                    }
                }
                ("GET", "/v1/query/q1/page/1") => {
                    let mut reply = running_reply("q1");
                    reply["state"] = json!("Succeeded");
                    reply["next_uri"] = Value::Null;
                    MockReply::json(reply)
                }
                _ => ok_reply(),
            },
        )
        .await;
    let client = query_id_client(&server, false).await;

    // Dropping a result (e.g. Ctrl-C in the CLI) may leave the query running.
    drop(client.start_query("SELECT 1", false, None).await.unwrap());
    client.kill_query("q1").await.unwrap();
    assert_eq!(
        requests(&server).last().unwrap(),
        &("POST".to_string(), "/v1/query/q1/kill".to_string())
    );

    // Reading to the end proves the query finished.
    client.query_all("SELECT 1", None).await.unwrap();
    client.kill_query("q1").await.unwrap();
    let recorded = server.requests.lock();
    let kill_sql = recorded
        .iter()
        .rev()
        .find(|r| r.path == "/v1/query")
        .unwrap();
    let body: Value = serde_json::from_slice(&kill_sql.body).unwrap();
    assert_eq!(body["sql"], "KILL QUERY 'q1'");
}

#[tokio::test]
async fn detached_kill_requires_a_supporting_server_version() {
    for (version, supported) in [("1.2.960", false), ("1.2.966", true)] {
        let server = MockServer::new(|_| MockReply::json(kill_statement_reply(None))).await;
        let mut client = Arc::try_unwrap(query_id_client(&server, false).await)
            .ok()
            .unwrap();
        let version: Version = version.parse().unwrap();
        client.capability = client.capability_for(&version);
        client.server_version = Some(version);
        let result = client.kill_query("other").await;
        if supported {
            assert!(!server.requests.lock().is_empty());
        } else {
            assert!(
                matches!(result.as_ref().map_err(Error::kind), Err(ErrorKind::BadArgument(msg)) if msg.contains("v1.2.965"))
            );
            assert!(server.requests.lock().is_empty());
        }
    }
}

#[tokio::test]
async fn invalid_kill_ids_are_rejected_before_sending() {
    let server = MockServer::new(|_| panic!("request must not be sent")).await;
    let client = query_id_client(&server, false).await;
    for id in ["", "a\nb", "a\0b"] {
        let error = client.kill_query(id).await.unwrap_err();
        assert!(matches!(error.kind(), ErrorKind::BadArgument(_)), "{error}");
    }
    assert!(server.requests.lock().is_empty());
}

#[test]
fn submitted_id_is_owned_before_it_is_visible() {
    let client = APIClient::default();
    let submission = QuerySubmission::new(&client, "q".into());
    // Any reader that sees the ID must find it owned.
    assert_eq!(client.last_query_id().as_deref(), Some("q"));
    assert!(client.owned_queries.lock().kill_target("q").is_some());
    drop(submission);
    // An unsent ID is no longer visible nor owned.
    assert_eq!(client.last_query_id(), None);
    assert!(client.owned_queries.lock().kill_target("q").is_none());
}

#[tokio::test]
async fn undecodable_first_response_keeps_the_query_owned() {
    for cloud in [false, true] {
        let server = MockServer::new(|request| match request.path.as_str() {
            "/v1/query" => MockReply {
                status: 200,
                body: "not json".into(),
                headers: vec![],
            },
            path if path.ends_with("/kill") => ok_reply(),
            path => panic!("unexpected {path}"),
        })
        .await;
        let client = query_id_client(&server, cloud).await;
        assert!(client.start_query("SELECT 1", false, None).await.is_err());
        let sent_id = client.last_query_id().unwrap();

        // The server may be running the query: cancel it through its session.
        client.kill_query(&sent_id).await.unwrap();
        assert_eq!(
            requests(&server).last().unwrap(),
            &("POST".to_string(), format!("/v1/query/{sent_id}/kill"))
        );
    }
}

#[tokio::test]
async fn detached_kill_is_not_replayed_after_its_response_began() {
    for cloud in [false, true] {
        let server = MockServer::new(|_| {
            let mut reply = MockReply::json(kill_statement_reply(None));
            // The server ran the statement, but the body is cut short.
            reply.headers.push(("X-Mock-Truncate", "1".into()));
            reply
        })
        .await;
        let client = query_id_client(&server, cloud).await;
        let err = client.kill_query("other").await.unwrap_err();
        // A replay could report 1053 for a kill that already succeeded.
        assert_eq!(requests(&server).len(), 1, "cloud={cloud}: {err:?}");
        assert!(matches!(err.request_kind(), Some(RequestKind::QueryKill)));
        assert_eq!(err.query_id(), Some("other"));
        assert_eq!(err.attempts(), 1);
        assert!(!err.to_string().contains("(submit)"), "{err}");
    }
}

#[tokio::test]
async fn detached_kill_waits_for_the_status_outcome() {
    const STATS: &str = "/v1/query/k1/stats";
    for cloud in [false, true] {
        for expected in [Ok(()), Err("42501"), Err("08007"), Err("timeout")] {
            let polls = AtomicUsize::new(0);
            let server = MockServer::new(move |request| match (request.method.as_str(), request.path.as_str()) {
                ("POST", "/v1/query") => {
                    let mut body = kill_statement_reply(None);
                    body["state"] = json!("Running");
                    body["stats_uri"] = json!(STATS);
                    body["next_uri"] = json!(STATS);
                    MockReply::json(body)
                }
                ("GET", STATS) => {
                    assert_eq!(request.headers["x-databend-query-id"], "k1");
                    let i = polls.fetch_add(1, Ordering::SeqCst);
                    match expected {
                        Ok(()) if i > 0 => MockReply::json(json!({"state":"Succeeded"})),
                        Err("42501") => MockReply::json(json!({"state":"Failed", "error":{"message":"denied", "sql_state":"42501"}})),
                        Err("08007") => MockReply {
                            status: 503,
                            ..MockReply::json(json!({"error":{"kind":"NoAvailableInstance","message":"busy"}}))
                        },
                        _ => MockReply::json(json!({"state":"Running"})),
                    }
                }
                (method, "/v1/query/k1/final") => {
                    assert!(expected.is_ok(), "finalizing before KILL is done");
                    assert_eq!(method, if cloud { "GET" } else { "POST" });
                    ok_reply()
                }
                (method, path) => panic!("unexpected {method} {path}"),
            }).await;
            let mut client = Arc::try_unwrap(query_id_client(&server, cloud).await)
                .ok()
                .unwrap();
            client.max_attempts = 1;
            client.page_request_timeout = Duration::from_millis(500);
            let result = client.kill_query("target-q").await;
            let requests = requests(&server);
            assert_eq!(requests.iter().filter(|(_, p)| p == "/v1/query").count(), 1);
            match expected {
                Ok(()) => {
                    result.unwrap();
                    assert_eq!(
                        requests.as_slice(),
                        [
                            ("POST".into(), "/v1/query".into()),
                            ("GET".into(), STATS.into()),
                            ("GET".into(), STATS.into()),
                            (
                                if cloud { "GET" } else { "POST" }.into(),
                                "/v1/query/k1/final".into()
                            ),
                        ]
                    );
                }
                Err(state) => {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.sql_state(),
                        if state == "timeout" { "08007" } else { state },
                        "{error}"
                    );
                    assert_eq!(error.query_id(), Some("target-q"));
                    assert!(matches!(error.request_kind(), Some(RequestKind::QueryKill)));
                    if state == "timeout" {
                        assert!(
                            error
                                .to_string()
                                .contains("timed out waiting for KILL QUERY status"),
                            "{error}"
                        );
                    }
                    assert!(requests.len() >= 2);
                    assert!(requests[1..].iter().all(|(_, path)| path == STATS));
                }
            }
        }
    }
}

#[tokio::test]
async fn detached_kill_is_not_replayed_after_a_timeout() {
    let server = MockServer::new(|_| {
        let mut reply = MockReply::json(kill_statement_reply(None));
        // The server applies the kill, but answers after the client timeout.
        reply.headers.push(("X-Mock-Delay", "1500".into()));
        reply
    })
    .await;
    let mut client = APIClient::from_dsn(&format!(
        "databend://root:@127.0.0.1:{}/default?sslmode=disable&retry_delay_secs=0&page_request_timeout_secs=1",
        server.url.port().unwrap()
    ))
    .await
    .unwrap();
    client.build_client(None).await.unwrap();
    assert!(
        client.max_attempts > 1,
        "native retries timeouts by default"
    );
    assert!(client.kill_query("other").await.is_err());
    assert_eq!(
        requests(&server).len(),
        1,
        "a timed-out KILL must not be resent"
    );
}

#[test]
fn only_query_not_found_404s_are_recognized() {
    let query_body = r#"{"error":{"code":404,"message":"Query ID q not found on node n1"}}"#;
    for (error, expected) in [
        // Native /kill keeps the raw body.
        (Error::http_status(StatusCode::NOT_FOUND, query_body.as_bytes()), true),
        (
            Error::http_status(StatusCode::NOT_FOUND, br#"{"error":"QueryNotFound"}"#),
            true,
        ),
        (
            APIClient::default()
                .status_error(&HttpResponseData {
                    status: StatusCode::NOT_FOUND,
                    headers: HeaderMap::new(),
                    body: Bytes::from(query_body),
                    attempts: 1,
                    kind: RequestKind::QueryKill,
                }),
            true,
        ),
        // Any 404 on a page.
        (
            Error::http_status(
                StatusCode::NOT_FOUND,
                br#"{"error":{"code":404,"message":"expired"}}"#,
            )
            .with_request_kind(RequestKind::QueryPage),
            true,
        ),
        // Routing errors and anything not about the query must surface.
        (
            Error::http_status(
                StatusCode::NOT_FOUND,
                br#"{"error":{"code":404,"message":"Routing error: query q should be on server n2"}}"#,
            ),
            false,
        ),
        (Error::http_status(StatusCode::NOT_FOUND, b"Not Found"), false),
        (Error::http_status(StatusCode::BAD_REQUEST, query_body.as_bytes()), false),
    ] {
        assert_eq!(error.is_query_not_found(), expected, "{error:?}");
    }
}

#[tokio::test]
async fn cloud_org_not_found_from_an_early_kill_reaches_the_caller() {
    let gate = Arc::new(Notify::new());
    let kills = Arc::new(AtomicUsize::new(0));
    let counted = kills.clone();
    let server = MockServer::with_query_gate(
        move |request| match request.path.as_str() {
            "/v1/query" => MockReply::json(running_reply("q1")),
            path if path.ends_with("/kill") => {
                counted.fetch_add(1, Ordering::SeqCst);
                let mut reply = MockReply::json(json!({"error": "OrgNotFound"}));
                reply.status = 404;
                reply
            }
            path => panic!("unexpected {path}"),
        },
        Some(gate.clone()),
    )
    .await;
    let client = query_id_client(&server, true).await;
    let query_client = client.clone();
    let query =
        tokio::spawn(async move { query_client.start_query("SELECT 1", false, None).await });
    let sent_id = received_query_id(&server).await;
    let err = client.kill_query(&sent_id).await.unwrap_err();
    assert!(format!("{err}").contains("Organization ID"), "{err}");
    // A non-query 404 is final: no retry and nothing sent later.
    gate.notify_one();
    let pages = tokio::time::timeout(Duration::from_secs(5), query)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(kills.load(Ordering::SeqCst), 1);
    drop(pages);
}

#[tokio::test]
async fn corrupt_arrow_batch_still_records_the_server_query_id() {
    use arrow_array::Int64Array;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};

    let header = running_reply("server-id").to_string();
    let schema = Arc::new(ArrowSchema::new_with_metadata(
        vec![Field::new("n", DataType::Int64, false)],
        HashMap::from([("response_header".to_string(), header)]),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..1000))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    // Cut into the batch: the schema and its response_header stay intact.
    bytes.truncate(bytes.len() - 100);

    let client = APIClient::default();
    let submission = QuerySubmission::new(&client, "client-id".into());
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_ARROW));
    let response = HttpResponseData {
        status: StatusCode::OK,
        headers,
        body: Bytes::from(bytes),
        attempts: 1,
        kind: RequestKind::QueryStart,
    };
    let err = client
        .handle_page(response, Some("client-id"))
        .await
        .unwrap_err();
    assert!(format!("{err}").contains("arrow batch"), "{err}");
    assert_eq!(err.query_id(), Some("server-id"));
    assert_eq!(client.last_query_id().as_deref(), Some("server-id"));
    drop(submission);
    let owned = client.owned_queries.lock();
    let target = owned.kill_target("server-id").unwrap();
    assert_eq!(target.node_id.as_deref(), Some("n1"));
    assert!(!target.retry_not_found);
    assert!(owned.kill_target("client-id").is_none());
    // No result handle exists for a failed response, so it must not pin the
    // entry against eviction.
    assert_eq!(owned.is_reading("server-id"), Some(false));
}

/// Start a query whose first response is held back by `gate`.
async fn pending_submission(
    server: &MockServer,
    client: &Arc<APIClient>,
) -> (JoinHandle<Result<Pages>>, String) {
    let query_client = client.clone();
    let query =
        tokio::spawn(async move { query_client.start_query("SELECT 1", false, None).await });
    (query, received_query_id(server).await)
}

async fn wait_for_kills(kills: &AtomicUsize, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while kills.load(Ordering::SeqCst) < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("expected kill requests");
}

#[tokio::test]
async fn kill_retries_until_the_query_is_registered() {
    for cloud in [false, true] {
        let kills = Arc::new(AtomicUsize::new(0));
        let counted = kills.clone();
        let server = MockServer::with_query_gate(
            move |request| match request.path.as_str() {
                "/v1/query" => MockReply::json(running_reply("q1")),
                path if path.ends_with("/kill") => {
                    // Not registered for the first two attempts.
                    if counted.fetch_add(1, Ordering::SeqCst) < 2 {
                        not_found_reply(request)
                    } else {
                        ok_reply()
                    }
                }
                path => panic!("unexpected {path}"),
            },
            // The first response never arrives.
            Some(Arc::new(Notify::new())),
        )
        .await;
        let client = query_id_client(&server, cloud).await;
        let (query, sent_id) = pending_submission(&server, &client).await;

        client.kill_query(&sent_id).await.unwrap();
        let expected = format!("/v1/query/{sent_id}/kill");
        let kill_paths: Vec<_> = requests(&server)
            .into_iter()
            .filter(|(_, path)| path.ends_with("/kill"))
            .map(|(_, path)| path)
            .collect();
        assert_eq!(kill_paths, [expected.clone(), expected.clone(), expected]);
        query.abort();
    }
}

#[tokio::test]
async fn kill_retry_uses_the_sticky_node_from_the_first_response() {
    for cloud in [false, true] {
        let gate = Arc::new(Notify::new());
        let kills = Arc::new(AtomicUsize::new(0));
        let counted = kills.clone();
        let server = MockServer::with_query_gate(
            move |request| match request.path.as_str() {
                "/v1/query" => {
                    MockReply::json(running_reply(&request.headers["x-databend-query-id"]))
                }
                path if path.ends_with("/kill") => {
                    counted.fetch_add(1, Ordering::SeqCst);
                    if request
                        .headers
                        .get("x-databend-sticky-node")
                        .is_some_and(|node| node == "n1")
                    {
                        ok_reply()
                    } else {
                        not_found_reply(request)
                    }
                }
                path => panic!("unexpected {path}"),
            },
            Some(gate.clone()),
        )
        .await;
        let client = query_id_client(&server, cloud).await;
        let (query, sent_id) = pending_submission(&server, &client).await;

        let kill_client = client.clone();
        let kill_id = sent_id.clone();
        let kill = tokio::spawn(async move { kill_client.kill_query(&kill_id).await });
        wait_for_kills(&kills, 1).await;
        assert!(
            !kill.is_finished(),
            "kill_query waits instead of acknowledging"
        );
        gate.notify_one();
        tokio::time::timeout(Duration::from_secs(5), kill)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        let pages = query.await.unwrap().unwrap();
        {
            let requests = server.requests.lock();
            let (last, earlier) = requests[1..].split_last().unwrap();
            let path = format!("/v1/query/{sent_id}/kill");
            assert!(!earlier.is_empty());
            assert!(earlier
                .iter()
                .all(|r| r.path == path && !r.headers.contains_key("x-databend-sticky-node")));
            assert_eq!(last.path, path);
            assert_eq!(last.headers["x-databend-sticky-node"], "n1");
        }
        drop(pages);
    }
}

#[tokio::test]
async fn kill_reports_not_found_when_the_query_finishes_while_retrying() {
    let gate = Arc::new(Notify::new());
    let kills = Arc::new(AtomicUsize::new(0));
    let counted = kills.clone();
    let server = MockServer::with_query_gate(
        move |request| match request.path.as_str() {
            "/v1/query" => {
                let mut reply = query_reply();
                reply["next_uri"] = Value::Null;
                MockReply::json(reply)
            }
            path if path.ends_with("/kill") => {
                counted.fetch_add(1, Ordering::SeqCst);
                not_found_reply(request)
            }
            path => panic!("unexpected {path}"),
        },
        Some(gate.clone()),
    )
    .await;
    let client = query_id_client(&server, false).await;
    let (query, sent_id) = pending_submission(&server, &client).await;
    let kill_client = client.clone();
    let kill = tokio::spawn(async move { kill_client.kill_query(&sent_id).await });
    wait_for_kills(&kills, 1).await;
    // An actual finished response, unlike dropping the future, ends the wait.
    gate.notify_one();
    drop(query.await.unwrap().unwrap());
    let result = tokio::time::timeout(Duration::from_secs(5), kill)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err_and(|e| e.is_query_not_found()));
}

#[tokio::test]
async fn kill_gives_up_after_the_registration_wait_for_a_dropped_submission() {
    let server = MockServer::with_query_gate(
        |request| match request.path.as_str() {
            "/v1/query" => MockReply::json(running_reply("q1")),
            _ => not_found_reply(request),
        },
        Some(Arc::new(Notify::new())),
    )
    .await;
    let mut client = Arc::try_unwrap(query_id_client(&server, false).await)
        .ok()
        .unwrap();
    // Use just the slack so the test doesn't have to wait out the default.
    client.wait_time_secs = Some(0);
    let client = Arc::new(client);
    let (query, sent_id) = pending_submission(&server, &client).await;
    query.abort();
    assert!(query.await.is_err_and(|e| e.is_cancelled()));
    let start = Instant::now();
    let result = client.kill_query(&sent_id).await;
    let elapsed = start.elapsed();
    let err = result.unwrap_err();
    assert!(err.is_query_not_found());
    // Every resend of the kill counts.
    let kills = requests(&server)
        .iter()
        .filter(|(_, path)| path.ends_with("/kill"))
        .count();
    assert!(kills > 1, "{kills}");
    assert_eq!(err.attempts() as usize, kills, "{err}");
    assert!(elapsed >= KILL_REGISTRATION_SLACK - Duration::from_millis(100));
    assert!(
        elapsed < KILL_REGISTRATION_SLACK + Duration::from_secs(2),
        "{elapsed:?}"
    );
}

#[tokio::test]
async fn kill_rejection_counts_earlier_registration_attempts() {
    for missing_first in [false, true] {
        let attempts = AtomicUsize::new(0);
        let server = MockServer::with_query_gate(
            move |request| match request.path.as_str() {
                "/v1/query" => MockReply::json(running_reply("q1")),
                path if path.ends_with("/kill") => {
                    if attempts.fetch_add(1, Ordering::Relaxed) == 0 && missing_first {
                        return not_found_reply(request);
                    }
                    let mut reply =
                        MockReply::json(json!({"error":{"sql_state":"42501","message":"denied"}}));
                    reply.status = 403;
                    reply
                }
                path => panic!("unexpected {path}"),
            },
            Some(Arc::new(Notify::new())),
        )
        .await;
        let client = query_id_client(&server, false).await;
        let (query, sent_id) = pending_submission(&server, &client).await;
        query.abort();
        assert!(query.await.is_err_and(|e| e.is_cancelled()));
        let error = client.kill_query(&sent_id).await.unwrap_err();
        assert_eq!(error.sql_state(), "42501", "{error}");
        assert_eq!(error.query_id(), Some(sent_id.as_str()));
        let kills = requests(&server)
            .iter()
            .filter(|(_, path)| path.ends_with("/kill"))
            .count();
        assert_eq!(kills, if missing_first { 2 } else { 1 });
        assert_eq!(error.attempts() as usize, kills);
    }
}

/// Echo the client-generated ID, so every submission is a distinct query.
fn echo_running_reply(request: &MockRequest) -> MockReply {
    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/v1/query") => {
            MockReply::json(running_reply(&request.headers["x-databend-query-id"]))
        }
        (_, path) if path.ends_with("/kill") || path.ends_with("/final") => ok_reply(),
        (_, path) => panic!("unexpected {path}"),
    }
}

#[tokio::test]
async fn open_results_beyond_the_bound_stay_killable_through_their_session() {
    let server = MockServer::new(echo_running_reply).await;
    let mut client = Arc::try_unwrap(query_id_client(&server, false).await)
        .ok()
        .unwrap();
    // An old server: the detached-SQL fallback is rejected locally, so only
    // the query's own session can cancel it.
    let version: Version = "1.2.960".parse().unwrap();
    client.capability = client.capability_for(&version);
    client.server_version = Some(version);
    let client = Arc::new(client);

    let mut open = Vec::new();
    for _ in 0..owned_queries::MAX_OWNED_QUERIES + 10 {
        open.push(client.start_query("SELECT 1", false, None).await.unwrap());
    }
    // The first request started the oldest query.
    let oldest = server.requests.lock()[0].headers["x-databend-query-id"].clone();

    client.kill_query(&oldest).await.unwrap();
    assert_eq!(
        requests(&server).last().unwrap(),
        &("POST".to_string(), format!("/v1/query/{oldest}/kill"))
    );
    drop(open);
}

#[tokio::test]
async fn failed_page_releases_the_reader_before_drop_but_keeps_it_killable() {
    let server = MockServer::new(|request| {
        if request.path.contains("/page/") {
            return MockReply::error(400);
        }
        echo_running_reply(request)
    })
    .await;
    let client = query_id_client(&server, false).await;
    let mut pages = client.start_query("SELECT 1", true, None).await.unwrap();
    let id = client.last_query_id().unwrap();
    pages.next().await.unwrap().unwrap();
    assert_eq!(client.owned_queries.lock().is_reading(&id), Some(true));
    assert!(pages.next().await.unwrap().is_err());
    assert_eq!(client.owned_queries.lock().is_reading(&id), Some(false));
    assert!(!client.queries_need_heartbeat.lock().contains_key(&id));
    client.kill_query(&id).await.unwrap();
    assert_eq!(
        requests(&server).last().unwrap().1,
        format!("/v1/query/{id}/kill")
    );
    drop(pages);
}

#[tokio::test]
async fn dropping_a_result_releases_its_entry_but_keeps_it_killable() {
    let server = MockServer::new(echo_running_reply).await;
    let client = query_id_client(&server, false).await;
    let pages = client.start_query("SELECT 1", false, None).await.unwrap();
    let query_id = client.last_query_id().unwrap();
    assert_eq!(
        client.owned_queries.lock().is_reading(&query_id),
        Some(true)
    );

    drop(pages);
    // The query may still run: still owned, but now evictable.
    assert_eq!(
        client.owned_queries.lock().is_reading(&query_id),
        Some(false)
    );
    client.kill_query(&query_id).await.unwrap();
    assert_eq!(
        requests(&server).last().unwrap(),
        &("POST".to_string(), format!("/v1/query/{query_id}/kill"))
    );
}

#[test]
fn registration_wait_honors_large_wait_time_secs() {
    let mut client = APIClient::default();
    for (wait_time_secs, expected) in [
        (None, 10),
        (Some(0), 0),
        (Some(-5), 0),
        (Some(120), 120),
        (Some(3600), 3600),
        (Some(i64::MAX), u32::MAX as u64),
    ] {
        client.wait_time_secs = wait_time_secs;
        assert_eq!(
            client.kill_registration_wait(),
            Duration::from_secs(expected) + KILL_REGISTRATION_SLACK,
            "{wait_time_secs:?}"
        );
    }
}
