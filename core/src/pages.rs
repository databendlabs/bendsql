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

use crate::client::{is_query_id, PasswordChange, QueryState};
use crate::error::Result;
use crate::response::QueryResponse;
use crate::schema::Schema;
use crate::settings::{QueryResultFormatSettings, ResultFormatSettings};
use crate::{APIClient, Error, QueryStats, SchemaField};
use arrow_array::RecordBatch;
use log::debug;
use parking_lot::Mutex;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio_stream::{Stream, StreamExt};

#[derive(Default)]
pub struct Page {
    pub raw_schema: Vec<SchemaField>,
    pub data: Vec<Vec<Option<String>>>,
    pub batches: Vec<RecordBatch>,
    pub stats: QueryStats,
    pub settings: Option<QueryResultFormatSettings>,
}

impl Page {
    pub fn from_response(response: QueryResponse, batches: Vec<RecordBatch>) -> Self {
        Self {
            raw_schema: response.schema,
            data: response.data,
            stats: response.stats,
            batches,
            settings: response.settings,
        }
    }

    pub fn update(&mut self, p: Page) {
        if self.settings.is_none() {
            self.settings = p.settings.clone();
        }
        self.raw_schema = p.raw_schema;
        if self.data.is_empty() {
            self.data = p.data
        } else {
            self.data.extend_from_slice(&p.data);
        }
        if self.batches.is_empty() {
            self.batches = p.batches;
        } else {
            self.batches.extend_from_slice(&p.batches);
        }
        self.stats = p.stats;
    }
}

type PageFut = Pin<Box<dyn Future<Output = Result<(QueryResponse, Vec<RecordBatch>)>> + Send>>;

pub struct Pages {
    query_id: String,
    client: Arc<APIClient>,
    first_page: Option<Page>,
    need_progress: bool,
    // Keep the submission's format, even when the first response is JSON.
    accept_arrow: bool,

    next_page_future: Option<PageFut>,
    node_id: Option<String>,
    next_uri: Option<String>,
    password_change: Option<PasswordChange>,

    result_timeout_secs: Option<u64>,
    last_access_time: Arc<Mutex<Instant>>,
}

impl Pages {
    pub fn new(
        client: Arc<APIClient>,
        first_response: QueryResponse,
        record_batches: Vec<RecordBatch>,
        need_progress: bool,
    ) -> Result<Self> {
        let accept_arrow = client.accepts_arrow();
        Self::new_for_submission(
            client,
            first_response,
            record_batches,
            need_progress,
            accept_arrow,
            None,
            None,
        )
    }

    pub(crate) fn new_for_submission(
        client: Arc<APIClient>,
        first_response: QueryResponse,
        record_batches: Vec<RecordBatch>,
        need_progress: bool,
        accept_arrow: bool,
        password_change: Option<PasswordChange>,
        submitted_id: Option<&str>,
    ) -> Result<Self> {
        let mut s = Self {
            query_id: first_response.id.clone(),
            need_progress,
            accept_arrow,
            client,
            next_page_future: None,
            node_id: first_response.node_id.clone(),
            first_page: None,
            next_uri: first_response.next_uri.clone(),
            password_change,
            result_timeout_secs: first_response.result_timeout_secs,
            last_access_time: Arc::new(Mutex::new(Instant::now())),
        };
        // Settle a confirmed password change before reporting an unrelated
        // invalid routing field.
        s.handle_password_change_response(&first_response)
            .map_err(|error| s.first_response_error(error, submitted_id))?;
        if let Err(error) = s.client.check_response_fields(&first_response) {
            let error = s.first_response_error(error, submitted_id);
            // A running result is not registered for heartbeats yet, so
            // `Drop` would not release it.
            // An unusable ID cannot name the query in a cleanup request.
            if s.next_uri.take().is_some() && s.reported_id().is_some() {
                s.client
                    .final_query_in_background(&s.query_id, s.node_id.clone());
            }
            return Err(match s.password_change.take() {
                Some(change) => change.finish_error(error),
                None => error,
            });
        }
        s.first_page = Some(Page::from_response(first_response, record_batches));
        Ok(s)
    }

    /// Name the query an error of its first response belongs to: by the
    /// server's ID if it is usable, else by the ID this client submitted.
    fn first_response_error(&self, error: Error, submitted_id: Option<&str>) -> Error {
        match self.reported_id().or(submitted_id) {
            Some(id) => self.client.sanitize_error(error.or_query_id(id)),
            None => error,
        }
    }

    /// An error of a later request is reported for the whole statement,
    /// which the server already accepted: a page that failed to reach the
    /// server does not make resubmitting the statement safe.
    fn statement_error(client: &APIClient, query_id: Option<&str>, error: Error) -> Error {
        let error = if error.is_connect_failed() {
            error.with_unknown_outcome("the statement was accepted, but a later request failed")
        } else {
            error
        };
        let error = match query_id {
            Some(id) => error.or_query_id(id),
            None => error,
        };
        client.sanitize_error(error)
    }

    /// The query ID to name in errors, if the server gave a usable one.
    fn reported_id(&self) -> Option<&str> {
        Some(self.query_id.as_str()).filter(|id| is_query_id(id))
    }

    fn handle_password_change_response(&mut self, response: &QueryResponse) -> Result<()> {
        if response.state == "Succeeded" {
            if let Some(change) = self.password_change.take() {
                change.succeed();
            }
        } else if response.next_uri.is_none() {
            if let Some(change) = self.password_change.take() {
                return Err(change.finish_error(Error::protocol(
                    "password change ended without a terminal query response".into(),
                )));
            }
        }
        Ok(())
    }

    pub fn add_back(&mut self, page: Page) {
        self.first_page = Some(page);
    }

    /// The ID of the query to report in errors, with Cloud credentials
    /// redacted.
    pub fn error_query_id(&self) -> Option<String> {
        self.reported_id().map(|id| self.client.redacted(id))
    }

    pub async fn wait_for_schema(
        self,
        need_progress: bool,
    ) -> Result<(Self, Schema, ResultFormatSettings)> {
        // Errors decoding the first pages belong to this query too.
        let client = self.client.clone();
        let query_id = self.reported_id().map(str::to_string);
        self.wait_for_schema_inner(need_progress)
            .await
            .map_err(|error| Self::statement_error(&client, query_id.as_deref(), error))
    }

    async fn wait_for_schema_inner(
        mut self,
        need_progress: bool,
    ) -> Result<(Self, Schema, ResultFormatSettings)> {
        // A successful zero-row statement can have neither schema nor non-zero
        // progress, but its final page still contains meaningful server stats.
        let mut pending_page: Option<Page> = None;
        while let Some(page) = self.next().await {
            let page = page?;
            if !page.raw_schema.is_empty()
                || !page.data.is_empty()
                || !page.batches.is_empty()
                || (need_progress && page.stats.progresses.has_progress())
            {
                let schema: Schema = if !page.batches.is_empty() {
                    let arrow_schema = page.batches[0].schema().clone();
                    arrow_schema
                        .try_into()
                        .map_err(|e| Error::protocol(format!("fail to decode arrow schema: {e}")))?
                } else {
                    let s = page.raw_schema.clone();
                    s.try_into().map_err(|e| {
                        Error::protocol(format!("fail to decode string schema: {e}"))
                    })?
                };
                let settings = ResultFormatSettings::try_from(&page.settings)?;

                self.add_back(page);
                let last_access_time = self.last_access_time.clone();
                if let (Some(node_id), Some(_)) = (&self.node_id, &self.next_uri) {
                    let state = QueryState {
                        node_id: node_id.to_string(),
                        last_access_time,
                        timeout_secs: self.result_timeout_secs.unwrap_or(60),
                    };
                    self.client
                        .register_query_for_heartbeat(&self.query_id, state)
                }
                return Ok((self, schema, settings));
            }
            if need_progress {
                if let Some(pending) = pending_page.as_mut() {
                    pending.update(page);
                } else {
                    pending_page = Some(page);
                }
            }
        }
        if let Some(page) = pending_page {
            let settings = ResultFormatSettings::try_from(&page.settings)?;
            self.add_back(page);
            return Ok((self, Schema::default(), settings));
        }
        Ok((self, Schema::default(), ResultFormatSettings::default()))
    }
}

impl Stream for Pages {
    type Item = Result<Page>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Every error of a later page belongs to this query, whose ID the
        // first page validated.
        match self.as_mut().poll_pages(cx) {
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(Self::statement_error(
                &self.client,
                self.reported_id(),
                error,
            )))),
            other => other,
        }
    }
}

impl Pages {
    fn poll_pages(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Page>>> {
        if let Some(p) = mem::take(&mut self.first_page) {
            return Poll::Ready(Some(Ok(p)));
        };
        match self.next_page_future {
            Some(ref mut next_page) => match Pin::new(next_page).poll(cx) {
                Poll::Ready(Ok((resp, batches))) => {
                    self.next_uri = resp.next_uri.clone();
                    self.next_page_future = None;
                    if self.next_uri.is_none() {
                        self.client.unregister_query_for_heartbeat(&self.query_id);
                        self.client.forget_owned_query(&self.query_id);
                    }
                    if let Err(error) = self.handle_password_change_response(&resp) {
                        return Poll::Ready(Some(Err(error)));
                    }
                    if let Err(error) = self.client.check_response_fields(&resp) {
                        // Stop paging, but release a still running result with
                        // the query id and node validated on the first page,
                        // not this page. Heartbeat registration is not needed.
                        let running = self.next_uri.take().is_some();
                        self.client.unregister_query_for_heartbeat(&self.query_id);
                        if running {
                            self.client
                                .final_query_in_background(&self.query_id, self.node_id.clone());
                        }
                        let error = match self.password_change.take() {
                            Some(change) => change.finish_error(error),
                            None => error,
                        };
                        return Poll::Ready(Some(Err(error)));
                    }
                    if resp.data.is_empty() && !self.need_progress {
                        self.poll_pages(cx)
                    } else {
                        let now = Instant::now();
                        *self.last_access_time.lock() = now;
                        Poll::Ready(Some(Ok(Page::from_response(resp, batches))))
                    }
                }
                Poll::Ready(Err(e)) => {
                    self.next_page_future = None;
                    self.next_uri = None;
                    self.client.unregister_query_for_heartbeat(&self.query_id);
                    let error = match self.password_change.take() {
                        Some(change) => change.finish_error(e),
                        None => e,
                    };
                    Poll::Ready(Some(Err(error)))
                }
                Poll::Pending => Poll::Pending,
            },
            None => match self.next_uri {
                Some(ref next_uri) => {
                    let client = self.client.clone();
                    let next_uri = next_uri.clone();
                    let query_id = self.query_id.clone();
                    let node_id = self.node_id.clone();
                    let accept_arrow = self.accept_arrow;
                    let pending_password = self
                        .password_change
                        .as_ref()
                        .map(|change| change.password().clone());
                    self.next_page_future = Some(Box::pin(async move {
                        client
                            .query_page_inner(
                                &query_id,
                                &next_uri,
                                &node_id,
                                accept_arrow,
                                pending_password.as_ref(),
                            )
                            .await
                    }));
                    self.poll_pages(cx)
                }
                None => Poll::Ready(None),
            },
        }
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        if let Some(uri) = &self.next_uri {
            if uri.contains("/page/") || self.next_page_future.is_none() {
                debug!("Dropping pages for {}", self.query_id);
                self.client.finalize_query(&self.query_id)
            }
        }
        self.client.unregister_query_for_heartbeat(&self.query_id);
        // A dropped or failed result may still be running on the server, so it
        // stays owned (a later kill_query keeps using this query's session),
        // but it no longer pins its entry against eviction.
        self.client.release_owned_query(&self.query_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wait_for_schema_preserves_zero_progress_page() {
        let client = APIClient::new(
            "databend://root:@localhost:8000/default?sslmode=disable&login=disable",
            None,
        )
        .await
        .unwrap();
        let response: QueryResponse = serde_json::from_str(
            r#"{
                "id":"query-id",
                "node_id":null,
                "session_id":null,
                "session":null,
                "schema":[],
                "data":[],
                "state":"Succeeded",
                "settings":null,
                "error":null,
                "warnings":null,
                "stats":{
                    "scan_progress":{"rows":0,"bytes":0},
                    "write_progress":{"rows":0,"bytes":0},
                    "result_progress":{"rows":0,"bytes":0},
                    "spill_progress":{"file_nums":0,"bytes":0},
                    "running_time_ms":1.0,
                    "total_scan":null
                },
                "result_timeout_secs":null,
                "stats_uri":null,
                "final_uri":null,
                "next_uri":null,
                "kill_uri":null
            }"#,
        )
        .unwrap();
        let pages = Pages::new(client, response, vec![], true).unwrap();

        let (mut pages, schema, _) = pages.wait_for_schema(true).await.unwrap();
        let page = pages.next().await.unwrap().unwrap();

        assert!(schema.fields().is_empty());
        assert_eq!(page.stats.progresses.write_progress.rows, 0);
        assert_eq!(page.stats.running_time_ms, 1.0);
        assert!(pages.next().await.is_none());
    }
}
