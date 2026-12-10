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

use async_trait::async_trait;
use log::info;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::fs::File;
use tokio::io::BufReader;
use tokio_stream::{Stream, StreamExt};

use crate::client::LoadMethod;
use crate::conn::{
    presigned_from_row, version_from_row, ConnectionInfo, IConnection, Reader, VERSION_SQL,
};
use databend_client::schema::{Schema, SchemaRef};
use databend_client::{mask_secrets, APIClient, ResultFormatSettings};
use databend_client::{Pages, PresignedResponse};
use databend_driver_core::error::{Error, Result};
use databend_driver_core::rows::{
    Row, RowIterator, RowStatsIterator, RowWithStats, Rows, ServerStats,
};

const LOAD_PLACEHOLDER: &str = "@_databend_load";

#[derive(Clone)]
pub struct RestAPIConnection {
    client: Arc<APIClient>,
}

impl RestAPIConnection {
    fn gen_temp_stage_location(&self) -> Result<String> {
        let now = chrono::Utc::now()
            .timestamp_nanos_opt()
            .ok_or_else(|| Error::io("Failed to get current timestamp"))?;
        Ok(format!("@~/client/load/{now}"))
    }

    async fn load_data_with_stage(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
    ) -> Result<ServerStats> {
        let location = self.gen_temp_stage_location()?;
        self.upload_to_stage(&location, data, size).await?;
        if self.client.capability().streaming_load {
            let sql = sql.replace(LOAD_PLACEHOLDER, &location);
            let page = self.client.query_all(&sql, None).await?;
            Ok(ServerStats::from(page.stats))
        } else {
            let file_format_options = Self::default_file_format_options();
            let copy_options = Self::default_copy_options();
            let stats = self
                .client
                .insert_with_stage(sql, &location, file_format_options, copy_options)
                .await?;
            Ok(ServerStats::from(stats))
        }
    }

    async fn load_data_with_streaming(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
    ) -> Result<ServerStats> {
        let start = Instant::now();
        let response = self
            .client
            .streaming_load(sql, data, "<no_filename>")
            .await?;
        Ok(ServerStats {
            total_rows: 0,
            total_bytes: 0,
            read_rows: response.stats.rows,
            read_bytes: size as usize,
            write_rows: response.stats.rows,
            write_bytes: response.stats.bytes,
            running_time_ms: start.elapsed().as_millis() as f64,
            spill_file_nums: 0,
            spill_bytes: 0,
        })
    }
    async fn load_data_with_options(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
        file_format_options: Option<BTreeMap<&str, &str>>,
        copy_options: Option<BTreeMap<&str, &str>>,
    ) -> Result<ServerStats> {
        let location = self.gen_temp_stage_location()?;
        let file_format_options =
            file_format_options.unwrap_or_else(Self::default_file_format_options);
        let copy_options = copy_options.unwrap_or_else(Self::default_copy_options);
        self.upload_to_stage(&location, Box::new(data), size)
            .await?;
        let stats = self
            .client
            .insert_with_stage(sql, &location, file_format_options, copy_options)
            .await?;
        Ok(ServerStats::from(stats))
    }
}

#[async_trait]
impl IConnection for RestAPIConnection {
    async fn info(&self) -> ConnectionInfo {
        ConnectionInfo {
            handler: if self.client.is_cloud_webapi() {
                "CloudWebAPI"
            } else {
                "RestAPI"
            }
            .to_string(),
            host: self.client.host().to_string(),
            port: self.client.port(),
            user: self.client.username(),
            catalog: self.client.current_catalog(),
            database: self.client.current_database(),
            warehouse: self.client.current_warehouse(),
        }
    }

    fn last_query_id(&self) -> Option<String> {
        self.client.last_query_id()
    }

    fn set_warehouse(&self, warehouse: &str) -> Result<()> {
        self.client.set_warehouse(warehouse.to_string());
        Ok(())
    }

    fn set_database(&self, database: &str) -> Result<()> {
        self.client.set_database(database.to_string());
        Ok(())
    }

    fn set_role(&self, role: &str) -> Result<()> {
        self.client.set_role(role.to_string());
        Ok(())
    }

    fn set_session(&self, key: &str, value: &str) -> Result<()> {
        self.client.set_session(key.to_string(), value.to_string());
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.client.close().await;
        Ok(())
    }

    fn close_with_spawn(&self) -> Result<()> {
        self.client.close_with_spawn();
        Ok(())
    }

    fn supports_server_side_params(&self) -> bool {
        self.client.capability().server_side_params
    }

    async fn exec(&self, sql: &str) -> Result<i64> {
        info!("exec: {}", mask_secrets(sql));
        let page = self.client.query_all(sql, None).await?;
        Ok(page.stats.progresses.write_progress.rows as i64)
    }

    async fn exec_with_params(&self, sql: &str, params: Option<serde_json::Value>) -> Result<i64> {
        info!("exec with params: {}", mask_secrets(sql));
        let page = self.client.query_all(sql, params).await?;
        Ok(page.stats.progresses.write_progress.rows as i64)
    }

    async fn kill_query(&self, query_id: &str) -> Result<()> {
        Ok(self.client.kill_query(query_id).await?)
    }

    async fn version(&self) -> Result<String> {
        let (row, query_id) = self.query_row_with_id(VERSION_SQL).await?;
        version_from_row(row).map_err(|error| with_query_id(error, query_id))
    }

    async fn get_presigned_url(&self, operation: &str, stage: &str) -> Result<PresignedResponse> {
        info!("get presigned url: {} {}", operation, stage);
        let sql = format!("PRESIGN {operation} {stage}");
        let (row, query_id) = self.query_row_with_id(&sql).await?;
        presigned_from_row(operation, row).map_err(|error| with_query_id(error, query_id))
    }

    async fn query_iter(&self, sql: &str) -> Result<RowIterator> {
        info!("query iter: {}", mask_secrets(sql));
        let rows_with_progress = self.query_iter_ext(sql).await?;
        let rows = rows_with_progress.filter_rows().await?;
        Ok(rows)
    }

    async fn query_iter_ext(&self, sql: &str) -> Result<RowStatsIterator> {
        info!("query iter ext: {}", mask_secrets(sql));
        let pages = self.client.start_query(sql, true, None).await?;
        let (schema, rows) = RestAPIRows::from_pages(pages).await?;
        let query_id = rows.query_id.clone();
        Ok(RowStatsIterator::new(Arc::new(schema), Box::pin(rows)).with_query_id(query_id))
    }

    async fn query_iter_with_params(
        &self,
        sql: &str,
        params: Option<serde_json::Value>,
    ) -> Result<RowIterator> {
        info!("query iter with params: {}", mask_secrets(sql));
        let rows_with_progress = self.query_iter_ext_with_params(sql, params).await?;
        let rows = rows_with_progress.filter_rows().await?;
        Ok(rows)
    }

    async fn query_iter_ext_with_params(
        &self,
        sql: &str,
        params: Option<serde_json::Value>,
    ) -> Result<RowStatsIterator> {
        info!("query iter ext with params: {}", mask_secrets(sql));
        let pages = self.client.start_query(sql, true, params).await?;
        let (schema, rows) = RestAPIRows::from_pages(pages).await?;
        let query_id = rows.query_id.clone();
        Ok(RowStatsIterator::new(Arc::new(schema), Box::pin(rows)).with_query_id(query_id))
    }

    async fn upload_to_stage(&self, stage: &str, data: Reader, size: u64) -> Result<()> {
        self.client.upload_to_stage(stage, data, size).await?;
        Ok(())
    }

    async fn load_data(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        let sql = sql.trim_end();
        let sql = sql.trim_end_matches(';');
        info!(
            "load data: {}, size: {}, method: {method:?}",
            mask_secrets(sql),
            size
        );
        let sql_low = sql.to_lowercase();
        let has_place_holder = sql_low.contains(LOAD_PLACEHOLDER);
        let sql = match (self.client.capability().streaming_load, has_place_holder) {
            (false, false) => {
                // todo: deprecate this later
                return self
                    .load_data_with_options(sql, data, size, None, None)
                    .await;
            }
            (false, true) => return Err(Error::bad_argument(
                "Please upgrade your server to >= 1.2.781 to support insert from @_databend_load"
                    .to_string(),
            )),
            (true, false) => {
                format!("{sql} from @_databend_load file_format=(type=csv)")
            }
            (true, true) => sql.to_string(),
        };

        match method {
            LoadMethod::Streaming => self.load_data_with_streaming(&sql, data, size).await,
            LoadMethod::Stage => self.load_data_with_stage(&sql, data, size).await,
        }
    }

    async fn load_file(&self, sql: &str, fp: &Path, method: LoadMethod) -> Result<ServerStats> {
        info!("load file: {}, file: {:?}", mask_secrets(sql), fp,);
        let file = File::open(fp).await?;
        let metadata = file.metadata().await?;
        let size = metadata.len();
        let data = BufReader::new(file);
        self.load_data(sql, Box::new(data), size, method).await
    }

    async fn load_file_with_options(
        &self,
        sql: &str,
        fp: &Path,
        file_format_options: Option<BTreeMap<&str, &str>>,
        copy_options: Option<BTreeMap<&str, &str>>,
    ) -> Result<ServerStats> {
        let file = File::open(fp).await?;
        let metadata = file.metadata().await?;
        let size = metadata.len();
        let data = BufReader::new(file);
        self.load_data_with_options(sql, Box::new(data), size, file_format_options, copy_options)
            .await
    }

    async fn stream_load(
        &self,
        sql: &str,
        data: Vec<Vec<&str>>,
        method: LoadMethod,
    ) -> Result<ServerStats> {
        info!("stream load: {}; rows: {:?}", mask_secrets(sql), data.len());
        let mut wtr = csv::WriterBuilder::new().from_writer(vec![]);
        for row in data {
            wtr.write_record(row)
                .map_err(|e| Error::bad_argument(e.to_string()))?;
        }
        let bytes = wtr.into_inner().map_err(|e| Error::io(e.to_string()))?;
        let size = bytes.len() as u64;
        let reader = Box::new(std::io::Cursor::new(bytes));
        let stats = if self.client.capability().streaming_load {
            let sql = format!("{sql} from @_databend_load file_format = (type = csv)");
            self.load_data(&sql, reader, size, method).await?
        } else {
            self.load_data_with_options(sql, reader, size, None, None)
                .await?
        };
        Ok(stats)
    }
}

impl<'o> RestAPIConnection {
    /// The first row of `sql`, with the ID that names this query, not the
    /// connection's latest one, in an error about the shape of its result.
    async fn query_row_with_id(&self, sql: &str) -> Result<(Option<Row>, Option<String>)> {
        let pages = self.client.start_query(sql, true, None).await?;
        let (schema, rows) = RestAPIRows::from_pages(pages).await?;
        let query_id = rows.query_id.clone();
        let rows = RowStatsIterator::new(Arc::new(schema), Box::pin(rows))
            .filter_rows()
            .await?
            .collect::<Result<Vec<Row>>>()
            .await?;
        Ok((rows.into_iter().next(), query_id))
    }

    pub async fn try_create(dsn: &str, name: String) -> Result<Self> {
        let client = APIClient::new(dsn, Some(name)).await?;
        Ok(Self { client })
    }

    fn default_file_format_options() -> BTreeMap<&'o str, &'o str> {
        vec![
            ("type", "CSV"),
            ("field_delimiter", ","),
            ("record_delimiter", "\n"),
            ("skip_header", "0"),
        ]
        .into_iter()
        .collect()
    }

    fn default_copy_options() -> BTreeMap<&'o str, &'o str> {
        vec![("purge", "true")].into_iter().collect()
    }
}

pub struct RestAPIRows {
    pages: Pages,
    query_id: Option<String>,

    schema: SchemaRef,
    settings: ResultFormatSettings,

    data: VecDeque<Vec<Option<String>>>,
    rows: VecDeque<Row>,
}

impl RestAPIRows {
    async fn from_pages(pages: Pages) -> Result<(Schema, Self)> {
        let (pages, schema, settings) = pages.wait_for_schema(true).await?;
        let rows = Self {
            query_id: pages.error_query_id(),
            pages,
            schema: Arc::new(schema.clone()),
            settings,
            data: Default::default(),
            rows: Default::default(),
        };
        Ok((schema, rows))
    }
}

impl Stream for RestAPIRows {
    type Item = Result<RowWithStats>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.as_mut().poll_rows(cx) {
            // Errors decoding the results belong to this query, too.
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(match &self.query_id {
                Some(id) => e.with_query_id(id),
                None => e,
            }))),
            other => other,
        }
    }
}

impl RestAPIRows {
    fn poll_rows(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RowWithStats>>> {
        // With one row left, poll `pages` first so it can finalize before the last row.
        if self.data.len() > 1 {
            if let Some(data) = self.data.pop_front() {
                let row = Row::try_from((self.schema.clone(), data, &self.settings))?;
                return Poll::Ready(Some(Ok(RowWithStats::Row(row))));
            }
        } else if self.rows.len() > 1 {
            if let Some(row) = self.rows.pop_front() {
                return Poll::Ready(Some(Ok(RowWithStats::Row(row))));
            }
        }

        match Pin::new(&mut self.pages).poll_next(cx) {
            Poll::Ready(Some(Ok(page))) => {
                if self.schema.fields().is_empty() {
                    if !page.raw_schema.is_empty() {
                        self.schema = Arc::new(page.raw_schema.try_into()?);
                    } else if !page.batches.is_empty() {
                        self.schema = Arc::new(page.batches[0].schema().clone().try_into()?);
                    }
                }
                if page.batches.is_empty() {
                    let mut new_data = page.data.into();
                    self.data.append(&mut new_data);
                } else {
                    for batch in page.batches.into_iter() {
                        let rows = Rows::try_from((batch, self.settings.clone()))?;
                        self.rows.extend(rows);
                    }
                }
                Poll::Ready(Some(Ok(RowWithStats::Stats(page.stats.into()))))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e.into()))),
            Poll::Ready(None) => {
                if let Some(row) = self.rows.pop_front() {
                    Poll::Ready(Some(Ok(RowWithStats::Row(row))))
                } else if let Some(data) = self.data.pop_front() {
                    let row = Row::try_from((self.schema.clone(), data, &self.settings))?;
                    Poll::Ready(Some(Ok(RowWithStats::Row(row))))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

fn with_query_id(error: Error, query_id: Option<String>) -> Error {
    match query_id {
        Some(id) => error.with_query_id(&id),
        None => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Answer every request with `body`, a finished query response.
    async fn serve(body: String) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                // Read the headers and the body they declare.
                loop {
                    let n = stream.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&request).to_ascii_lowercase();
                    if let Some(end) = text.find("\r\n\r\n") {
                        let length = text
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (port, server)
    }

    /// A connection to a server that answers every query with `data` in
    /// two Int32 columns, as the query `server-id`.
    async fn connect(data: serde_json::Value) -> (RestAPIConnection, tokio::task::JoinHandle<()>) {
        let body = serde_json::json!({
            "id": "server-id",
            "schema": [{"name": "a", "type": "Int32"}, {"name": "b", "type": "Int32"}],
            "data": data,
            "state": "Succeeded",
            "stats": {
                "scan_progress": {"rows": 0, "bytes": 0},
                "write_progress": {"rows": 0, "bytes": 0},
                "result_progress": {"rows": 0, "bytes": 0},
                "running_time_ms": 0.0
            },
            "next_uri": null
        })
        .to_string();
        let (port, server) = serve(body).await;
        let dsn = format!("databend://127.0.0.1:{port}/default?sslmode=disable&login=disable");
        let conn = RestAPIConnection::try_create(&dsn, "test".to_string())
            .await
            .unwrap();
        (conn, server)
    }

    #[tokio::test]
    async fn result_shape_errors_name_their_query() {
        let (conn, server) = connect(serde_json::json!([["1", "2"]])).await;
        let rows = conn.query_iter("SELECT 1, 2").await.unwrap();
        let err = rows.try_collect::<(i64,)>().await.unwrap_err();
        assert_eq!(
            (err.sql_state(), err.query_id()),
            ("22000", Some("server-id"))
        );
        // A LIST row of another shape, before any download.
        // A fresh parent of our own, and a child that does not exist yet.
        let parent = (0..)
            .map(|i| {
                std::env::temp_dir().join(format!("bendsql-list-shape-{}-{i}", std::process::id()))
            })
            .find(|path| std::fs::create_dir(path).is_ok())
            .unwrap();
        let dir = parent.join("out");
        let url = url::Url::from_directory_path(&dir).unwrap();
        let result = conn.get_files("@~/x", url.as_str()).await;
        let created = dir.exists();
        std::fs::remove_dir_all(&parent).unwrap();
        let err = result.err().unwrap();
        assert_eq!(
            (err.sql_state(), err.query_id()),
            ("08P01", Some("server-id"))
        );
        assert!(!created);
        let err = conn.version().await.unwrap_err();
        assert_eq!(err.sql_state(), "08P01", "{err}");
        assert_eq!(err.query_id(), Some("server-id"), "{err}");
        for data in [serde_json::json!([]), serde_json::json!([["1", "2"]])] {
            let (conn, server) = connect(data).await;
            let err = conn
                .get_presigned_url("UPLOAD", "@~/f")
                .await
                .err()
                .unwrap();
            assert_eq!(err.sql_state(), "08P01", "{err}");
            assert_eq!(err.query_id(), Some("server-id"), "{err}");
            server.abort();
        }
        server.abort();
    }
}
