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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use log::info;
use tokio::fs::File;
use tokio::io::AsyncRead;
use tokio::io::BufReader;
use tokio_stream::StreamExt;

use crate::client::LoadMethod;
use databend_client::schema::{DataType, Field, NumberDataType, Schema};
use databend_client::StageLocation;
use databend_client::{presign_download_from_stage, PresignedResponse};
use databend_driver_core::error::{Error, Result};
use databend_driver_core::rows::{Row, RowIterator, RowStatsIterator, RowWithStats, ServerStats};
use databend_driver_core::value::{NumberValue, Value};

pub struct ConnectionInfo {
    pub handler: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub catalog: Option<String>,
    pub database: Option<String>,
    pub warehouse: Option<String>,
}

pub type Reader = Box<dyn AsyncRead + Send + Sync + Unpin + 'static>;

#[async_trait]
pub trait IConnection: Send + Sync {
    async fn info(&self) -> ConnectionInfo;
    async fn close(&self) -> Result<()> {
        Ok(())
    }

    fn close_with_spawn(&self) -> Result<()> {
        Ok(())
    }

    fn last_query_id(&self) -> Option<String>;

    async fn version(&self) -> Result<String> {
        let (row, query_id) = first_row(self.query_iter(VERSION_SQL).await?).await?;
        version_from_row(row).map_err(|error| with_query_id(error, query_id))
    }

    async fn exec(&self, sql: &str) -> Result<i64>;
    async fn kill_query(&self, query_id: &str) -> Result<()>;
    async fn query_iter(&self, sql: &str) -> Result<RowIterator>;
    async fn query_iter_ext(&self, sql: &str) -> Result<RowStatsIterator>;

    fn supports_server_side_params(&self) -> bool {
        false
    }

    async fn exec_with_params(&self, sql: &str, _params: Option<serde_json::Value>) -> Result<i64> {
        self.exec(sql).await
    }

    async fn query_iter_with_params(
        &self,
        sql: &str,
        _params: Option<serde_json::Value>,
    ) -> Result<RowIterator> {
        self.query_iter(sql).await
    }

    async fn query_iter_ext_with_params(
        &self,
        sql: &str,
        _params: Option<serde_json::Value>,
    ) -> Result<RowStatsIterator> {
        self.query_iter_ext(sql).await
    }

    async fn query_row(&self, sql: &str) -> Result<Option<Row>> {
        let rows = self.query_all(sql).await?;
        let row = rows.into_iter().next();
        Ok(row)
    }

    async fn query_all(&self, sql: &str) -> Result<Vec<Row>> {
        let rows = self.query_iter(sql).await?;
        rows.collect().await
    }

    /// Get presigned url for a given operation and stage location.
    /// The operation can be "UPLOAD" or "DOWNLOAD".
    async fn get_presigned_url(&self, operation: &str, stage: &str) -> Result<PresignedResponse> {
        info!("get presigned url: {} {}", operation, stage);
        let sql = format!("PRESIGN {operation} {stage}");
        let (row, query_id) = first_row(self.query_iter(&sql).await?).await?;
        presigned_from_row(operation, row).map_err(|error| with_query_id(error, query_id))
    }

    async fn upload_to_stage(&self, stage: &str, data: Reader, size: u64) -> Result<()>;

    async fn load_data(
        &self,
        sql: &str,
        data: Reader,
        size: u64,
        method: LoadMethod,
    ) -> Result<ServerStats>;

    async fn load_file(&self, sql: &str, fp: &Path, method: LoadMethod) -> Result<ServerStats>;

    async fn load_file_with_options(
        &self,
        sql: &str,
        fp: &Path,
        file_format_options: Option<BTreeMap<&str, &str>>,
        copy_options: Option<BTreeMap<&str, &str>>,
    ) -> Result<ServerStats>;

    async fn stream_load(
        &self,
        sql: &str,
        data: Vec<Vec<&str>>,
        _method: LoadMethod,
    ) -> Result<ServerStats>;

    fn set_warehouse(&self, warehouse: &str) -> Result<()>;

    fn set_database(&self, database: &str) -> Result<()>;

    fn set_role(&self, role: &str) -> Result<()>;

    fn set_session(&self, key: &str, value: &str) -> Result<()>;

    // PUT file://<path_to_file>/<filename> internalStage|externalStage
    async fn put_files(&self, local_file: &str, stage: &str) -> Result<RowStatsIterator> {
        let mut total_count: usize = 0;
        let mut total_size: usize = 0;
        let local_dsn = url::Url::parse(local_file).map_err(|e| {
            Error::bad_argument(format!("invalid local file URL {local_file}: {e}"))
        })?;
        validate_local_scheme(local_dsn.scheme())?;
        let entries = expand_local_glob(local_dsn.path())?;
        let mut results = Vec::new();
        let stage_location = StageLocation::try_from(stage)?;
        let schema = Arc::new(put_get_schema());
        for entry in entries {
            let filename = entry
                .file_name()
                .ok_or_else(|| Error::bad_argument(format!("Invalid local file path: {entry:?}")))?
                .to_str()
                .ok_or_else(|| {
                    Error::bad_argument(format!("Invalid local file path: {entry:?}"))
                })?;
            let stage_file = stage_location.file_path(filename);
            let (fname, status, size) = if entry.is_dir() {
                (
                    entry.to_string_lossy().to_string(),
                    format!(
                        "BadArgument: Local path is a directory: {}",
                        entry.display()
                    ),
                    0,
                )
            } else {
                let file = File::open(&entry).await?;
                let size = file.metadata().await?.len();
                let data = BufReader::new(file);
                match self
                    .upload_to_stage(&stage_file, Box::new(data), size)
                    .await
                {
                    Ok(_) => {
                        total_count += 1;
                        total_size += size as usize;
                        (
                            entry.to_string_lossy().to_string(),
                            "SUCCESS".to_owned(),
                            size,
                        )
                    }
                    Err(e) => (entry.to_string_lossy().to_string(), e.to_string(), size),
                }
            };
            let ss = ServerStats {
                write_rows: total_count,
                write_bytes: total_size,

                ..Default::default()
            };
            results.push(Ok(RowWithStats::Stats(ss)));
            results.push(Ok(RowWithStats::Row(Row::from_vec(
                schema.clone(),
                vec![
                    Value::String(fname),
                    Value::String(status),
                    Value::Number(NumberValue::UInt64(size)),
                ],
            ))));
        }
        Ok(RowStatsIterator::new(
            schema,
            Box::pin(tokio_stream::iter(results)),
        ))
    }

    async fn get_files(&self, stage: &str, local_file: &str) -> Result<RowStatsIterator> {
        let mut total_count: usize = 0;
        let mut total_size: usize = 0;
        let local_dsn = url::Url::parse(local_file).map_err(|e| {
            Error::bad_argument(format!("invalid local file URL {local_file}: {e}"))
        })?;
        validate_local_scheme(local_dsn.scheme())?;
        ensure_local_destination_dir(local_dsn.path())?;
        let location = StageLocation::try_from(stage)?;
        let list_sql = format!("LIST {location}");
        let mut response = self.query_iter(&list_sql).await?;
        let mut files = Vec::new();
        let mut results = Vec::new();
        let schema = Arc::new(put_get_schema());
        while let Some(row) = response.next().await {
            // A row of another shape is a protocol error of the LIST query.
            let (name, _, _, _, _): (String, u64, Option<String>, String, Option<String>) =
                row?.try_into().map_err(|e: Error| {
                    let error = e.into_protocol();
                    match response.query_id() {
                        Some(id) => error.with_query_id(id),
                        None => error,
                    }
                })?;
            if let Some(file) = normalize_stage_list_entry(&location, &name)? {
                files.push(file);
            }
        }
        if files.is_empty() {
            return Err(Error::bad_argument(format!(
                "No stage files matched: {stage}"
            )));
        }
        ensure_unique_basenames(&files)?;
        for file in files {
            let local_file = Path::new(local_dsn.path()).join(&file.basename);
            let (status, size) = match self.get_presigned_url("DOWNLOAD", &file.stage_file).await {
                Ok(presign) => match presign_download_from_stage(presign, &local_file).await {
                    Ok(size) => {
                        total_count += 1;
                        total_size += size as usize;
                        ("SUCCESS".to_owned(), size)
                    }
                    Err(e) => (e.to_string(), 0),
                },
                Err(e) => (e.to_string(), 0),
            };
            let ss = ServerStats {
                read_rows: total_count,
                read_bytes: total_size,
                ..Default::default()
            };
            results.push(Ok(RowWithStats::Stats(ss)));
            results.push(Ok(RowWithStats::Row(Row::from_vec(
                schema.clone(),
                vec![
                    Value::String(local_file.to_string_lossy().to_string()),
                    Value::String(status),
                    Value::Number(NumberValue::UInt64(size)),
                ],
            ))));
        }
        Ok(RowStatsIterator::new(
            schema,
            Box::pin(tokio_stream::iter(results)),
        ))
    }
}

#[derive(Debug, Clone)]
struct StageFile {
    stage_file: String,
    basename: String,
}

fn expand_local_glob(pattern: &str) -> Result<Vec<PathBuf>> {
    let entries = glob::glob(pattern)
        .map_err(|e| Error::bad_argument(format!("invalid file pattern {pattern}: {e}")))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if entries.is_empty() {
        return Err(Error::bad_argument(format!(
            "No local files matched: {pattern}"
        )));
    }
    Ok(entries)
}

fn ensure_local_destination_dir(path: &str) -> Result<()> {
    let local_path = Path::new(path);
    if local_path.exists() && !local_path.is_dir() {
        return Err(Error::bad_argument(format!(
            "Local destination is not a directory: {path}"
        )));
    }
    Ok(())
}

fn normalize_stage_list_entry(
    location: &StageLocation,
    listed_name: &str,
) -> Result<Option<StageFile>> {
    let stage_prefix = format!("{}/", location.name);
    let relative = if let Some(path) = listed_name.strip_prefix(&stage_prefix) {
        if !location.path.is_empty() && !path.starts_with(&location.path) {
            return Ok(None);
        }
        path
    } else if location.path.is_empty() || listed_name.starts_with(&location.path) {
        listed_name
    } else {
        return Ok(None);
    };

    let basename = Path::new(relative)
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Error::bad_argument(format!("Invalid stage file path: {listed_name}")))?
        .to_string();
    let stage_file = if listed_name.starts_with(&stage_prefix) {
        format!("@{listed_name}")
    } else {
        format!("@{}/{}", location.name, relative)
    };

    Ok(Some(StageFile {
        stage_file,
        basename,
    }))
}

fn ensure_unique_basenames(files: &[StageFile]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for file in files {
        if !seen.insert(file.basename.clone()) {
            return Err(Error::bad_argument(format!(
                "Duplicate local file basename in GET results: {}",
                file.basename
            )));
        }
    }
    Ok(())
}

fn put_get_schema() -> Schema {
    Schema::from_vec(vec![
        Field {
            name: "file".to_string(),
            data_type: DataType::String,
        },
        Field {
            name: "status".to_string(),
            data_type: DataType::String,
        },
        Field {
            name: "size".to_string(),
            data_type: DataType::Number(NumberDataType::UInt64),
        },
    ])
}

fn validate_local_scheme(scheme: &str) -> Result<()> {
    match scheme {
        "file" | "fs" => Ok(()),
        _ => Err(Error::bad_argument("Supported schemes: file:// or fs://")),
    }
}

const VERSION_SQL: &str = "SELECT version()";

/// The first row of a result, with the ID of its query: an error about the
/// shape of the result names this query, not the connection's latest one.
async fn first_row(rows: RowIterator) -> Result<(Option<Row>, Option<String>)> {
    let query_id = rows.query_id().map(str::to_string);
    let rows = rows.collect::<Result<Vec<Row>>>().await?;
    Ok((rows.into_iter().next(), query_id))
}

fn with_query_id(error: Error, query_id: Option<String>) -> Error {
    match query_id {
        Some(id) => error.with_query_id(&id),
        None => error,
    }
}

/// The server version in the result of [`VERSION_SQL`].
fn version_from_row(row: Option<Row>) -> Result<String> {
    match row {
        Some(row) => {
            let (version,): (String,) = row.try_into().map_err(Error::into_protocol)?;
            Ok(version)
        }
        None => Ok(String::new()),
    }
}

/// The presigned request in the result of `PRESIGN <operation> <stage>`.
fn presigned_from_row(operation: &str, row: Option<Row>) -> Result<PresignedResponse> {
    let row =
        row.ok_or_else(|| Error::protocol("Empty response from server for presigned request"))?;
    let (method, headers, url): (String, String, String) =
        row.try_into().map_err(Error::into_protocol)?;
    let headers: BTreeMap<String, String> = serde_json::from_str(&headers)
        .map_err(|e| Error::protocol(format!("invalid headers for presigned request: {e}")))?;
    let presigned = PresignedResponse {
        method,
        headers,
        url,
    };
    presigned.validate_from_server(operation.eq_ignore_ascii_case("UPLOAD"))?;
    Ok(presigned)
}
