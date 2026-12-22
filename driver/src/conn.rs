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

use tokio::io::AsyncRead;
use tokio_stream::StreamExt;

use crate::rest_api::RestAPIConnection;
use crate::{Error, Result, Row};

#[derive(Debug, Clone)]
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

impl RestAPIConnection {
    pub(crate) async fn version(&self) -> Result<String> {
        let (row, query_id) = self.first_row_and_drain("SELECT version()").await?;
        version_from_row(row).map_err(|error| error.with_query_id(query_id.as_deref()))
    }

    /// Internal protocol queries must check later pages for errors, unlike
    /// `QueryBuilder::first`. Keep the originating ID for response shape errors.
    pub(crate) async fn first_row_and_drain(
        &self,
        sql: &str,
    ) -> Result<(Option<Row>, Option<String>)> {
        let mut rows = self.query_iter(sql).await?;
        let query_id = rows.query_id().map(str::to_string);
        let first = rows.next().await.transpose()?;
        while let Some(row) = rows.next().await {
            row?;
        }
        Ok((first, query_id))
    }
}

fn version_from_row(row: Option<Row>) -> Result<String> {
    match row {
        Some(row) => {
            let (version,): (String,) = row.try_into().map_err(Error::into_protocol)?;
            Ok(version)
        }
        None => Ok(String::new()),
    }
}
