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

use std::{collections::BTreeMap, path::Path};

use log::info;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_LENGTH};
use reqwest::{Body, Client as HttpClient, StatusCode};
use tokio::io::AsyncRead;
use tokio::io::AsyncWriteExt;
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;

use url::Url;

use crate::error::{Error, Result};

pub type Reader = Box<dyn AsyncRead + Send + Sync + Unpin + 'static>;

#[derive(Debug, Clone, Copy)]
pub enum PresignMode {
    Auto,
    Detect,
    On,
    Off,
}

pub struct PresignedResponse {
    pub method: String,
    pub headers: BTreeMap<String, String>,
    pub url: String,
}

impl PresignedResponse {
    /// Check a PRESIGN result received from the server. The upload and
    /// download helpers report the same problems as `BadArgument`, since they
    /// also accept caller-built values.
    pub fn validate_from_server(&self) -> Result<()> {
        parse_presigned(self)
            .map(|_| ())
            .map_err(|e| Error::Protocol(format!("{e} in PRESIGN result")))
    }
}

/// Parses the URL and headers of a presigned request. The caller maps the
/// error: these helpers take caller-built values (`BadArgument`), while the
/// client checks a PRESIGN result as server data (`Protocol`). Messages leave
/// out the values because presigned URLs and headers carry credentials.
/// `Content-Length` is skipped: uploads send the actual size instead.
fn parse_presigned(presigned: &PresignedResponse) -> std::result::Result<(Url, HeaderMap), String> {
    let url = Url::parse(&presigned.url).map_err(|e| format!("invalid presigned url: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "invalid presigned url: unsupported scheme {}",
            url.scheme()
        ));
    }
    let mut headers = HeaderMap::new();
    for (k, v) in &presigned.headers {
        if k.eq_ignore_ascii_case(CONTENT_LENGTH.as_str()) {
            continue;
        }
        let name = HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| format!("invalid presigned header name {k:?}: {e}"))?;
        let value = HeaderValue::from_str(v)
            .map_err(|e| format!("invalid presigned header value for {k:?}: {e}"))?;
        headers.append(name, value);
    }
    Ok((url, headers))
}

pub async fn presign_upload_to_stage(
    presigned: PresignedResponse,
    data: Reader,
    size: u64,
) -> Result<()> {
    info!("upload to stage with presigned url, size: {size}");
    let (url, mut headers) = parse_presigned(&presigned).map_err(Error::BadArgument)?;
    headers.insert(CONTENT_LENGTH, HeaderValue::from(size));
    let client = HttpClient::new();
    let builder = client.put(url).headers(headers);
    let stream = Body::wrap_stream(ReaderStream::new(data));
    let resp = builder
        .body(stream)
        .send()
        .await
        .map_err(|e| Error::from_send(e, false))?;
    let status = resp.status();
    let body = resp.bytes().await.map_err(Error::from_body)?;
    match status {
        StatusCode::OK => Ok(()),
        _ => Err(Error::response_error(status, &body)),
    }
}

pub async fn presign_download_from_stage(
    presigned: PresignedResponse,
    local_path: &Path,
) -> Result<u64> {
    if let Some(p) = local_path.parent() {
        tokio::fs::create_dir_all(p).await?;
    }
    let (url, headers) = parse_presigned(&presigned).map_err(Error::BadArgument)?;
    let client = HttpClient::new();
    let resp = client
        .get(url)
        .headers(headers)
        .send()
        .await
        .map_err(|e| Error::from_send(e, false))?;
    let status = resp.status();
    match status {
        StatusCode::OK => {
            let mut file = tokio::fs::File::create(local_path).await?;
            let mut body = resp.bytes_stream();
            while let Some(chunk) = body.next().await {
                file.write_all(&chunk.map_err(Error::from_body)?).await?;
            }
            file.flush().await?;
            let metadata = file.metadata().await?;
            Ok(metadata.len())
        }
        _ => Err(Error::response_error(status, b"")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presigned_content_length_is_ignored() {
        let presigned = PresignedResponse {
            method: "PUT".to_string(),
            headers: BTreeMap::from([("Content-LENGTH".to_string(), "not a number\n".to_string())]),
            url: "https://s3.example.com/key".to_string(),
        };
        let (_, headers) = parse_presigned(&presigned).unwrap();
        assert!(headers.get(CONTENT_LENGTH).is_none());
    }
}
