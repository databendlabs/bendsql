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

/// The URL and headers come from the server's PRESIGN result, so invalid
/// values are protocol errors. The messages leave out the values because
/// presigned URLs and headers carry credentials.
fn parse_presigned(presigned: &PresignedResponse) -> Result<(Url, HeaderMap)> {
    let url = Url::parse(&presigned.url)
        .map_err(|e| Error::Protocol(format!("invalid presigned url from server: {e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::Protocol(format!(
            "invalid presigned url from server: unsupported scheme {}",
            url.scheme()
        )));
    }
    let mut headers = HeaderMap::new();
    for (k, v) in &presigned.headers {
        let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
            Error::Protocol(format!(
                "invalid presigned header name {k:?} from server: {e}"
            ))
        })?;
        let value = HeaderValue::from_str(v).map_err(|e| {
            Error::Protocol(format!(
                "invalid presigned header value for {k:?} from server: {e}"
            ))
        })?;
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
    let (url, mut headers) = parse_presigned(&presigned)?;
    headers.insert(CONTENT_LENGTH, HeaderValue::from(size));
    let client = HttpClient::new();
    let builder = client.put(url).headers(headers);
    let stream = Body::wrap_stream(ReaderStream::new(data));
    let resp = builder.body(stream).send().await?;
    let status = resp.status();
    let body = resp.bytes().await?;
    match status {
        StatusCode::OK => Ok(()),
        _ => Err(Error::IO(format!(
            "Upload with presigned url failed: {}",
            String::from_utf8_lossy(&body)
        ))),
    }
}

pub async fn presign_download_from_stage(
    presigned: PresignedResponse,
    local_path: &Path,
) -> Result<u64> {
    if let Some(p) = local_path.parent() {
        tokio::fs::create_dir_all(p).await?;
    }
    let (url, headers) = parse_presigned(&presigned)?;
    let client = HttpClient::new();
    let resp = client.get(url).headers(headers).send().await?;
    let status = resp.status();
    match status {
        StatusCode::OK => {
            let mut file = tokio::fs::File::create(local_path).await?;
            let mut body = resp.bytes_stream();
            while let Some(chunk) = body.next().await {
                file.write_all(&chunk?).await?;
            }
            file.flush().await?;
            let metadata = file.metadata().await?;
            Ok(metadata.len())
        }
        _ => Err(Error::IO(format!(
            "Download with presigned url failed: {status}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn presigned(url: &str, headers: &[(&str, &str)]) -> PresignedResponse {
        PresignedResponse {
            method: "PUT".to_string(),
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            url: url.to_string(),
        }
    }

    #[test]
    fn invalid_presigned_values_are_protocol_errors() {
        let ok = "https://s3.example.com/bucket/key?sig=1";
        for p in [
            presigned("not a url", &[]),
            presigned("ftp://host/key", &[]),
            presigned(ok, &[("bad name", "v")]),
            presigned(ok, &[("host", "bad\nvalue")]),
        ] {
            let err = parse_presigned(&p).err().unwrap();
            assert!(matches!(err, Error::Protocol(_)), "{err:?}");
        }
        let (_, headers) = parse_presigned(&presigned(ok, &[("host", "s3.example.com")])).unwrap();
        assert_eq!(headers["host"], "s3.example.com");
    }
}
