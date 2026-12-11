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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::{collections::BTreeMap, path::Path};

use log::info;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_LENGTH};
use reqwest::{Body, Client as HttpClient, StatusCode};
use tokio::io::AsyncRead;
use tokio::io::AsyncWriteExt;
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;

use url::Url;

use crate::error::{Error, RequestKind, Result};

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
    /// `upload` is the operation that was requested, not the method the
    /// server reported.
    pub fn validate_from_server(&self, upload: bool) -> Result<()> {
        let expected = if upload { "PUT" } else { "GET" };
        if !self.method.eq_ignore_ascii_case(expected) {
            return Err(Error::protocol(format!(
                "unexpected method {:?} in PRESIGN result, expected {expected}",
                self.method
            )));
        }
        parse_presigned(self, upload)
            .map(|_| ())
            .map_err(|e| Error::protocol(format!("{e} in PRESIGN result")))
    }
}

/// Parses the URL and headers of a presigned request. The caller maps the
/// error: these helpers take caller-built values (`BadArgument`), while the
/// client checks a PRESIGN result as server data (`Protocol`). Messages leave
/// out the values because presigned URLs and headers carry credentials.
/// Uploads skip `Content-Length` and send the actual size instead; downloads
/// keep it, since a signature may cover it.
fn parse_presigned(
    presigned: &PresignedResponse,
    upload: bool,
) -> std::result::Result<(Url, HeaderMap), String> {
    let url = Url::parse(&presigned.url).map_err(|e| format!("invalid presigned url: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "invalid presigned url: unsupported scheme {}",
            url.scheme()
        ));
    }
    let mut headers = HeaderMap::new();
    for (k, v) in &presigned.headers {
        if upload && k.eq_ignore_ascii_case(CONTENT_LENGTH.as_str()) {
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

/// Object stores may redirect presigned requests, so redirects are followed.
/// The flag records whether one was: the first hop then already received the
/// request, and a later connect failure is not safe to retry.
fn presign_client() -> Result<(HttpClient, Arc<AtomicBool>)> {
    let redirected = Arc::new(AtomicBool::new(false));
    let flag = redirected.clone();
    let client = HttpClient::builder()
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() > 10 {
                attempt.error("too many redirects")
            } else {
                flag.store(true, Ordering::Relaxed);
                attempt.follow()
            }
        }))
        .build()
        .map_err(Error::from_build)?;
    Ok((client, redirected))
}

pub async fn presign_upload_to_stage(
    presigned: PresignedResponse,
    data: Reader,
    size: u64,
) -> Result<()> {
    info!("upload to stage with presigned url, size: {size}");
    let (url, mut headers) = parse_presigned(&presigned, true).map_err(Error::bad_argument)?;
    headers.insert(CONTENT_LENGTH, HeaderValue::from(size));
    let (client, redirected) = presign_client()?;
    let stream = Body::wrap_stream(ReaderStream::new(data));
    // Built before sending, so an invalid request is reported as not sent.
    let request = client
        .put(url)
        .headers(headers)
        .body(stream)
        .build()
        .map_err(Error::from_build)?;
    // Sent once, never retried.
    let result = async {
        let resp = client
            .execute(request)
            .await
            .map_err(|e| Error::from_send(e, redirected.load(Ordering::Relaxed)))?;
        let status = resp.status();
        let body = resp.bytes().await.map_err(Error::from_body)?;
        match status {
            StatusCode::OK => Ok(()),
            _ => Err(Error::http_status(status, &body)),
        }
    }
    .await;
    result.map_err(|error| {
        error
            .with_attempts(1)
            .with_request_kind(RequestKind::UploadToStage)
    })
}

pub async fn presign_download_from_stage(
    presigned: PresignedResponse,
    local_path: &Path,
) -> Result<u64> {
    if let Some(parent) = local_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| Error::file_io("create directory", parent, e))?;
    }
    let (url, headers) = parse_presigned(&presigned, false).map_err(Error::bad_argument)?;
    let (client, redirected) = presign_client()?;
    let request = client
        .get(url)
        .headers(headers)
        .build()
        .map_err(Error::from_build)?;
    // Sent once, never retried. A local file error is not the request's.
    let sent = |error: Error| {
        error
            .with_attempts(1)
            .with_request_kind(RequestKind::DownloadFromStage)
    };
    let resp = client
        .execute(request)
        .await
        .map_err(|e| sent(Error::from_send(e, redirected.load(Ordering::Relaxed))))?;
    let status = resp.status();
    match status {
        StatusCode::OK => {
            let mut file = tokio::fs::File::create(local_path)
                .await
                .map_err(|e| Error::file_io("create file", local_path, e))?;
            let mut body = resp.bytes_stream();
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|e| sent(Error::from_body(e)))?;
                file.write_all(&chunk)
                    .await
                    .map_err(|e| Error::file_io("write to file", local_path, e))?;
            }
            file.flush()
                .await
                .map_err(|e| Error::file_io("flush file", local_path, e))?;
            let metadata = file
                .metadata()
                .await
                .map_err(|e| Error::file_io("read file metadata for", local_path, e))?;
            Ok(metadata.len())
        }
        _ => Err(sent(Error::http_status(status, b""))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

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

    async fn closed_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    }

    async fn upload(url: String) -> Error {
        let data: Reader = Box::new(std::io::Cursor::new(b"abc".to_vec()));
        presign_upload_to_stage(presigned(&url, &[]), data, 3)
            .await
            .unwrap_err()
    }

    #[tokio::test]
    async fn download_directory_error_preserves_context_and_source() {
        use std::error::Error as _;

        let parent = tempfile::NamedTempFile::new().unwrap();
        let local_path = parent.path().join("download.csv");
        // The local directory error occurs before the URL is used.
        let err = presign_download_from_stage(presigned("unused", &[]), &local_path)
            .await
            .unwrap_err();

        assert!(matches!(err.kind(), crate::ErrorKind::IO { .. }));
        assert_eq!(err.sql_state(), crate::sql_state::IO_ERROR);
        assert!(err.to_string().contains(&format!(
            "cannot create directory {}: ",
            parent.path().display()
        )));
        assert!(err.source().unwrap().is::<std::io::Error>());
        assert_eq!(err.attempts(), 0);
    }

    #[tokio::test]
    async fn upload_is_safe_to_retry_only_if_never_sent() {
        let closed = closed_port().await;
        let err = upload(format!("http://127.0.0.1:{closed}/key")).await;
        assert!(err.is_connect_failed(), "{err:?}");
        assert_eq!(err.attempts(), 1, "{err:?}");

        // The first hop receives the whole PUT, then redirects to a closed
        // port or to an unsupported scheme.
        for location in [
            format!("http://127.0.0.1:{closed}/key"),
            "ftp://127.0.0.1/key".to_string(),
        ] {
            let err = upload_redirected_to(location).await;
            assert!(err.is_outcome_unknown(), "{err:?}");
            assert_eq!(err.attempts(), 1, "{err:?}");
        }
    }

    /// Answer one request with `status` and a body cut short when `cut`.
    async fn answer_once(status: u16, cut: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut chunk = [0_u8; 1024];
            let _ = stream.read(&mut chunk).await;
            let reply = if cut {
                format!("HTTP/1.1 {status} X\r\nContent-Length: 100\r\nConnection: close\r\n\r\nab")
            } else {
                format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            };
            let _ = stream.write_all(reply.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        port
    }

    #[tokio::test]
    async fn presigned_requests_count_one_attempt_once_sent() {
        // A non-200 answer and a body cut short, for upload and download.
        for (status, cut) in [(403, false), (200, true)] {
            let port = answer_once(status, cut).await;
            let err = upload(format!("http://127.0.0.1:{port}/key")).await;
            assert_eq!(err.attempts(), 1, "{status} {cut}: {err:?}");

            let dir = tempfile::tempdir().unwrap();
            let port = answer_once(status, cut).await;
            let mut download = presigned(&format!("http://127.0.0.1:{port}/key"), &[]);
            download.method = "GET".to_string();
            let err = presign_download_from_stage(download, &dir.path().join("f"))
                .await
                .unwrap_err();
            assert_eq!(err.attempts(), 1, "{status} {cut}: {err:?}");
        }
        // Not sent: an invalid presigned request, or a local file error.
        let err = upload("not a url".to_string()).await;
        assert_eq!(err.attempts(), 0, "{err:?}");
    }

    async fn upload_redirected_to(location: String) -> Error {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\nabc") {
                let mut chunk = [0_u8; 1024];
                let n = stream.read(&mut chunk).await.unwrap();
                assert_ne!(n, 0);
                request.extend_from_slice(&chunk[..n]);
            }
            let reply = format!(
                "HTTP/1.1 303 See Other\r\nLocation: {location}\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        let err = upload(format!("http://127.0.0.1:{port}/key")).await;
        server.await.unwrap();
        err
    }
}
