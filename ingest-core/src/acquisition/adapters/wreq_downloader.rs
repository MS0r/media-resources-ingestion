//! `wreq`-backed HTTP source downloader adapter.

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use url::Url;
use wreq::{
    Client, RequestBuilder, Response,
    header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue, RANGE, REFERER},
};

use crate::shared::domain::{Headers, error::JobError};

use super::super::app::ports::SourceDownloader;
use super::super::domain::{
    ChunkDownloadResult, DownloadInfo, DownloadOutcome, DownloadSpec, PreflightInfo, RangeSpec,
    ResolvedSourceAuth, filename_from_url,
};

enum StreamResult {
    Completed {
        temp_path: String,
        hash: String,
        bytes_mime: String,
        byte_count: u64,
    },
    ThresholdExceeded {
        byte_count: u64,
    },
}

/// Concrete [`SourceDownloader`] using a shared `wreq::Client`.
#[derive(Clone)]
pub struct WreqDownloader {
    client: Arc<Client>,
}

impl WreqDownloader {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }

    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }
}

fn expand_path(path: &str, filename: &str) -> PathBuf {
    let expanded_path = shellexpand::tilde(path).to_string();
    PathBuf::from(expanded_path).join(filename)
}

/// Apply auth headers to a request builder.
///
/// If a dynamic bearer token is present in `source_auth`, it is used as
/// `Authorization: Bearer <token>`. Otherwise, falls back to the static
/// `authorization` / `cookie` headers from `spec.headers`.
fn apply_auth_headers(
    request: RequestBuilder,
    spec: &DownloadSpec,
    source_auth: &ResolvedSourceAuth,
) -> RequestBuilder {
    let origin = spec.url.origin();
    let request = if let Ok(val) = HeaderValue::from_str(&origin.ascii_serialization()) {
        request.header(REFERER, val)
    } else {
        request
    };

    if let Some(token) = source_auth.bearer() {
        Headers::bearer(token).apply(request)
    } else if let Some(headers) = &spec.headers {
        headers.apply(request)
    } else {
        request
    }
}

fn extract_mime_type(response: &Response) -> String {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|ct| ct.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .map_or("application/octet-stream".to_string(), |s| {
            s.trim().to_string()
        })
}

fn extract_accept_ranges(response: &Response) -> bool {
    response
        .headers()
        .get(ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .map_or(false, |v| v.contains("bytes"))
}

fn build_download_info(spec: &DownloadSpec, response: &Response) -> DownloadInfo {
    let content_length = response.content_length().unwrap_or(0);
    let mut mime_type = extract_mime_type(response);

    if (mime_type == "application/octet-stream" || mime_type == "text/plain")
        && let (Some(name), Some(ext)) = filename_from_url(&spec.url)
    {
        let detection_name = format!("{}.{}", name, ext);
        if let Some(mime) = mime_guess::from_path(&detection_name).first_raw() {
            mime_type = mime.to_string();
        }
    }

    let (filename, mut extension) = match filename_from_url(&spec.url) {
        (Some(name), ext) => {
            let fname = spec.name.clone().unwrap_or(name);
            (fname, ext)
        }
        (None, ext) => (
            spec.name
                .clone()
                .unwrap_or_else(|| "downloaded_file".to_string()),
            ext,
        ),
    };

    if extension.is_none() {
        extension = mime_guess::get_mime_extensions_str(&mime_type)
            .and_then(|exts| exts.first().map(|&s| s.to_string()));
    }

    let extension = extension.unwrap_or_else(|| "bin".to_string());

    tracing::debug!(
        mime_type = %mime_type,
        "Using filename: {}, extension: {}",
        filename,
        extension,
    );

    DownloadInfo {
        filename,
        extension,
        content_length,
        mime_type,
    }
}

/// Stream response body to a temp file, hashing as we go.
/// If `max_bytes` is set and the stream exceeds it, the partial file is
/// deleted and `ThresholdExceeded` is returned.
async fn stream_to_temp(
    response: Response,
    temp_dir: &str,
    filename: &str,
    job_id: &str,
    max_bytes: Option<u64>,
) -> Result<StreamResult, JobError> {
    let temp_path = expand_path(temp_dir, &format!("{}.tmp_{}", filename, job_id))
        .to_string_lossy()
        .to_string();
    let mut file = tokio::fs::File::create(&temp_path).await?;
    let mut stream = response.bytes_stream();
    let mut hasher = Sha256::new();
    let mut header_buf = Vec::with_capacity(3072);
    let mut byte_count: u64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let len = chunk.len() as u64;
        byte_count += len;

        if let Some(limit) = max_bytes {
            if byte_count > limit {
                drop(stream);
                drop(file);
                tokio::fs::remove_file(&temp_path).await.ok();
                tracing::info!(
                    job_id = %job_id,
                    "Download aborted at {} bytes (threshold {})",
                    byte_count, limit
                );
                return Ok(StreamResult::ThresholdExceeded { byte_count });
            }
        }

        hasher.update(&chunk);
        file.write_all(&chunk).await?;
        if header_buf.len() < 3072 {
            let remaining = 3072 - header_buf.len();
            let end = remaining.min(chunk.len());
            header_buf.extend_from_slice(&chunk[..end]);
        }
    }

    file.flush().await?;
    tracing::info!(job_id = %job_id, "Download complete, {} bytes at {}", byte_count, temp_path);
    let hash = hex::encode(hasher.finalize());
    let bytes_mime = mimetype_detector::detect(&header_buf).mime().to_string();

    Ok(StreamResult::Completed {
        temp_path,
        hash,
        bytes_mime,
        byte_count,
    })
}

/// Download a byte-range response (chunk) and return `(temp_path, sha256, byte_count)`.
async fn stream_range_chunk(
    response: Response,
    temp_dir: &str,
    chunk_label: &str,
    job_id: &str,
) -> Result<(String, String, u64), JobError> {
    let temp_path = expand_path(temp_dir, &format!("{}.tmp_{}", chunk_label, job_id))
        .to_string_lossy()
        .to_string();
    let mut file = tokio::fs::File::create(&temp_path).await?;
    let mut stream = response.bytes_stream();
    let mut hasher = Sha256::new();
    let mut byte_count: u64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let len = chunk.len() as u64;
        byte_count += len;
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
    }

    file.flush().await?;
    let hash = hex::encode(hasher.finalize());
    tracing::info!(
        job_id = %job_id, chunk = %chunk_label,
        "Chunk download complete, {} bytes at {}", byte_count, temp_path
    );

    Ok((temp_path, hash, byte_count))
}

async fn initiate_range_response(
    url: &Url,
    offset_start: u64,
    offset_end: u64,
    headers: &Headers,
    client: &Client,
) -> Result<(Response, String), JobError> {
    let range_val = format!("bytes={}-{}", offset_start, offset_end);
    let request = client.get(url.as_str()).header(RANGE, &range_val);

    let origin = url.origin();
    let request = if let Ok(val) = HeaderValue::from_str(&origin.ascii_serialization()) {
        request.header(REFERER, val)
    } else {
        request
    };

    let request = headers.apply(request);
    let response = request.send().await?;

    if !response.status().is_success() && response.status() != 206 {
        return Err(JobError::OtherFatal(format!(
            "Range request failed: HTTP {}",
            response.status()
        )));
    }

    let mime_type = extract_mime_type(&response);
    Ok((response, mime_type))
}

#[async_trait]
impl SourceDownloader for WreqDownloader {
    async fn preflight_head(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
    ) -> Result<PreflightInfo, JobError> {
        let url = source_auth.resolve_url(&spec.url);
        let request = apply_auth_headers(self.client.head(url.as_str()), spec, source_auth);
        let response = request.send().await?;

        if !response.status().is_success() {
            return Err(JobError::OtherFatal(format!(
                "HEAD request failed: HTTP {}",
                response.status()
            )));
        }

        let content_length = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let accept_ranges = extract_accept_ranges(&response);
        let mime_type = extract_mime_type(&response);

        Ok(PreflightInfo {
            content_length,
            accept_ranges,
            mime_type,
        })
    }

    async fn download_file(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
        temp_dir: &str,
        job_id: &str,
        chunk_threshold_bytes: Option<u64>,
        max_stream_bytes: Option<u64>,
    ) -> Result<DownloadOutcome, JobError> {
        let url = source_auth.resolve_url(&spec.url);
        let request = apply_auth_headers(self.client.get(url.as_str()), spec, source_auth);
        let response = request.send().await?;

        if !response.status().is_success() {
            return Err(JobError::OtherFatal(format!(
                "Failed to download file: HTTP {}",
                response.status()
            )));
        }

        tracing::debug!("status = {}", response.status());
        tracing::debug!("version = {:?}", response.version());

        for (k, v) in response.headers() {
            tracing::debug!("{} = {:?}", k, v);
        }

        let resp_content_length = response.content_length();
        let resp_accept_ranges = extract_accept_ranges(&response);
        let mut info = build_download_info(spec, &response);

        if let Some(threshold) = chunk_threshold_bytes
            && let Some(resp_size) = resp_content_length
            && resp_size > threshold
            && resp_accept_ranges
        {
            drop(response);
            return Ok(DownloadOutcome::ChunkedRequired {
                total_size: resp_size,
                info,
            });
        }

        match stream_to_temp(response, temp_dir, &info.filename, job_id, max_stream_bytes).await? {
            StreamResult::Completed {
                temp_path,
                hash,
                bytes_mime,
                byte_count,
            } => {
                info.content_length = byte_count;
                if bytes_mime != "application/octet-stream" {
                    info.mime_type = bytes_mime;
                }
                Ok(DownloadOutcome::Completed {
                    info,
                    temp_path,
                    hash,
                    byte_count,
                    accept_ranges: resp_accept_ranges,
                })
            }
            StreamResult::ThresholdExceeded { byte_count } => {
                Ok(DownloadOutcome::ThresholdExceeded {
                    byte_count,
                    accept_ranges: resp_accept_ranges,
                    info,
                })
            }
        }
    }

    async fn download_chunk_range(
        &self,
        spec: &RangeSpec,
        temp_dir: &str,
        chunk_label: &str,
        job_id: &str,
    ) -> Result<ChunkDownloadResult, JobError> {
        let (response, mime_type) = initiate_range_response(
            &spec.url,
            spec.offset_start,
            spec.offset_end,
            &spec.headers,
            &self.client,
        )
        .await?;

        let (temp_path, hash, byte_count) =
            stream_range_chunk(response, temp_dir, chunk_label, job_id).await?;

        Ok(ChunkDownloadResult {
            temp_path,
            hash,
            byte_count,
            mime_type,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_test_server(payload: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let method = first_line.split_whitespace().next().unwrap_or("");

                    if method == "HEAD" {
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n",
                            payload.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if let Some(range_line) = req
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("range:"))
                    {
                        let spec = range_line
                            .split(':')
                            .nth(1)
                            .unwrap_or("")
                            .trim()
                            .trim_start_matches("bytes=");
                        let mut parts = spec.split('-');
                        let start: usize = parts.next().unwrap_or("0").parse().unwrap_or(0);
                        let end: usize = parts
                            .next()
                            .unwrap_or("0")
                            .parse()
                            .unwrap_or(payload.len().saturating_sub(1))
                            .min(payload.len().saturating_sub(1));
                        let slice = &payload[start..=end];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n",
                            slice.len(),
                            start,
                            end,
                            payload.len()
                        );
                        let _ = socket.write_all(header.as_bytes()).await;
                        let _ = socket.write_all(slice).await;
                    } else {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n",
                            payload.len()
                        );
                        let _ = socket.write_all(header.as_bytes()).await;
                        let _ = socket.write_all(payload).await;
                    }
                });
            }
        });

        format!("http://{}", addr)
    }

    #[tokio::test]
    async fn test_wreq_downloader_preflight_download_and_range() {
        let payload: &'static [u8] = b"hello world from range server";
        let base_url = spawn_test_server(payload).await;
        let url = Url::parse(&format!("{}/sample.txt", base_url)).unwrap();
        let spec = DownloadSpec::new(url.clone());
        let downloader = WreqDownloader::new(Arc::new(Client::new()));

        let preflight = downloader
            .preflight_head(&spec, &ResolvedSourceAuth::None)
            .await
            .unwrap();
        assert_eq!(preflight.content_length, Some(payload.len() as u64));
        assert!(preflight.accept_ranges);
        assert_eq!(preflight.mime_type, "text/plain");

        let tmp = tempfile::tempdir().unwrap();
        let tmp_str = tmp.path().to_str().unwrap();

        // Threshold triggers ChunkedRequired when exceeded
        let outcome = downloader
            .download_file(
                &spec,
                &ResolvedSourceAuth::None,
                tmp_str,
                "job-chunked",
                Some(5),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            DownloadOutcome::ChunkedRequired { total_size, .. } if total_size == payload.len() as u64
        ));

        // Full download
        let outcome = downloader
            .download_file(
                &spec,
                &ResolvedSourceAuth::None,
                tmp_str,
                "job-full",
                None,
                None,
            )
            .await
            .unwrap();
        match outcome {
            DownloadOutcome::Completed {
                info,
                temp_path,
                hash,
                byte_count,
                accept_ranges,
            } => {
                assert_eq!(byte_count, payload.len() as u64);
                assert!(accept_ranges);
                assert_eq!(info.filename, "sample");
                assert_eq!(info.extension, "txt");
                let expected_hash = hex::encode(Sha256::digest(payload));
                assert_eq!(hash, expected_hash);
                let disk_bytes = tokio::fs::read(&temp_path).await.unwrap();
                assert_eq!(disk_bytes, payload);
            }
            other => panic!("expected Completed, got {:?}", other),
        }

        // Range download
        let range_spec = RangeSpec {
            url,
            offset_start: 6,
            offset_end: 10,
            headers: Headers::default(),
        };
        let chunk = downloader
            .download_chunk_range(&range_spec, tmp_str, "chunk_00000", "chunk-1")
            .await
            .unwrap();
        assert_eq!(chunk.byte_count, 5);
        assert_eq!(chunk.hash, hex::encode(Sha256::digest(b"world")));
        assert_eq!(tokio::fs::read(&chunk.temp_path).await.unwrap(), b"world");
    }
}
