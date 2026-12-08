use async_trait::async_trait;
use chrono::Utc;

use crate::{
    AppConfig,
    domain::ResolvedSourceAuth,
    error::{AuthResolutionError, JobErrorOutcome},
    job::{ChunkJob, FileJob, FileJobSpec, JobEffect, JobOutcome, JobStatus},
    models::{ChunkRef, CompressionOverride, GenericCompressionStrategy},
    storage::{Provider, ProviderCache},
};

use super::{
    JobContext,
    compression::{
        compress_generic_local, generic_compression_extension, generic_compression_name,
    },
    download::{
        StreamResult, download_range_chunk, download_to_temp, extract_file_job, initiate_download,
        initiate_head, initiate_range_download,
    },
    handle::{handle_duplicate, handle_new_file},
};
use crate::handlers::jobs::download::filename_from_url;

pub struct FileJobHandler;
pub struct ChunkJobHandler;

/// Parse a human-readable size like "128MB" or "16MB" into bytes.
fn parse_chunk_size(s: &str) -> u64 {
    let s = s.trim().to_uppercase();
    if let Some(n) = s.strip_suffix("GB") {
        n.trim().parse::<u64>().unwrap_or(1) * 1024 * 1024 * 1024
    } else if let Some(n) = s.strip_suffix("MB") {
        n.trim().parse::<u64>().unwrap_or(128) * 1024 * 1024
    } else if let Some(n) = s.strip_suffix("KB") {
        n.trim().parse::<u64>().unwrap_or(128) * 1024
    } else {
        s.parse::<u64>().unwrap_or(128 * 1024 * 1024)
    }
}

/// Pick a sensible default chunk compression strategy based on the source MIME type.
///
/// Resolve the source auth token for a resource.
///
/// Returns `Some(token)` if a dynamic OAuth token should be used,
/// `None` if static headers or no auth are configured.
///
/// For S3 sources, this generates a pre-signed URL and stores it in the
/// returned data so the caller can replace the resource URL.
pub(crate) async fn resolve_source_auth(
    resource: &FileJobSpec,
    provider_cache: &ProviderCache,
) -> Result<ResolvedSourceAuth, AuthResolutionError> {
    let config = resource.config.as_ref();
    let source_auth = config
        .and_then(|c| c.source_auth)
        .unwrap_or(crate::domain::SourceAuth::Auto);

    let resolved = source_auth.resolve_for_url(&resource.url);

    match resolved {
        crate::domain::SourceAuth::None | crate::domain::SourceAuth::Headers => {
            Ok(ResolvedSourceAuth::None)
        }
        crate::domain::SourceAuth::Gdrive | crate::domain::SourceAuth::Dropbox => {
            let name = match resolved {
                crate::domain::SourceAuth::Gdrive => "gdrive",
                crate::domain::SourceAuth::Dropbox => "dropbox",
                _ => unreachable!(),
            };
            let tp = provider_cache
                .get_token_provider(name)
                .ok_or_else(|| AuthResolutionError::Unregistered(name.to_string()))?;
            let token = tp
                .access_token()
                .await
                .map_err(|e| AuthResolutionError::TokenRefresh {
                    provider: name.to_string(),
                    error: e.to_string(),
                })?;
            Ok(ResolvedSourceAuth::Bearer(token))
        }
        crate::domain::SourceAuth::S3Presigned => {
            // S3 source: generate a pre-signed URL for the full object.
            tracing::info!("S3 source auth: generating pre-signed URL");
            match generate_s3_presigned_url(resource.url.as_str()).await {
                Ok(presigned_url) => {
                    tracing::info!("Generated pre-signed S3 URL");
                    let url = url::Url::parse(&presigned_url)
                        .map_err(|e| AuthResolutionError::S3Presign(e.to_string()))?;
                    Ok(ResolvedSourceAuth::PresignedUrl(url))
                }
                Err(e) => Err(AuthResolutionError::S3Presign(e)),
            }
        }
        crate::domain::SourceAuth::Auto => unreachable!("resolve_for_url replaces Auto"),
    }
}

/// Attempt to generate a pre-signed URL for an S3 object.
async fn generate_s3_presigned_url(url: &str) -> Result<String, String> {
    use aws_sdk_s3::presigning::PresigningConfig;
    use std::time::Duration;

    let bucket =
        std::env::var("AWS_BUCKET").map_err(|_| "AWS_BUCKET env var not set".to_string())?;

    // Extract key from URL path
    let parsed = url::Url::parse(url).map_err(|e| format!("Invalid URL: {e}"))?;
    let key = parsed
        .path_segments()
        .map(|s| s.collect::<Vec<_>>().join("/"))
        .unwrap_or_default();

    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let client = aws_sdk_s3::Client::new(&config);

    let presigned_config = PresigningConfig::expires_in(Duration::from_secs(3600))
        .map_err(|e| format!("Invalid presigning config: {e}"))?;

    let presigned_request = client
        .get_object()
        .bucket(&bucket)
        .key(&key)
        .presigned(presigned_config)
        .await
        .map_err(|e| format!("S3 presigning failed: {e}"))?;

    Ok(presigned_request.uri().to_string())
}

/// Extract auth headers from resource config for chunk jobs. A pre-signed URL
/// carries its auth in the URL itself, so no header is emitted.
fn resolve_auth_for_chunks(
    resource: &FileJobSpec,
    resolved: &ResolvedSourceAuth,
) -> (Option<String>, Option<String>) {
    if let Some(token) = resolved.bearer() {
        (Some(format!("Bearer {}", token)), None)
    } else if resolved.presigned_url().is_some() {
        (None, None)
    } else {
        resource
            .config
            .as_ref()
            .and_then(|c| c.headers.as_ref())
            .map(|h| (h.authorization.clone(), h.cookie.clone()))
            .unwrap_or_default()
    }
}

async fn spawn_chunk_jobs(
    file_job: &FileJob,
    total_size: u64,
    config: &AppConfig,
    resolved_auth: &ResolvedSourceAuth,
    mime: &str,
) -> Result<Vec<ChunkJob>, JobErrorOutcome> {
    let chunk_size = match &file_job.chunk_size {
        Some(s) => parse_chunk_size(s),
        None => parse_chunk_size(&config.chunk_size),
    };
    let total_chunks = ((total_size + chunk_size - 1) / chunk_size) as u32;
    let resource = &file_job.spec;

    let (auth, cookie) = resolve_auth_for_chunks(resource, resolved_auth);

    // Always set a compression_strategy. If the user didn't pick one
    // explicitly, fall back to a MIME-aware default (see
    // `default_chunk_compression`). This guarantees the stored manifest
    // has a non-null `compression` field, so reassembly never silently
    // falls through to the passthrough branch.
    let compression_strategy = resource
        .config
        .as_ref()
        .and_then(|c| c.compression_override.as_ref())
        .and_then(|co| match co {
            CompressionOverride::Generic(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_else(|| crate::compression::plan::default_chunk_compression(mime));

    let resource_name = resource.name.clone().unwrap_or_else(|| {
        filename_from_url(&resource.url)
            .0
            .unwrap_or_else(|| "file".to_string())
    });

    let base_path: &str = resource
        .dest
        .as_ref()
        .and_then(|d| d.path.as_ref())
        .map(|p| p.trim_end_matches('/'))
        .unwrap_or_else(|| config.default_path.trim_end_matches('/'));
    let dest_folder = format!("{}/{}", base_path, resource_name);

    let dest_provider = resource
        .dest
        .as_ref()
        .and_then(|d| d.provider.clone())
        .unwrap_or(Provider::Local);

    let now = Utc::now();
    let build_chunk = |i: u32| {
        let offset_start = (i as u64) * chunk_size;
        let offset_end = ((i as u64 + 1) * chunk_size - 1).min(total_size.saturating_sub(1));

        let chunk_url = resolved_auth
            .presigned_url()
            .cloned()
            .unwrap_or_else(|| resource.url.clone());

        ChunkJob {
            _id: uuid::Uuid::new_v4().to_string(),
            parent_job_id: file_job._id.clone(),
            file_hash: None,
            chunk_index: i,
            offset_start,
            offset_end,
            priority: file_job.priority as i64,
            status: JobStatus::Pending,
            retry_count: 0,
            created_at: now,
            updated_at: now,
            chunk_hash: None,
            error: None,
            worker_id: None,
            started_at: None,
            finished_at: None,
            retry_after: None,
            url: chunk_url,
            authorization: auth.clone(),
            cookie: cookie.clone(),
            dest_path: format!("{}/chunk_{:05}.bin", dest_folder, i),
            storage: dest_provider.clone(),
            total_chunks,
            total_file_size: total_size,
            compression_strategy: Some(compression_strategy.clone()),
        }
    };

    let mut chunks: Vec<ChunkJob> = Vec::with_capacity(total_chunks as usize);
    chunks.extend((0..total_chunks).map(build_chunk));

    tracing::info!(
        file_job_id = %file_job._id,
        total_size,
        chunk_size,
        total_chunks,
        "Spawning {} chunk jobs",
        total_chunks
    );

    Ok(chunks)
}

#[async_trait]
impl super::JobHandler for FileJobHandler {
    async fn execute(&self, ctx: &JobContext) -> Result<JobOutcome, JobErrorOutcome> {
        let file_job = extract_file_job(&ctx.job)?;
        let resource = &file_job.spec;
        let threshold_bytes = ctx.config.compression_threshold_mb * 1024 * 1024;
        let pr = ctx.progress.as_ref();

        // ── Phase 1: HEAD preflight ──────────────────────────────────────
        if let Some(pr) = pr {
            pr.report("preflight", 1, Some(7), None).await;
        }
        let (head_size, head_ranges, head_mime) =
            match initiate_head(resource, &ctx.http_client, &ctx.source_auth).await {
                Ok(info) => (info.content_length, info.accept_ranges, info.mime_type),
                Err(e) => {
                    tracing::warn!(error = %e, "HEAD preflight failed, falling back to GET");
                    (None, false, "application/octet-stream".to_string())
                }
            };

        if let Some(size) = head_size {
            if size > threshold_bytes {
                if head_ranges {
                    if let Some(pr) = pr {
                        pr.report("splitting", 2, Some(7), Some("Spawning chunk jobs"))
                            .await;
                    }
                    let chunks =
                        spawn_chunk_jobs(file_job, size, &ctx.config, &ctx.source_auth, &head_mime)
                            .await?;
                    return Ok(JobOutcome::Done(JobEffect::ChunksSpawned { chunks }));
                }
                tracing::warn!(
                    "File {} bytes exceeds threshold but server doesn't support Range — downloading full",
                    size
                );
            }
        }

        // ── Phase 2: GET + stream ────────────────────────────────────────
        if let Some(pr) = pr {
            pr.report("download", 2, Some(7), None).await;
        }
        let (response, mut download) =
            initiate_download(resource, &ctx.http_client, &ctx.source_auth).await?;

        let resp_content_length = response.content_length();
        let resp_accept_ranges = response
            .headers()
            .get(wreq::header::ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map_or(false, |v| v.contains("bytes"));

        // Re-check with response headers (may differ from HEAD)
        if let Some(resp_size) = resp_content_length {
            if resp_size > threshold_bytes && resp_accept_ranges {
                drop(response);
                if let Some(pr) = pr {
                    pr.report("splitting", 2, Some(7), Some("Spawning chunk jobs"))
                        .await;
                }
                let chunks = spawn_chunk_jobs(
                    file_job,
                    resp_size,
                    &ctx.config,
                    &ctx.source_auth,
                    &download.mime_type,
                )
                .await?;
                return Ok(JobOutcome::Done(JobEffect::ChunksSpawned { chunks }));
            }
        }

        // ── Phase 3: stream download ─────────────────────────────────────
        let stream_result = download_to_temp(
            response,
            &ctx.config.temp_dir,
            &download.filename,
            &file_job._id,
            None,
        )
        .await?;

        let (temp_path, hash_hex, _mime_type, byte_count) = match stream_result {
            StreamResult::Completed {
                temp_path,
                hash,
                bytes_mime,
                byte_count,
            } => {
                download.content_length = byte_count;
                if bytes_mime != "application/octet-stream" {
                    download.mime_type = bytes_mime;
                }
                (temp_path, hash, download.mime_type.clone(), byte_count)
            }
            StreamResult::ThresholdExceeded { byte_count } => {
                tracing::info!(
                    "Stream exceeded threshold ({} > {}), switching to Range",
                    byte_count,
                    threshold_bytes
                );

                if resp_accept_ranges {
                    let chunks = spawn_chunk_jobs(
                        file_job,
                        byte_count,
                        &ctx.config,
                        &ctx.source_auth,
                        &download.mime_type,
                    )
                    .await?;
                    return Ok(JobOutcome::Done(JobEffect::ChunksSpawned { chunks }));
                } else {
                    return Err(JobErrorOutcome::Fatal(format!(
                        "File exceeds {} MB threshold (streamed {} bytes) but server does not \
                         support Range requests — cannot chunk",
                        ctx.config.compression_threshold_mb, byte_count
                    )));
                }
            }
        };

        download.content_length = byte_count;

        // ── Phase 4: dedup check ─────────────────────────────────────────
        if let Some(pr) = pr {
            pr.report("dedup", 3, Some(7), None).await;
        }
        // Only a materialised recording (real storage_path) counts as a
        // duplicate. A crashed earlier attempt can never leave a poisoned
        // placeholder behind because metadata is written after upload.
        if let Some(existing) = ctx.db.find_materialised_file(&hash_hex).await? {
            handle_duplicate(&temp_path, &existing.file_hash).await?;
            return Ok(JobOutcome::Done(JobEffect::DuplicateSkipped));
        }

        // ── Phase 5: handle (compress + upload + metadata) ───────────────
        if let Some(pr) = pr {
            pr.report("compressing", 5, Some(7), None).await;
        }
        handle_new_file(ctx, file_job, download, temp_path, hash_hex).await
    }
}

#[async_trait]
impl super::JobHandler for ChunkJobHandler {
    async fn execute(&self, ctx: &JobContext) -> Result<JobOutcome, JobErrorOutcome> {
        let chunk_job = ctx.chunk_job();

        tracing::info!(
            job_id = %chunk_job._id,
            "Processing chunk {} (bytes {}-{})",
            chunk_job.chunk_index,
            chunk_job.offset_start,
            chunk_job.offset_end,
        );

        let auth = chunk_job.authorization.as_deref();
        let cookie = chunk_job.cookie.as_deref();
        let headers = crate::models::Headers {
            authorization: auth.map(|s| s.to_string()),
            cookie: cookie.map(|s| s.to_string()),
        };

        let (response, mime) = initiate_range_download(
            &chunk_job.url,
            chunk_job.offset_start,
            chunk_job.offset_end,
            &headers,
            &ctx.http_client,
        )
        .await?;

        let chunk_label = format!("chunk_{:05}", chunk_job.chunk_index);
        let (temp_path, chunk_hash, byte_count) =
            download_range_chunk(response, &ctx.config.temp_dir, &chunk_label, &chunk_job._id)
                .await?;

        // Determine the compression strategy for the chunk
        let strategy = chunk_job
            .compression_strategy
            .clone()
            .unwrap_or_else(|| crate::compression::plan::default_chunk_compression(&mime));

        let (compressed_path, compressed_size, applied_strategy) = match compress_generic_local(
            &temp_path,
            &chunk_label,
            &strategy,
            ctx.config.compression_quality,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        {
            Ok(result) => result,
            Err(e) => {
                tracing::warn!(
                    job_id = %chunk_job._id,
                    error = %e,
                    "Chunk compression failed: keeping original bytes"
                );
                let original_size = std::fs::metadata(&temp_path)
                    .map(|m| m.len())
                    .unwrap_or(byte_count);
                (
                    temp_path.clone(),
                    original_size,
                    GenericCompressionStrategy::OriginalFormat,
                )
            }
        };

        // Record the actually-applied strategy so finalize and reassembly
        // see the real choice (not the requested one).
        // B4a: this is also written to ChunkRef.compression at finalize.

        let ext = generic_compression_extension(&applied_strategy);
        let storage_path = if ext.is_empty() {
            chunk_job.dest_path.clone()
        } else {
            format!("{}.{}", chunk_job.dest_path, ext)
        };

        // Upload compressed chunk
        {
            let mut file = tokio::fs::File::open(&compressed_path)
                .await
                .map_err(|e| JobErrorOutcome::Retryable(e.to_string()))?;
            ctx.storage.upload(&storage_path, &mut file).await?;
        }

        // Cleanup temp files
        tokio::fs::remove_file(&compressed_path).await.ok();
        if compressed_path != temp_path {
            tokio::fs::remove_file(&temp_path).await.ok();
        }

        let chunk_ref = ChunkRef {
            hash: chunk_hash,
            size_original: byte_count,
            size_compressed: Some(compressed_size),
            storage_path,
            compression: generic_compression_name(&applied_strategy).to_string(),
            offset_start: chunk_job.offset_start,
            offset_end: chunk_job.offset_end,
        };

        Ok(JobOutcome::Done(JobEffect::ChunkStored { chunk_ref, mime }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_chunk_size_mb() {
        assert_eq!(parse_chunk_size("128MB"), 128 * 1024 * 1024);
        assert_eq!(parse_chunk_size(" 64MB "), 64 * 1024 * 1024);
    }

    #[test]
    fn test_parse_chunk_size_gb() {
        assert_eq!(parse_chunk_size("1GB"), 1024 * 1024 * 1024);
        assert_eq!(parse_chunk_size("2GB"), 2 * 1024 * 1024 * 1024);
    }

    #[test]
    fn test_parse_chunk_size_kb() {
        assert_eq!(parse_chunk_size("512KB"), 512 * 1024);
        assert_eq!(parse_chunk_size("1024KB"), 1024 * 1024);
    }

    #[test]
    fn test_parse_chunk_size_raw_bytes() {
        assert_eq!(parse_chunk_size("1048576"), 1048576);
    }

    #[test]
    fn test_parse_chunk_size_empty() {
        assert_eq!(parse_chunk_size(""), 128 * 1024 * 1024);
    }

    #[test]
    fn test_parse_chunk_size_garbage() {
        assert_eq!(parse_chunk_size("xyz"), 128 * 1024 * 1024);
    }

    #[test]
    fn test_resolved_source_auth_kinds() {
        let url = url::Url::parse("https://s3.amazonaws.com/file").unwrap();
        assert_eq!(ResolvedSourceAuth::None.bearer(), None);
        assert_eq!(
            ResolvedSourceAuth::Bearer("tok".into()).bearer(),
            Some("tok")
        );
        assert_eq!(
            ResolvedSourceAuth::PresignedUrl(url.clone()).presigned_url(),
            Some(&url)
        );
        assert_eq!(
            ResolvedSourceAuth::PresignedUrl(url.clone())
                .resolve_url(&url::Url::parse("https://example.com/x").unwrap()),
            &url
        );
        assert_eq!(
            ResolvedSourceAuth::None
                .resolve_url(&url::Url::parse("https://example.com/x").unwrap())
                .as_str(),
            "https://example.com/x"
        );
    }

    #[test]
    fn test_default_chunk_compression_passthrough_for_compressed_formats() {
        // Already-compressed formats must use OriginalFormat to avoid
        // the gzip-on-incompressible-data growth bug.
        for mime in [
            "application/x-rar",
            "application/zip",
            "application/x-7z-compressed",
            "application/x-bzip2",
            "application/x-xz",
            "application/x-lz4",
            "application/pdf",
            "video/mp4",
            "video/x-matroska",
            "video/webm",
            "audio/mpeg",
            "audio/flac",
            "image/jpeg",
            "image/png",
            "image/webp",
        ] {
            assert_eq!(
                crate::compression::plan::default_chunk_compression(mime),
                GenericCompressionStrategy::OriginalFormat,
                "expected OriginalFormat for {mime}"
            );
        }
    }

    #[test]
    fn test_default_chunk_compression_gzip_for_text() {
        // Text-like and unknown formats should default to gzip.
        for mime in [
            "text/plain",
            "text/html",
            "application/json",
            "application/xml",
            "application/octet-stream",
            "",
        ] {
            assert_eq!(
                crate::compression::plan::default_chunk_compression(mime),
                GenericCompressionStrategy::Gzip,
                "expected Gzip for {mime}"
            );
        }
    }

    #[test]
    fn test_extract_s3_url_removed() {
        // The stringly-typed `__S3_PRESIGNED__` marker was replaced by
        // `ResolvedSourceAuth::PresignedUrl`.
        let url = url::Url::parse("https://example.com/file").unwrap();
        assert_eq!(
            ResolvedSourceAuth::PresignedUrl(url.clone()).resolve_url(&url),
            &url
        );
    }
}
