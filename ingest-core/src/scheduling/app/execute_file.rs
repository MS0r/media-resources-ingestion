//! File job execution handler — preflight, download, dedup, compression, and upload.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use chrono::Utc;

use crate::{
    acquisition::{
        adapters::{AwsS3Presigner, WreqDownloader},
        app::{AuthProviderRegistry, DownloadService},
        domain::{
            AuthResolutionError, DownloadInfo, DownloadOutcome, DownloadSpec, ResolvedSourceAuth,
            SourceAuth, filename_from_url,
        },
    },
    compression::{self, domain::CompressionOverride},
    intake::domain::{AppConfig, FileJob, FileJobSpec},
    shared::domain::{
        error::{JobError, JobErrorOutcome},
        state::JobStatus,
    },
    storage::{
        app::ProviderCache,
        domain::{Metadata, Provider},
    },
};

use super::{
    super::domain::{ChunkJob, JobEffect, JobOutcome},
    context_builder::{JobContext, JobEnvelope, JobHandler},
};

pub struct FileJobHandler;

pub fn expand_path(path: &str, filename: &str) -> PathBuf {
    let expanded_path = shellexpand::tilde(path).to_string();
    PathBuf::from(expanded_path).join(filename)
}

/// Parse a human-readable size like "128MB" or "16MB" into bytes.
pub fn parse_chunk_size(s: &str) -> u64 {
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

/// Resolve the source auth token for a resource.
///
/// Returns `ResolvedSourceAuth::Bearer(token)` if a dynamic OAuth token should be used,
/// `ResolvedSourceAuth::None` if static headers or no auth are configured, or
/// `ResolvedSourceAuth::PresignedUrl(url)` for S3 sources.
pub async fn resolve_source_auth(
    resource: &FileJobSpec,
    provider_cache: &ProviderCache,
) -> Result<ResolvedSourceAuth, AuthResolutionError> {
    let source_auth = resource
        .config
        .as_ref()
        .and_then(|c| c.source_auth)
        .unwrap_or(SourceAuth::Auto);

    let mut registry = AuthProviderRegistry::new();
    for name in ["gdrive", "dropbox"] {
        if let Some(tp) = provider_cache.get_token_provider(name) {
            registry.register(name, tp);
        }
    }
    let presigner = AwsS3Presigner::new();
    crate::acquisition::app::resolve_source_auth(
        &resource.url,
        source_auth,
        &registry,
        Some(&presigner),
    )
    .await
}

fn extract_file_job(job: &JobEnvelope) -> Result<&FileJob, JobError> {
    match job {
        JobEnvelope::File(file_job) => Ok(file_job),
        _ => Err(JobError::OtherFatal(
            "FileJobHandler received non-file job".into(),
        )),
    }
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
        .unwrap_or_else(|| compression::default_chunk_compression(mime));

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

pub async fn handle_new_file(
    ctx: &JobContext,
    file_job: &FileJob,
    download: DownloadInfo,
    temp_path: String,
    hash_hex: String,
) -> Result<JobOutcome, JobErrorOutcome> {
    let resource = &file_job.spec;
    let pr = ctx.progress.as_ref();

    let (dest_path, provider) = match &resource.dest {
        Some(dest) => {
            if let Some(path) = &dest.path
                && let Some(provider) = &dest.provider
            {
                (path, provider)
            } else {
                return Err(JobErrorOutcome::Fatal(
                    "Missing destination path or provider".to_string(),
                ));
            }
        }
        None => {
            return Err(JobErrorOutcome::Fatal(
                "Missing destination path or provider".to_string(),
            ));
        }
    };

    let original_mime = download.mime_type.clone();

    let mut final_path = expand_path(
        dest_path,
        &format!("{}.{}", download.filename, download.extension),
    )
    .to_string_lossy()
    .to_string();

    let override_strategy = resource
        .config
        .as_ref()
        .and_then(|c| c.compression_override.as_ref());

    let quality = resource
        .config
        .as_ref()
        .and_then(|c| c.quality)
        .unwrap_or(ctx.config.compression_quality);

    // Decide compression plan — single decision point
    let plan = compression::decide(override_strategy, &download.mime_type);

    // Apply the plan
    let cancel = Arc::new(AtomicBool::new(false));
    let applied = compression::apply(
        &plan,
        Path::new(&temp_path),
        &download.filename,
        &download.mime_type,
        download.content_length,
        quality,
        ctx.config.compression_timeout_secs,
        cancel,
    )
    .await?;

    let local_file = applied.output_path.to_string_lossy().to_string();
    let compressed_size = Some(applied.size);
    let final_mime = applied.mime;

    if final_mime != original_mime
        && let Some(new_ext) = compression::mime_to_extension(&final_mime)
    {
        final_path = expand_path(dest_path, &format!("{}.{}", download.filename, new_ext))
            .to_string_lossy()
            .to_string();
    }

    // Verify storage provider is healthy before attempting upload
    let _ = ctx.storage.health_check().await?;

    if let Some(pr) = pr {
        pr.report("uploading", 6, Some(7), None).await;
    }
    let mut file = tokio::fs::File::open(&local_file).await?;
    ctx.storage.upload(&final_path, &mut file).await?;

    if final_path != local_file {
        tokio::fs::remove_file(&local_file).await.ok();
    }

    let metadata = Metadata::new(
        hash_hex.clone(),
        resource.url.clone(),
        provider.clone(),
        final_path,
        download.content_length,
        compressed_size,
        final_mime,
    );

    Ok(JobOutcome::Done(JobEffect::FileStored { metadata }))
}

pub async fn handle_duplicate(temp_path: &str, existing_hash: &str) -> Result<(), JobErrorOutcome> {
    tracing::info!(
        "Duplicate detected (existing hash: {}), cleaning up",
        existing_hash
    );
    tokio::fs::remove_file(temp_path).await?;
    Ok(())
}

#[async_trait]
impl JobHandler for FileJobHandler {
    async fn execute(&self, ctx: &JobContext) -> Result<JobOutcome, JobErrorOutcome> {
        let file_job = extract_file_job(&ctx.job)?;
        let resource = &file_job.spec;
        let threshold_bytes = ctx.config.compression_threshold_mb * 1024 * 1024;
        let pr = ctx.progress.as_ref();

        let download_spec = DownloadSpec::new(resource.url.clone())
            .with_name(resource.name.clone())
            .with_headers(resource.config.as_ref().and_then(|c| c.headers.clone()))
            .with_source_auth(
                resource
                    .config
                    .as_ref()
                    .and_then(|c| c.source_auth)
                    .unwrap_or(SourceAuth::Auto),
            );
        let downloader =
            DownloadService::new(Arc::new(WreqDownloader::new(ctx.http_client.clone())));

        // ── Phase 1: HEAD preflight ──────────────────────────────────────
        if let Some(pr) = pr {
            pr.report("preflight", 1, Some(7), None).await;
        }
        let (head_size, head_ranges, head_mime) = match downloader
            .preflight_head(&download_spec, &ctx.source_auth)
            .await
        {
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

        // ── Phase 2 & 3: GET + stream ────────────────────────────────────
        if let Some(pr) = pr {
            pr.report("download", 2, Some(7), None).await;
        }
        let outcome = downloader
            .download_file(
                &download_spec,
                &ctx.source_auth,
                &ctx.config.temp_dir,
                &file_job._id,
                Some(threshold_bytes),
                None,
            )
            .await?;

        let (download, temp_path, hash_hex) = match outcome {
            DownloadOutcome::ChunkedRequired { total_size, info } => {
                if let Some(pr) = pr {
                    pr.report("splitting", 2, Some(7), Some("Spawning chunk jobs"))
                        .await;
                }
                let chunks = spawn_chunk_jobs(
                    file_job,
                    total_size,
                    &ctx.config,
                    &ctx.source_auth,
                    &info.mime_type,
                )
                .await?;
                return Ok(JobOutcome::Done(JobEffect::ChunksSpawned { chunks }));
            }
            DownloadOutcome::ThresholdExceeded {
                byte_count,
                accept_ranges,
                info,
            } => {
                tracing::info!(
                    "Stream exceeded threshold ({} > {}), switching to Range",
                    byte_count,
                    threshold_bytes
                );

                if accept_ranges {
                    let chunks = spawn_chunk_jobs(
                        file_job,
                        byte_count,
                        &ctx.config,
                        &ctx.source_auth,
                        &info.mime_type,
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
            DownloadOutcome::Completed {
                info,
                temp_path,
                hash,
                ..
            } => (info, temp_path, hash),
        };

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::GenericCompressionStrategy;

    #[test]
    fn test_expand_path_simple() {
        let result = expand_path("/tmp/ingest", "file.bin");
        assert_eq!(result, PathBuf::from("/tmp/ingest/file.bin"));
    }

    #[test]
    fn test_expand_path_trailing_slash() {
        let result = expand_path("/tmp/ingest/", "file.bin");
        assert_eq!(result, PathBuf::from("/tmp/ingest/file.bin"));
    }

    #[test]
    fn test_expand_path_tilde() {
        let home = std::env::var("HOME").unwrap();
        let result = expand_path("~/ingest", "file.bin");
        assert_eq!(result, PathBuf::from(format!("{}/ingest/file.bin", home)));
    }

    #[test]
    fn test_expand_path_nested_filename() {
        let result = expand_path("/base", "subdir/file.bin");
        assert_eq!(result, PathBuf::from("/base/subdir/file.bin"));
    }

    #[test]
    fn test_expand_path_root() {
        let result = expand_path("/", "file.bin");
        assert_eq!(result, PathBuf::from("/file.bin"));
    }

    #[test]
    fn test_expand_path_empty_path() {
        let result = expand_path("", "file.bin");
        assert_eq!(result, PathBuf::from("file.bin"));
    }

    #[test]
    fn test_expand_path_chunk_label() {
        let result = expand_path("/data/output/resource", "chunk_00000.bin");
        assert_eq!(
            result,
            PathBuf::from("/data/output/resource/chunk_00000.bin")
        );
    }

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
                compression::default_chunk_compression(mime),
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
                compression::default_chunk_compression(mime),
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
