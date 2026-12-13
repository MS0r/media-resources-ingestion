//! Chunk job execution handler — range download, generic compression, and chunk upload.

use std::sync::{Arc, atomic::AtomicBool};

use async_trait::async_trait;

use crate::{
    acquisition::{adapters::WreqDownloader, app::DownloadService, domain::RangeSpec},
    compression::{self, adapters::compress_generic_local, domain::GenericCompressionStrategy},
    shared::domain::{Headers, error::JobErrorOutcome},
    storage::domain::ChunkRef,
};

use super::{
    super::domain::{JobEffect, JobOutcome},
    context_builder::{JobContext, JobHandler},
};

pub struct ChunkJobHandler;

#[async_trait]
impl JobHandler for ChunkJobHandler {
    async fn execute(&self, ctx: &JobContext) -> Result<JobOutcome, JobErrorOutcome> {
        let chunk_job = ctx.chunk_job();

        tracing::info!(
            job_id = %chunk_job._id,
            "Processing chunk {} (bytes {}-{})",
            chunk_job.chunk_index,
            chunk_job.offset_start,
            chunk_job.offset_end,
        );

        let headers = Headers {
            authorization: chunk_job.authorization.clone(),
            cookie: chunk_job.cookie.clone(),
        };
        let range_spec = RangeSpec {
            url: chunk_job.url.clone(),
            offset_start: chunk_job.offset_start,
            offset_end: chunk_job.offset_end,
            headers,
        };

        let chunk_label = format!("chunk_{:05}", chunk_job.chunk_index);
        let downloader =
            DownloadService::new(Arc::new(WreqDownloader::new(ctx.http_client.clone())));
        let chunk_download = downloader
            .download_chunk_range(
                &range_spec,
                &ctx.config.temp_dir,
                &chunk_label,
                &chunk_job._id,
            )
            .await?;

        let temp_path = chunk_download.temp_path;
        let chunk_hash = chunk_download.hash;
        let byte_count = chunk_download.byte_count;
        let mime = chunk_download.mime_type;

        // Determine the compression strategy for the chunk
        let strategy = chunk_job
            .compression_strategy
            .clone()
            .unwrap_or_else(|| compression::default_chunk_compression(&mime));

        let (compressed_path, compressed_size, applied_strategy) = match compress_generic_local(
            &temp_path,
            &chunk_label,
            &strategy,
            ctx.config.compression_quality,
            Arc::new(AtomicBool::new(false)),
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

        let ext = compression::generic_compression_extension(&applied_strategy);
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
            compression: compression::generic_compression_name(&applied_strategy).to_string(),
            offset_start: chunk_job.offset_start,
            offset_end: chunk_job.offset_end,
        };

        Ok(JobOutcome::Done(JobEffect::ChunkStored { chunk_ref, mime }))
    }
}
