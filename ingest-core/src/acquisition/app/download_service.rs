//! Download orchestration use cases over the [`SourceDownloader`] port.

use std::sync::Arc;

use crate::shared::domain::error::JobError;

use super::super::domain::{
    ChunkDownloadResult, DownloadOutcome, DownloadSpec, PreflightInfo, RangeSpec,
    ResolvedSourceAuth,
};
use super::ports::SourceDownloader;

/// Application service orchestrating preflight checks, full-file downloads,
/// and byte-range chunk downloads via a [`SourceDownloader`] port.
#[derive(Clone)]
pub struct DownloadService {
    downloader: Arc<dyn SourceDownloader>,
}

impl DownloadService {
    pub fn new(downloader: Arc<dyn SourceDownloader>) -> Self {
        Self { downloader }
    }

    pub fn downloader(&self) -> &Arc<dyn SourceDownloader> {
        &self.downloader
    }

    pub async fn preflight_head(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
    ) -> Result<PreflightInfo, JobError> {
        preflight_head(self.downloader.as_ref(), spec, source_auth).await
    }

    pub async fn download_file(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
        temp_dir: &str,
        job_id: &str,
        chunk_threshold_bytes: Option<u64>,
        max_stream_bytes: Option<u64>,
    ) -> Result<DownloadOutcome, JobError> {
        download_file(
            self.downloader.as_ref(),
            spec,
            source_auth,
            temp_dir,
            job_id,
            chunk_threshold_bytes,
            max_stream_bytes,
        )
        .await
    }

    pub async fn download_chunk_range(
        &self,
        spec: &RangeSpec,
        temp_dir: &str,
        chunk_label: &str,
        job_id: &str,
    ) -> Result<ChunkDownloadResult, JobError> {
        download_chunk_range(
            self.downloader.as_ref(),
            spec,
            temp_dir,
            chunk_label,
            job_id,
        )
        .await
    }
}

/// Issue a HEAD preflight request through the given [`SourceDownloader`].
pub async fn preflight_head(
    downloader: &dyn SourceDownloader,
    spec: &DownloadSpec,
    source_auth: &ResolvedSourceAuth,
) -> Result<PreflightInfo, JobError> {
    downloader.preflight_head(spec, source_auth).await
}

/// Download a resource through the given [`SourceDownloader`].
pub async fn download_file(
    downloader: &dyn SourceDownloader,
    spec: &DownloadSpec,
    source_auth: &ResolvedSourceAuth,
    temp_dir: &str,
    job_id: &str,
    chunk_threshold_bytes: Option<u64>,
    max_stream_bytes: Option<u64>,
) -> Result<DownloadOutcome, JobError> {
    downloader
        .download_file(
            spec,
            source_auth,
            temp_dir,
            job_id,
            chunk_threshold_bytes,
            max_stream_bytes,
        )
        .await
}

/// Download a byte-range chunk through the given [`SourceDownloader`].
pub async fn download_chunk_range(
    downloader: &dyn SourceDownloader,
    spec: &RangeSpec,
    temp_dir: &str,
    chunk_label: &str,
    job_id: &str,
) -> Result<ChunkDownloadResult, JobError> {
    downloader
        .download_chunk_range(spec, temp_dir, chunk_label, job_id)
        .await
}
