//! Ports (async traits) for the acquisition phase.

use async_trait::async_trait;
use url::Url;

use crate::shared::domain::error::{AuthResolutionError, CoreError, JobError};

use super::super::domain::{
    ChunkDownloadResult, DownloadOutcome, DownloadSpec, PreflightInfo, RangeSpec,
    ResolvedSourceAuth,
};

/// A provider of access tokens for authenticating with external services.
#[async_trait]
pub trait AuthProvider: Send + Sync {
    /// Returns a current access token (without "Bearer " prefix).
    async fn access_token(&self) -> Result<String, CoreError>;
    /// Human-readable name for logging/errors.
    fn name(&self) -> &'static str;
}

/// Backwards-compatible alias for [`AuthProvider`].
pub use AuthProvider as TokenProvider;

/// Generates pre-signed GET URLs for S3 object sources.
#[async_trait]
pub trait S3Presigner: Send + Sync {
    async fn presign_get(&self, url: &Url) -> Result<Url, AuthResolutionError>;
}

/// Transport-agnostic source download port for preflight, full-file, and range downloads.
#[async_trait]
pub trait SourceDownloader: Send + Sync {
    /// Issue a HEAD preflight request to inspect Content-Length, Accept-Ranges, and MIME type.
    async fn preflight_head(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
    ) -> Result<PreflightInfo, JobError>;

    /// Download a resource to a temporary file, or signal [`DownloadOutcome::ChunkedRequired`]
    /// if the GET response exceeds `chunk_threshold_bytes` and supports byte-range requests.
    async fn download_file(
        &self,
        spec: &DownloadSpec,
        source_auth: &ResolvedSourceAuth,
        temp_dir: &str,
        job_id: &str,
        chunk_threshold_bytes: Option<u64>,
        max_stream_bytes: Option<u64>,
    ) -> Result<DownloadOutcome, JobError>;

    /// Download a single byte-range chunk to a temporary file.
    async fn download_chunk_range(
        &self,
        spec: &RangeSpec,
        temp_dir: &str,
        chunk_label: &str,
        job_id: &str,
    ) -> Result<ChunkDownloadResult, JobError>;
}
