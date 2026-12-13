//! Port trait definitions for the `intake` phase.

use async_trait::async_trait;
use url::Url;

use crate::shared::domain::{error::CoreError, state::JobState};

use super::super::domain::{Batch, FileJob};

/// Durable repository port for batch and file-job persistence (`batches` and `files_jobs`).
#[async_trait]
pub trait IntakeJobRepo: Send + Sync {
    async fn save_batch(&self, batch: &Batch) -> Result<(), CoreError>;

    async fn save_file_job(&self, file_job: &FileJob) -> Result<(), CoreError>;

    async fn get_batch(&self, batch_id: &str) -> Result<Option<Batch>, CoreError>;

    /// Derive a batch's status from its child jobs.
    async fn derive_batch_status(&self, batch: &Batch) -> Result<JobState, CoreError>;

    /// Count file jobs currently in the given state. Used to enforce
    /// `scheduler.max_pending_jobs`.
    async fn count_jobs_with_status(&self, status: JobState) -> Result<u64, CoreError>;
}

/// Queue port for publishing newly enqueued batches and file jobs to the scheduler.
#[async_trait]
pub trait IntakeQueue: Send + Sync {
    async fn enqueue_batch(&self, batch: &Batch) -> Result<(), CoreError>;

    async fn enqueue_file_job(&self, job: &FileJob, shard_count: u32) -> Result<(), CoreError>;
}

/// Preflight port for validating source URLs during `--dry-run`.
#[async_trait]
pub trait UrlPreflighter: Send + Sync {
    async fn preflight_url(&self, url: &Url) -> Result<String, String>;
}
