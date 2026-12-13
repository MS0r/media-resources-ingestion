//! Hexagonal ports for the scheduling phase.

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::{
    intake::domain::FileJob,
    shared::domain::{
        error::CoreError,
        progress::ProgressEvent,
        state::{JobState, JobStatusFilter},
    },
    storage::domain::ChunkRef,
};

use super::super::domain::{ChunkJob, JobKind};

/// Queue, retry, and cancellation port backed by Redis sorted sets and hashes.
#[async_trait]
pub trait JobQueuePort: Send + Sync {
    async fn enqueue_chunk_job(&self, job: &ChunkJob, shard_count: u32) -> Result<(), CoreError>;

    async fn get_job(&self, job_id: &str) -> Result<(JobKind, JobState, u8), CoreError>;

    async fn dequeue_job(
        &self,
        worker_id: u32,
        shard_count: u32,
    ) -> Result<Option<(JobKind, String)>, CoreError>;

    async fn set_job_status(&self, job_id: &str, status: JobState) -> Result<(), CoreError>;

    async fn complete_job(&self, job_id: &str) -> Result<(), CoreError>;

    async fn get_parent_for_chunk(&self, job_id: &str) -> Result<String, CoreError>;

    async fn requeue_chunk_for_retry(
        &self,
        job_id: &str,
        parent_id: &str,
        shard_count: u32,
    ) -> Result<(), CoreError>;

    async fn retry_job(
        &self,
        job_id: &str,
        kind: JobKind,
        shard_count: u32,
        parent_job_id: Option<&str>,
    ) -> Result<(u8, DateTime<Utc>), CoreError>;

    async fn fail_job(&self, job_id: &str, error: &str) -> Result<(), CoreError>;

    async fn cancel_batch_jobs(
        &self,
        job_ids: &[String],
        shard_count: u32,
    ) -> Result<usize, CoreError>;

    async fn cancel_job(&self, job_id: &str, shard_count: u32) -> Result<bool, CoreError>;

    async fn promote_due_delayed(&self, shard_count: u32) -> Result<usize, CoreError>;
}

/// Running-lease management and orphan recovery port.
#[async_trait]
pub trait LeasePort: Send + Sync {
    async fn renew_lease(&self, job_id: &str) -> Result<(), CoreError>;

    async fn release_lease(&self, job_id: &str) -> Result<(), CoreError>;

    async fn recover_orphaned_jobs(
        &self,
        shard_count: u32,
    ) -> Result<Vec<(JobKind, String)>, CoreError>;

    async fn delete_all_running(&self) -> Result<usize, CoreError>;
}

/// Per-parent chunk coordination and result storage port.
#[async_trait]
pub trait ChunkTrackerPort: Send + Sync {
    async fn create_counter(&self, parent_id: &str) -> Result<(), CoreError>;

    async fn init_chunk_tracker(&self, parent_id: &str, total: u32) -> Result<(), CoreError>;

    async fn record_chunk_failure(&self, parent_id: &str) -> Result<(u32, u32, u32), CoreError>;

    async fn chunk_tracker_state(
        &self,
        parent_id: &str,
    ) -> Result<Option<(u32, u32, u32)>, CoreError>;

    async fn complete_chunk(
        &self,
        chunk_id: &str,
        chunk_ref: ChunkRef,
        chunk_index: u32,
        parent_id: &str,
    ) -> Result<u32, CoreError>;

    async fn get_all_chunk_results(
        &self,
        parent_id: &str,
    ) -> Result<Vec<(u32, ChunkRef)>, CoreError>;

    async fn cleanup_chunk_results(&self, parent_id: &str) -> Result<(), CoreError>;
}

/// Durable job state repository port over `files_jobs` and `chunks_jobs`.
#[async_trait]
pub trait JobStateRepo: Send + Sync {
    async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, CoreError>;

    async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), CoreError>;

    async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, CoreError>;

    async fn complete_chunk_job(&self, job_id: &str) -> Result<(), CoreError>;

    async fn mark_file_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError>;

    async fn mark_chunk_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError>;

    async fn mark_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError>;

    async fn mark_chunk_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError>;

    async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), CoreError>;

    async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), CoreError>;

    async fn mark_job_completed(&self, job_id: &str) -> Result<(), CoreError>;

    async fn mark_job_completed_with_hash(
        &self,
        job_id: &str,
        file_hash: &str,
    ) -> Result<(), CoreError>;

    async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError>;

    async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError>;

    async fn list_jobs(
        &self,
        filter_status: Option<JobStatusFilter>,
        limit: usize,
    ) -> Result<Vec<FileJob>, CoreError>;

    async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, CoreError>;

    async fn cancel_job(&self, job_id: &str) -> Result<bool, CoreError>;

    async fn retry_failed_job(&self, job_id: &str) -> Result<bool, CoreError>;
}

/// Real-time progress event sink.
#[async_trait]
pub trait ProgressSink: Send + Sync {
    async fn publish_progress(&self, job_id: &str, event: &ProgressEvent) -> Result<(), CoreError>;
}
