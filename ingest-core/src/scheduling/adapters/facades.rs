//! Backwards-compatible `MongoService` and `RedisService` facades delegating to
//! the phase-specific Mongo/Redis repositories and shared connection handles.

use std::future::Future;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::{Collection, Database};

use crate::{
    intake::{
        adapters::{MongoIntakeRepo, RedisIntakeQueue},
        domain::{Batch, FileJob},
    },
    shared::{
        adapters::{mongo::MongoConnection, redis::RedisConnection},
        domain::{
            error::CoreError,
            progress::ProgressEvent,
            state::{JobState, JobStatusFilter},
        },
    },
    storage::{
        adapters::MongoMetadataCatalog,
        domain::{ChunkRef, Metadata},
    },
};

use super::{
    super::{
        app::ports::{ChunkTrackerPort, JobQueuePort, JobStateRepo, LeasePort, ProgressSink},
        domain::{ChunkJob, JobKind},
    },
    mongo_jobs::MongoJobRepo,
    redis_scheduler::RedisScheduler,
};

#[derive(Clone)]
pub struct MongoService {
    conn: MongoConnection,
    catalog: MongoMetadataCatalog,
    intake: MongoIntakeRepo,
    jobs: MongoJobRepo,
}

impl MongoService {
    pub async fn new(
        uri: &str,
        pool_min: u32,
        pool_max: u32,
    ) -> Result<Self, mongodb::error::Error> {
        let conn = MongoConnection::connect(uri, pool_min, pool_max).await?;
        let catalog = MongoMetadataCatalog::new(conn.clone());
        let intake = MongoIntakeRepo::new(conn.clone());
        let jobs = MongoJobRepo::new(conn.clone());
        Ok(Self {
            conn,
            catalog,
            intake,
            jobs,
        })
    }

    pub fn catalog(&self) -> &MongoMetadataCatalog {
        &self.catalog
    }

    pub fn intake(&self) -> &MongoIntakeRepo {
        &self.intake
    }

    pub fn jobs(&self) -> &MongoJobRepo {
        &self.jobs
    }

    pub fn connection(&self) -> &MongoConnection {
        &self.conn
    }

    pub fn database(&self) -> &Database {
        self.conn.database()
    }

    pub async fn with_collection<T, F, R>(&self, name: &str, f: F) -> Result<R, CoreError>
    where
        T: Send + Sync + 'static,
        F: for<'a> FnOnce(
            &'a Collection<T>,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<R, mongodb::error::Error>> + Send + 'a>,
        >,
    {
        self.conn.with_collection(name, f).await
    }

    /// Upsert the full metadata **after** the payload has been uploaded and
    /// atomically increment the dedup reference count. There is deliberately
    /// no pre-upload placeholder: a failed upload must never poison future
    /// dedup checks.
    pub async fn complete_job(&self, metadata: Metadata, job_id: &str) -> Result<(), CoreError> {
        self.catalog.upsert_materialised_metadata(&metadata).await?;
        self.jobs
            .mark_job_completed_with_hash(job_id, &metadata.file_hash)
            .await?;
        Ok(())
    }

    pub async fn save_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        self.intake.save_batch(batch).await
    }

    pub async fn save_file_job(&self, file_job: &FileJob) -> Result<(), CoreError> {
        self.intake.save_file_job(file_job).await
    }

    pub async fn get_batch(&self, batch_id: &str) -> Result<Option<Batch>, CoreError> {
        self.intake.get_batch(batch_id).await
    }

    /// Derive a batch's status from its child jobs. The batch document itself
    /// is intentionally not mutated by workers (single writer = the query
    /// path), which eliminates the old "inherited Pending forever" drift.
    pub async fn derive_batch_status(&self, batch: &Batch) -> Result<JobState, CoreError> {
        self.intake.derive_batch_status(batch).await
    }

    pub async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, CoreError> {
        self.jobs.get_file_job(job_id).await
    }

    pub async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), CoreError> {
        self.jobs.save_chunk_job(chunk_job).await
    }

    pub async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, CoreError> {
        self.jobs.get_chunk_job(job_id).await
    }

    pub async fn complete_chunk_job(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.complete_chunk_job(job_id).await
    }

    /// Mark a dequeued file job as Running in Mongo. This closes the old drift
    /// where Mongo stayed `pending` for the whole execution.
    pub async fn mark_file_job_running(
        &self,
        job_id: &str,
        worker_id: &str,
    ) -> Result<(), CoreError> {
        self.jobs.mark_file_job_running(job_id, worker_id).await
    }

    pub async fn mark_chunk_job_running(
        &self,
        job_id: &str,
        worker_id: &str,
    ) -> Result<(), CoreError> {
        self.jobs.mark_chunk_job_running(job_id, worker_id).await
    }

    pub async fn mark_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.jobs
            .mark_job_retrying(job_id, retry_count, retry_after)
            .await
    }

    pub async fn mark_chunk_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.jobs
            .mark_chunk_job_retrying(job_id, retry_count, retry_after)
            .await
    }

    /// Parent file job has spawned chunks and is waiting for them to finish.
    pub async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_job_awaiting_chunks(job_id).await
    }

    /// Recovery path: return a job to Pending after an orphaned lease.
    pub async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), CoreError> {
        self.jobs.mark_job_pending(job_id, chunk).await
    }

    pub async fn list_jobs(
        &self,
        filter_status: Option<JobStatusFilter>,
        limit: usize,
    ) -> Result<Vec<FileJob>, CoreError> {
        self.jobs.list_jobs(filter_status, limit).await
    }

    pub async fn list_files(
        &self,
        mime_filter: Option<&str>,
        provider_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Metadata>, CoreError> {
        self.catalog
            .list_files(mime_filter, provider_filter, limit)
            .await
    }

    pub async fn file_exists(&self, file_hash: &str) -> Result<bool, CoreError> {
        self.catalog.file_exists(file_hash).await
    }

    /// Count file jobs currently in the given state. Used to enforce
    /// `scheduler.max_pending_jobs`.
    pub async fn count_jobs_with_status(&self, status: JobState) -> Result<u64, CoreError> {
        self.intake.count_jobs_with_status(status).await
    }

    pub async fn get_file_metadata(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError> {
        self.catalog.get_file_metadata(file_hash).await
    }

    /// Whether a dedup hit refers to a *materialised* file (real upload),
    /// not a legacy placeholder left by an interrupted pre-upload insert.
    pub async fn find_materialised_file(
        &self,
        file_hash: &str,
    ) -> Result<Option<Metadata>, CoreError> {
        self.catalog.find_materialised_file(file_hash).await
    }

    pub async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, CoreError> {
        self.jobs.cancel_batch_jobs(batch_id).await
    }

    pub async fn cancel_job(&self, job_id: &str) -> Result<bool, CoreError> {
        self.jobs.cancel_job(job_id).await
    }

    pub async fn retry_failed_job(&self, job_id: &str) -> Result<bool, CoreError> {
        self.jobs.retry_failed_job(job_id).await
    }

    /// Mark a job as completed without inserting metadata (duplicate case).
    pub async fn mark_job_completed(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_job_completed(job_id).await
    }

    pub async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        self.jobs.fail_job(job_id, reason).await
    }

    pub async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        self.jobs.fail_chunk_job(job_id, reason).await
    }

    /// Test helper: insert a `Metadata` document directly. Used by
    /// integration tests that want to seed MongoDB without going
    /// through the full enqueue/worker pipeline.
    pub async fn insert_test_metadata(&self, metadata: &Metadata) -> Result<(), CoreError> {
        self.catalog.insert_test_metadata(metadata).await
    }

    /// Test helper: remove a `Metadata` document by hash. Companion
    /// to `insert_test_metadata`.
    pub async fn delete_test_metadata(&self, file_hash: &str) -> Result<(), CoreError> {
        self.catalog.delete_test_metadata(file_hash).await
    }
}

#[async_trait]
impl JobStateRepo for MongoService {
    async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, CoreError> {
        self.jobs.get_file_job(job_id).await
    }

    async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), CoreError> {
        self.jobs.save_chunk_job(chunk_job).await
    }

    async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, CoreError> {
        self.jobs.get_chunk_job(job_id).await
    }

    async fn complete_chunk_job(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.complete_chunk_job(job_id).await
    }

    async fn mark_file_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_file_job_running(job_id, worker_id).await
    }

    async fn mark_chunk_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_chunk_job_running(job_id, worker_id).await
    }

    async fn mark_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.jobs
            .mark_job_retrying(job_id, retry_count, retry_after)
            .await
    }

    async fn mark_chunk_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.jobs
            .mark_chunk_job_retrying(job_id, retry_count, retry_after)
            .await
    }

    async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_job_awaiting_chunks(job_id).await
    }

    async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), CoreError> {
        self.jobs.mark_job_pending(job_id, chunk).await
    }

    async fn mark_job_completed(&self, job_id: &str) -> Result<(), CoreError> {
        self.jobs.mark_job_completed(job_id).await
    }

    async fn mark_job_completed_with_hash(
        &self,
        job_id: &str,
        file_hash: &str,
    ) -> Result<(), CoreError> {
        self.jobs
            .mark_job_completed_with_hash(job_id, file_hash)
            .await
    }

    async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        self.jobs.fail_job(job_id, reason).await
    }

    async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        self.jobs.fail_chunk_job(job_id, reason).await
    }

    async fn list_jobs(
        &self,
        filter_status: Option<JobStatusFilter>,
        limit: usize,
    ) -> Result<Vec<FileJob>, CoreError> {
        self.jobs.list_jobs(filter_status, limit).await
    }

    async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, CoreError> {
        self.jobs.cancel_batch_jobs(batch_id).await
    }

    async fn cancel_job(&self, job_id: &str) -> Result<bool, CoreError> {
        self.jobs.cancel_job(job_id).await
    }

    async fn retry_failed_job(&self, job_id: &str) -> Result<bool, CoreError> {
        self.jobs.retry_failed_job(job_id).await
    }
}

#[derive(Clone)]
pub struct RedisService {
    conn: RedisConnection,
    intake: RedisIntakeQueue,
    scheduler: RedisScheduler,
}

impl RedisService {
    pub fn new(
        redis_uri: &str,
        running_job_ttl_secs: u64,
        max_retries: u8,
        backoff_secs: Vec<u64>,
    ) -> Result<Self, redis::RedisError> {
        let conn = RedisConnection::open(redis_uri)?;
        let intake = RedisIntakeQueue::new(conn.clone());
        let scheduler = RedisScheduler::new(
            conn.clone(),
            running_job_ttl_secs,
            max_retries,
            backoff_secs,
        );
        Ok(Self {
            conn,
            intake,
            scheduler,
        })
    }

    pub fn intake(&self) -> &RedisIntakeQueue {
        &self.intake
    }

    pub fn scheduler(&self) -> &RedisScheduler {
        &self.scheduler
    }

    pub fn connection(&self) -> &RedisConnection {
        &self.conn
    }

    /// Flush the entire Redis database. **Test-only helper**.
    pub async fn flush_db(&self) -> Result<(), CoreError> {
        self.conn.flush_db().await
    }

    /// Enqueues a batch record into `batches:state:<id>`.
    pub async fn enqueue_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        self.intake.enqueue_batch(batch).await
    }

    /// Pushes a file-level job onto `jobs:pending` (sorted set, score =
    /// priority). Member is encoded as `"file:<job_id>"`.
    pub async fn enqueue_file_job(&self, job: &FileJob, shard_count: u32) -> Result<(), CoreError> {
        self.intake.enqueue_file_job(job, shard_count).await
    }

    /// Enqueue a chunk job: same pattern, different kind prefix.
    /// Shard is computed from `job.parent_job_id` for intra-file locality.
    pub async fn enqueue_chunk_job(
        &self,
        job: &ChunkJob,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        self.scheduler.enqueue_chunk_job(job, shard_count).await
    }

    /// Fetch the full job state from Redis by ID.
    pub async fn get_job(&self, job_id: &str) -> Result<(JobKind, JobState, u8), CoreError> {
        self.scheduler.get_job(job_id).await
    }

    /// Dequeues the highest-priority job from across all sharded
    /// `jobs:pending:{N}` sets (variadic BZPOPMAX over every shard).
    pub async fn dequeue_job(
        &self,
        worker_id: u32,
        shard_count: u32,
    ) -> Result<Option<(JobKind, String)>, CoreError> {
        self.scheduler.dequeue_job(worker_id, shard_count).await
    }

    /// Set a job's status hash without touching its lease.
    pub async fn set_job_status(&self, job_id: &str, status: JobState) -> Result<(), CoreError> {
        self.scheduler.set_job_status(job_id, status).await
    }

    /// Release the running lease (used when a parent hands off to chunks).
    pub async fn release_lease(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.release_lease(job_id).await
    }

    /// Marks a job as completed and clears its lease.
    pub async fn complete_job(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.complete_job(job_id).await
    }

    /// Read the `parent_job_id` from a chunk's state hash.
    pub async fn get_parent_for_chunk(&self, job_id: &str) -> Result<String, CoreError> {
        self.scheduler.get_parent_for_chunk(job_id).await
    }

    /// Re-enqueue a chunk after a transient context-build failure.
    pub async fn requeue_chunk_for_retry(
        &self,
        job_id: &str,
        parent_id: &str,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        self.scheduler
            .requeue_chunk_for_retry(job_id, parent_id, shard_count)
            .await
    }

    /// Re-enqueues a job for retry into the **delayed** queue with the
    /// configured exponential backoff. Returns the new retry count.
    pub async fn retry_job(
        &self,
        job_id: &str,
        kind: JobKind,
        shard_count: u32,
        parent_job_id: Option<&str>,
    ) -> Result<(u8, DateTime<Utc>), CoreError> {
        self.scheduler
            .retry_job(job_id, kind, shard_count, parent_job_id)
            .await
    }

    /// Permanently marks a job as failed after exhausting retries.
    pub async fn fail_job(&self, job_id: &str, error: &str) -> Result<(), CoreError> {
        self.scheduler.fail_job(job_id, error).await
    }

    /// Refreshes the TTL on the running lease so long-running jobs don't
    /// get their lease stolen by another worker.
    pub async fn renew_lease(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.renew_lease(job_id).await
    }

    /// Scans for orphaned `jobs:running:*` keys (stale from a crashed worker)
    /// and re-enqueues them as pending so a healthy worker can pick them up.
    pub async fn recover_orphaned_jobs(
        &self,
        shard_count: u32,
    ) -> Result<Vec<(JobKind, String)>, CoreError> {
        self.scheduler.recover_orphaned_jobs(shard_count).await
    }

    /// Delete all `jobs:running:*` keys. Called **after** the graceful drain
    /// phase completes so a second worker cannot steal still-running jobs.
    pub async fn delete_all_running(&self) -> Result<usize, CoreError> {
        self.scheduler.delete_all_running().await
    }

    /// Cancel all cancellable jobs in a batch.
    pub async fn cancel_batch_jobs(
        &self,
        job_ids: &[String],
        shard_count: u32,
    ) -> Result<usize, CoreError> {
        self.scheduler.cancel_batch_jobs(job_ids, shard_count).await
    }

    /// Cancels a single pending/delayed job (handles both prefixes).
    pub async fn cancel_job(&self, job_id: &str, shard_count: u32) -> Result<bool, CoreError> {
        self.scheduler.cancel_job(job_id, shard_count).await
    }

    /// Move all members of `jobs:delayed` whose retry time has elapsed
    /// into the appropriate `jobs:pending:{shard}` sorted set.
    pub async fn promote_due_delayed(&self, shard_count: u32) -> Result<usize, CoreError> {
        self.scheduler.promote_due_delayed(shard_count).await
    }

    /// Create the progress counter for a parent job and initialise the
    /// O(1) chunk tracker (`total`/`completed`/`failed`).
    pub async fn create_counter(&self, parent_id: &str) -> Result<(), CoreError> {
        self.scheduler.create_counter(parent_id).await
    }

    /// Initialise the per-parent chunk tracker.
    pub async fn init_chunk_tracker(&self, parent_id: &str, total: u32) -> Result<(), CoreError> {
        self.scheduler.init_chunk_tracker(parent_id, total).await
    }

    /// Record one permanently-failed chunk and atomically return
    /// `(completed, failed, total)`.
    pub async fn record_chunk_failure(
        &self,
        parent_id: &str,
    ) -> Result<(u32, u32, u32), CoreError> {
        self.scheduler.record_chunk_failure(parent_id).await
    }

    /// Read `(completed, failed, total)` without mutating the tracker.
    pub async fn chunk_tracker_state(
        &self,
        parent_id: &str,
    ) -> Result<Option<(u32, u32, u32)>, CoreError> {
        self.scheduler.chunk_tracker_state(parent_id).await
    }

    /// Store a chunk's metadata and bump both the progress counter and the
    /// completed count in the tracker. Returns the progress count.
    pub async fn complete_chunk(
        &self,
        chunk_id: &str,
        chunk_ref: ChunkRef,
        chunk_index: u32,
        parent_id: &str,
    ) -> Result<u32, CoreError> {
        self.scheduler
            .complete_chunk(chunk_id, chunk_ref, chunk_index, parent_id)
            .await
    }

    /// Fetch all chunk results for a file. Returns `Vec<(chunk_index, ChunkRef)>`.
    pub async fn get_all_chunk_results(
        &self,
        parent_id: &str,
    ) -> Result<Vec<(u32, ChunkRef)>, CoreError> {
        self.scheduler.get_all_chunk_results(parent_id).await
    }

    /// Remove all chunk coordination data for a file. Called after finalization.
    pub async fn cleanup_chunk_results(&self, parent_id: &str) -> Result<(), CoreError> {
        self.scheduler.cleanup_chunk_results(parent_id).await
    }

    /// Publish a progress event to the job's progress channel.
    pub async fn publish_progress(
        &self,
        job_id: &str,
        event: &ProgressEvent,
    ) -> Result<(), CoreError> {
        self.scheduler.publish_progress(job_id, event).await
    }

    /// Subscribe to progress channels for a set of jobs.
    pub async fn subscribe_progress(
        &self,
        job_ids: &[String],
    ) -> Result<redis::aio::PubSub, CoreError> {
        self.scheduler.subscribe_progress(job_ids).await
    }
}

impl From<RedisService> for RedisScheduler {
    fn from(svc: RedisService) -> Self {
        svc.scheduler
    }
}

#[async_trait]
impl JobQueuePort for RedisService {
    async fn enqueue_chunk_job(&self, job: &ChunkJob, shard_count: u32) -> Result<(), CoreError> {
        self.scheduler.enqueue_chunk_job(job, shard_count).await
    }

    async fn get_job(&self, job_id: &str) -> Result<(JobKind, JobState, u8), CoreError> {
        self.scheduler.get_job(job_id).await
    }

    async fn dequeue_job(
        &self,
        worker_id: u32,
        shard_count: u32,
    ) -> Result<Option<(JobKind, String)>, CoreError> {
        self.scheduler.dequeue_job(worker_id, shard_count).await
    }

    async fn set_job_status(&self, job_id: &str, status: JobState) -> Result<(), CoreError> {
        self.scheduler.set_job_status(job_id, status).await
    }

    async fn complete_job(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.complete_job(job_id).await
    }

    async fn get_parent_for_chunk(&self, job_id: &str) -> Result<String, CoreError> {
        self.scheduler.get_parent_for_chunk(job_id).await
    }

    async fn requeue_chunk_for_retry(
        &self,
        job_id: &str,
        parent_id: &str,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        self.scheduler
            .requeue_chunk_for_retry(job_id, parent_id, shard_count)
            .await
    }

    async fn retry_job(
        &self,
        job_id: &str,
        kind: JobKind,
        shard_count: u32,
        parent_job_id: Option<&str>,
    ) -> Result<(u8, DateTime<Utc>), CoreError> {
        self.scheduler
            .retry_job(job_id, kind, shard_count, parent_job_id)
            .await
    }

    async fn fail_job(&self, job_id: &str, error: &str) -> Result<(), CoreError> {
        self.scheduler.fail_job(job_id, error).await
    }

    async fn cancel_batch_jobs(
        &self,
        job_ids: &[String],
        shard_count: u32,
    ) -> Result<usize, CoreError> {
        self.scheduler.cancel_batch_jobs(job_ids, shard_count).await
    }

    async fn cancel_job(&self, job_id: &str, shard_count: u32) -> Result<bool, CoreError> {
        self.scheduler.cancel_job(job_id, shard_count).await
    }

    async fn promote_due_delayed(&self, shard_count: u32) -> Result<usize, CoreError> {
        self.scheduler.promote_due_delayed(shard_count).await
    }
}

#[async_trait]
impl LeasePort for RedisService {
    async fn renew_lease(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.renew_lease(job_id).await
    }

    async fn release_lease(&self, job_id: &str) -> Result<(), CoreError> {
        self.scheduler.release_lease(job_id).await
    }

    async fn recover_orphaned_jobs(
        &self,
        shard_count: u32,
    ) -> Result<Vec<(JobKind, String)>, CoreError> {
        self.scheduler.recover_orphaned_jobs(shard_count).await
    }

    async fn delete_all_running(&self) -> Result<usize, CoreError> {
        self.scheduler.delete_all_running().await
    }
}

#[async_trait]
impl ChunkTrackerPort for RedisService {
    async fn create_counter(&self, parent_id: &str) -> Result<(), CoreError> {
        self.scheduler.create_counter(parent_id).await
    }

    async fn init_chunk_tracker(&self, parent_id: &str, total: u32) -> Result<(), CoreError> {
        self.scheduler.init_chunk_tracker(parent_id, total).await
    }

    async fn record_chunk_failure(&self, parent_id: &str) -> Result<(u32, u32, u32), CoreError> {
        self.scheduler.record_chunk_failure(parent_id).await
    }

    async fn chunk_tracker_state(
        &self,
        parent_id: &str,
    ) -> Result<Option<(u32, u32, u32)>, CoreError> {
        self.scheduler.chunk_tracker_state(parent_id).await
    }

    async fn complete_chunk(
        &self,
        chunk_id: &str,
        chunk_ref: ChunkRef,
        chunk_index: u32,
        parent_id: &str,
    ) -> Result<u32, CoreError> {
        self.scheduler
            .complete_chunk(chunk_id, chunk_ref, chunk_index, parent_id)
            .await
    }

    async fn get_all_chunk_results(
        &self,
        parent_id: &str,
    ) -> Result<Vec<(u32, ChunkRef)>, CoreError> {
        self.scheduler.get_all_chunk_results(parent_id).await
    }

    async fn cleanup_chunk_results(&self, parent_id: &str) -> Result<(), CoreError> {
        self.scheduler.cleanup_chunk_results(parent_id).await
    }
}

#[async_trait]
impl ProgressSink for RedisService {
    async fn publish_progress(&self, job_id: &str, event: &ProgressEvent) -> Result<(), CoreError> {
        self.scheduler.publish_progress(job_id, event).await
    }
}
