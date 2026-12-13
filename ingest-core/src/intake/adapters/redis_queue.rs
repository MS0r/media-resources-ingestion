//! Redis adapter implementing [`IntakeQueue`] for batch state and sharded file jobs.

use async_trait::async_trait;
use redis::AsyncCommands;

use crate::shared::{
    adapters::redis::RedisConnection,
    domain::{
        error::CoreError,
        sharding::{compute_shard, shard_key},
        state::JobState,
    },
};

use super::super::{
    app::ports::IntakeQueue,
    domain::{Batch, FileJob},
};

/// Redis adapter for intake batch and file-job queueing.
#[derive(Clone)]
pub struct RedisIntakeQueue {
    conn: RedisConnection,
}

impl RedisIntakeQueue {
    pub fn new(conn: RedisConnection) -> Self {
        Self { conn }
    }

    pub fn connection(&self) -> &RedisConnection {
        &self.conn
    }

    /// Enqueues a batch record into `batches:state:<id>`.
    pub async fn enqueue_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        let mut conn = self.conn.get_connection().await?;
        let key = format!("batches:state:{}", batch._id);
        let _: () = conn.hset(&key, "status", "pending").await?;
        tracing::debug!(batch_id = %batch._id, "Batch state written to Redis");
        Ok(())
    }

    /// Pushes a file-level job onto `jobs:pending` (sorted set, score =
    /// priority). Member is encoded as `"file:<job_id>"`.
    pub async fn enqueue_file_job(&self, job: &FileJob, shard_count: u32) -> Result<(), CoreError> {
        let mut conn = self.conn.get_connection().await?;
        let state_key = format!("jobs:state:{}", job._id);
        let shard = compute_shard(&job._id, shard_count);
        let member = format!("file:{}", job._id);

        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&state_key, "kind", "file").ignore();
        pipe.hset(&state_key, "status", JobState::Pending.as_str())
            .ignore();
        pipe.hset(&state_key, "retry_count", job.retry_count)
            .ignore();
        pipe.zadd(shard_key(shard), &member, job.priority as f64)
            .ignore();
        let _: () = pipe.query_async(&mut conn).await?;

        tracing::debug!(job_id = %job._id, priority = job.priority, shard, "File job enqueued");
        Ok(())
    }
}

#[async_trait]
impl IntakeQueue for RedisIntakeQueue {
    async fn enqueue_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        RedisIntakeQueue::enqueue_batch(self, batch).await
    }

    async fn enqueue_file_job(&self, job: &FileJob, shard_count: u32) -> Result<(), CoreError> {
        RedisIntakeQueue::enqueue_file_job(self, job, shard_count).await
    }
}
