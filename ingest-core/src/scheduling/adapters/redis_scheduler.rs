//! Redis adapter implementing [`JobQueuePort`], [`LeasePort`],
//! [`ChunkTrackerPort`], and [`ProgressSink`], plus [`ProgressReporter`].

use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use redis::{AsyncCommands, aio::MultiplexedConnection};

use crate::{
    shared::{
        adapters::redis::RedisConnection,
        domain::{
            error::CoreError,
            progress::{ProgressEvent, ProgressJobType, ProgressStatus},
            sharding::{compute_shard, shard_key},
            state::JobState,
        },
    },
    storage::domain::ChunkRef,
};

use super::super::{
    app::ports::{ChunkTrackerPort, JobQueuePort, LeasePort, ProgressSink},
    domain::{ChunkJob, JobKind},
};

const CHUNK_TRACKER_TTL_SECS: i64 = 7 * 24 * 3600;
const DELAYED_KEY: &str = "jobs:delayed";

/// Encode `(retry_at_secs, shard)` into a single sorted-set score.
/// Seconds * 1000 keeps the shard in the sub-second fraction.
fn delayed_score(retry_at_secs: i64, shard: u32) -> f64 {
    (retry_at_secs * 1000 + shard as i64) as f64
}

fn decode_delayed_score(score: f64) -> (i64, u32) {
    let raw = score as i64;
    (raw / 1000, (raw % 1000) as u32)
}

/// Redis adapter for sharded job queues, leases, chunk tracking, and progress pub/sub.
#[derive(Clone)]
pub struct RedisScheduler {
    conn: RedisConnection,
    running_job_ttl_secs: u64,
    max_retries: u8,
    backoff_secs: Vec<u64>,
}

impl RedisScheduler {
    pub fn new(
        conn: RedisConnection,
        running_job_ttl_secs: u64,
        max_retries: u8,
        backoff_secs: Vec<u64>,
    ) -> Self {
        Self {
            conn,
            running_job_ttl_secs,
            max_retries,
            backoff_secs,
        }
    }

    pub fn connection(&self) -> &RedisConnection {
        &self.conn
    }

    async fn get_connection(&self) -> Result<MultiplexedConnection, redis::RedisError> {
        self.conn.get_connection().await
    }

    /// Enqueue a chunk job: same pattern as file jobs, different kind prefix.
    /// Shard is computed from `job.parent_job_id` for intra-file locality.
    pub async fn enqueue_chunk_job(
        &self,
        job: &ChunkJob,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{}", job._id);
        let shard = compute_shard(&job.parent_job_id, shard_count);
        let member = format!("chunk:{}", job._id);

        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&state_key, "kind", "chunk").ignore();
        pipe.hset(&state_key, "status", JobState::Pending.as_str())
            .ignore();
        pipe.hset(&state_key, "retry_count", job.retry_count)
            .ignore();
        pipe.hset(&state_key, "parent_job_id", &job.parent_job_id)
            .ignore();
        pipe.zadd(shard_key(shard), &member, job.priority as f64)
            .ignore();
        let _: () = pipe.query_async(&mut conn).await?;

        tracing::debug!(job_id = %job._id, priority = job.priority, "Chunk job enqueued");
        Ok(())
    }

    /// Fetch the full job state from Redis by ID.
    pub async fn get_job(&self, job_id: &str) -> Result<(JobKind, JobState, u8), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");

        let (kind, status, retry_count): (String, String, u8) = redis::cmd("HMGET")
            .arg(&state_key)
            .arg("kind")
            .arg("status")
            .arg("retry_count")
            .query_async(&mut conn)
            .await?;

        let job_kind = match kind.as_str() {
            "file" => JobKind::File,
            "chunk" => JobKind::Chunk,
            other => return Err(format!("Unknown job kind '{other}' for job {job_id}").into()),
        };

        let job_status =
            JobState::from_str(&status).map_err(|e| format!("{e} for job {job_id}"))?;

        Ok((job_kind, job_status, retry_count))
    }

    /// Dequeues the highest-priority job from across all sharded
    /// `jobs:pending:{N}` sets (variadic BZPOPMAX over every shard).
    pub async fn dequeue_job(
        &self,
        worker_id: u32,
        shard_count: u32,
    ) -> Result<Option<(JobKind, String)>, CoreError> {
        let mut conn = self.get_connection().await?;

        let keys: Vec<String> = (0..shard_count).map(shard_key).collect();

        let result: Option<(String, String, f64)> = redis::cmd("BZPOPMAX")
            .arg(&keys)
            .arg(2.0)
            .query_async(&mut conn)
            .await?;

        let Some((_key, raw_id, _score)) = result else {
            return Ok(None);
        };

        let (kind, job_id) = parse_job_member(&raw_id)
            .ok_or_else(|| format!("Invalid job member format: '{raw_id}'"))?;

        let state_key = format!("jobs:state:{job_id}");
        let running_key = format!("jobs:running:{job_id}");

        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&state_key, "status", JobState::Running.as_str())
            .ignore();
        pipe.cmd("SETEX")
            .arg(&running_key)
            .arg(self.running_job_ttl_secs as i64)
            .arg(format!("worker{worker_id}"))
            .ignore();
        let _: () = pipe.query_async(&mut conn).await?;

        Ok(Some((kind, job_id)))
    }

    /// Set a job's status hash without touching its lease.
    pub async fn set_job_status(&self, job_id: &str, status: JobState) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");
        let _: () = conn.hset(&state_key, "status", status.as_str()).await?;
        Ok(())
    }

    /// Release the running lease (used when a parent hands off to chunks).
    pub async fn release_lease(&self, job_id: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let running_key = format!("jobs:running:{job_id}");
        let _: () = conn.del(&running_key).await?;
        Ok(())
    }

    /// Marks a job as completed and clears its lease.
    pub async fn complete_job(&self, job_id: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");
        let running_key = format!("jobs:running:{job_id}");
        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&state_key, "status", JobState::Completed.as_str())
            .ignore();
        pipe.del(&running_key).ignore();
        let _: () = pipe.query_async(&mut conn).await?;
        Ok(())
    }

    /// Read the `parent_job_id` from a chunk's state hash.
    pub async fn get_parent_for_chunk(&self, job_id: &str) -> Result<String, CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");
        let parent_id: String = redis::cmd("HGET")
            .arg(&state_key)
            .arg("parent_job_id")
            .query_async(&mut conn)
            .await?;
        Ok(parent_id)
    }

    /// Re-enqueue a chunk after a transient context-build failure. This is
    /// bounded: each requeue increments `context_retries`, and once the
    /// configured max is reached the chunk is failed instead of looping
    /// forever at priority 0.
    pub async fn requeue_chunk_for_retry(
        &self,
        job_id: &str,
        parent_id: &str,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");

        let attempts: u8 = conn.hincr(&state_key, "context_retries", 1u8).await?;
        if attempts > self.max_retries {
            let reason = format!(
                "Chunk context not found after {} recovery attempts",
                attempts
            );
            self.fail_job(job_id, &reason).await?;
            return Err(reason.into());
        }

        let running_key = format!("jobs:running:{job_id}");
        conn.del::<_, ()>(&running_key).await?;
        let _: () = conn
            .hset(&state_key, "status", JobState::Pending.as_str())
            .await?;

        let shard = compute_shard(parent_id, shard_count);
        let member = format!("chunk:{job_id}");
        let _: () = conn.zadd(shard_key(shard), &member, 0_f64).await?;
        tracing::info!(
            job_id = %job_id, shard, attempts,
            "Chunk re-enqueued for context-build recovery"
        );
        Ok(())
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
        let mut conn = self.get_connection().await?;
        let running_key = format!("jobs:running:{job_id}");
        let state_key = format!("jobs:state:{}", job_id);

        let retry_count: u8 = redis::cmd("HGET")
            .arg(&state_key)
            .arg("retry_count")
            .query_async(&mut conn)
            .await?;

        if retry_count >= self.max_retries {
            let reason = format!("Exceeded maximum retry attempts ({})", self.max_retries);
            tracing::error!(job_id = %job_id, max_retries = self.max_retries, "Exceeded max retries, failing job");
            self.fail_job(job_id, &reason).await?;
            return Err(reason.into());
        }

        let member = match kind {
            JobKind::File => format!("file:{}", job_id),
            JobKind::Chunk => format!("chunk:{}", job_id),
        };

        let backoff_secs = self
            .backoff_secs
            .get(retry_count as usize)
            .copied()
            .unwrap_or_else(|| *self.backoff_secs.last().unwrap_or(&120));

        let new_count = retry_count + 1;
        let retry_after = Utc::now()
            .checked_add_signed(chrono::Duration::seconds(backoff_secs as i64))
            .ok_or_else(|| CoreError::Message("Timestamp overflow in retry_after".into()))?;

        let shard = match kind {
            JobKind::File => compute_shard(job_id, shard_count),
            JobKind::Chunk => compute_shard(parent_job_id.unwrap_or(job_id), shard_count),
        };

        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.del(&running_key).ignore();
        pipe.hset(&state_key, "status", JobState::Retrying.as_str())
            .ignore();
        pipe.hset(&state_key, "retry_count", new_count).ignore();
        pipe.hset(&state_key, "retry_after", retry_after.to_rfc3339())
            .ignore();
        pipe.zadd(
            DELAYED_KEY,
            &member,
            delayed_score(retry_after.timestamp(), shard),
        )
        .ignore();
        let _: () = pipe.query_async(&mut conn).await?;

        tracing::debug!(job_id = %job_id, retry_count = new_count, backoff_secs, "Job scheduled for delayed retry");
        Ok((new_count, retry_after))
    }

    /// Permanently marks a job as failed after exhausting retries.
    pub async fn fail_job(&self, job_id: &str, error: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let state_key = format!("jobs:state:{job_id}");
        let running_key = format!("jobs:running:{job_id}");
        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&state_key, "status", JobState::Failed.as_str())
            .ignore();
        pipe.hset(&state_key, "error", error).ignore();
        pipe.del(&running_key).ignore();
        let _: () = pipe.query_async(&mut conn).await?;
        tracing::error!(job_id = %job_id, error = %error, "Job marked as failed");
        Ok(())
    }

    /// Refreshes the TTL on the running lease so long-running jobs don't
    /// get their lease stolen by another worker.
    pub async fn renew_lease(&self, job_id: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let running_key = format!("jobs:running:{job_id}");
        let _: () = conn
            .expire(&running_key, self.running_job_ttl_secs as i64)
            .await?;
        Ok(())
    }

    /// Scans for orphaned `jobs:running:*` keys (stale from a crashed worker)
    /// and re-enqueues them as pending so a healthy worker can pick them up.
    ///
    /// `AwaitingChunks` parents are *not* re-enqueued: their chunks continue
    /// independently, and rerunning the parent would spawn duplicate chunks.
    /// The returned list lets the caller mirror the transition into Mongo.
    pub async fn recover_orphaned_jobs(
        &self,
        shard_count: u32,
    ) -> Result<Vec<(JobKind, String)>, CoreError> {
        let mut conn = self.get_connection().await?;

        let keys: Vec<String> = {
            let iter = conn.scan_match("jobs:running:*").await.map_err(|e| {
                tracing::error!(error = %e, "Failed to scan for orphaned jobs");
                CoreError::from(e)
            })?;
            let res: Vec<Result<String, _>> = iter.collect().await;
            res.into_iter().filter_map(|r| r.ok()).collect()
        };

        let mut recovered = Vec::new();
        for key in keys {
            let job_id = key
                .strip_prefix("jobs:running:")
                .unwrap_or(&key)
                .to_string();

            let state_key = format!("jobs:state:{job_id}");

            let (kind, status, parent_id): (Option<String>, Option<String>, Option<String>) =
                redis::cmd("HMGET")
                    .arg(&state_key)
                    .arg("kind")
                    .arg("status")
                    .arg("parent_job_id")
                    .query_async(&mut conn)
                    .await?;

            let job_kind = match kind.as_deref() {
                Some("file") => JobKind::File,
                Some("chunk") => JobKind::Chunk,
                _ => {
                    tracing::warn!(job_id = %job_id, "Orphaned running key with unknown kind, deleting");
                    let _: () = conn.del(&key).await?;
                    continue;
                }
            };

            // A parent waiting on chunks must not be re-run from scratch.
            if status.as_deref() == Some(JobState::AwaitingChunks.as_str()) {
                tracing::info!(job_id = %job_id, "Orphaned parent is awaiting chunks, releasing lease only");
                let _: () = conn.del(&key).await?;
                continue;
            }

            let member = match job_kind {
                JobKind::File => format!("file:{job_id}"),
                JobKind::Chunk => format!("chunk:{job_id}"),
            };

            let shard = match job_kind {
                JobKind::File => compute_shard(&job_id, shard_count),
                // Chunks are routed by their parent for intra-file locality.
                JobKind::Chunk => {
                    compute_shard(parent_id.as_deref().unwrap_or(&job_id), shard_count)
                }
            };

            redis::pipe()
                .atomic()
                .hset(&state_key, "status", JobState::Pending.as_str())
                .ignore()
                .del(&key)
                .ignore()
                .zadd(shard_key(shard), &member, 0.0)
                .ignore()
                .query_async::<()>(&mut conn)
                .await?;

            tracing::info!(job_id = %job_id, kind = ?job_kind, shard, "Recovered orphaned job");
            recovered.push((job_kind, job_id.clone()));
        }

        if !recovered.is_empty() {
            tracing::warn!(
                count = recovered.len(),
                "Recovered orphaned jobs from crashed workers"
            );
        }

        Ok(recovered)
    }

    /// Delete all `jobs:running:*` keys. Called **after** the graceful drain
    /// phase completes so a second worker cannot steal still-running jobs.
    pub async fn delete_all_running(&self) -> Result<usize, CoreError> {
        let mut conn = self.get_connection().await?;
        let keys: Vec<String> = {
            let iter = conn.scan_match("jobs:running:*").await.map_err(|e| {
                tracing::error!(error = %e, "Failed to scan for running keys");
                CoreError::from(e)
            })?;
            let res: Vec<Result<String, _>> = iter.collect().await;
            res.into_iter().filter_map(|r| r.ok()).collect()
        };
        let n = keys.len();
        if n > 0 {
            let _: () = conn.del(&keys).await?;
            tracing::info!(count = n, "Cleared running keys on shutdown");
        }
        Ok(n)
    }

    /// Cancel all cancellable jobs in a batch. Cancels both pending and
    /// delayed entries and records the terminal state in Redis.
    pub async fn cancel_batch_jobs(
        &self,
        job_ids: &[String],
        shard_count: u32,
    ) -> Result<usize, CoreError> {
        let mut cancelled = 0usize;
        for job_id in job_ids {
            if self.cancel_job(job_id, shard_count).await? {
                cancelled += 1;
            }
        }
        tracing::info!(count = cancelled, "Cancelled jobs from Redis queues");
        Ok(cancelled)
    }

    /// Cancels a single pending/delayed job (handles both prefixes).
    /// Returns `true` when a queue entry was actually removed.
    pub async fn cancel_job(&self, job_id: &str, shard_count: u32) -> Result<bool, CoreError> {
        let mut conn = self.get_connection().await?;
        let mut removed = 0usize;
        for prefix in &["file", "chunk"] {
            let member = format!("{}:{}", prefix, job_id);
            for s in 0..shard_count {
                let n: i64 = conn.zrem(shard_key(s), &member).await?;
                removed += n as usize;
            }
            let n: i64 = conn.zrem(DELAYED_KEY, &member).await?;
            removed += n as usize;
        }

        if removed > 0 {
            let state_key = format!("jobs:state:{job_id}");
            let mut pipe = redis::pipe();
            pipe.atomic();
            pipe.hset(&state_key, "status", JobState::Cancelled.as_str())
                .ignore();
            pipe.del(format!("jobs:running:{job_id}")).ignore();
            let _: () = pipe.query_async(&mut conn).await?;
            tracing::info!(job_id = %job_id, "Cancelled job from pending/delayed queue");
        }
        Ok(removed > 0)
    }

    /// Move all members of `jobs:delayed` whose retry time has elapsed
    /// into the appropriate `jobs:pending:{shard}` sorted set.
    pub async fn promote_due_delayed(&self, shard_count: u32) -> Result<usize, CoreError> {
        let mut conn = self.get_connection().await?;
        let now_ts = Utc::now().timestamp();
        let max_score = delayed_score(now_ts, shard_count.saturating_sub(1));

        let due: Vec<(String, f64)> = redis::cmd("ZRANGEBYSCORE")
            .arg(DELAYED_KEY)
            .arg("-inf")
            .arg(max_score)
            .arg("WITHSCORES")
            .query_async(&mut conn)
            .await?;

        if due.is_empty() {
            return Ok(0);
        }

        let mut promoted = 0;
        let mut pipe = redis::pipe();
        pipe.atomic();
        for (member, score) in &due {
            let (retry_at_ts, shard) = decode_delayed_score(*score);
            if retry_at_ts > now_ts {
                continue;
            }
            let shard = shard.min(shard_count.saturating_sub(1));
            pipe.zadd(shard_key(shard), member, 0_f64).ignore();
            pipe.zrem(DELAYED_KEY, member).ignore();
            promoted += 1;
        }
        if promoted > 0 {
            let _: () = pipe.query_async(&mut conn).await?;
            tracing::debug!(count = promoted, "Promoted delayed jobs to pending");
        }
        Ok(promoted)
    }

    /// Create the progress counter for a parent job and initialise the
    /// O(1) chunk tracker (`total`/`completed`/`failed`).
    pub async fn create_counter(&self, parent_id: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let key = format!("jobs:counter:{parent_id}");
        let _: () = conn.set(&key, "0").await?;
        let _: () = conn.expire(&key, CHUNK_TRACKER_TTL_SECS).await?;
        Ok(())
    }

    /// Initialise the per-parent chunk tracker. `completed + failed == total`
    /// is the single terminal condition the scheduler checks in O(1).
    pub async fn init_chunk_tracker(&self, parent_id: &str, total: u32) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let key = format!("jobs:chunk_tracker:{parent_id}");
        redis::pipe()
            .atomic()
            .hset(&key, "total", total)
            .ignore()
            .hset(&key, "completed", 0)
            .ignore()
            .hset(&key, "failed", 0)
            .ignore()
            .expire(&key, CHUNK_TRACKER_TTL_SECS)
            .ignore()
            .query_async::<()>(&mut conn)
            .await?;
        Ok(())
    }

    /// Record one permanently-failed chunk and atomically return
    /// `(completed, failed, total)`. This replaces the old O(N) `SCAN` over
    /// every `jobs:state:*` key.
    pub async fn record_chunk_failure(
        &self,
        parent_id: &str,
    ) -> Result<(u32, u32, u32), CoreError> {
        let mut conn = self.get_connection().await?;
        let key = format!("jobs:chunk_tracker:{parent_id}");
        let script = r#"
            local failed = redis.call('HINCRBY', KEYS[1], 'failed', 1)
            local completed = tonumber(redis.call('HGET', KEYS[1], 'completed') or '0')
            local total = tonumber(redis.call('HGET', KEYS[1], 'total') or '0')
            return {completed, failed, total}
        "#;
        let (completed, failed, total): (u32, u32, u32) = redis::cmd("EVAL")
            .arg(script)
            .arg(1)
            .arg(&key)
            .query_async(&mut conn)
            .await?;
        Ok((completed, failed, total))
    }

    /// Read `(completed, failed, total)` without mutating the tracker.
    pub async fn chunk_tracker_state(
        &self,
        parent_id: &str,
    ) -> Result<Option<(u32, u32, u32)>, CoreError> {
        let mut conn = self.get_connection().await?;
        let key = format!("jobs:chunk_tracker:{parent_id}");
        let values: Vec<Option<u32>> = redis::cmd("HMGET")
            .arg(&key)
            .arg("completed")
            .arg("failed")
            .arg("total")
            .query_async(&mut conn)
            .await?;
        match (
            values.first().copied().flatten(),
            values.get(1).copied().flatten(),
            values.get(2).copied().flatten(),
        ) {
            (Some(c), Some(f), Some(t)) => Ok(Some((c, f, t))),
            _ => Ok(None),
        }
    }

    /// Store a chunk's metadata and bump both the progress counter and the
    /// completed count in the tracker. Returns the progress count.
    pub async fn complete_chunk(
        &self,
        _chunk_id: &str,
        chunk_ref: ChunkRef,
        chunk_index: u32,
        parent_id: &str,
    ) -> Result<u32, CoreError> {
        let mut conn = self.get_connection().await?;
        let result_key = format!("jobs:chunk_results:{parent_id}");
        let count_key = format!("jobs:counter:{parent_id}");
        let tracker_key = format!("jobs:chunk_tracker:{parent_id}");
        let json = serde_json::to_string(&chunk_ref)?;

        let mut pipe = redis::pipe();
        pipe.atomic();
        pipe.hset(&result_key, chunk_index, json).ignore();
        pipe.incr(&count_key, 1);
        pipe.cmd("HINCRBY")
            .arg(&tracker_key)
            .arg("completed")
            .arg(1i64);
        let (count, _completed): (u32, i64) = pipe.query_async(&mut conn).await?;

        let _: () = conn.expire(&result_key, CHUNK_TRACKER_TTL_SECS).await?;
        let _: () = conn.expire(&count_key, CHUNK_TRACKER_TTL_SECS).await?;

        Ok(count)
    }

    /// Fetch all chunk results for a file. Returns `Vec<(chunk_index, ChunkRef)>`.
    pub async fn get_all_chunk_results(
        &self,
        parent_id: &str,
    ) -> Result<Vec<(u32, ChunkRef)>, CoreError> {
        let mut conn = self.get_connection().await?;
        let key = format!("jobs:chunk_results:{parent_id}");
        let entries: Vec<(String, String)> = conn.hgetall(&key).await?;
        let mut results = Vec::with_capacity(entries.len());
        for (idx_str, json) in entries {
            let index: u32 = idx_str
                .parse()
                .map_err(|e| CoreError::Message(format!("Invalid chunk index '{idx_str}': {e}")))?;
            let chunk_ref: ChunkRef = serde_json::from_str(&json)?;
            results.push((index, chunk_ref));
        }
        Ok(results)
    }

    /// Remove all chunk coordination data for a file. Called after finalization.
    pub async fn cleanup_chunk_results(&self, parent_id: &str) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let keys = [
            format!("jobs:chunk_results:{parent_id}"),
            format!("jobs:counter:{parent_id}"),
            format!("jobs:chunk_tracker:{parent_id}"),
        ];
        let _: () = conn.del(&keys).await?;
        Ok(())
    }

    /// Publish a progress event to the job's progress channel.
    pub async fn publish_progress(
        &self,
        job_id: &str,
        event: &ProgressEvent,
    ) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let channel = format!("jobs:progress:{job_id}");
        let payload = serde_json::to_string(event)?;
        let _: () = conn.publish(channel, payload).await?;
        Ok(())
    }

    /// Subscribe to progress channels for a set of jobs. The caller must
    /// subscribe *before* checking durable state so a fast terminal event
    /// cannot be missed (subscribe-then-check).
    pub async fn subscribe_progress(
        &self,
        job_ids: &[String],
    ) -> Result<redis::aio::PubSub, CoreError> {
        let mut pubsub = self.conn.get_async_pubsub().await?;
        if !job_ids.is_empty() {
            let channels: Vec<String> = job_ids
                .iter()
                .map(|id| format!("jobs:progress:{id}"))
                .collect();
            pubsub.subscribe(channels).await?;
        }
        Ok(pubsub)
    }
}

#[async_trait]
impl JobQueuePort for RedisScheduler {
    async fn enqueue_chunk_job(&self, job: &ChunkJob, shard_count: u32) -> Result<(), CoreError> {
        RedisScheduler::enqueue_chunk_job(self, job, shard_count).await
    }

    async fn get_job(&self, job_id: &str) -> Result<(JobKind, JobState, u8), CoreError> {
        RedisScheduler::get_job(self, job_id).await
    }

    async fn dequeue_job(
        &self,
        worker_id: u32,
        shard_count: u32,
    ) -> Result<Option<(JobKind, String)>, CoreError> {
        RedisScheduler::dequeue_job(self, worker_id, shard_count).await
    }

    async fn set_job_status(&self, job_id: &str, status: JobState) -> Result<(), CoreError> {
        RedisScheduler::set_job_status(self, job_id, status).await
    }

    async fn complete_job(&self, job_id: &str) -> Result<(), CoreError> {
        RedisScheduler::complete_job(self, job_id).await
    }

    async fn get_parent_for_chunk(&self, job_id: &str) -> Result<String, CoreError> {
        RedisScheduler::get_parent_for_chunk(self, job_id).await
    }

    async fn requeue_chunk_for_retry(
        &self,
        job_id: &str,
        parent_id: &str,
        shard_count: u32,
    ) -> Result<(), CoreError> {
        RedisScheduler::requeue_chunk_for_retry(self, job_id, parent_id, shard_count).await
    }

    async fn retry_job(
        &self,
        job_id: &str,
        kind: JobKind,
        shard_count: u32,
        parent_job_id: Option<&str>,
    ) -> Result<(u8, DateTime<Utc>), CoreError> {
        RedisScheduler::retry_job(self, job_id, kind, shard_count, parent_job_id).await
    }

    async fn fail_job(&self, job_id: &str, error: &str) -> Result<(), CoreError> {
        RedisScheduler::fail_job(self, job_id, error).await
    }

    async fn cancel_batch_jobs(
        &self,
        job_ids: &[String],
        shard_count: u32,
    ) -> Result<usize, CoreError> {
        RedisScheduler::cancel_batch_jobs(self, job_ids, shard_count).await
    }

    async fn cancel_job(&self, job_id: &str, shard_count: u32) -> Result<bool, CoreError> {
        RedisScheduler::cancel_job(self, job_id, shard_count).await
    }

    async fn promote_due_delayed(&self, shard_count: u32) -> Result<usize, CoreError> {
        RedisScheduler::promote_due_delayed(self, shard_count).await
    }
}

#[async_trait]
impl LeasePort for RedisScheduler {
    async fn renew_lease(&self, job_id: &str) -> Result<(), CoreError> {
        RedisScheduler::renew_lease(self, job_id).await
    }

    async fn release_lease(&self, job_id: &str) -> Result<(), CoreError> {
        RedisScheduler::release_lease(self, job_id).await
    }

    async fn recover_orphaned_jobs(
        &self,
        shard_count: u32,
    ) -> Result<Vec<(JobKind, String)>, CoreError> {
        RedisScheduler::recover_orphaned_jobs(self, shard_count).await
    }

    async fn delete_all_running(&self) -> Result<usize, CoreError> {
        RedisScheduler::delete_all_running(self).await
    }
}

#[async_trait]
impl ChunkTrackerPort for RedisScheduler {
    async fn create_counter(&self, parent_id: &str) -> Result<(), CoreError> {
        RedisScheduler::create_counter(self, parent_id).await
    }

    async fn init_chunk_tracker(&self, parent_id: &str, total: u32) -> Result<(), CoreError> {
        RedisScheduler::init_chunk_tracker(self, parent_id, total).await
    }

    async fn record_chunk_failure(&self, parent_id: &str) -> Result<(u32, u32, u32), CoreError> {
        RedisScheduler::record_chunk_failure(self, parent_id).await
    }

    async fn chunk_tracker_state(
        &self,
        parent_id: &str,
    ) -> Result<Option<(u32, u32, u32)>, CoreError> {
        RedisScheduler::chunk_tracker_state(self, parent_id).await
    }

    async fn complete_chunk(
        &self,
        chunk_id: &str,
        chunk_ref: ChunkRef,
        chunk_index: u32,
        parent_id: &str,
    ) -> Result<u32, CoreError> {
        RedisScheduler::complete_chunk(self, chunk_id, chunk_ref, chunk_index, parent_id).await
    }

    async fn get_all_chunk_results(
        &self,
        parent_id: &str,
    ) -> Result<Vec<(u32, ChunkRef)>, CoreError> {
        RedisScheduler::get_all_chunk_results(self, parent_id).await
    }

    async fn cleanup_chunk_results(&self, parent_id: &str) -> Result<(), CoreError> {
        RedisScheduler::cleanup_chunk_results(self, parent_id).await
    }
}

#[async_trait]
impl ProgressSink for RedisScheduler {
    async fn publish_progress(&self, job_id: &str, event: &ProgressEvent) -> Result<(), CoreError> {
        RedisScheduler::publish_progress(self, job_id, event).await
    }
}

/// Lightweight handle for publishing progress events from a job handler.
#[derive(Clone)]
pub struct ProgressReporter {
    job_id: String,
    redis: RedisScheduler,
}

impl ProgressReporter {
    pub fn new(job_id: String, redis: impl Into<RedisScheduler>) -> Self {
        Self {
            job_id,
            redis: redis.into(),
        }
    }

    pub async fn report(
        &self,
        stage: &str,
        current: u32,
        total: Option<u32>,
        message: Option<&str>,
    ) {
        self.publish(ProgressStatus::Running, stage, current, total, message)
            .await;
    }

    pub async fn done(&self, message: Option<&str>) {
        self.publish(ProgressStatus::Done, "done", 1, Some(1), message)
            .await;
    }

    pub async fn fail(&self, reason: &str) {
        self.publish(ProgressStatus::Failed, "failed", 0, None, Some(reason))
            .await;
    }

    async fn publish(
        &self,
        status: ProgressStatus,
        stage: &str,
        current: u32,
        total: Option<u32>,
        message: Option<&str>,
    ) {
        let event = ProgressEvent {
            job_id: self.job_id.clone(),
            job_type: ProgressJobType::FileJob,
            stage: stage.to_string(),
            current,
            total,
            status,
            message: message.map(|s| s.to_string()),
        };
        if let Err(e) = self.redis.publish_progress(&self.job_id, &event).await {
            tracing::warn!(job_id = %self.job_id, error = %e, "Failed to publish progress");
        }
    }
}

/// Splits a `"kind:uuid"` member string into `(JobKind, uuid_string)`.
fn parse_job_member(raw: &str) -> Option<(JobKind, String)> {
    let (prefix, id) = raw.split_once(':')?;
    let kind = match prefix {
        "file" => JobKind::File,
        "chunk" => JobKind::Chunk,
        other => {
            tracing::warn!(
                member = raw,
                "Unknown job kind prefix '{other}' in jobs:pending"
            );
            return None;
        }
    };
    Some((kind, id.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_job_member_file() {
        let result = parse_job_member("file:abc-123").unwrap();
        assert!(matches!(result.0, JobKind::File));
        assert_eq!(result.1, "abc-123");
    }

    #[test]
    fn test_parse_job_member_chunk() {
        let result = parse_job_member("chunk:def-456").unwrap();
        assert!(matches!(result.0, JobKind::Chunk));
        assert_eq!(result.1, "def-456");
    }

    #[test]
    fn test_parse_job_member_invalid_prefix() {
        assert!(parse_job_member("unknown:xxx").is_none());
    }

    #[test]
    fn test_parse_job_member_no_colon() {
        assert!(parse_job_member("justastring").is_none());
    }

    #[test]
    fn test_parse_job_member_empty() {
        assert!(parse_job_member("").is_none());
    }

    #[test]
    fn test_parse_job_member_only_colon() {
        assert!(parse_job_member(":").is_none());
    }

    #[test]
    fn test_parse_job_member_empty_after_colon() {
        let result = parse_job_member("file:").unwrap();
        assert!(matches!(result.0, JobKind::File));
        assert_eq!(result.1, "");
    }

    #[test]
    fn test_delayed_score_roundtrip() {
        let (ts, shard) = decode_delayed_score(delayed_score(1_700_000_000, 7));
        assert_eq!(ts, 1_700_000_000);
        assert_eq!(shard, 7);
    }
}
