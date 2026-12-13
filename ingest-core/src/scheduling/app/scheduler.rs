//! Core scheduler loop, chunk enqueueing, orphan recovery, and chunked file finalization.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::OwnedSemaphorePermit,
    task::JoinSet,
    time::{error::Elapsed, timeout},
};

use crate::{
    shared::{
        app::Services,
        domain::{
            error::{CoreError, JobErrorOutcome},
            progress::{ProgressEvent, ProgressJobType, ProgressStatus},
            state::JobState,
        },
    },
    storage::{
        compute_merkle_root, derive_manifest_compression,
        domain::{ChunkRef, Manifest, Metadata, Provider},
        total_compressed_size,
    },
};

use super::{
    super::{
        adapters::{MongoService, RedisService},
        domain::{ChunkJob, JobEffect, JobKind, JobOutcome},
    },
    context_builder::{JobContext, JobHandler},
    execute_chunk::ChunkJobHandler,
    execute_file::FileJobHandler,
};

/// Result of one handler invocation, normalised so file and chunk paths share
/// the same post-processing rather than repeating four match arms each.
enum ExecResult {
    Done(JobEffect),
    Retry { reason: String },
    Fail { reason: String },
}

fn normalise(
    result: Result<Result<JobOutcome, JobErrorOutcome>, Elapsed>,
    timeout_secs: u64,
) -> ExecResult {
    match result {
        Ok(Ok(JobOutcome::Done(effect))) => ExecResult::Done(effect),
        Ok(Ok(JobOutcome::Retry { reason, .. })) => ExecResult::Retry { reason },
        Ok(Ok(JobOutcome::Fail { reason })) => ExecResult::Fail { reason },
        Ok(Err(JobErrorOutcome::Retryable(reason))) => ExecResult::Retry { reason },
        Ok(Err(JobErrorOutcome::Fatal(reason))) => ExecResult::Fail { reason },
        Err(_elapsed) => ExecResult::Fail {
            reason: format!("Job timed out after {timeout_secs}s"),
        },
    }
}

/// Recover orphaned `jobs:running:*` keys from previous crashes and mirror
/// the `Pending` transition back into MongoDB.
pub async fn recover_orphaned_jobs(redis: &RedisService, db: &MongoService, shard_count: u32) {
    match redis.recover_orphaned_jobs(shard_count).await {
        Ok(recovered) => {
            if !recovered.is_empty() {
                tracing::warn!(
                    count = recovered.len(),
                    "Recovered orphaned jobs at worker startup"
                );
                for (kind, job_id) in recovered {
                    let is_chunk = matches!(kind, JobKind::Chunk);
                    if let Err(e) = db.mark_job_pending(&job_id, is_chunk).await {
                        tracing::warn!(job_id = %job_id, error = %e, "Failed to mirror recovery into Mongo");
                    }
                }
            }
        }
        Err(e) => tracing::warn!(error = %e, "Failed to recover orphaned jobs"),
    }
}

pub async fn scheduler_loop(
    file_handler: Arc<FileJobHandler>,
    chunk_handler: Arc<ChunkJobHandler>,
    services: Arc<Services>,
    file_semaphore: Arc<tokio::sync::Semaphore>,
    chunk_semaphore: Arc<tokio::sync::Semaphore>,
    shutdown: Arc<AtomicBool>,
    worker_id: u32,
) -> Result<(), CoreError> {
    let redis = services.redis.clone();
    let config = services.config.clone();
    let timeout_duration = Duration::from_secs(config.job_timeout_secs);
    let shard_count = config.shard_count;
    let shutdown_grace = Duration::from_secs(config.shutdown_grace_secs);
    let worker_tag = format!("worker{worker_id}");
    let mut tasks: JoinSet<()> = JoinSet::new();

    loop {
        if shutdown.load(Ordering::Relaxed) {
            tracing::warn!(
                "Shutdown signal received, draining spawned tasks (grace={:?})",
                shutdown_grace
            );
            break;
        }

        // Promote any delayed jobs whose retry time has elapsed.
        if let Err(e) = redis.promote_due_delayed(shard_count).await {
            tracing::warn!(error = %e, "Failed to promote delayed jobs");
        }

        let Some((kind, job_id)) = (match redis.dequeue_job(worker_id, shard_count).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "Dequeue failed");
                None
            }
        }) else {
            continue;
        };

        match kind {
            JobKind::File => {
                let permit = file_semaphore.clone().acquire_owned().await?;
                if let Err(e) = services
                    .db
                    .mark_file_job_running(&job_id, &worker_tag)
                    .await
                {
                    tracing::warn!(job_id = %job_id, error = %e, "Failed to persist running state");
                }
                let ctx = match services.build_file_context(&job_id).await {
                    Ok(ctx) => ctx,
                    Err(e) => {
                        tracing::error!(job_id = %job_id, error = %e, "Failed to build file job context");
                        let err_msg = format!("Context build failed: {e}");
                        fail_job(&redis, &services.db, &job_id, err_msg).await;
                        continue;
                    }
                };

                let handler = file_handler.clone();
                let host = ctx
                    .file_job()
                    .spec
                    .url
                    .host_str()
                    .unwrap_or("unknown")
                    .to_string();
                let svc = services.clone();
                tasks.spawn(async move {
                    // Enforce `scheduler.max_per_host` for the whole execution.
                    let _host_permit = svc.acquire_host_permit(&host).await;
                    let result = execute(&ctx, handler, &job_id, permit, timeout_duration).await;
                    handle_file_result(
                        &ctx,
                        &job_id,
                        normalise(result, ctx.config.job_timeout_secs),
                    )
                    .await;
                });
            }
            JobKind::Chunk => {
                let permit = chunk_semaphore.clone().acquire_owned().await?;
                if let Err(e) = services
                    .db
                    .mark_chunk_job_running(&job_id, &worker_tag)
                    .await
                {
                    tracing::warn!(job_id = %job_id, error = %e, "Failed to persist chunk running state");
                }
                let ctx = match services.build_chunk_context(&job_id).await {
                    Ok(ctx) => ctx,
                    Err(e) => {
                        // Context-build exhausted retries — the chunk's Mongo row
                        // still doesn't exist. Re-enqueue (bounded) rather than
                        // silently losing the chunk.
                        tracing::error!(
                            job_id = %job_id, error = %e,
                            "Chunk context build failed, re-enqueueing for recovery"
                        );
                        let handled = match redis.get_parent_for_chunk(&job_id).await {
                            Ok(parent_id) => redis
                                .requeue_chunk_for_retry(&job_id, &parent_id, shard_count)
                                .await
                                .is_ok(),
                            Err(redis_err) => {
                                tracing::error!(
                                    job_id = %job_id, error = %redis_err,
                                    "Cannot read parent_job_id"
                                );
                                false
                            }
                        };
                        if !handled {
                            let reason = format!("Context build failed: {e}");
                            let _ = services.db.fail_chunk_job(&job_id, &reason).await;
                            // Make sure the parent tracker sees this terminal
                            // chunk — otherwise the parent could hang forever.
                            if let Ok(Some(chunk)) = services.db.get_chunk_job(&job_id).await {
                                handle_chunk_permanent_failure(
                                    &redis,
                                    &services.db,
                                    &chunk,
                                    &reason,
                                )
                                .await;
                            }
                        }
                        continue;
                    }
                };

                let handler = chunk_handler.clone();
                tasks.spawn(async move {
                    let result = execute(&ctx, handler, &job_id, permit, timeout_duration).await;
                    handle_chunk_result(
                        &ctx,
                        &job_id,
                        normalise(result, ctx.config.job_timeout_secs),
                    )
                    .await;
                });
            }
        }
    }

    // Drain phase: wait up to shutdown_grace for spawned tasks to finish.
    let drain_start = std::time::Instant::now();
    while !tasks.is_empty() {
        if drain_start.elapsed() >= shutdown_grace {
            tracing::warn!(
                remaining = tasks.len(),
                "Grace period exceeded, abandoning {} tasks",
                tasks.len()
            );
            tasks.abort_all();
            break;
        }
        let remaining = shutdown_grace - drain_start.elapsed();
        match timeout(remaining, tasks.join_next()).await {
            Ok(Some(Ok(()))) => {}
            Ok(Some(Err(e))) => tracing::warn!(error = ?e, "Spawned task panicked"),
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("Drain timeout, aborting remaining tasks");
                tasks.abort_all();
                break;
            }
        }
    }

    Ok(())
}

async fn execute(
    ctx: &JobContext,
    handler: Arc<dyn JobHandler>,
    job_id: &str,
    _permit: OwnedSemaphorePermit,
    timeout_duration: Duration,
) -> Result<Result<JobOutcome, JobErrorOutcome>, Elapsed> {
    let hb_done = Arc::new(AtomicBool::new(false));
    ctx.heartbeat
        .register(job_id.to_string(), ctx.redis.clone(), hb_done.clone());

    let result = timeout(timeout_duration, handler.execute(ctx)).await;
    hb_done.store(true, Ordering::Relaxed);
    result
}

async fn handle_file_result(ctx: &JobContext, job_id: &str, result: ExecResult) {
    match result {
        ExecResult::Done(effect) => match effect {
            JobEffect::ChunksSpawned { chunks } => {
                match enqueue_chunks(&ctx.redis, &ctx.db, job_id, chunks, ctx.config.shard_count)
                    .await
                {
                    Ok(total) => {
                        // Hand the job off to its chunks: persist the explicit
                        // state and drop the lease so crash recovery never
                        // re-runs the parent and spawns duplicate chunks.
                        if let Err(e) = ctx.db.mark_job_awaiting_chunks(job_id).await {
                            tracing::warn!(job_id = %job_id, error = %e, "Failed to persist awaiting_chunks");
                        }
                        if let Err(e) = ctx
                            .redis
                            .set_job_status(job_id, JobState::AwaitingChunks)
                            .await
                        {
                            tracing::warn!(job_id = %job_id, error = %e, "Failed to set awaiting_chunks in Redis");
                        }
                        if let Err(e) = ctx.redis.release_lease(job_id).await {
                            tracing::warn!(job_id = %job_id, error = %e, "Failed to release parent lease");
                        }
                        let event = ProgressEvent {
                            job_id: job_id.to_string(),
                            job_type: ProgressJobType::FileJob,
                            stage: "chunks".to_string(),
                            current: 0,
                            total: Some(total),
                            status: ProgressStatus::Running,
                            message: Some(format!("0/{total} chunks")),
                        };
                        let _ = ctx.redis.publish_progress(job_id, &event).await;
                    }
                    Err(e) => {
                        tracing::error!(job_id = %job_id, error = %e, "Failed to enqueue chunks, failing parent job");
                        fail_job(
                            &ctx.redis,
                            &ctx.db,
                            job_id,
                            format!("Chunk enqueue failed: {e}"),
                        )
                        .await;
                    }
                }
            }
            JobEffect::FileStored { metadata } => {
                let completion = complete_job(&ctx.redis, &ctx.db, job_id, metadata).await;
                if let Err(e) = &completion {
                    tracing::error!(job_id = %job_id, error = %e, "Post-execution completion failed");
                    fail_job(
                        &ctx.redis,
                        &ctx.db,
                        job_id,
                        format!("Post-execution completion failed: {e}"),
                    )
                    .await;
                } else {
                    publish_done_event(&ctx.redis, job_id, None).await;
                }
            }
            JobEffect::DuplicateSkipped => {
                let completion = complete_job_no_metadata(&ctx.redis, &ctx.db, job_id).await;
                if let Err(e) = &completion {
                    tracing::error!(job_id = %job_id, error = %e, "Post-execution completion failed for duplicate");
                    fail_job(
                        &ctx.redis,
                        &ctx.db,
                        job_id,
                        format!("Post-execution completion failed for duplicate: {e}"),
                    )
                    .await;
                } else {
                    publish_done_event(&ctx.redis, job_id, Some("Duplicate, skipped")).await;
                }
            }
            JobEffect::ChunkStored { .. } => {
                tracing::warn!(job_id = %job_id, "Unexpected ChunkStored from file job");
            }
        },
        ExecResult::Retry { reason } => {
            retry_file_job(ctx, job_id, reason).await;
        }
        ExecResult::Fail { reason } => {
            fail_job(&ctx.redis, &ctx.db, job_id, reason).await;
        }
    }
}

async fn handle_chunk_result(ctx: &JobContext, job_id: &str, result: ExecResult) {
    let chunk_job = ctx.chunk_job();
    match result {
        ExecResult::Done(JobEffect::ChunkStored { chunk_ref, mime }) => {
            if let Err(e) =
                complete_chunk(&ctx.redis, &ctx.db, job_id, chunk_job, chunk_ref, mime).await
            {
                tracing::error!(job_id = %job_id, error = %e, "Failed to complete chunk job");
            } else {
                tracing::info!(job_id = %job_id, "Chunk job completed");
            }
        }
        ExecResult::Done(other) => {
            tracing::warn!(job_id = %job_id, effect = ?std::mem::discriminant(&other), "Unexpected effect from chunk job");
        }
        ExecResult::Retry { reason } => {
            tracing::error!(job_id = %job_id, error = %reason, "Retrying chunk job");
            match ctx
                .redis
                .retry_job(
                    job_id,
                    JobKind::Chunk,
                    ctx.config.shard_count,
                    Some(&chunk_job.parent_job_id),
                )
                .await
            {
                Ok((retry_count, retry_after)) => {
                    let _ = ctx
                        .db
                        .mark_chunk_job_retrying(job_id, retry_count, retry_after)
                        .await;
                    publish_chunk_retrying(ctx, chunk_job, &reason).await;
                }
                Err(err) => {
                    tracing::error!(job_id = %job_id, error = %err, "Failed to reenqueue retryable chunk job");
                    let _ = ctx.db.fail_chunk_job(job_id, &reason).await;
                    handle_chunk_permanent_failure(&ctx.redis, &ctx.db, chunk_job, &reason).await;
                }
            }
        }
        ExecResult::Fail { reason } => {
            tracing::error!(job_id = %job_id, error = %reason, "Fatal chunk job error");
            fail_chunk(ctx, job_id, &reason).await;
            handle_chunk_permanent_failure(&ctx.redis, &ctx.db, chunk_job, &reason).await;
        }
    }
}

/// Mark a chunk + its parent when a chunk can never succeed. The tracker is
/// O(1) and its `completed + failed == total` condition replaces the old
/// full-database `SCAN`.
async fn handle_chunk_permanent_failure(
    redis: &RedisService,
    db: &MongoService,
    chunk_job: &ChunkJob,
    reason: &str,
) {
    let parent_id = &chunk_job.parent_job_id;
    let (completed, failed, total) = match redis.record_chunk_failure(parent_id).await {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(parent_id = %parent_id, error = %e, "Failed to update chunk tracker");
            return;
        }
    };

    let event = ProgressEvent {
        job_id: parent_id.clone(),
        job_type: ProgressJobType::FileJob,
        stage: "failed".to_string(),
        current: completed + failed,
        total: Some(total),
        status: ProgressStatus::Failed,
        message: Some(format!("Chunk {} failed: {reason}", chunk_job.chunk_index)),
    };
    let _ = redis.publish_progress(parent_id, &event).await;

    if total > 0 && completed + failed >= total && completed < total {
        let err_msg = format!(
            "Chunked download failed: {} of {} chunks failed permanently (last chunk: {})",
            failed, total, chunk_job.chunk_index
        );
        fail_job(redis, db, parent_id, err_msg).await;
        let _ = redis.cleanup_chunk_results(parent_id).await;
    }
}

async fn publish_chunk_retrying(ctx: &JobContext, chunk_job: &ChunkJob, reason: &str) {
    let event = ProgressEvent {
        job_id: chunk_job.parent_job_id.clone(),
        job_type: ProgressJobType::FileJob,
        stage: "retrying".to_string(),
        current: 0,
        total: None,
        status: ProgressStatus::Retrying,
        message: Some(format!(
            "Chunk {} retrying: {reason}",
            chunk_job.chunk_index
        )),
    };
    let _ = ctx
        .redis
        .publish_progress(&chunk_job.parent_job_id, &event)
        .await;
}

pub async fn enqueue_chunks(
    redis: &RedisService,
    db: &MongoService,
    parent_id: &str,
    chunks: Vec<ChunkJob>,
    shard_count: u32,
) -> Result<u32, JobErrorOutcome> {
    let total = chunks.len() as u32;
    redis.create_counter(parent_id).await?;
    redis.init_chunk_tracker(parent_id, total).await?;

    // Save to Mongo FIRST, then push to Redis. The previous Redis-first order
    // was a silent chunk-loss race: workers dequeued chunks before the
    // `chunks_jobs` row existed.
    for chunk in chunks {
        db.save_chunk_job(chunk.clone()).await?;
        redis.enqueue_chunk_job(&chunk, shard_count).await?;
    }
    tracing::info!(count = total, "Chunks enqueued");
    Ok(total)
}

async fn complete_job(
    redis: &RedisService,
    db: &MongoService,
    job_id: &str,
    metadata: Metadata,
) -> Result<(), JobErrorOutcome> {
    tracing::info!(
        "New file metadata inserted with hash: {}",
        metadata.file_hash
    );
    db.complete_job(metadata, job_id).await?;
    redis.complete_job(job_id).await?;
    tracing::info!(job_id = %job_id, "File job completed");
    Ok(())
}

async fn retry_file_job(ctx: &JobContext, job_id: &str, error: String) {
    tracing::error!(job_id = %job_id, error = %error, "Retrying job");
    match ctx
        .redis
        .retry_job(job_id, JobKind::File, ctx.config.shard_count, None)
        .await
    {
        Ok((retry_count, retry_after)) => {
            let _ = ctx
                .db
                .mark_job_retrying(job_id, retry_count, retry_after)
                .await;
            let event = ProgressEvent {
                job_id: job_id.to_string(),
                job_type: ProgressJobType::FileJob,
                stage: "retrying".to_string(),
                current: 0,
                total: None,
                status: ProgressStatus::Retrying,
                message: Some(error),
            };
            let _ = ctx.redis.publish_progress(job_id, &event).await;
        }
        Err(err) => {
            tracing::error!(job_id = %job_id, error = %err, "Failed to reenqueue retryable job");
            let _ = ctx.db.fail_job(job_id, &error).await;
            publish_failed(ctx, job_id, &error).await;
        }
    }
}

async fn fail_job(redis: &RedisService, db: &MongoService, job_id: &str, error: String) {
    tracing::error!(job_id = %job_id, error = %error, "Failing job");
    let _ = redis.fail_job(job_id, error.as_str()).await;
    let _ = db.fail_job(job_id, error.as_str()).await;
    let event = ProgressEvent {
        job_id: job_id.to_string(),
        job_type: ProgressJobType::FileJob,
        stage: "failed".to_string(),
        current: 0,
        total: None,
        status: ProgressStatus::Failed,
        message: Some(error),
    };
    let _ = redis.publish_progress(job_id, &event).await;
}

async fn fail_chunk(ctx: &JobContext, job_id: &str, error: &str) {
    let _ = ctx.redis.fail_job(job_id, error).await;
    let _ = ctx.db.fail_chunk_job(job_id, error).await;
}

async fn publish_failed(ctx: &JobContext, job_id: &str, error: &str) {
    let event = ProgressEvent {
        job_id: job_id.to_string(),
        job_type: ProgressJobType::FileJob,
        stage: "failed".to_string(),
        current: 0,
        total: None,
        status: ProgressStatus::Failed,
        message: Some(error.to_string()),
    };
    let _ = ctx.redis.publish_progress(job_id, &event).await;
}

/// Mark a chunk job as completed in Redis and Mongo, then finalize the parent
/// when every chunk has succeeded.
async fn complete_chunk(
    redis: &RedisService,
    db: &MongoService,
    job_id: &str,
    chunk_job: &ChunkJob,
    chunk: ChunkRef,
    mime: String,
) -> Result<(), JobErrorOutcome> {
    let total_chunks = chunk_job.total_chunks;
    let chunk_index = chunk_job.chunk_index;
    let parent_id = chunk_job.parent_job_id.as_str();

    let count = redis
        .complete_chunk(job_id, chunk, chunk_index, parent_id)
        .await?;

    redis.complete_job(job_id).await?;
    db.complete_chunk_job(job_id).await?;

    // Publish chunk progress for the parent file job.
    let event = ProgressEvent {
        job_id: parent_id.to_string(),
        job_type: ProgressJobType::FileJob,
        stage: "chunks".to_string(),
        current: count,
        total: Some(total_chunks),
        status: ProgressStatus::Running,
        message: Some(format!("{count}/{total_chunks} chunks")),
    };
    let _ = redis.publish_progress(parent_id, &event).await;

    if count == total_chunks {
        finalize_chunked_file(redis, db, chunk_job, mime).await?;
        tracing::info!(job_id = %job_id, "All chunks completed for parent job");
    }

    Ok(())
}

/// Publish a Done sentinel progress event after completion has written state.
async fn publish_done_event(redis: &RedisService, job_id: &str, message: Option<&str>) {
    let event = ProgressEvent {
        job_id: job_id.to_string(),
        job_type: ProgressJobType::FileJob,
        stage: "done".to_string(),
        current: 1,
        total: Some(1),
        status: ProgressStatus::Done,
        message: message.map(|s| s.to_string()),
    };
    let _ = redis.publish_progress(job_id, &event).await;
}

/// Mark a file job as completed without inserting metadata (duplicate case).
async fn complete_job_no_metadata(
    redis: &RedisService,
    db: &MongoService,
    job_id: &str,
) -> Result<(), JobErrorOutcome> {
    db.mark_job_completed(job_id).await?;
    redis.complete_job(job_id).await?;
    tracing::info!(job_id = %job_id, "Duplicate file job completed");
    Ok(())
}

/// Called by the last `ChunkJob` when all chunks for a file are done.
async fn finalize_chunked_file(
    redis: &RedisService,
    db: &MongoService,
    chunk_job: &ChunkJob,
    mime: String,
) -> Result<(), JobErrorOutcome> {
    let results = redis
        .get_all_chunk_results(&chunk_job.parent_job_id)
        .await?;

    let mut sorted: Vec<_> = results.into_iter().collect();
    sorted.sort_by_key(|(idx, _)| *idx);

    let chunk_refs: Vec<ChunkRef> = sorted.into_iter().map(|(_, cr)| cr).collect();

    if chunk_refs.is_empty() {
        return Err(JobErrorOutcome::Fatal(
            "No chunk results found for finalization".into(),
        ));
    }

    // Merkle root: SHA-256 of concatenated chunk hashes.
    let file_hash = compute_merkle_root(&chunk_refs);
    let total_compressed = total_compressed_size(&chunk_refs);

    let parent_job = db
        .get_file_job(&chunk_job.parent_job_id)
        .await
        .map_err(|e| JobErrorOutcome::Retryable(e.to_string()))?
        .ok_or_else(|| JobErrorOutcome::Fatal("Parent file job not found".to_string()))?;

    let resource = &parent_job.spec;
    let provider = resource
        .dest
        .as_ref()
        .and_then(|d| d.provider.clone())
        .unwrap_or(Provider::Local);

    let storage_path = std::path::Path::new(&chunk_refs[0].storage_path)
        .parent()
        .map_or(chunk_job.dest_path.clone(), |p| {
            p.to_string_lossy().to_string()
        });

    // Derive manifest compression from per-chunk ChunkRef.compression (the
    // actually-applied strategy per chunk), not from the requested strategy.
    if !chunk_refs
        .iter()
        .all(|c| c.compression == chunk_refs[0].compression)
    {
        tracing::warn!(
            job_id = %chunk_job._id,
            "Chunk manifest has mixed compression strategies: {:?}",
            chunk_refs.iter().map(|c| &c.compression).collect::<Vec<_>>()
        );
    }
    let manifest_compression = derive_manifest_compression(&chunk_refs);

    let manifest = Manifest {
        chunks: chunk_refs,
        compression: manifest_compression,
        original_size: chunk_job.total_file_size,
        compressed_size: total_compressed,
    };

    let mut metadata = Metadata::new(
        file_hash.clone(),
        resource.url.clone(),
        provider,
        storage_path,
        chunk_job.total_file_size,
        Some(total_compressed),
        mime,
    );
    metadata.chunk_manifest = Some(manifest);

    if let Err(e) = db.complete_job(metadata, &chunk_job.parent_job_id).await {
        tracing::warn!(error = %e, "Chunk finalization insert conflict (race), parent already completed");
    }

    redis.complete_job(&chunk_job.parent_job_id).await?;
    redis
        .cleanup_chunk_results(&chunk_job.parent_job_id)
        .await?;

    let done_event = ProgressEvent {
        job_id: chunk_job.parent_job_id.clone(),
        job_type: ProgressJobType::FileJob,
        stage: "done".to_string(),
        current: chunk_job.total_chunks,
        total: Some(chunk_job.total_chunks),
        status: ProgressStatus::Done,
        message: Some(format!(
            "All {} chunks completed and finalized",
            chunk_job.total_chunks
        )),
    };
    let _ = redis
        .publish_progress(&chunk_job.parent_job_id, &done_event)
        .await;

    tracing::info!(
        file_hash = %file_hash,
        parent_job_id = %chunk_job.parent_job_id,
        total_chunks = %chunk_job.total_chunks,
        "Chunked file finalized"
    );

    Ok(())
}
