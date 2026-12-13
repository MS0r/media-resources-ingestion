//! Job execution contract (`JobHandler`, `JobEnvelope`, `JobContext`) and context builders.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::{
    acquisition::domain::ResolvedSourceAuth,
    intake::domain::{AppConfig, FileJob},
    shared::domain::error::{CoreError, JobErrorOutcome},
    storage::{
        app::{ProviderCache, StorageProvider},
        domain::Provider,
    },
};

use super::{
    super::{
        adapters::{MongoService, ProgressReporter, RedisService},
        domain::{ChunkJob, JobOutcome},
    },
    execute_file::resolve_source_auth,
    heartbeat::HeartbeatSupervisor,
};

#[async_trait]
pub trait JobHandler: Send + Sync {
    async fn execute(&self, ctx: &JobContext) -> Result<JobOutcome, JobErrorOutcome>;
}

pub enum JobEnvelope {
    File(FileJob),
    Chunk(ChunkJob),
}

pub struct JobContext {
    pub storage: Arc<dyn StorageProvider>,
    pub db: Arc<MongoService>,
    pub redis: Arc<RedisService>,
    pub config: Arc<AppConfig>,
    pub job: JobEnvelope,
    pub progress: Option<ProgressReporter>,
    pub http_client: Arc<wreq::Client>,
    pub source_auth: ResolvedSourceAuth,
    pub heartbeat: Arc<HeartbeatSupervisor>,
}

impl JobContext {
    #[allow(clippy::too_many_arguments)]
    pub fn from_file_job(
        job: FileJob,
        db: Arc<MongoService>,
        redis: Arc<RedisService>,
        config: Arc<AppConfig>,
        http_client: Arc<wreq::Client>,
        source_auth: ResolvedSourceAuth,
        provider_cache: &ProviderCache,
        heartbeat: Arc<HeartbeatSupervisor>,
    ) -> Self {
        let progress = Some(ProgressReporter::new(
            job._id.clone(),
            redis.scheduler().clone(),
        ));
        let storage = if let Some(dest) = &job.spec.dest
            && let Some(provider) = &dest.provider
        {
            provider_cache.get(provider)
        } else {
            provider_cache.get(&Provider::Local)
        };

        Self {
            storage,
            db,
            redis,
            config,
            job: JobEnvelope::File(job),
            progress,
            http_client,
            source_auth,
            heartbeat,
        }
    }

    pub fn from_chunk_job(
        job: ChunkJob,
        db: Arc<MongoService>,
        redis: Arc<RedisService>,
        config: Arc<AppConfig>,
        http_client: Arc<wreq::Client>,
        provider_cache: &ProviderCache,
        heartbeat: Arc<HeartbeatSupervisor>,
    ) -> Self {
        Self {
            storage: provider_cache.get(&job.storage),
            db,
            redis,
            config,
            job: JobEnvelope::Chunk(job),
            progress: None,
            http_client,
            source_auth: ResolvedSourceAuth::None,
            heartbeat,
        }
    }

    pub fn file_job(&self) -> &FileJob {
        match &self.job {
            JobEnvelope::File(j) => j,
            JobEnvelope::Chunk(_) => panic!("Called file_job() on a chunk context"),
        }
    }

    pub fn chunk_job(&self) -> &ChunkJob {
        match &self.job {
            JobEnvelope::Chunk(j) => j,
            JobEnvelope::File(_) => panic!("Called chunk_job() on a file context"),
        }
    }
}

/// Build a `JobContext` for a dequeued file job.
pub async fn build_file_context(
    job_id: &str,
    db: Arc<MongoService>,
    redis: Arc<RedisService>,
    config: Arc<AppConfig>,
    http_client: Arc<wreq::Client>,
    storage: &ProviderCache,
    heartbeat: Arc<HeartbeatSupervisor>,
) -> Result<JobContext, CoreError> {
    if let Some(file_job) = db.get_file_job(job_id).await? {
        tracing::info!(job_id = %job_id, "Building file job context from Mongo");
        let auth_token = resolve_source_auth(&file_job.spec, storage).await?;
        Ok(JobContext::from_file_job(
            file_job,
            db,
            redis,
            config,
            http_client,
            auth_token,
            storage,
            heartbeat,
        ))
    } else {
        Err(format!("File job {job_id} not found in Mongo").into())
    }
}

/// Build a `JobContext` for a dequeued chunk job.
/// Retries on Mongo write-visibility lag.
pub async fn build_chunk_context(
    job_id: &str,
    db: Arc<MongoService>,
    redis: Arc<RedisService>,
    config: Arc<AppConfig>,
    http_client: Arc<wreq::Client>,
    storage: &ProviderCache,
    heartbeat: Arc<HeartbeatSupervisor>,
) -> Result<JobContext, CoreError> {
    const RETRIES: u32 = 5;
    const BACKOFF_MS: u64 = 50;

    for attempt in 0..=RETRIES {
        match db.get_chunk_job(job_id).await? {
            Some(chunk_job) => {
                if attempt > 0 {
                    tracing::info!(
                        job_id = %job_id, attempt,
                        "Chunk context built after retry"
                    );
                }
                tracing::info!(job_id = %job_id, "Building chunk job context from Mongo");
                return Ok(JobContext::from_chunk_job(
                    chunk_job,
                    db,
                    redis,
                    config,
                    http_client,
                    storage,
                    heartbeat,
                ));
            }
            None if attempt < RETRIES => {
                tracing::warn!(
                    job_id = %job_id, attempt,
                    "Chunk not yet in Mongo, retrying context build"
                );
                tokio::time::sleep(Duration::from_millis(BACKOFF_MS)).await;
            }
            None => {
                return Err(CoreError::Message(format!(
                    "Chunk job {job_id} not found in Mongo after {} attempts",
                    RETRIES + 1
                )));
            }
        }
    }
    unreachable!()
}
