//! Intake phase — layered configuration loading/merging, batch & file-job domain
//! models, and the `enqueue` orchestration.

pub mod adapters;
pub mod app;
pub mod domain;

pub use adapters::{
    MongoIntakeRepo, RedisIntakeQueue, WreqPreflighter, load_config, load_toml, preflight_url,
};
pub use app::{IntakeJobRepo, IntakeQueue, UrlPreflighter, enqueue_with_ports};
pub use domain::{
    AppConfig, Batch, BatchId, CompressionConfig, Destination, FileJob, FileJobSpec,
    IngestionConfig, JobId, OutputFormat, Resource, ResourceLevelConfig, RetryConfig, RunConfig,
    SchedulerConfig, StorageConfig, TomlRawConfig, extract_run_config, load_env_uris,
};

use crate::shared::{
    adapters::{mongo::MongoConnection, redis::RedisConnection},
    domain::error::CoreError,
};

/// Connect to Redis and MongoDB from `config`, then validate and enqueue all
/// resources into a new batch.
pub async fn enqueue(config: &AppConfig, resources: &[Resource]) -> Result<String, CoreError> {
    let redis_conn = RedisConnection::open(&config.redis_uri).map_err(|e| {
        tracing::error!("Failed to connect to Redis: {}", e);
        CoreError::RedisError(e)
    })?;
    let mongo_conn = MongoConnection::connect(
        &config.mongo_uri,
        config.mongo_pool_min,
        config.mongo_pool_max,
    )
    .await?;

    let queue = RedisIntakeQueue::new(redis_conn);
    let repo = MongoIntakeRepo::new(mongo_conn);
    let preflighter = WreqPreflighter::new();

    enqueue_with_ports(config, resources, &queue, &repo, &preflighter).await
}
