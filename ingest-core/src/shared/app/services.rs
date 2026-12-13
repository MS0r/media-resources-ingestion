//! Single `Services` composition root — wires MongoDB, Redis, Storage, HTTP,
//! Heartbeat, and AppConfig into one shared `Arc<Services>` handle.
//!
//! Built once in `serve()` and shared via `Arc` between the gRPC server and the worker.

use std::sync::Arc;

use wreq::Client;

use crate::{
    acquisition::{adapters::OAuthTokenProvider, app::AuthProviderRegistry},
    intake::{
        adapters::{MongoIntakeRepo, RedisIntakeQueue},
        domain::AppConfig,
    },
    scheduling::{
        adapters::{MongoJobRepo, MongoService, RedisScheduler, RedisService},
        app::{HeartbeatSupervisor, JobContext, build_chunk_context, build_file_context},
    },
    shared::{adapters::http::build_http_client, domain::error::CoreError},
    storage::{adapters::MongoMetadataCatalog, app::ProviderCache},
};

/// Shared services handle — built once, cloned cheaply via `Arc`.
pub struct Services {
    pub db: Arc<MongoService>,
    pub redis: Arc<RedisService>,
    pub storage: Arc<ProviderCache>,
    pub http: Arc<Client>,
    pub heartbeat: Arc<HeartbeatSupervisor>,
    pub config: Arc<AppConfig>,
    /// Per-host concurrency limits (`scheduler.max_per_host`).
    host_semaphores:
        Arc<tokio::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Semaphore>>>>,
}

impl Services {
    /// Build all services from an `AppConfig`. Called once in `serve()`.
    pub async fn build(config: AppConfig) -> Result<Arc<Self>, CoreError> {
        let mongo = MongoService::new(
            &config.mongo_uri,
            config.mongo_pool_min,
            config.mongo_pool_max,
        )
        .await?;
        let redis = RedisService::new(
            &config.redis_uri,
            config.running_job_ttl_secs,
            config.max_retries,
            config.backoff_secs.clone(),
        )?;

        let http = Arc::new(build_http_client()?);

        let auth_registry = Self::build_auth_registry(http.clone());
        let storage = Arc::new(ProviderCache::new(auth_registry, http.clone()));

        let heartbeat = Arc::new(HeartbeatSupervisor::new());

        Ok(Arc::new(Self {
            db: Arc::new(mongo),
            redis: Arc::new(redis),
            storage,
            http,
            heartbeat,
            config: Arc::new(config),
            host_semaphores: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }))
    }

    pub fn intake_repo(&self) -> &MongoIntakeRepo {
        self.db.intake()
    }

    pub fn intake_queue(&self) -> &RedisIntakeQueue {
        self.redis.intake()
    }

    pub fn metadata_catalog(&self) -> &MongoMetadataCatalog {
        self.db.catalog()
    }

    pub fn job_repo(&self) -> &MongoJobRepo {
        self.db.jobs()
    }

    pub fn redis_scheduler(&self) -> &RedisScheduler {
        self.redis.scheduler()
    }

    /// Acquire a per-host concurrency permit. Returns `None` when
    /// `scheduler.max_per_host` is 0 (unlimited).
    pub async fn acquire_host_permit(
        &self,
        host: &str,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let max = self.config.max_per_host;
        if max == 0 {
            return None;
        }
        let semaphore = {
            let mut map = self.host_semaphores.lock().await;
            map.entry(host.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(max)))
                .clone()
        };
        semaphore.acquire_owned().await.ok()
    }

    /// Build auth registry from environment variables / `~/.ingest/auth.toml`.
    fn build_auth_registry(http: Arc<Client>) -> AuthProviderRegistry {
        let mut registry = AuthProviderRegistry::new();

        // Google Drive — OAuth refresh-token (from stored config file or env vars)
        match OAuthTokenProvider::from_env_or_file(
            "GDRIVE",
            "https://oauth2.googleapis.com/token",
            "gdrive",
        ) {
            Ok(p) => {
                tracing::info!("GDrive OAuth token provider registered");
                registry.register("gdrive", Arc::new(p.with_client(http.clone())));
            }
            Err(e) => {
                tracing::debug!("GDrive OAuth not configured: {e}");
            }
        }

        // Dropbox OAuth — try config file first, then env vars
        match OAuthTokenProvider::from_env_or_file(
            "DROPBOX",
            "https://api.dropbox.com/oauth2/token",
            "dropbox",
        ) {
            Ok(p) => {
                tracing::info!("Dropbox OAuth token provider registered");
                registry.register("dropbox", Arc::new(p.with_client(http)));
            }
            Err(e) => {
                tracing::debug!("Dropbox OAuth not configured: {e}");
            }
        }

        registry
    }

    /// Build a `JobContext` for a dequeued file job.
    pub async fn build_file_context(&self, job_id: &str) -> Result<JobContext, CoreError> {
        build_file_context(
            job_id,
            self.db.clone(),
            self.redis.clone(),
            self.config.clone(),
            self.http.clone(),
            &self.storage,
            self.heartbeat.clone(),
        )
        .await
    }

    /// Build a `JobContext` for a dequeued chunk job.
    /// Retries on Mongo write-visibility lag.
    pub async fn build_chunk_context(&self, job_id: &str) -> Result<JobContext, CoreError> {
        build_chunk_context(
            job_id,
            self.db.clone(),
            self.redis.clone(),
            self.config.clone(),
            self.http.clone(),
            &self.storage,
            self.heartbeat.clone(),
        )
        .await
    }
}
