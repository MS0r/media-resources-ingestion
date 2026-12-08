use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;

use futures_util::StreamExt;

use crate::{
    AppConfig, ToolError, bootstrap,
    config::toml::load_toml,
    domain::{JobState, JobStatusFilter},
    handlers::assemble::{self, Frame},
    models::{self, ProgressEvent, ProgressJobType, ProgressStatus},
    services::{Services, redis::RedisService},
    worker::{Shutdown, Worker},
};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// Helper to convert an arbitrary Display error into `Status::internal`.
/// Used instead of orphan-rule-violating `From` impls for foreign error types.
fn internal_err<E: std::fmt::Display>(e: E) -> Status {
    Status::internal(e.to_string())
}

pub mod proto {
    tonic::include_proto!("ingest");

    pub use super::proto::ingest_service_server::IngestService;
    pub use super::proto::ingest_service_server::IngestServiceServer;
}

use proto::ingest_service_server::IngestService;
use proto::*;

#[derive(Clone)]
pub struct IngestServer {
    services: Arc<Services>,
    toml_config: crate::TomlRawConfig,
    redis_uri: String,
    mongo_uri: String,
}

impl IngestServer {
    /// Build an `IngestServer` from a [`Services`] handle and the parsed
    /// `TomlRawConfig`. The TOML config is needed for the `Enqueue` RPC,
    /// which merges YAML + TOML + CLI args to produce an `AppConfig`.
    pub fn new(services: Arc<Services>, toml_config: crate::TomlRawConfig) -> Self {
        let redis_uri = services.config.redis_uri.clone();
        let mongo_uri = services.config.mongo_uri.clone();
        Self {
            services,
            toml_config,
            redis_uri,
            mongo_uri,
        }
    }

    fn build_app_config(
        &self,
        yaml_content: &str,
        priority: i32,
        file_workers: i32,
        dry_run: bool,
    ) -> Result<(AppConfig, Vec<models::Resource>), ToolError> {
        let yaml = load_yaml_from_str(yaml_content)?;
        let priority = if priority > 0 { Some(priority) } else { None };
        let workers = if file_workers > 0 {
            Some(file_workers as usize)
        } else {
            None
        };

        let run_config = crate::RunConfig {
            yaml_path: std::path::PathBuf::new(),
            dry_run,
            priority,
            workers,
            follow: false,
            no_follow: true,
            output: crate::OutputFormat::Json,
        };

        let config = AppConfig::from_sources(
            &yaml,
            self.toml_config.clone(),
            run_config,
            self.redis_uri.clone(),
            self.mongo_uri.clone(),
        );

        Ok((config, yaml.resources))
    }
}

fn load_yaml_from_str(yaml_content: &str) -> Result<models::IngestionConfig, ToolError> {
    let request: models::IngestionConfig = serde_yaml::from_str(yaml_content)?;
    Ok(request)
}

#[tonic::async_trait]
impl IngestService for IngestServer {
    type DownloadFileStream =
        Pin<Box<dyn futures_util::Stream<Item = Result<DownloadFileChunk, Status>> + Send>>;
    type WatchBatchStream =
        Pin<Box<dyn futures_util::Stream<Item = Result<ProgressEventMsg, Status>> + Send>>;

    async fn enqueue(
        &self,
        request: Request<EnqueueRequest>,
    ) -> Result<Response<EnqueueResponse>, Status> {
        let req = request.into_inner();
        let (config, resources) = self.build_app_config(
            &req.yaml_content,
            req.priority,
            req.file_workers,
            req.dry_run,
        )?;

        let job_count = resources.len() as i32;
        let batch_id = bootstrap::enqueue_with_services(
            &config,
            &resources,
            &self.services.redis,
            &self.services.db,
        )
        .await?;

        Ok(Response::new(EnqueueResponse {
            batch_id,
            job_count,
        }))
    }

    async fn get_batch_status(
        &self,
        request: Request<GetBatchStatusRequest>,
    ) -> Result<Response<BatchStatus>, Status> {
        let batch_id = request.into_inner().batch_id;
        let batch = self
            .services
            .db
            .get_batch(&batch_id)
            .await
            .map_err(internal_err)?
            .ok_or_else(|| Status::not_found(format!("batch {batch_id} not found")))?;

        // Derive from child jobs — the batch row itself is never advanced by
        // workers, so reading its stored status would report `pending` forever.
        let status = self
            .services
            .db
            .derive_batch_status(&batch)
            .await
            .map_err(internal_err)?;

        Ok(Response::new(BatchStatus {
            batch_id: batch._id,
            status: status.as_str().to_string(),
            created_at: batch.created_at.to_rfc3339(),
            total_jobs: batch.job_ids.len() as i32,
            job_ids: batch.job_ids,
        }))
    }

    async fn get_job_status(
        &self,
        request: Request<GetJobStatusRequest>,
    ) -> Result<Response<JobDetail>, Status> {
        let job_id = request.into_inner().job_id;
        let job = self
            .services
            .db
            .get_file_job(&job_id)
            .await
            .map_err(internal_err)?
            .ok_or_else(|| Status::not_found(format!("job {job_id} not found")))?;

        Ok(Response::new(JobDetail {
            job_id: job._id,
            batch_id: job.batch_id,
            status: job.status.as_str().to_string(),
            url: job.spec.url.to_string(),
            error: job.error.unwrap_or_default(),
            retry_count: job.retry_count as i32,
            created_at: job.created_at.to_rfc3339(),
        }))
    }

    async fn list_jobs(
        &self,
        request: Request<ListJobsRequest>,
    ) -> Result<Response<ListJobsResponse>, Status> {
        let req = request.into_inner();
        let filter = if req.filter.is_empty() {
            None
        } else {
            Some(JobStatusFilter::from_str(&req.filter).map_err(|e| Status::invalid_argument(e))?)
        };
        let limit = if req.limit > 0 {
            req.limit as usize
        } else {
            50
        };

        let jobs = self
            .services
            .db
            .list_jobs(filter, limit)
            .await
            .map_err(internal_err)?;

        let job_details = jobs
            .into_iter()
            .map(|job| JobDetail {
                job_id: job._id,
                batch_id: job.batch_id,
                status: job.status.as_str().to_string(),
                url: job.spec.url.to_string(),
                error: job.error.unwrap_or_default(),
                retry_count: job.retry_count as i32,
                created_at: job.created_at.to_rfc3339(),
            })
            .collect();

        Ok(Response::new(ListJobsResponse { jobs: job_details }))
    }

    async fn cancel_job(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<ActionResponse>, Status> {
        let job_id = request.into_inner().job_id;
        let cancelled = self
            .services
            .db
            .cancel_job(&job_id)
            .await
            .map_err(internal_err)?;

        if cancelled {
            self.services
                .redis
                .cancel_job(&job_id, self.toml_config.scheduler.shard_count)
                .await
                .map_err(internal_err)?;
            publish_cancelled(&self.services.redis, &job_id, ProgressJobType::FileJob).await;
        }

        Ok(Response::new(ActionResponse {
            success: cancelled,
            message: if cancelled {
                format!("job {job_id} cancelled")
            } else {
                format!("job {job_id} not found or not pending")
            },
        }))
    }

    async fn cancel_batch(
        &self,
        request: Request<CancelBatchRequest>,
    ) -> Result<Response<ActionResponse>, Status> {
        let batch_id = request.into_inner().batch_id;

        let count = self
            .services
            .db
            .cancel_batch_jobs(&batch_id)
            .await
            .map_err(internal_err)?;

        if let Some(batch) = self
            .services
            .db
            .get_batch(&batch_id)
            .await
            .map_err(internal_err)?
        {
            self.services
                .redis
                .cancel_batch_jobs(&batch.job_ids, self.toml_config.scheduler.shard_count)
                .await
                .map_err(internal_err)?;
            for job_id in &batch.job_ids {
                publish_cancelled(&self.services.redis, job_id, ProgressJobType::FileJob).await;
            }
        }

        Ok(Response::new(ActionResponse {
            success: count > 0,
            message: format!("cancelled {count} pending jobs in batch {batch_id}"),
        }))
    }

    async fn retry_job(
        &self,
        request: Request<RetryJobRequest>,
    ) -> Result<Response<ActionResponse>, Status> {
        let job_id = request.into_inner().job_id;
        let retried = self
            .services
            .db
            .retry_failed_job(&job_id)
            .await
            .map_err(internal_err)?;

        if retried {
            // Reset the Redis queue/state entry rather than calling
            // `retry_job` — the Redis retry counter for an exhausted job is
            // still >= max_retries, which would immediately re-fail it.
            match self.services.db.get_file_job(&job_id).await {
                Ok(Some(job)) => {
                    if let Err(e) = self
                        .services
                        .redis
                        .enqueue_file_job(&job, self.toml_config.scheduler.shard_count)
                        .await
                    {
                        tracing::warn!(job_id = %job_id, error = %e, "Failed to re-enqueue manually retried job");
                    }
                }
                Ok(None) => {
                    tracing::warn!(job_id = %job_id, "Retried job disappeared from Mongo");
                }
                Err(e) => {
                    tracing::warn!(job_id = %job_id, error = %e, "Failed to load job for manual retry");
                }
            }
            let event = ProgressEvent {
                job_id: job_id.clone(),
                job_type: ProgressJobType::FileJob,
                stage: "retrying".to_string(),
                current: 0,
                total: None,
                status: ProgressStatus::Retrying,
                message: Some("Manually retried via API".to_string()),
            };
            let _ = self.services.redis.publish_progress(&job_id, &event).await;
        }

        Ok(Response::new(ActionResponse {
            success: retried,
            message: if retried {
                format!("job {job_id} re-enqueued for retry")
            } else {
                format!("job {job_id} not found or not in failed state")
            },
        }))
    }

    /// Stream progress for every job in a batch. Subscribes before checking
    /// current state, so a job that finishes during the call cannot be missed.
    async fn watch_batch(
        &self,
        request: Request<GetBatchStatusRequest>,
    ) -> Result<Response<Self::WatchBatchStream>, Status> {
        let batch_id = request.into_inner().batch_id;
        let batch = self
            .services
            .db
            .get_batch(&batch_id)
            .await
            .map_err(internal_err)?
            .ok_or_else(|| Status::not_found(format!("batch {batch_id} not found")))?;
        let job_ids = batch.job_ids;

        // Subscribe first — this is the race-free half of subscribe-then-check.
        let mut pubsub = self
            .services
            .redis
            .subscribe_progress(&job_ids)
            .await
            .map_err(internal_err)?;

        let db = self.services.db.clone();
        let job_ids_for_stream = job_ids.clone();

        let output = async_stream::stream! {
            let mut remaining: HashSet<String> = job_ids_for_stream.iter().cloned().collect();

            // Then check durable state for jobs that already finished.
            for job_id in &job_ids_for_stream {
                if let Ok(Some(job)) = db.get_file_job(job_id).await {
                    if let Some(msg) = terminal_event_for(job_id, job.status) {
                        remaining.remove(job_id);
                        yield Ok(msg);
                    }
                }
            }
            if remaining.is_empty() {
                return;
            }

            let mut messages = pubsub.on_message();
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(2));
            loop {
                tokio::select! {
                    maybe = messages.next() => {
                        match maybe {
                            Some(message) => {
                                let payload: String = message.get_payload().unwrap_or_default();
                                let Ok(event) = serde_json::from_str::<ProgressEvent>(&payload) else {
                                    continue;
                                };
                                let id = event.job_id.clone();
                                let terminal = matches!(
                                    event.status,
                                    ProgressStatus::Done | ProgressStatus::Failed
                                );
                                yield Ok(progress_event_to_proto(event));
                                if terminal {
                                    remaining.remove(&id);
                                    if remaining.is_empty() {
                                        break;
                                    }
                                }
                            }
                            None => break,
                        }
                    }
                    _ = ticker.tick() => {
                        for job_id in remaining.clone() {
                            if let Ok(Some(job)) = db.get_file_job(&job_id).await {
                                if let Some(msg) = terminal_event_for(&job_id, job.status) {
                                    remaining.remove(&job_id);
                                    yield Ok(msg);
                                }
                            }
                        }
                        if remaining.is_empty() {
                            break;
                        }
                    }
                }
            }
        };

        Ok(Response::new(Box::pin(output)))
    }

    async fn list_files(
        &self,
        request: Request<ListFilesRequest>,
    ) -> Result<Response<ListFilesResponse>, Status> {
        let req = request.into_inner();
        let mime = if req.mime_type.is_empty() {
            None
        } else {
            Some(req.mime_type.as_str())
        };
        let provider = if req.provider.is_empty() {
            None
        } else {
            Some(req.provider.as_str())
        };
        let limit = if req.limit > 0 {
            req.limit as usize
        } else {
            100
        };

        let files = self
            .services
            .db
            .list_files(mime, provider, limit)
            .await
            .map_err(internal_err)?;

        let file_metadatas: Vec<FileMetadata> = files
            .into_iter()
            .map(|f| FileMetadata {
                file_hash: f.file_hash,
                original_url: f.original_url.to_string(),
                storage_provider: f.storage_provider.to_string(),
                storage_path: f.storage_path,
                original_file_size: f.original_file_size,
                compressed_file_size: f.compressed_file_size.unwrap_or(0),
                compression_ratio: f.compression_ratio.unwrap_or(0.0) as f64,
                mime_type: f.mime_type,
                upload_date: {
                    let ts = f.upload_date.timestamp_millis();
                    let secs = ts / 1000;
                    let nsecs = ((ts % 1000) * 1_000_000) as u32;
                    chrono::DateTime::from_timestamp(secs, nsecs)
                        .map(|dt| dt.to_rfc3339())
                        .unwrap_or_default()
                },
            })
            .collect();

        Ok(Response::new(ListFilesResponse {
            files: file_metadatas,
        }))
    }

    async fn get_file(
        &self,
        request: Request<GetFileRequest>,
    ) -> Result<Response<FileMetadata>, Status> {
        let hash = request.into_inner().hash;
        let metadata = self
            .services
            .db
            .get_file_metadata(&hash)
            .await
            .map_err(internal_err)?
            .ok_or_else(|| Status::not_found(format!("file with hash {hash} not found")))?;

        Ok(Response::new(FileMetadata {
            file_hash: metadata.file_hash,
            original_url: metadata.original_url.to_string(),
            storage_provider: metadata.storage_provider.to_string(),
            storage_path: metadata.storage_path,
            original_file_size: metadata.original_file_size,
            compressed_file_size: metadata.compressed_file_size.unwrap_or(0),
            compression_ratio: metadata.compression_ratio.unwrap_or(0.0) as f64,
            mime_type: metadata.mime_type,
            upload_date: {
                let ts = metadata.upload_date.timestamp_millis();
                let secs = ts / 1000;
                let nsecs = ((ts % 1000) * 1_000_000) as u32;
                chrono::DateTime::from_timestamp(secs, nsecs)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_default()
            },
        }))
    }

    async fn download_file(
        &self,
        request: Request<DownloadFileRequest>,
    ) -> Result<Response<Self::DownloadFileStream>, Status> {
        let req = request.into_inner();
        let hash = req.hash;

        if let (Some(start), Some(end)) = (req.range_start, req.range_end)
            && start > end
        {
            return Err(Status::invalid_argument(format!(
                "range_start ({start}) > range_end ({end})"
            )));
        }

        let metadata = self
            .services
            .db
            .get_file_metadata(&hash)
            .await
            .map_err(internal_err)?
            .ok_or_else(|| Status::not_found(format!("file with hash {hash} not found")))?;

        let cache = self.services.storage.clone();
        let inner = assemble::assemble_file(metadata, cache, req.range_start, req.range_end);

        // Map Frame -> tonic::Response<DownloadFileChunk>.
        // The header is emitted as a oneof variant of DownloadFileChunk
        // (the first message); data frames carry the raw bytes.
        let output = async_stream::try_stream! {
            let mut stream = inner;
            while let Some(item) = stream.next().await {
                let frame = item.map_err(|e| tonic::Status::internal(e.to_string()))?;
                let chunk = match frame {
                    Frame::Header(h) => DownloadFileChunk {
                        payload: Some(download_file_chunk::Payload::Header(
                            DownloadFileHeader {
                                file_hash: h.file_hash,
                                mime_type: h.mime_type,
                                filename: h.filename,
                                total_size: h.total_size,
                                is_chunked: h.is_chunked,
                            },
                        )),
                    },
                    Frame::Data(b) => DownloadFileChunk {
                        payload: Some(download_file_chunk::Payload::Data(b.to_vec())),
                    },
                };
                yield chunk;
            }
        };

        Ok(Response::new(Box::pin(output)))
    }
}

impl From<ToolError> for Status {
    fn from(e: ToolError) -> Self {
        match e {
            ToolError::RedisError(_)
            | ToolError::MongoError(_)
            | ToolError::BsonError(_)
            | ToolError::IoError(_)
            | ToolError::JsonError(_)
            | ToolError::WreqError(_)
            | ToolError::JobExecutionError(_)
            | ToolError::Message(_)
            | ToolError::ServerError(_) => Status::internal(e.to_string()),

            ToolError::ConfigError(_)
            | ToolError::ConfigParseError(_)
            | ToolError::YamlError(_)
            | ToolError::ValidationError(_)
            | ToolError::EnvError(_)
            | ToolError::UrlParseError(_) => Status::invalid_argument(e.to_string()),

            ToolError::AuthError(_) | ToolError::AuthResolution(_) => {
                Status::unauthenticated(e.to_string())
            }

            ToolError::GrpcStatus(status) => status,

            ToolError::SemaphoreError(_) => Status::unavailable(e.to_string()),

            ToolError::Interrupted => Status::cancelled("operation interrupted"),
        }
    }
}

/// Convert an internal progress event into its gRPC representation.
fn progress_event_to_proto(event: ProgressEvent) -> ProgressEventMsg {
    let job_type = match event.job_type {
        ProgressJobType::FileJob => "file_job",
        ProgressJobType::ChunkJob => "chunk_job",
    };
    let status = match event.status {
        ProgressStatus::Running => "running",
        ProgressStatus::Done => "done",
        ProgressStatus::Failed => "failed",
        ProgressStatus::Retrying => "retrying",
    };
    ProgressEventMsg {
        job_id: event.job_id,
        job_type: job_type.to_string(),
        stage: event.stage,
        current: event.current,
        total: event.total,
        status: status.to_string(),
        message: event.message.unwrap_or_default(),
    }
}

/// Produce the terminal event for a job whose durable state is already final.
fn terminal_event_for(job_id: &str, state: JobState) -> Option<ProgressEventMsg> {
    let (status, stage, message) = match state {
        JobState::Completed => ("done", "done", "Completed".to_string()),
        JobState::Failed => ("failed", "failed", "Job failed".to_string()),
        JobState::Cancelled => ("failed", "cancelled", "Job was cancelled".to_string()),
        _ => return None,
    };
    Some(ProgressEventMsg {
        job_id: job_id.to_string(),
        job_type: "file_job".to_string(),
        stage: stage.to_string(),
        current: 1,
        total: Some(1),
        status: status.to_string(),
        message,
    })
}

/// Start the gRPC server with an auto-started worker in background.
pub async fn serve(addr: SocketAddr, toml_path: &Path) -> Result<(), ToolError> {
    ffmpeg_next::init().ok();

    let toml_config = load_toml(&toml_path.to_path_buf())?;
    let redis_uri = std::env::var("REDIS_URI")?;
    let mongo_uri = std::env::var("MONGODB_URI")?;

    // Build worker config (uses TOML defaults, no YAML)
    let worker_config = AppConfig::from_worker_args(
        toml_config.clone(),
        redis_uri.clone(),
        mongo_uri.clone(),
        None,
    );

    // Build all services once — shared between gRPC server and worker
    let services = Services::build(worker_config).await?;

    // Install single SIGINT handler
    let shutdown = Shutdown::install(services.redis.clone());

    tracing::info!("Ingest gRPC server listening on {addr}");

    let worker_id = crate::services::redis::derive_worker_id();
    let worker = Worker::new(services.clone(), shutdown.clone(), worker_id);
    let worker_handle = worker.spawn();

    let ingest_server = IngestServer::new(services.clone(), toml_config);

    let mut shutdown_rx = shutdown.subscribe();

    let result = Server::builder()
        .add_service(IngestServiceServer::new(ingest_server))
        .serve_with_shutdown(addr, async move {
            // Wait until the watch channel flips to `true`. If the sender is
            // dropped, treat that as shutdown too.
            let _ = shutdown_rx.wait_for(|requested| *requested).await;
        })
        .await;

    // Let the worker finish its in-flight tasks (bounded by
    // `shutdown_grace_secs`) before clearing leases. Clearing them earlier
    // would let a second worker steal jobs that are still running here.
    match worker_handle.await {
        Ok(Ok(())) => tracing::info!("Worker drained cleanly"),
        Ok(Err(e)) => tracing::warn!(error = %e, "Worker exited with error during shutdown"),
        Err(e) => tracing::warn!(error = %e, "Worker task did not finish cleanly"),
    }

    if let Err(e) = services.redis.delete_all_running().await {
        tracing::warn!(error = %e, "Failed to clear running leases after drain");
    }

    result?;

    Ok(())
}

/// Publish a Cancelled/Failed progress event so CLI subscribers unblock.
async fn publish_cancelled(redis: &RedisService, job_id: &str, job_type: ProgressJobType) {
    let event = ProgressEvent {
        job_id: job_id.to_string(),
        job_type,
        stage: "cancelled".to_string(),
        current: 0,
        total: None,
        status: ProgressStatus::Failed,
        message: Some("Job was cancelled".to_string()),
    };
    let _ = redis.publish_progress(job_id, &event).await;
}
