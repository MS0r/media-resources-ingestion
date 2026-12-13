//! Scheduling phase — sharded queues, leases, worker pools, job execution, and finalization.

pub mod adapters;
pub mod app;
pub mod domain;

pub use adapters::{MongoJobRepo, MongoService, ProgressReporter, RedisScheduler, RedisService};
pub use app::{
    ChunkJobHandler, ChunkTrackerPort, FileJobHandler, HeartbeatSupervisor, JobContext,
    JobEnvelope, JobHandler, JobQueuePort, LeasePort, ProgressSink, Shutdown, Worker,
    build_chunk_context, build_file_context, enqueue_chunks, expand_path, handle_duplicate,
    handle_new_file, parse_chunk_size, recover_orphaned_jobs, resolve_source_auth, scheduler_loop,
};
pub use domain::{
    BatchId, ChunkJob, JobEffect, JobId, JobKind, JobOutcome, compute_shard, derive_worker_id,
    shard_key,
};
