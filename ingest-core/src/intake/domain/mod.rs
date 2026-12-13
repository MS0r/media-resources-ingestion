//! Pure domain types for the `intake` phase.

pub mod batch;
pub mod config;
pub mod file_job;

pub use batch::{Batch, BatchId, JobId};
pub use config::{
    AppConfig, CompressionConfig, Destination, IngestionConfig, OutputFormat, Resource,
    ResourceLevelConfig, RetryConfig, RunConfig, SchedulerConfig, StorageConfig, TomlRawConfig,
    extract_run_config, load_env_uris,
};
pub use file_job::{FileJob, FileJobSpec};
