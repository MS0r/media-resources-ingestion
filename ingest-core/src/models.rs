//! Compatibility re-export hub.
//!
//! The canonical definitions live in `domain::metadata` / `domain::progress`
//! and in the config/compression/storage modules. Existing `crate::models::*`
//! imports keep working through these re-exports.

pub use crate::compression::{
    CompressionOverride, GenericCompressionStrategy, ImageCompressionStrategy,
    UniversalCompressionStrategy, VideoCompressionStrategy,
};
pub use crate::config::app::{AppConfig, OutputFormat, extract_run_config, load_env_uris};
pub use crate::config::ingest_yaml::{
    Destination, IngestionConfig, Resource, ResourceLevelConfig, load_config,
};
pub use crate::config::toml::TomlRawConfig;
pub use crate::domain::Headers;
pub use crate::domain::metadata::{ChunkRef, Manifest, Metadata};
pub use crate::domain::progress::{ProgressEvent, ProgressJobType, ProgressStatus};
pub use crate::storage::Provider;
