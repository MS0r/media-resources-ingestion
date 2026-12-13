//! Compression phase: planning, strategy orchestration, and media/archive codecs.

pub mod adapters;
pub mod app;
pub mod domain;

pub use app::{CompressionService, MediaCompressor, StreamDecompressor, apply};
pub use domain::{
    AppliedCompression, CompressionOverride, CompressionPlan, GenericCompressionStrategy,
    ImageCompressionStrategy, UniversalCompressionStrategy, VideoCompressionStrategy, decide,
    default_chunk_compression, generic_compression_extension, generic_compression_mime,
    generic_compression_name, mime_to_extension,
};

// Temporary compatibility aliases for callers during migration.
pub use domain::{generic, image, video};
pub mod plan {
    pub use super::app::apply;
    pub use super::domain::plan::*;
}
