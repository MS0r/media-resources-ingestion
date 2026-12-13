pub mod generic;
pub mod image;
pub mod plan;
pub mod video;

pub use generic::{CompressionOverride, GenericCompressionStrategy, UniversalCompressionStrategy};
pub use image::ImageCompressionStrategy;
pub use plan::{
    AppliedCompression, CompressionPlan, decide, default_chunk_compression,
    generic_compression_extension, generic_compression_mime, generic_compression_name,
    mime_to_extension,
};
pub use video::VideoCompressionStrategy;
