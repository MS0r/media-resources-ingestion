pub mod ports;
pub mod service;

pub use ports::{MediaCompressor, StreamDecompressor};
pub use service::{CompressionService, apply};
