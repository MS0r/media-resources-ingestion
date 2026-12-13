//! Delivery phase — file reassembly, streaming, and gRPC server adapters.

pub mod adapters;
pub mod app;
pub mod domain;

pub use adapters::grpc;
pub use app::{
    FileReassembler, ReassemblyService, ReassemblyStream, assemble_file,
    assemble_file_with_decompressor,
};
pub use domain::{
    AssembledFrame, ByteRange, ChunkSlice, Frame, HeaderInfo, StreamHeader, clip_range,
};
