//! gRPC server: the `IngestService` implementation, the `serve()` entry
//! point, and the generated proto bindings.
//!
//! Callers reach this via `ingest_core::grpc::serve` and
//! `ingest_core::grpc::proto` (the latter is the tonic-generated module).

pub mod proto {
    tonic::include_proto!("ingest");

    pub use self::ingest_service_server::IngestService;
    pub use self::ingest_service_server::IngestServiceServer;
}

pub mod server;

pub use server::{IngestServer, serve};
