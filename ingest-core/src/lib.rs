#![allow(dead_code)]

//! `ingest-core` — phase-based hexagonal architecture.
//!
//! Processing phases (dependencies flow strictly downward):
//! 1. `intake`      — configuration loading/merging, validation & enqueue
//! 2. `acquisition` — source authentication & HTTP download
//! 3. `compression` — planning, strategy dispatch & media/archive codecs
//! 4. `storage`     — deduplication, storage providers & metadata catalog
//! 5. `scheduling`  — worker lifecycle, sharded queue, leases & job execution
//! 6. `delivery`    — streaming reassembly & gRPC API
//!
//! `shared` holds cross-cutting kernel types, connection handles, and the
//! `Services` composition root.

pub mod acquisition;
pub mod compression;
pub mod delivery;
pub mod intake;
pub mod scheduling;
pub mod shared;
pub mod storage;

// Public API re-exports — this is what external crates (`ingest-cli`,
// `ingest-server`) rely on. Keep stable.
pub use acquisition::{ResolvedSourceAuth, SourceAuth};
pub use delivery::adapters::grpc;
pub use intake::{AppConfig, OutputFormat, RunConfig, TomlRawConfig, enqueue};
pub use scheduling::{JobEffect, JobOutcome, MongoService, Shutdown, Worker};
pub use shared::app::Services;
pub use shared::domain::{CoreError, JobState, JobStatus, JobStatusFilter, ToolError};
pub use storage::{ChunkRef, Manifest, Metadata, Provider};
