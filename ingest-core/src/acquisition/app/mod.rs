//! Application layer for the acquisition phase — ports, auth registry, and download orchestration.

pub mod auth_registry;
pub mod download_service;
pub mod ports;

pub use auth_registry::{AuthProviderRegistry, resolve_source_auth};
pub use download_service::{DownloadService, download_chunk_range, download_file, preflight_head};
pub use ports::{AuthProvider, S3Presigner, SourceDownloader, TokenProvider};
