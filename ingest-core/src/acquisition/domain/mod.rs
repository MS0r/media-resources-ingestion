//! Pure domain types for the acquisition phase — no I/O or transport dependencies.

pub mod download;
pub mod source_auth;

pub use download::{
    ChunkDownloadResult, DownloadInfo, DownloadOutcome, DownloadSpec, PreflightInfo, RangeSpec,
    filename_from_url,
};
pub use source_auth::{
    AuthResolutionError, ResolvedSourceAuth, SourceAuth, detect_provider_from_url,
};
