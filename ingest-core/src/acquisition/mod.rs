//! Acquisition phase — source authentication, preflight inspection, and file/range downloading.

pub mod adapters;
pub mod app;
pub mod domain;

pub use adapters::{
    AwsS3Presigner, DropboxAuth, GdriveAuth, OAuthTokenProvider, StaticTokenProvider,
    StoredAuthConfig, WreqDownloader, device_auth, dropbox_auth_flow, gdrive_auth_flow,
    load_auth_config, save_auth_config,
};
pub use app::{
    AuthProvider, AuthProviderRegistry, DownloadService, S3Presigner, SourceDownloader,
    TokenProvider, download_chunk_range, download_file, preflight_head, resolve_source_auth,
};
pub use domain::{
    AuthResolutionError, ChunkDownloadResult, DownloadInfo, DownloadOutcome, DownloadSpec,
    PreflightInfo, RangeSpec, ResolvedSourceAuth, SourceAuth, detect_provider_from_url,
    filename_from_url,
};
