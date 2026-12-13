//! Concrete I/O adapters for the acquisition phase.

pub mod device_auth;
pub mod oauth;
pub mod s3_presigner;
pub mod static_provider;
pub mod wreq_downloader;

pub use device_auth::{
    DropboxAuth, GdriveAuth, StoredAuthConfig, dropbox_auth_flow, gdrive_auth_flow,
    load_auth_config, save_auth_config,
};
pub use oauth::OAuthTokenProvider;
pub use s3_presigner::AwsS3Presigner;
pub use static_provider::StaticTokenProvider;
pub use wreq_downloader::WreqDownloader;
