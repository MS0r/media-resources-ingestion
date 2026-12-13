use std::sync::Arc;

use crate::{
    acquisition::{
        adapters::static_provider::StaticTokenProvider,
        app::{auth_registry::AuthProviderRegistry, ports::TokenProvider},
    },
    storage::{
        adapters::{DropboxProvider, GDriveProvider, LocalProvider, S3Provider},
        app::ports::StorageProvider,
        domain::Provider,
    },
};

/// Pre-created cache of all storage providers, created once and shared via `Arc`.
///
/// Each provider is created at construction time with its default configuration.
/// `get()` returns an `Arc::clone` — a cheap ref-count bump.
///
/// Also owns the `AuthProviderRegistry` so that source-auth resolution
/// for downloads can reuse the same token providers used for storage.
pub struct ProviderCache {
    local: Arc<dyn StorageProvider>,
    gdrive: Arc<dyn StorageProvider>,
    dropbox: Arc<dyn StorageProvider>,
    s3: Arc<dyn StorageProvider>,
    auth_registry: AuthProviderRegistry,
}

impl ProviderCache {
    pub fn new(auth_registry: AuthProviderRegistry, http: Arc<wreq::Client>) -> Self {
        Self {
            local: Arc::new(LocalProvider),
            gdrive: Arc::new({
                let gdrive_root =
                    std::env::var("GDRIVE_PARENT_FOLDER_ID").unwrap_or_else(|_| "root".into());
                let token = auth_registry.get("gdrive").unwrap_or_else(|| {
                    Arc::new(StaticTokenProvider::new(
                        String::new(),
                        "gdrive-unconfigured",
                    ))
                });
                GDriveProvider::new(gdrive_root, token, http.clone())
            }),
            dropbox: Arc::new({
                let token = auth_registry.get("dropbox").unwrap_or_else(|| {
                    Arc::new(StaticTokenProvider::new(
                        String::new(),
                        "dropbox-unconfigured",
                    ))
                });
                DropboxProvider::new(token, http)
            }),
            s3: Arc::new({
                let bucket = std::env::var("AWS_BUCKET").unwrap_or_else(|_| "default".into());
                S3Provider::new(bucket)
            }),
            auth_registry,
        }
    }

    pub fn get(&self, provider: &Provider) -> Arc<dyn StorageProvider> {
        match provider {
            Provider::Local => self.local.clone(),
            Provider::Gdrive => self.gdrive.clone(),
            Provider::Dropbox => self.dropbox.clone(),
            Provider::S3 => self.s3.clone(),
        }
    }

    pub fn get_token_provider(&self, name: &str) -> Option<Arc<dyn TokenProvider>> {
        self.auth_registry.get(name)
    }

    /// Attempt to detect the source provider from a URL hostname.
    pub fn detect_from_url(url: &str) -> Option<&'static str> {
        AuthProviderRegistry::detect_from_url(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_provider_cache_get_local() {
        let http = Arc::new(wreq::Client::new());
        let cache = ProviderCache::new(AuthProviderRegistry::new(), http);
        let local = cache.get(&Provider::Local);
        // verify it returns a valid provider (health_check passes)
        assert!(local.health_check().await.is_ok());
    }
}
