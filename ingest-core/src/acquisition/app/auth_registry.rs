//! Auth provider registry and dynamic source auth resolution.

use std::sync::Arc;
use url::Url;

use super::super::domain::{
    AuthResolutionError, ResolvedSourceAuth, SourceAuth, detect_provider_from_url,
};
use super::ports::{AuthProvider, S3Presigner};

/// Registry of named token providers, initialized once at startup.
#[derive(Default, Clone)]
pub struct AuthProviderRegistry {
    providers: Vec<(String, Arc<dyn AuthProvider>)>,
}

impl AuthProviderRegistry {
    pub fn new() -> Self {
        Self {
            providers: Vec::new(),
        }
    }

    pub fn register(&mut self, name: &str, provider: Arc<dyn AuthProvider>) {
        self.providers.push((name.to_string(), provider));
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn AuthProvider>> {
        self.providers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, p)| p.clone())
    }

    /// Attempt to detect the source provider from a URL hostname.
    pub fn detect_from_url(url: &str) -> Option<&'static str> {
        detect_provider_from_url(url)
    }
}

/// Resolve the source auth strategy for a download URL.
///
/// Returns [`ResolvedSourceAuth::Bearer`] when an OAuth token provider is needed,
/// [`ResolvedSourceAuth::PresignedUrl`] for S3 sources (via `s3_presigner`),
/// or [`ResolvedSourceAuth::None`] when static YAML headers or no auth apply.
pub async fn resolve_source_auth(
    url: &Url,
    source_auth: SourceAuth,
    registry: &AuthProviderRegistry,
    s3_presigner: Option<&dyn S3Presigner>,
) -> Result<ResolvedSourceAuth, AuthResolutionError> {
    let resolved = source_auth.resolve_for_url(url);

    match resolved {
        SourceAuth::None | SourceAuth::Headers => Ok(ResolvedSourceAuth::None),
        SourceAuth::Gdrive | SourceAuth::Dropbox => {
            let name = match resolved {
                SourceAuth::Gdrive => "gdrive",
                SourceAuth::Dropbox => "dropbox",
                _ => unreachable!(),
            };
            let tp = registry
                .get(name)
                .ok_or_else(|| AuthResolutionError::Unregistered(name.to_string()))?;
            let token = tp
                .access_token()
                .await
                .map_err(|e| AuthResolutionError::TokenRefresh {
                    provider: name.to_string(),
                    error: e.to_string(),
                })?;
            Ok(ResolvedSourceAuth::Bearer(token))
        }
        SourceAuth::S3Presigned => {
            // S3 source: generate a pre-signed URL for the full object.
            tracing::info!("S3 source auth: generating pre-signed URL");
            let presigner = s3_presigner.ok_or_else(|| {
                AuthResolutionError::S3Presign("No S3 presigner configured".to_string())
            })?;
            let presigned_url = presigner.presign_get(url).await?;
            tracing::info!("Generated pre-signed S3 URL");
            Ok(ResolvedSourceAuth::PresignedUrl(presigned_url))
        }
        SourceAuth::Auto => unreachable!("resolve_for_url replaces Auto"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;

    use crate::shared::domain::error::CoreError;

    struct StubTokenProvider {
        token: Result<String, &'static str>,
        provider_name: &'static str,
    }

    #[async_trait]
    impl AuthProvider for StubTokenProvider {
        async fn access_token(&self) -> Result<String, CoreError> {
            self.token
                .clone()
                .map_err(|msg| CoreError::AuthError(msg.to_string()))
        }

        fn name(&self) -> &'static str {
            self.provider_name
        }
    }

    struct StubS3Presigner {
        presigned: Result<Url, String>,
    }

    #[async_trait]
    impl S3Presigner for StubS3Presigner {
        async fn presign_get(&self, _url: &Url) -> Result<Url, AuthResolutionError> {
            self.presigned
                .clone()
                .map_err(AuthResolutionError::S3Presign)
        }
    }

    #[tokio::test]
    async fn test_resolve_source_auth_none_and_headers() {
        let registry = AuthProviderRegistry::new();
        let url = Url::parse("https://example.com/file.bin").unwrap();

        assert_eq!(
            resolve_source_auth(&url, SourceAuth::None, &registry, None)
                .await
                .unwrap(),
            ResolvedSourceAuth::None
        );
        assert_eq!(
            resolve_source_auth(&url, SourceAuth::Headers, &registry, None)
                .await
                .unwrap(),
            ResolvedSourceAuth::None
        );
    }

    #[tokio::test]
    async fn test_resolve_source_auth_bearer_registered() {
        let mut registry = AuthProviderRegistry::new();
        registry.register(
            "gdrive",
            Arc::new(StubTokenProvider {
                token: Ok("tok-123".into()),
                provider_name: "gdrive",
            }),
        );
        let url = Url::parse("https://drive.google.com/file/d/abc").unwrap();

        let res = resolve_source_auth(&url, SourceAuth::Auto, &registry, None)
            .await
            .unwrap();
        assert_eq!(res, ResolvedSourceAuth::Bearer("tok-123".into()));
    }

    #[tokio::test]
    async fn test_resolve_source_auth_unregistered_error() {
        let registry = AuthProviderRegistry::new();
        let url = Url::parse("https://dropbox.com/s/abc/file.bin").unwrap();

        let err = resolve_source_auth(&url, SourceAuth::Auto, &registry, None)
            .await
            .unwrap_err();
        assert!(matches!(err, AuthResolutionError::Unregistered(p) if p == "dropbox"));
    }

    #[tokio::test]
    async fn test_resolve_source_auth_s3_presigned() {
        let registry = AuthProviderRegistry::new();
        let url = Url::parse("https://mybucket.s3.amazonaws.com/key.mp4").unwrap();
        let expected =
            Url::parse("https://mybucket.s3.amazonaws.com/key.mp4?X-Amz-Signature=abc").unwrap();
        let presigner = StubS3Presigner {
            presigned: Ok(expected.clone()),
        };

        let res = resolve_source_auth(&url, SourceAuth::Auto, &registry, Some(&presigner))
            .await
            .unwrap();
        assert_eq!(res, ResolvedSourceAuth::PresignedUrl(expected));
    }
}
