use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_s3::presigning::PresigningConfig;
use url::Url;

use super::super::app::ports::S3Presigner;
use super::super::domain::AuthResolutionError;

/// AWS SDK-backed [`S3Presigner`] that generates 1-hour pre-signed GET URLs
/// using `AWS_BUCKET` and the standard AWS SDK configuration chain.
#[derive(Default, Clone, Copy)]
pub struct AwsS3Presigner;

impl AwsS3Presigner {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl S3Presigner for AwsS3Presigner {
    async fn presign_get(&self, url: &Url) -> Result<Url, AuthResolutionError> {
        let bucket = std::env::var("AWS_BUCKET").map_err(|_| {
            AuthResolutionError::S3Presign("AWS_BUCKET env var not set".to_string())
        })?;

        // Extract key from URL path
        let key = url
            .path_segments()
            .map(|s| s.collect::<Vec<_>>().join("/"))
            .unwrap_or_default();

        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let client = aws_sdk_s3::Client::new(&config);

        let presigned_config =
            PresigningConfig::expires_in(Duration::from_secs(3600)).map_err(|e| {
                AuthResolutionError::S3Presign(format!("Invalid presigning config: {e}"))
            })?;

        let presigned_request = client
            .get_object()
            .bucket(&bucket)
            .key(&key)
            .presigned(presigned_config)
            .await
            .map_err(|e| AuthResolutionError::S3Presign(format!("S3 presigning failed: {e}")))?;

        Url::parse(presigned_request.uri())
            .map_err(|e| AuthResolutionError::S3Presign(e.to_string()))
    }
}
