use async_trait::async_trait;
use aws_sdk_s3::primitives::{ByteStream, Length};
use tokio::sync::OnceCell;

use crate::shared::domain::error::CoreError;
use crate::storage::app::ports::{DynError, StorageProvider};

pub struct S3Provider {
    bucket: String,
    client: OnceCell<aws_sdk_s3::Client>,
}

impl S3Provider {
    pub fn new(bucket: String) -> Self {
        Self {
            bucket,
            client: OnceCell::new(),
        }
    }

    /// Create from environment: reads `AWS_BUCKET`, `AWS_REGION` via SDK default chain.
    pub async fn from_env() -> Result<Self, CoreError> {
        let bucket = std::env::var("AWS_BUCKET")
            .map_err(|_| CoreError::AuthError("AWS_BUCKET env var not set".into()))?;
        Ok(Self::new(bucket))
    }

    async fn client(&self) -> &aws_sdk_s3::Client {
        self.client
            .get_or_init(|| async {
                let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .load()
                    .await;
                aws_sdk_s3::Client::new(&config)
            })
            .await
    }

    pub async fn bucket(&self) -> &str {
        &self.bucket
    }
}

#[async_trait]
impl StorageProvider for S3Provider {
    async fn upload(&self, path: &str, file: &mut tokio::fs::File) -> Result<(), DynError> {
        let file_size = file.metadata().await?.len();
        let body = ByteStream::read_from()
            .file(file.try_clone().await?)
            .length(Length::Exact(file_size))
            .build()
            .await?;
        self.client()
            .await
            .put_object()
            .bucket(&self.bucket)
            .key(path)
            .body(body)
            .send()
            .await?;
        tracing::info!("S3 upload: {} -> s3://{}/{}", path, self.bucket, path);
        Ok(())
    }

    async fn download(
        &self,
        path: &str,
    ) -> Result<Box<dyn tokio::io::AsyncRead + Unpin + Send>, DynError> {
        let output = self
            .client()
            .await
            .get_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await?;
        Ok(Box::new(output.body.into_async_read()))
    }

    async fn health_check(&self) -> Result<(), DynError> {
        self.client()
            .await
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await?;
        Ok(())
    }
}
