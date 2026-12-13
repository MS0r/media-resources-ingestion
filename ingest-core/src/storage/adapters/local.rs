use async_trait::async_trait;
use tokio::fs::File;
use tokio::io::AsyncRead;

use crate::storage::app::ports::{DynError, StorageProvider};

pub struct LocalProvider;

#[async_trait]
impl StorageProvider for LocalProvider {
    async fn upload(&self, path: &str, file: &mut File) -> Result<(), DynError> {
        let parent = std::path::Path::new(path)
            .parent()
            .ok_or("Invalid path: no parent")?;
        tokio::fs::create_dir_all(parent).await?;

        let mut out = tokio::fs::File::create(path).await?;
        tokio::io::copy(file, &mut out).await?;
        tracing::info!("Local upload: {} -> {}", path, path);
        Ok(())
    }

    async fn download(&self, path: &str) -> Result<Box<dyn AsyncRead + Unpin + Send>, DynError> {
        let file = tokio::fs::File::open(path).await?;
        Ok(Box::new(file))
    }

    async fn health_check(&self) -> Result<(), DynError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn test_local_provider_health_check() {
        let provider = LocalProvider;
        let result = provider.health_check();
        assert!(result.await.is_ok());
    }

    #[tokio::test]
    async fn test_local_provider_upload_download_roundtrip() {
        let tmp = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        tokio::fs::create_dir_all(&tmp).await.unwrap();
        let dest = tmp.join("test_file.bin");
        let dest_str = dest.to_string_lossy().to_string();

        // Create source data
        let src = tmp.join("source.bin");
        let content = b"hello world this is a test file for local provider";
        tokio::fs::write(&src, content).await.unwrap();

        let provider = LocalProvider;
        let mut src_file = tokio::fs::File::open(&src).await.unwrap();
        provider.upload(&dest_str, &mut src_file).await.unwrap();

        // Verify destination file exists and has correct content
        assert!(dest.exists());
        let mut downloaded = provider.download(&dest_str).await.unwrap();
        let mut buf = Vec::new();
        downloaded.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, content);

        tokio::fs::remove_dir_all(&tmp).await.ok();
    }
}
