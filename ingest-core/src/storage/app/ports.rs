use async_trait::async_trait;
use tokio::fs::File;
use tokio::io::AsyncRead;

use crate::shared::domain::error::CoreError;
pub use crate::shared::domain::error::DynError;
use crate::storage::domain::Metadata;

#[async_trait]
pub trait StorageProvider: Send + Sync {
    async fn upload(&self, path: &str, file: &mut File) -> Result<(), DynError>;
    async fn download(&self, path: &str) -> Result<Box<dyn AsyncRead + Unpin + Send>, DynError>;
    async fn health_check(&self) -> Result<(), DynError>;
}

/// Outcome of a placeholder metadata upsert.
#[derive(Debug, Clone)]
pub enum UpsertResult {
    Inserted,
    Duplicate(Box<Metadata>),
}

/// Port for durable file metadata catalog operations (`files_metadata` collection).
#[async_trait]
pub trait MetadataCatalog: Send + Sync {
    /// Upsert full materialised metadata **after** payload upload and atomically
    /// increment `duplicate_reference_count`.
    async fn upsert_materialised_metadata(&self, metadata: &Metadata) -> Result<(), CoreError>;

    /// Upsert a placeholder metadata document for `file_hash`, incrementing
    /// `duplicate_reference_count` atomically and returning whether this was
    /// a fresh insert or a duplicate hit.
    async fn upsert_file_metadata(&self, file_hash: &str) -> Result<UpsertResult, CoreError>;

    /// Increment `duplicate_reference_count` and bump `update_date` for `file_hash`.
    async fn increment_duplicate_ref(&self, file_hash: &str) -> Result<(), CoreError>;

    /// Fetch file metadata by `file_hash`.
    async fn get_file_metadata(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError>;

    /// Whether a dedup hit refers to a *materialised* file (real upload),
    /// not a placeholder left by an interrupted pre-upload insert.
    async fn find_materialised_file(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError>;

    /// List stored files matching optional MIME type and storage provider filters.
    async fn list_files(
        &self,
        mime_filter: Option<&str>,
        provider_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Metadata>, CoreError>;

    /// Check whether a metadata document exists for `file_hash`.
    async fn file_exists(&self, file_hash: &str) -> Result<bool, CoreError>;
}
