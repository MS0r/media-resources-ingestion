use async_trait::async_trait;
use futures_util::stream::StreamExt;
use mongodb::{
    Collection,
    bson::{Bson, DateTime, Document, doc, serialize_to_bson},
    options::{FindOneAndUpdateOptions, ReturnDocument},
};

use crate::{
    shared::{adapters::mongo::MongoConnection, domain::error::CoreError},
    storage::{
        app::ports::{MetadataCatalog, UpsertResult},
        domain::Metadata,
    },
};

const FILES_METADATA_COLLECTION: &str = "files_metadata";

/// MongoDB adapter implementing [`MetadataCatalog`] over the `files_metadata` collection.
#[derive(Clone)]
pub struct MongoMetadataCatalog {
    conn: MongoConnection,
}

impl MongoMetadataCatalog {
    pub fn new(conn: MongoConnection) -> Self {
        Self { conn }
    }

    pub fn collection(&self) -> Collection<Metadata> {
        self.conn.database().collection(FILES_METADATA_COLLECTION)
    }

    fn build_placeholder_upsert_doc() -> Document {
        doc! {
            "$inc": { "duplicate_reference_count": 1i32 },
            "$set": { "update_date": DateTime::now() },
            "$setOnInsert": {
                // Minimal placeholder fields so Metadata deserialization succeeds
                // when find_one_and_update returns the upserted document.
                // These are overwritten by complete_job's full metadata update.
                //
                // `duplicate_reference_count` must NOT appear here: it is
                // already covered by the `$inc` above (which initializes the
                // field to 1 on insert), and listing it in both operators
                // makes MongoDB reject the update with error code 40
                // (ConflictingUpdateOperators).
                //
                // `original_url` must be a valid URL ("placeholder://pending", not "")
                // and `storage_provider` must be lowercase ("local", not "Local").
                "original_url": "placeholder://pending",
                "storage_provider": "local",
                "storage_path": "",
                "original_file_size": 0i64,
                "mime_type": "",
                "upload_date": DateTime::now(),
            },
        }
    }

    fn build_materialised_upsert_doc(metadata: &Metadata) -> Result<Document, CoreError> {
        Ok(doc! {
            "$set": {
                "original_url": metadata.original_url.to_string(),
                "storage_provider": metadata.storage_provider.to_string(),
                "storage_path": &metadata.storage_path,
                "original_file_size": metadata.original_file_size as i64,
                "compressed_file_size": metadata.compressed_file_size.map(|c| c as i64),
                "compression_ratio": metadata.compression_ratio,
                "mime_type": &metadata.mime_type,
                "chunk_manifest": match &metadata.chunk_manifest {
                    Some(m) => serialize_to_bson(m)?,
                    None => Bson::Null,
                },
                "upload_date": serialize_to_bson(&metadata.upload_date)?,
                "update_date": DateTime::now(),
            },
            // `duplicate_reference_count` is handled solely by `$inc` (which
            // initializes it to 1 on insert) so MongoDB never sees conflicting
            // update operators on the same path.
            "$inc": { "duplicate_reference_count": 1i32 },
        })
    }

    /// Upsert the full metadata **after** the payload has been uploaded and
    /// atomically increment the dedup reference count. There is deliberately
    /// no pre-upload placeholder: a failed upload must never poison future
    /// dedup checks.
    pub async fn upsert_materialised_metadata(&self, metadata: &Metadata) -> Result<(), CoreError> {
        let collection = self.collection();
        let update = Self::build_materialised_upsert_doc(metadata)?;
        collection
            .update_one(doc! { "file_hash": &metadata.file_hash }, update)
            .upsert(true)
            .await?;
        Ok(())
    }

    pub async fn upsert_file_metadata(&self, file_hash: &str) -> Result<UpsertResult, CoreError> {
        let collection = self.collection();
        let filter = doc! { "file_hash": file_hash };
        let update = Self::build_placeholder_upsert_doc();

        let opts = FindOneAndUpdateOptions::builder()
            .upsert(true)
            .return_document(ReturnDocument::After)
            .build();

        let doc = collection
            .find_one_and_update(filter, update)
            .with_options(opts)
            .await?
            .ok_or_else(|| {
                CoreError::Message(
                    "find_one_and_update with upsert returned no document".to_string(),
                )
            })?;

        if doc.duplicate_reference_count == 1 {
            Ok(UpsertResult::Inserted)
        } else {
            Ok(UpsertResult::Duplicate(Box::new(doc)))
        }
    }

    pub async fn increment_duplicate_ref(&self, file_hash: &str) -> Result<(), CoreError> {
        let collection = self.collection();
        collection
            .update_one(
                doc! { "file_hash": file_hash },
                doc! {
                    "$inc": { "duplicate_reference_count": 1i32 },
                    "$set": { "update_date": DateTime::now() },
                },
            )
            .await?;
        Ok(())
    }

    pub async fn get_file_metadata(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError> {
        let collection = self.collection();
        let file = collection.find_one(doc! { "file_hash": file_hash }).await?;
        Ok(file)
    }

    /// Whether a dedup hit refers to a *materialised* file (real upload),
    /// not a legacy placeholder left by an interrupted pre-upload insert.
    pub async fn find_materialised_file(
        &self,
        file_hash: &str,
    ) -> Result<Option<Metadata>, CoreError> {
        Ok(self
            .get_file_metadata(file_hash)
            .await?
            .filter(|m| !m.storage_path.is_empty()))
    }

    pub async fn list_files(
        &self,
        mime_filter: Option<&str>,
        provider_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Metadata>, CoreError> {
        let collection = self.collection();

        let mut filter = doc! {};
        if let Some(mime) = mime_filter {
            filter.insert("mime_type", mime);
        }
        if let Some(provider) = provider_filter {
            filter.insert("storage_provider", provider);
        }

        let mut cursor = collection.find(filter).limit(limit as i64).await?;
        let mut files = Vec::new();
        while let Some(result) = cursor.next().await {
            files.push(result?);
        }
        Ok(files)
    }

    pub async fn file_exists(&self, file_hash: &str) -> Result<bool, CoreError> {
        let collection = self.collection();
        let count = collection
            .count_documents(doc! { "file_hash": file_hash })
            .await?;
        Ok(count > 0)
    }

    /// Test helper: insert a `Metadata` document directly. Used by
    /// integration tests that want to seed MongoDB without going
    /// through the full enqueue/worker pipeline.
    pub async fn insert_test_metadata(&self, metadata: &Metadata) -> Result<(), CoreError> {
        let collection = self.collection();
        let _ = collection
            .delete_one(doc! { "file_hash": &metadata.file_hash })
            .await;
        collection.insert_one(metadata).await?;
        Ok(())
    }

    /// Test helper: remove a `Metadata` document by hash. Companion
    /// to `insert_test_metadata`.
    pub async fn delete_test_metadata(&self, file_hash: &str) -> Result<(), CoreError> {
        let collection = self.collection();
        collection
            .delete_one(doc! { "file_hash": file_hash })
            .await?;
        Ok(())
    }
}

#[async_trait]
impl MetadataCatalog for MongoMetadataCatalog {
    async fn upsert_materialised_metadata(&self, metadata: &Metadata) -> Result<(), CoreError> {
        MongoMetadataCatalog::upsert_materialised_metadata(self, metadata).await
    }

    async fn upsert_file_metadata(&self, file_hash: &str) -> Result<UpsertResult, CoreError> {
        MongoMetadataCatalog::upsert_file_metadata(self, file_hash).await
    }

    async fn increment_duplicate_ref(&self, file_hash: &str) -> Result<(), CoreError> {
        MongoMetadataCatalog::increment_duplicate_ref(self, file_hash).await
    }

    async fn get_file_metadata(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError> {
        MongoMetadataCatalog::get_file_metadata(self, file_hash).await
    }

    async fn find_materialised_file(&self, file_hash: &str) -> Result<Option<Metadata>, CoreError> {
        MongoMetadataCatalog::find_materialised_file(self, file_hash).await
    }

    async fn list_files(
        &self,
        mime_filter: Option<&str>,
        provider_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Metadata>, CoreError> {
        MongoMetadataCatalog::list_files(self, mime_filter, provider_filter, limit).await
    }

    async fn file_exists(&self, file_hash: &str) -> Result<bool, CoreError> {
        MongoMetadataCatalog::file_exists(self, file_hash).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::domain::Provider;
    use url::Url;

    #[test]
    fn test_placeholder_upsert_doc_invariants() {
        let doc = MongoMetadataCatalog::build_placeholder_upsert_doc();
        let set_on_insert = doc.get_document("$setOnInsert").unwrap();
        assert_eq!(
            set_on_insert.get_str("original_url").unwrap(),
            "placeholder://pending"
        );
        assert_eq!(set_on_insert.get_str("storage_provider").unwrap(), "local");
        assert!(set_on_insert.contains_key("storage_path"));
        assert!(set_on_insert.contains_key("original_file_size"));
        assert!(set_on_insert.contains_key("mime_type"));
        assert!(set_on_insert.contains_key("upload_date"));
        // Critical: duplicate_reference_count must NOT appear in $setOnInsert
        // because $inc handles it.
        assert!(!set_on_insert.contains_key("duplicate_reference_count"));

        let inc = doc.get_document("$inc").unwrap();
        assert_eq!(inc.get_i32("duplicate_reference_count").unwrap(), 1);
    }

    #[test]
    fn test_materialised_upsert_doc_invariants() {
        let meta = Metadata::new(
            "hash123".into(),
            Url::parse("https://example.com/file.bin").unwrap(),
            Provider::S3,
            "bucket/file.bin".into(),
            42,
            Some(21),
            "application/octet-stream".into(),
        );
        let doc = MongoMetadataCatalog::build_materialised_upsert_doc(&meta).unwrap();
        let set = doc.get_document("$set").unwrap();
        assert_eq!(
            set.get_str("original_url").unwrap(),
            "https://example.com/file.bin"
        );
        assert_eq!(set.get_str("storage_provider").unwrap(), "s3");
        assert!(!set.contains_key("duplicate_reference_count"));

        let inc = doc.get_document("$inc").unwrap();
        assert_eq!(inc.get_i32("duplicate_reference_count").unwrap(), 1);
    }
}
