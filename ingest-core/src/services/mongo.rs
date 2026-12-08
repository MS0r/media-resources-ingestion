use crate::{
    domain::{JobState, JobStatusFilter},
    error::ToolError,
    job::{Batch, ChunkJob, FileJob},
    models::Metadata,
};
use chrono::Utc;
use futures_util::stream::StreamExt;
use mongodb::{
    Client, Collection, Database, IndexModel,
    bson::{Bson, DateTime, Document, doc, serialize_to_bson},
    options::{ClientOptions, IndexOptions},
};
use std::future::Future;
use std::time::Duration;

/// State fields that are only relevant while a job is in a non-terminal state.
/// They are unset on completion/failure so `ingest status` never shows stale
/// retry metadata.
const TRANSIENT_FIELDS: [&str; 2] = ["retry_after", "worker_id"];

/// BSON datetime for `Metadata` fields (which use `bson::DateTime`).
fn bson_now() -> DateTime {
    DateTime::now()
}

/// Job struct fields use `chrono::DateTime<Utc>`, which serde stores as an
/// RFC 3339 string. Writing a BSON date instead makes reads fail with
/// "expected an RFC 3339 formatted date and time string".
fn now_string() -> String {
    Utc::now().to_rfc3339()
}

#[derive(Clone)]
pub struct MongoService {
    db: Database,
}

impl MongoService {
    pub async fn new(
        uri: &str,
        pool_min: u32,
        pool_max: u32,
    ) -> Result<Self, mongodb::error::Error> {
        // `mongodb::Client` already owns an internal connection pool and is
        // cheap to clone. Wrapping it in a second pool (bb8) created a
        // pool-of-pools and a connection per checkout — configure the driver
        // pool directly instead.
        let mut client_options = ClientOptions::parse(uri).await?;
        client_options.min_pool_size = Some(pool_min);
        client_options.max_pool_size = Some(pool_max);
        client_options.app_name = Some("ingest".to_string());

        let client = Client::with_options(client_options)?;
        let db = client.database("ingestion");

        let metadata_coll = db.collection::<Metadata>("files_metadata");
        let files_jobs_coll = db.collection::<FileJob>("files_jobs");
        let chunks_jobs_coll = db.collection::<ChunkJob>("chunks_jobs");

        let file_hash_index = IndexModel::builder()
            .keys(doc! { "file_hash": 1 })
            .options(IndexOptions::builder().unique(true).build())
            .build();
        let storage_index = IndexModel::builder()
            .keys(doc! { "storage_path": 1 })
            .build();
        let provider_index = IndexModel::builder()
            .keys(doc! { "storage_provider": 1 })
            .build();
        let original_url_index = IndexModel::builder()
            .keys(doc! { "original_url": 1 })
            .build();

        metadata_coll.create_index(file_hash_index).await?;
        metadata_coll.create_index(storage_index).await?;
        metadata_coll.create_index(provider_index).await?;
        metadata_coll.create_index(original_url_index).await?;

        let batch_id = IndexModel::builder().keys(doc! { "batch_id": 1 }).build();
        files_jobs_coll.create_index(batch_id).await?;

        let job_status = IndexModel::builder().keys(doc! { "status": 1 }).build();
        files_jobs_coll.create_index(job_status).await?;

        let parent_job_id_index = IndexModel::builder()
            .keys(doc! { "parent_job_id": 1 })
            .build();
        chunks_jobs_coll.create_index(parent_job_id_index).await?;

        // TTL: auto-delete chunk job rows after 7 days.
        let chunk_ttl_index = IndexModel::builder()
            .keys(doc! { "updated_at": 1 })
            .options(
                IndexOptions::builder()
                    .expire_after(Duration::from_secs(7 * 24 * 3600))
                    .build(),
            )
            .build();
        chunks_jobs_coll.create_index(chunk_ttl_index).await?;

        Ok(Self { db })
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    pub async fn with_collection<T, F, R>(&self, name: &str, f: F) -> Result<R, ToolError>
    where
        T: Send + Sync + 'static,
        F: for<'a> FnOnce(
            &'a Collection<T>,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<R, mongodb::error::Error>> + Send + 'a>,
        >,
    {
        let coll: Collection<T> = self.db.collection(name);
        f(&coll).await.map_err(ToolError::MongoError)
    }

    fn transition_update(status: JobState, extra_set: Document, unset: bool) -> Document {
        let mut set = doc! {
            "status": status.as_str(),
            "updated_at": now_string(),
        };
        for (k, v) in extra_set {
            set.insert(k, v);
        }
        let mut update = doc! { "$set": set };
        if unset {
            let mut unset_doc = Document::new();
            for field in TRANSIENT_FIELDS {
                unset_doc.insert(field, "");
            }
            update.insert("$unset", unset_doc);
        }
        update
    }

    /// Upsert the full metadata **after** the payload has been uploaded and
    /// atomically increment the dedup reference count. There is deliberately
    /// no pre-upload placeholder: a failed upload must never poison future
    /// dedup checks.
    pub async fn complete_job(
        self: &MongoService,
        metadata: Metadata,
        job_id: &str,
    ) -> Result<(), ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");
        let update = doc! { "$set": {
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
            "update_date": bson_now(),
        }, "$inc": { "duplicate_reference_count": 1i32 } };
        collection
            .update_one(doc! { "file_hash": &metadata.file_hash }, update)
            .upsert(true)
            .await?;

        // FileJob status update — always runs (idempotent).
        let jobs_collection: Collection<FileJob> = self.db.collection("files_jobs");
        jobs_collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Completed,
                    doc! { "file_hash": metadata.file_hash, "finished_at": now_string() },
                    true,
                ),
            )
            .await?;

        Ok(())
    }

    pub async fn save_batch(&self, batch: &Batch) -> Result<(), ToolError> {
        let collection: Collection<Batch> = self.db.collection("batches");
        collection.insert_one(batch).await?;
        Ok(())
    }

    pub async fn save_file_job(&self, file_job: &FileJob) -> Result<(), ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        match collection.insert_one(file_job).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("E11000 duplicate key error") => {
                Err(format!("File job with ID {} already exists", file_job._id).into())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get_batch(&self, batch_id: &str) -> Result<Option<Batch>, ToolError> {
        let collection: Collection<Batch> = self.db.collection("batches");
        let batch = collection.find_one(doc! { "_id": batch_id }).await?;
        Ok(batch)
    }

    /// Derive a batch's status from its child jobs. The batch document itself
    /// is intentionally not mutated by workers (single writer = the query
    /// path), which eliminates the old "inherited Pending forever" drift.
    pub async fn derive_batch_status(&self, batch: &Batch) -> Result<JobState, ToolError> {
        if batch.job_ids.is_empty() {
            return Ok(JobState::Pending);
        }
        let collection: Collection<Document> = self.db.collection("files_jobs");
        let mut cursor = collection
            .find(doc! { "batch_id": &batch._id })
            .projection(doc! { "status": 1 })
            .await?;

        let mut total = 0usize;
        let mut completed = 0usize;
        let mut cancelled = 0usize;
        let mut failed = 0usize;
        let mut pending = 0usize;
        let mut retrying = 0usize;
        let mut active = 0usize;

        while let Some(doc) = cursor.next().await {
            let doc = doc?;
            let Some(raw) = doc.get_str("status").ok() else {
                continue;
            };
            total += 1;
            match raw {
                "completed" => completed += 1,
                "cancelled" => cancelled += 1,
                "failed" => failed += 1,
                "retrying" => retrying += 1,
                "running" | "awaiting_chunks" => active += 1,
                _ => pending += 1,
            }
        }

        if total == 0 {
            return Ok(JobState::Pending);
        }
        if active > 0 {
            Ok(JobState::Running)
        } else if retrying > 0 {
            Ok(JobState::Retrying)
        } else if pending > 0 {
            Ok(JobState::Pending)
        } else if failed > 0 {
            Ok(JobState::Failed)
        } else if cancelled == total {
            Ok(JobState::Cancelled)
        } else if completed == total {
            Ok(JobState::Completed)
        } else {
            // Mixed completed + cancelled.
            Ok(JobState::Cancelled)
        }
    }

    pub async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        let job = collection.find_one(doc! { "_id": job_id }).await?;
        Ok(job)
    }

    pub async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        collection.insert_one(chunk_job).await?;
        Ok(())
    }

    pub async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        let job = collection.find_one(doc! { "_id": job_id }).await?;
        Ok(job)
    }

    pub async fn complete_chunk_job(&self, job_id: &str) -> Result<(), ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Completed,
                    doc! { "finished_at": now_string() },
                    true,
                ),
            )
            .await?;
        Ok(())
    }

    /// Mark a dequeued file job as Running in Mongo. This closes the old drift
    /// where Mongo stayed `pending` for the whole execution.
    pub async fn mark_file_job_running(
        &self,
        job_id: &str,
        worker_id: &str,
    ) -> Result<(), ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Running,
                    doc! { "worker_id": worker_id, "started_at": now_string() },
                    false,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn mark_chunk_job_running(
        &self,
        job_id: &str,
        worker_id: &str,
    ) -> Result<(), ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Running,
                    doc! { "worker_id": worker_id, "started_at": now_string() },
                    false,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn mark_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: chrono::DateTime<Utc>,
    ) -> Result<(), ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Retrying,
                    doc! {
                        "retry_count": retry_count as i32,
                        "retry_after": retry_after.to_rfc3339(),
                    },
                    false,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn mark_chunk_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: chrono::DateTime<Utc>,
    ) -> Result<(), ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Retrying,
                    doc! {
                        "retry_count": retry_count as i32,
                        "retry_after": retry_after.to_rfc3339(),
                    },
                    false,
                ),
            )
            .await?;
        Ok(())
    }

    /// Parent file job has spawned chunks and is waiting for them to finish.
    pub async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(JobState::AwaitingChunks, doc! {}, true),
            )
            .await?;
        Ok(())
    }

    /// Recovery path: return a job to Pending after an orphaned lease.
    pub async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), ToolError> {
        if chunk {
            let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
            collection
                .update_one(
                    doc! { "_id": job_id },
                    Self::transition_update(JobState::Pending, doc! {}, true),
                )
                .await?;
        } else {
            let collection: Collection<FileJob> = self.db.collection("files_jobs");
            collection
                .update_one(
                    doc! { "_id": job_id },
                    Self::transition_update(JobState::Pending, doc! {}, true),
                )
                .await?;
        }
        Ok(())
    }

    pub async fn list_jobs(
        &self,
        filter_status: Option<JobStatusFilter>,
        limit: usize,
    ) -> Result<Vec<FileJob>, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");

        let mut filter = doc! {};
        if let Some(status) = filter_status {
            // Flat representation — the old `status.<variant>: {$exists}`
            // query never matched anything.
            filter.insert("status", status.as_str());
        }

        let mut cursor = collection.find(filter).limit(limit as i64).await?;
        let mut jobs = Vec::new();
        while let Some(result) = cursor.next().await {
            jobs.push(result?);
        }
        Ok(jobs)
    }

    pub async fn list_files(
        &self,
        mime_filter: Option<&str>,
        provider_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Metadata>, ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");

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

    pub async fn file_exists(&self, file_hash: &str) -> Result<bool, ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");
        let count = collection
            .count_documents(doc! { "file_hash": file_hash })
            .await?;
        Ok(count > 0)
    }

    /// Count file jobs currently in the given state. Used to enforce
    /// `scheduler.max_pending_jobs`.
    pub async fn count_jobs_with_status(&self, status: JobState) -> Result<u64, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        let count = collection
            .count_documents(doc! { "status": status.as_str() })
            .await?;
        Ok(count)
    }

    pub async fn get_file_metadata(&self, file_hash: &str) -> Result<Option<Metadata>, ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");
        let file = collection.find_one(doc! { "file_hash": file_hash }).await?;
        Ok(file)
    }

    /// Whether a dedup hit refers to a *materialised* file (real upload),
    /// not a legacy placeholder left by an interrupted pre-upload insert.
    pub async fn find_materialised_file(
        &self,
        file_hash: &str,
    ) -> Result<Option<Metadata>, ToolError> {
        Ok(self
            .get_file_metadata(file_hash)
            .await?
            .filter(|m| !m.storage_path.is_empty()))
    }

    pub async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");

        let result = collection
            .update_many(
                doc! {
                    "batch_id": batch_id,
                    "status": { "$in": ["pending", "retrying"] },
                },
                Self::transition_update(
                    JobState::Cancelled,
                    doc! { "finished_at": now_string() },
                    true,
                ),
            )
            .await?;
        Ok(result.modified_count as usize)
    }

    pub async fn cancel_job(&self, job_id: &str) -> Result<bool, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");

        let result = collection
            .update_one(
                doc! {
                    "_id": job_id,
                    "status": { "$in": ["pending", "retrying"] },
                },
                Self::transition_update(
                    JobState::Cancelled,
                    doc! { "finished_at": now_string() },
                    true,
                ),
            )
            .await?;
        Ok(result.modified_count > 0)
    }

    pub async fn retry_failed_job(&self, job_id: &str) -> Result<bool, ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");

        let result = collection
            .update_one(
                doc! { "_id": job_id, "status": "failed" },
                doc! {
                    "$set": {
                        "status": JobState::Pending.as_str(),
                        "retry_count": 0i32,
                        "updated_at": now_string(),
                    },
                    "$unset": {
                        "error": "",
                        "finished_at": "",
                        "retry_after": "",
                        "worker_id": "",
                    },
                },
            )
            .await?;
        Ok(result.modified_count > 0)
    }

    /// Mark a job as completed without inserting metadata (duplicate case).
    pub async fn mark_job_completed(&self, job_id: &str) -> Result<(), ToolError> {
        let jobs_collection: Collection<FileJob> = self.db.collection("files_jobs");
        jobs_collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Completed,
                    doc! { "finished_at": now_string() },
                    true,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), ToolError> {
        let collection: Collection<FileJob> = self.db.collection("files_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Failed,
                    doc! {
                        "error": reason,
                        "failed_at": now_string(),
                    },
                    true,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), ToolError> {
        let collection: Collection<ChunkJob> = self.db.collection("chunks_jobs");
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Failed,
                    doc! {
                        "error": reason,
                        "failed_at": now_string(),
                    },
                    true,
                ),
            )
            .await?;
        Ok(())
    }

    /// Test helper: insert a `Metadata` document directly. Used by
    /// integration tests that want to seed MongoDB without going
    /// through the full enqueue/worker pipeline.
    pub async fn insert_test_metadata(&self, metadata: &Metadata) -> Result<(), ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");
        let _ = collection
            .delete_one(doc! { "file_hash": &metadata.file_hash })
            .await;
        collection.insert_one(metadata).await?;
        Ok(())
    }

    /// Test helper: remove a `Metadata` document by hash. Companion
    /// to `insert_test_metadata`.
    pub async fn delete_test_metadata(&self, file_hash: &str) -> Result<(), ToolError> {
        let collection: Collection<Metadata> = self.db.collection("files_metadata");
        collection
            .delete_one(doc! { "file_hash": file_hash })
            .await?;
        Ok(())
    }
}
