//! MongoDB adapter implementing [`JobStateRepo`] over `files_jobs` and `chunks_jobs`.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::stream::StreamExt;
use mongodb::{
    Collection,
    bson::{Document, doc},
};

use crate::{
    intake::domain::FileJob,
    shared::{
        adapters::mongo::MongoConnection,
        domain::{
            error::CoreError,
            state::{JobState, JobStatusFilter},
        },
    },
};

use super::super::{app::ports::JobStateRepo, domain::ChunkJob};

const FILES_JOBS_COLLECTION: &str = "files_jobs";
const CHUNKS_JOBS_COLLECTION: &str = "chunks_jobs";

/// State fields that are only relevant while a job is in a non-terminal state.
/// They are unset on completion/failure so `ingest status` never shows stale
/// retry metadata.
const TRANSIENT_FIELDS: [&str; 2] = ["retry_after", "worker_id"];

/// Job struct fields use `chrono::DateTime<Utc>`, which serde stores as an
/// RFC 3339 string. Writing a BSON date instead makes reads fail with
/// "expected an RFC 3339 formatted date and time string".
fn now_string() -> String {
    Utc::now().to_rfc3339()
}

/// MongoDB adapter for file-job and chunk-job persistence and state transitions.
#[derive(Clone)]
pub struct MongoJobRepo {
    conn: MongoConnection,
}

impl MongoJobRepo {
    pub fn new(conn: MongoConnection) -> Self {
        Self { conn }
    }

    pub fn connection(&self) -> &MongoConnection {
        &self.conn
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

    pub async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
        let job = collection.find_one(doc! { "_id": job_id }).await?;
        Ok(job)
    }

    pub async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
        collection.insert_one(chunk_job).await?;
        Ok(())
    }

    pub async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
        let job = collection.find_one(doc! { "_id": job_id }).await?;
        Ok(job)
    }

    pub async fn complete_chunk_job(&self, job_id: &str) -> Result<(), CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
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
    ) -> Result<(), CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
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
    ) -> Result<(), CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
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
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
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
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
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
    pub async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
        collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(JobState::AwaitingChunks, doc! {}, true),
            )
            .await?;
        Ok(())
    }

    /// Recovery path: return a job to Pending after an orphaned lease.
    pub async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), CoreError> {
        if chunk {
            let collection: Collection<ChunkJob> =
                self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
            collection
                .update_one(
                    doc! { "_id": job_id },
                    Self::transition_update(JobState::Pending, doc! {}, true),
                )
                .await?;
        } else {
            let collection: Collection<FileJob> =
                self.conn.database().collection(FILES_JOBS_COLLECTION);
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
    ) -> Result<Vec<FileJob>, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);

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

    pub async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);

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

    pub async fn cancel_job(&self, job_id: &str) -> Result<bool, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);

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

    pub async fn retry_failed_job(&self, job_id: &str) -> Result<bool, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);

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
    pub async fn mark_job_completed(&self, job_id: &str) -> Result<(), CoreError> {
        let jobs_collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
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

    /// Mark a file job as completed and record its `file_hash`.
    pub async fn mark_job_completed_with_hash(
        &self,
        job_id: &str,
        file_hash: &str,
    ) -> Result<(), CoreError> {
        let jobs_collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
        jobs_collection
            .update_one(
                doc! { "_id": job_id },
                Self::transition_update(
                    JobState::Completed,
                    doc! { "file_hash": file_hash, "finished_at": now_string() },
                    true,
                ),
            )
            .await?;
        Ok(())
    }

    pub async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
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

    pub async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        let collection: Collection<ChunkJob> =
            self.conn.database().collection(CHUNKS_JOBS_COLLECTION);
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
}

#[async_trait]
impl JobStateRepo for MongoJobRepo {
    async fn get_file_job(&self, job_id: &str) -> Result<Option<FileJob>, CoreError> {
        MongoJobRepo::get_file_job(self, job_id).await
    }

    async fn save_chunk_job(&self, chunk_job: ChunkJob) -> Result<(), CoreError> {
        MongoJobRepo::save_chunk_job(self, chunk_job).await
    }

    async fn get_chunk_job(&self, job_id: &str) -> Result<Option<ChunkJob>, CoreError> {
        MongoJobRepo::get_chunk_job(self, job_id).await
    }

    async fn complete_chunk_job(&self, job_id: &str) -> Result<(), CoreError> {
        MongoJobRepo::complete_chunk_job(self, job_id).await
    }

    async fn mark_file_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError> {
        MongoJobRepo::mark_file_job_running(self, job_id, worker_id).await
    }

    async fn mark_chunk_job_running(&self, job_id: &str, worker_id: &str) -> Result<(), CoreError> {
        MongoJobRepo::mark_chunk_job_running(self, job_id, worker_id).await
    }

    async fn mark_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        MongoJobRepo::mark_job_retrying(self, job_id, retry_count, retry_after).await
    }

    async fn mark_chunk_job_retrying(
        &self,
        job_id: &str,
        retry_count: u8,
        retry_after: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        MongoJobRepo::mark_chunk_job_retrying(self, job_id, retry_count, retry_after).await
    }

    async fn mark_job_awaiting_chunks(&self, job_id: &str) -> Result<(), CoreError> {
        MongoJobRepo::mark_job_awaiting_chunks(self, job_id).await
    }

    async fn mark_job_pending(&self, job_id: &str, chunk: bool) -> Result<(), CoreError> {
        MongoJobRepo::mark_job_pending(self, job_id, chunk).await
    }

    async fn mark_job_completed(&self, job_id: &str) -> Result<(), CoreError> {
        MongoJobRepo::mark_job_completed(self, job_id).await
    }

    async fn mark_job_completed_with_hash(
        &self,
        job_id: &str,
        file_hash: &str,
    ) -> Result<(), CoreError> {
        MongoJobRepo::mark_job_completed_with_hash(self, job_id, file_hash).await
    }

    async fn fail_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        MongoJobRepo::fail_job(self, job_id, reason).await
    }

    async fn fail_chunk_job(&self, job_id: &str, reason: &str) -> Result<(), CoreError> {
        MongoJobRepo::fail_chunk_job(self, job_id, reason).await
    }

    async fn list_jobs(
        &self,
        filter_status: Option<JobStatusFilter>,
        limit: usize,
    ) -> Result<Vec<FileJob>, CoreError> {
        MongoJobRepo::list_jobs(self, filter_status, limit).await
    }

    async fn cancel_batch_jobs(&self, batch_id: &str) -> Result<usize, CoreError> {
        MongoJobRepo::cancel_batch_jobs(self, batch_id).await
    }

    async fn cancel_job(&self, job_id: &str) -> Result<bool, CoreError> {
        MongoJobRepo::cancel_job(self, job_id).await
    }

    async fn retry_failed_job(&self, job_id: &str) -> Result<bool, CoreError> {
        MongoJobRepo::retry_failed_job(self, job_id).await
    }
}
