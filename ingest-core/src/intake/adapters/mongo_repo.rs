//! MongoDB adapter implementing [`IntakeJobRepo`] over `batches` and `files_jobs`.

use async_trait::async_trait;
use futures_util::stream::StreamExt;
use mongodb::{
    Collection,
    bson::{Document, doc},
};

use crate::shared::{
    adapters::mongo::MongoConnection,
    domain::{error::CoreError, state::JobState},
};

use super::super::{
    app::ports::IntakeJobRepo,
    domain::{Batch, FileJob},
};

const BATCHES_COLLECTION: &str = "batches";
const FILES_JOBS_COLLECTION: &str = "files_jobs";

/// MongoDB adapter for intake batch and file-job persistence.
#[derive(Clone)]
pub struct MongoIntakeRepo {
    conn: MongoConnection,
}

impl MongoIntakeRepo {
    pub fn new(conn: MongoConnection) -> Self {
        Self { conn }
    }

    pub fn connection(&self) -> &MongoConnection {
        &self.conn
    }

    pub async fn save_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        let collection: Collection<Batch> = self.conn.database().collection(BATCHES_COLLECTION);
        collection.insert_one(batch).await?;
        Ok(())
    }

    pub async fn save_file_job(&self, file_job: &FileJob) -> Result<(), CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
        match collection.insert_one(file_job).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("E11000 duplicate key error") => {
                Err(format!("File job with ID {} already exists", file_job._id).into())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get_batch(&self, batch_id: &str) -> Result<Option<Batch>, CoreError> {
        let collection: Collection<Batch> = self.conn.database().collection(BATCHES_COLLECTION);
        let batch = collection.find_one(doc! { "_id": batch_id }).await?;
        Ok(batch)
    }

    /// Derive a batch's status from its child jobs. The batch document itself
    /// is intentionally not mutated by workers (single writer = the query
    /// path), which eliminates the old "inherited Pending forever" drift.
    pub async fn derive_batch_status(&self, batch: &Batch) -> Result<JobState, CoreError> {
        if batch.job_ids.is_empty() {
            return Ok(JobState::Pending);
        }
        let collection: Collection<Document> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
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

    /// Count file jobs currently in the given state. Used to enforce
    /// `scheduler.max_pending_jobs`.
    pub async fn count_jobs_with_status(&self, status: JobState) -> Result<u64, CoreError> {
        let collection: Collection<FileJob> =
            self.conn.database().collection(FILES_JOBS_COLLECTION);
        let count = collection
            .count_documents(doc! { "status": status.as_str() })
            .await?;
        Ok(count)
    }
}

#[async_trait]
impl IntakeJobRepo for MongoIntakeRepo {
    async fn save_batch(&self, batch: &Batch) -> Result<(), CoreError> {
        MongoIntakeRepo::save_batch(self, batch).await
    }

    async fn save_file_job(&self, file_job: &FileJob) -> Result<(), CoreError> {
        MongoIntakeRepo::save_file_job(self, file_job).await
    }

    async fn get_batch(&self, batch_id: &str) -> Result<Option<Batch>, CoreError> {
        MongoIntakeRepo::get_batch(self, batch_id).await
    }

    async fn derive_batch_status(&self, batch: &Batch) -> Result<JobState, CoreError> {
        MongoIntakeRepo::derive_batch_status(self, batch).await
    }

    async fn count_jobs_with_status(&self, status: JobState) -> Result<u64, CoreError> {
        MongoIntakeRepo::count_jobs_with_status(self, status).await
    }
}
