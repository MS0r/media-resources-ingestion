use crate::shared::domain::error::CoreError;
use mongodb::{
    Client, Collection, Database, IndexModel,
    bson::{Document, doc},
    options::{ClientOptions, IndexOptions},
};
use std::future::Future;
use std::time::Duration;

/// Shared MongoDB database handle with pool configuration and index bootstrap.
#[derive(Clone)]
pub struct MongoConnection {
    db: Database,
}

impl MongoConnection {
    pub async fn connect(
        uri: &str,
        pool_min: u32,
        pool_max: u32,
    ) -> Result<Self, mongodb::error::Error> {
        let mut client_options = ClientOptions::parse(uri).await?;
        client_options.min_pool_size = Some(pool_min);
        client_options.max_pool_size = Some(pool_max);
        client_options.app_name = Some("ingest".to_string());

        let client = Client::with_options(client_options)?;
        let db = client.database("ingestion");

        let metadata_coll = db.collection::<Document>("files_metadata");
        let files_jobs_coll = db.collection::<Document>("files_jobs");
        let chunks_jobs_coll = db.collection::<Document>("chunks_jobs");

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

    pub async fn with_collection<T, F, R>(&self, name: &str, f: F) -> Result<R, CoreError>
    where
        T: Send + Sync + 'static,
        F: for<'a> FnOnce(
            &'a Collection<T>,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<R, mongodb::error::Error>> + Send + 'a>,
        >,
    {
        let coll: Collection<T> = self.db.collection(name);
        f(&coll).await.map_err(CoreError::MongoError)
    }
}
