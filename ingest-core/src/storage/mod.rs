//! Storage phase: durable file metadata, storage provider ports, and concrete adapters.

pub mod adapters;
pub mod app;
pub mod domain;

pub use adapters::{
    DropboxProvider, GDriveProvider, LocalProvider, LocalProvider as LocalStorage,
    MongoMetadataCatalog, S3Provider,
};
pub use app::{DynError, MetadataCatalog, ProviderCache, StorageProvider, UpsertResult};
pub use domain::{
    ChunkRef, Manifest, Metadata, Provider, compute_merkle_root, derive_manifest_compression,
    total_compressed_size,
};
