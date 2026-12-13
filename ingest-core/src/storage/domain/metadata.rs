//! Durable file metadata, manifests and per-chunk references.
//!
//! Pure domain value objects — no I/O.

use mongodb::bson::DateTime as MongoDateTime;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

use super::provider::Provider;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub file_hash: String,
    pub original_url: Url,
    pub storage_provider: Provider,
    pub storage_path: String,
    pub original_file_size: u64,
    pub compressed_file_size: Option<u64>,
    pub compression_ratio: Option<f32>,
    pub mime_type: String,
    pub chunk_manifest: Option<Manifest>,
    pub upload_date: MongoDateTime,
    #[serde(default)]
    pub duplicate_reference_count: u32,
    pub update_date: Option<MongoDateTime>,
}

impl Metadata {
    pub fn new(
        file_hash: String,
        original_url: Url,
        storage_provider: Provider,
        storage_path: String,
        original_file_size: u64,
        compressed_file_size: Option<u64>,
        mime_type: String,
    ) -> Self {
        Self {
            file_hash,
            original_url,
            storage_provider,
            storage_path,
            original_file_size,
            compressed_file_size,
            compression_ratio: compressed_file_size.map(|c| {
                if original_file_size > 0 {
                    c as f32 / original_file_size as f32
                } else {
                    1.0
                }
            }),
            mime_type,
            chunk_manifest: None,
            upload_date: MongoDateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        }
    }

    pub fn with_manifest(mut self, manifest: Manifest) -> Self {
        self.chunk_manifest = Some(manifest);
        self
    }
}

impl std::fmt::Display for Metadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "file_hash={}, original_url={}, storage_provider={}, storage_path={}, size={}, mime={}",
            self.file_hash,
            self.original_url,
            self.storage_provider,
            self.storage_path,
            self.original_file_size,
            self.mime_type,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub chunks: Vec<ChunkRef>,
    pub compression: Option<String>,
    pub original_size: u64,
    pub compressed_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkRef {
    pub hash: String,
    pub size_original: u64,
    pub size_compressed: Option<u64>,
    pub storage_path: String,
    /// Per-chunk compression strategy name (e.g. `"gzip"`, `"zstd"`, `""`).
    /// Reflects the *actually applied* strategy, not the requested one. The
    /// reassembler reads this field to decide whether to decompress each
    /// chunk. Empty string means no chunk-level compression (passthrough).
    pub compression: String,
    pub offset_start: u64,
    pub offset_end: u64,
}

/// Compute the Merkle root for a chunked file: SHA-256 of concatenated chunk hashes.
///
/// Note: this is a hash of the ordered chunk hashes, not a content hash of the
/// reassembled payload.
pub fn compute_merkle_root(chunks: &[ChunkRef]) -> String {
    let mut full_hasher = Sha256::new();
    for cr in chunks {
        full_hasher.update(cr.hash.as_bytes());
    }
    hex::encode(full_hasher.finalize())
}

/// Sum the stored sizes across all chunks, falling back to `size_original`
/// when `size_compressed` is `None`.
pub fn total_compressed_size(chunks: &[ChunkRef]) -> u64 {
    chunks
        .iter()
        .map(|cr| cr.size_compressed.unwrap_or(cr.size_original))
        .sum()
}

/// Derive manifest-level compression from per-chunk `ChunkRef.compression`
/// (the actually-applied strategy per chunk, not the requested one).
///
/// Returns `None` when chunks are empty, uncompressed (`""`), or have mixed
/// strategies.
pub fn derive_manifest_compression(chunks: &[ChunkRef]) -> Option<String> {
    let first = chunks.first()?;
    if chunks.iter().all(|c| c.compression == first.compression) {
        if first.compression.is_empty() {
            None
        } else {
            Some(first.compression.clone())
        }
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::super::provider::Provider;
    use super::*;
    use url::Url;

    #[test]
    fn test_metadata_new_defaults() {
        let url = Url::parse("https://example.com/file.png").unwrap();
        let meta = Metadata::new(
            "abc123".into(),
            url.clone(),
            Provider::Local,
            "/tmp/file.png".into(),
            1024,
            None,
            "image/png".into(),
        );
        assert_eq!(meta.file_hash, "abc123");
        assert_eq!(meta.original_url, url);
        assert_eq!(meta.storage_provider, Provider::Local);
        assert_eq!(meta.storage_path, "/tmp/file.png");
        assert_eq!(meta.original_file_size, 1024);
        assert!(meta.compressed_file_size.is_none());
        assert!(meta.compression_ratio.is_none());
    }

    #[test]
    fn test_metadata_with_compression() {
        let url = Url::parse("https://example.com/file.png").unwrap();
        let meta = Metadata::new(
            "abc123".into(),
            url,
            Provider::Local,
            "/tmp/file.png".into(),
            1000,
            Some(500),
            "image/webp".into(),
        );
        assert_eq!(meta.compressed_file_size, Some(500));
        let ratio = meta.compression_ratio.unwrap();
        assert!((ratio - 0.5).abs() < f32::EPSILON);
    }

    #[test]
    fn test_metadata_with_manifest() {
        let url = Url::parse("https://example.com/file.bin").unwrap();
        let manifest = Manifest {
            chunks: vec![ChunkRef {
                hash: "chunk1hash".into(),
                size_original: 500,
                size_compressed: Some(450),
                storage_path: "/tmp/chunk1.bin".into(),
                compression: "".to_string(),
                offset_start: 0,
                offset_end: 499,
            }],
            compression: None,
            original_size: 1000,
            compressed_size: 900,
        };
        let meta = Metadata::new(
            "abc123".into(),
            url,
            Provider::Local,
            "/tmp/".into(),
            1000,
            Some(900),
            "application/octet-stream".into(),
        )
        .with_manifest(manifest);
        assert!(meta.chunk_manifest.is_some());
        assert_eq!(meta.chunk_manifest.unwrap().chunks.len(), 1);
    }

    #[test]
    fn test_metadata_display() {
        let url = Url::parse("https://example.com/file.png").unwrap();
        let meta = Metadata::new(
            "abc123".into(),
            url,
            Provider::Local,
            "/tmp/file.png".into(),
            1024,
            None,
            "image/png".into(),
        );
        let display = format!("{}", meta);
        assert!(display.contains("file_hash=abc123"));
        assert!(display.contains("size=1024"));
    }

    #[test]
    fn test_compute_merkle_root_deterministic() {
        let chunks = vec![
            ChunkRef {
                hash: "aaa".into(),
                size_original: 10,
                size_compressed: Some(8),
                storage_path: "/tmp/0".into(),
                compression: "gzip".into(),
                offset_start: 0,
                offset_end: 9,
            },
            ChunkRef {
                hash: "bbb".into(),
                size_original: 10,
                size_compressed: None,
                storage_path: "/tmp/1".into(),
                compression: "gzip".into(),
                offset_start: 10,
                offset_end: 19,
            },
        ];
        let root = compute_merkle_root(&chunks);
        let mut expected = Sha256::new();
        expected.update(b"aaabbb");
        assert_eq!(root, hex::encode(expected.finalize()));
        assert_eq!(total_compressed_size(&chunks), 18);
        assert_eq!(
            derive_manifest_compression(&chunks),
            Some("gzip".to_string())
        );
    }

    #[test]
    fn test_derive_manifest_compression_empty_and_mixed() {
        assert_eq!(derive_manifest_compression(&[]), None);

        let passthrough = vec![ChunkRef {
            hash: "a".into(),
            size_original: 1,
            size_compressed: None,
            storage_path: "/tmp/0".into(),
            compression: String::new(),
            offset_start: 0,
            offset_end: 0,
        }];
        assert_eq!(derive_manifest_compression(&passthrough), None);

        let mixed = vec![
            ChunkRef {
                hash: "a".into(),
                size_original: 1,
                size_compressed: Some(1),
                storage_path: "/tmp/0".into(),
                compression: "gzip".into(),
                offset_start: 0,
                offset_end: 0,
            },
            ChunkRef {
                hash: "b".into(),
                size_original: 1,
                size_compressed: None,
                storage_path: "/tmp/1".into(),
                compression: String::new(),
                offset_start: 1,
                offset_end: 1,
            },
        ];
        assert_eq!(derive_manifest_compression(&mixed), None);
    }
}
