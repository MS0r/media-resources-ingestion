//! Reassembly pipeline for stored files.
//!
//! Given a `Metadata` document, walks the manifest (if any), pulls each
//! chunk's bytes from the configured `StorageProvider`, decompresses
//! them on-the-fly, and yields a stream of reassembled bytes back to
//! the caller.
//!
//! For non-chunked files the `storage_path` is downloaded directly and
//! passed through unchanged (a single "chunk" in the abstract sense).
//!
//! Concurrency: chunks are read **sequentially** in `chunk_index` order.
//! Storage backends are typically rate-limited; ordering is required for
//! the reassembled file to be valid.

use std::sync::Arc;

use bytes::Bytes;
use futures_util::stream::{self, Stream, StreamExt};
use tokio::io::AsyncReadExt;

use crate::{
    compression::{CompressionService, StreamDecompressor},
    delivery::{
        app::ports::{FileReassembler, ReassemblyStream},
        domain::{AssembledFrame, ByteRange, StreamHeader},
    },
    shared::domain::error::JobError,
    storage::{Manifest, Metadata, Provider, ProviderCache},
};

/// Concrete reassembly service backed by a [`ProviderCache`] and [`StreamDecompressor`].
#[derive(Clone)]
pub struct ReassemblyService {
    provider_cache: Arc<ProviderCache>,
    decompressor: Arc<dyn StreamDecompressor>,
}

impl ReassemblyService {
    pub fn new(
        provider_cache: Arc<ProviderCache>,
        decompressor: Arc<dyn StreamDecompressor>,
    ) -> Self {
        Self {
            provider_cache,
            decompressor,
        }
    }

    pub fn with_default_decompressor(provider_cache: Arc<ProviderCache>) -> Self {
        Self::new(provider_cache, Arc::new(CompressionService))
    }
}

impl FileReassembler for ReassemblyService {
    fn assemble(&self, metadata: Metadata, range: ByteRange) -> ReassemblyStream {
        assemble_file_with_decompressor(
            metadata,
            self.provider_cache.clone(),
            self.decompressor.clone(),
            range.start,
            range.end,
        )
    }
}

/// Reassemble a stored file into a stream of [`AssembledFrame`]s.
///
/// `range_start` / `range_end` (both inclusive, `None` = no limit)
/// forward the `Range` semantics of the public `DownloadFile` RPC. The
/// stream yields the first `Header` followed by enough `Data` frames
/// to cover `[range_start, range_end]` of the original file.
///
/// The return type is `Pin<Box<dyn Stream>>` so callers can poll it
/// via `StreamExt::next` without having to reason about the concrete
/// `Unpin`-ness of the chained stream.
pub fn assemble_file(
    metadata: Metadata,
    provider_cache: Arc<ProviderCache>,
    range_start: Option<u64>,
    range_end: Option<u64>,
) -> ReassemblyStream {
    assemble_file_with_decompressor(
        metadata,
        provider_cache,
        Arc::new(CompressionService),
        range_start,
        range_end,
    )
}

/// Reassemble a stored file using an explicit [`StreamDecompressor`] port.
pub fn assemble_file_with_decompressor(
    metadata: Metadata,
    provider_cache: Arc<ProviderCache>,
    decompressor: Arc<dyn StreamDecompressor>,
    range_start: Option<u64>,
    range_end: Option<u64>,
) -> ReassemblyStream {
    let header = StreamHeader::from_metadata(&metadata);
    let is_chunked = metadata.chunk_manifest.is_some();

    // First emitted frame is always the header.
    let header_stream = stream::once(async move { Ok(AssembledFrame::Header(header)) });

    // The data stream reads bytes in order from the appropriate
    // source. For non-chunked files, it's a single source. For
    // chunked files, we chain each chunk's decompressed stream.
    let provider = metadata.storage_provider.clone();
    let range = ByteRange {
        start: range_start,
        end: range_end,
    };
    let data_stream: ReassemblyStream = if is_chunked {
        let manifest = metadata.chunk_manifest.clone().expect("checked is_chunked");
        // Log a warning if any chunk's per-chunk compression differs
        // from the manifest summary. The per-chunk ChunkRef.compression
        // is what actually drives decompression in stream_chunks.
        if let Some(ref mc) = manifest.compression {
            for chunk in &manifest.chunks {
                if !chunk.compression.is_empty() && chunk.compression != mc.as_str() {
                    tracing::warn!(
                        file_hash = %metadata.file_hash,
                        offset_start = chunk.offset_start,
                        chunk_compression = %chunk.compression,
                        manifest_compression = %mc,
                        "Chunk compression differs from manifest summary — \
                         using per-chunk ChunkRef.compression for this chunk"
                    );
                }
            }
        }
        Box::pin(stream_chunks(
            provider,
            provider_cache,
            decompressor,
            manifest,
            range,
        ))
    } else {
        Box::pin(stream_single(
            provider,
            provider_cache,
            metadata.storage_path.clone(),
            range,
        ))
    };

    Box::pin(header_stream.chain(data_stream))
}

/// Single non-chunked file: download from storage, slice the range,
/// emit the bytes.
fn stream_single(
    provider: Provider,
    provider_cache: Arc<ProviderCache>,
    storage_path: String,
    range: ByteRange,
) -> impl Stream<Item = Result<AssembledFrame, JobError>> + Send {
    async_stream::try_stream! {
        let storage = provider_cache.get(&provider);
        let mut input = storage
            .download(&storage_path)
            .await
            .map_err(|e| JobError::OtherFatal(format!("storage download failed: {e}")))?;

        let mut buf = vec![0u8; 64 * 1024];
        let mut absolute_pos: u64 = 0;
        loop {
            let n = input
                .read(&mut buf)
                .await
                .map_err(|e| JobError::OtherFatal(format!("read failed: {e}")))?;
            if n == 0 {
                break;
            }
            let chunk_start = absolute_pos;
            let chunk_end = absolute_pos + n as u64 - 1;
            absolute_pos += n as u64;

            // Range filter: skip bytes outside the requested range.
            let Some((local_start, local_end)) = range.clip(chunk_start, chunk_end) else {
                continue;
            };
            let start_in_chunk = (local_start - chunk_start) as usize;
            let end_in_chunk = (local_end - chunk_start + 1) as usize;
            let slice = Bytes::copy_from_slice(&buf[start_in_chunk..end_in_chunk]);
            yield AssembledFrame::Data(slice);
        }
    }
}

/// Chunked file: chain each chunk's decompressed stream in order.
fn stream_chunks(
    provider: Provider,
    provider_cache: Arc<ProviderCache>,
    decompressor: Arc<dyn StreamDecompressor>,
    manifest: Manifest,
    range: ByteRange,
) -> impl Stream<Item = Result<AssembledFrame, JobError>> + Send {
    async_stream::try_stream! {
        let mut chunks = manifest.chunks.clone();
        chunks.sort_by_key(|c| c.offset_start);

        let storage = provider_cache.get(&provider);
        for chunk in chunks {
            if let Some(re) = range.end
                && chunk.offset_start > re
            {
                break;
            }
            // Skip chunks entirely outside the range and compute the local
            // byte slice to emit for this chunk.
            let Some(slice) = range.intersect_chunk(chunk.offset_start, chunk.offset_end) else {
                continue;
            };
            let skip = slice.skip;
            let take = slice.take;

            let raw = storage
                .download(&chunk.storage_path)
                .await
                .map_err(|e| JobError::OtherFatal(format!("chunk download failed: {e}")))?;

            // Stream the compressed bytes straight into the decompressor.
            // Seek-required formats (zip/7z) buffer internally; gzip/zstd
            // and passthrough stream without a full in-memory copy.
            let chunk_compression = &chunk.compression;
            let input: Box<dyn tokio::io::AsyncRead + Unpin + Send> = raw;
            // The decoder needs to produce `skip + take` bytes total so
            // we can discard the first `skip` and emit only `take`. Pass
            // `0` for no limit when both are zero.
            let decode_total = skip + take;
            let mut decoder = decompressor.decompress_stream(
                input,
                chunk_compression,
                if decode_total == 0 { 0 } else { decode_total },
            );

            // Skip the first `skip` decoded bytes (the part of the
            // chunk that lies before the range start).
            if skip > 0 {
                let mut skip_buf = vec![0u8; 64 * 1024];
                let mut remaining = skip;
                while remaining > 0 {
                    let to_read = (remaining as usize).min(skip_buf.len());
                    let n = decoder
                        .read(&mut skip_buf[..to_read])
                        .await
                        .map_err(|e| JobError::OtherFatal(format!("decoder read failed: {e}")))?;
                    if n == 0 {
                        break;
                    }
                    remaining -= n as u64;
                }
            }

            // Stream up to `take` decoded bytes, chunking at 64 KiB.
            let mut out = vec![0u8; 64 * 1024];
            let mut remaining = take;
            while remaining > 0 {
                let want = (remaining as usize).min(out.len());
                let n = decoder
                    .read(&mut out[..want])
                    .await
                    .map_err(|e| JobError::OtherFatal(format!("decoder read failed: {e}")))?;
                if n == 0 {
                    break;
                }
                yield AssembledFrame::Data(Bytes::copy_from_slice(&out[..n]));
                remaining -= n as u64;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acquisition::AuthProviderRegistry;
    use crate::delivery::domain::{Frame, HeaderInfo, clip_range};
    use crate::storage::{ChunkRef, Manifest, Provider};
    use sha2::{Digest, Sha256};
    use std::io::Write;
    use tokio::io::AsyncWriteExt;

    fn header_for(metadata: &Metadata) -> HeaderInfo {
        HeaderInfo::from_metadata(metadata)
    }

    #[test]
    fn test_header_info_from_non_chunked() {
        let metadata = Metadata {
            file_hash: "abc".into(),
            original_url: url::Url::parse("https://example.com/file.bin").unwrap(),
            storage_provider: Provider::Local,
            storage_path: "/var/lib/ingest/perro/chunk_00000.bin.gz".into(),
            original_file_size: 1000,
            compressed_file_size: Some(500),
            compression_ratio: Some(0.5),
            mime_type: "image/png".into(),
            chunk_manifest: None,
            upload_date: mongodb::bson::DateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        };
        let h = header_for(&metadata);
        assert_eq!(h.filename, "chunk_00000.bin.gz");
        assert_eq!(h.mime_type, "image/png");
        assert_eq!(h.total_size, 1000);
        assert!(!h.is_chunked);
    }

    #[test]
    fn test_header_info_from_chunked() {
        let manifest = Manifest {
            chunks: vec![],
            compression: Some("gzip".into()),
            original_size: 2000,
            compressed_size: 1000,
        };
        let metadata = Metadata {
            file_hash: "xyz".into(),
            original_url: url::Url::parse("https://example.com/file.bin").unwrap(),
            storage_provider: Provider::Local,
            storage_path: "/var/lib/ingest/perro".into(),
            original_file_size: 2000,
            compressed_file_size: Some(1000),
            compression_ratio: Some(0.5),
            mime_type: "video/mp4".into(),
            chunk_manifest: Some(manifest),
            upload_date: mongodb::bson::DateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        };
        let h = header_for(&metadata);
        assert_eq!(h.filename, "perro");
        assert!(h.is_chunked);
    }

    #[test]
    fn test_clip_range_inclusive() {
        // Chunk [0, 99], range [10, 19] -> (10, 19)
        assert_eq!(clip_range(0, 99, Some(10), Some(19)), Some((10, 19)));
        // Chunk entirely inside range
        assert_eq!(clip_range(50, 60, Some(10), Some(100)), Some((50, 60)));
        // Chunk entirely before range
        assert_eq!(clip_range(0, 9, Some(10), Some(20)), None);
        // Chunk entirely after range
        assert_eq!(clip_range(100, 199, Some(10), Some(20)), None);
        // No range
        assert_eq!(clip_range(0, 99, None, None), Some((0, 99)));
        // Open-ended range
        assert_eq!(clip_range(0, 99, Some(50), None), Some((50, 99)));
    }

    #[allow(dead_code)]
    async fn write_test_chunk(path: &std::path::Path, bytes: &[u8]) {
        let mut f = tokio::fs::File::create(path).await.unwrap();
        f.write_all(bytes).await.unwrap();
        f.flush().await.unwrap();
    }

    async fn gzip_to_path(path: &std::path::Path, bytes: &[u8]) {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        let mut f = std::fs::File::create(path).unwrap();
        let mut enc = GzEncoder::new(&mut f, Compression::new(6));
        enc.write_all(bytes).unwrap();
        enc.finish().unwrap();
    }

    fn provider_cache_for_test() -> Arc<ProviderCache> {
        Arc::new(ProviderCache::new(
            AuthProviderRegistry::new(),
            Arc::new(wreq::Client::new()),
        ))
    }

    fn sha256_hex(data: &[u8]) -> String {
        let mut h = Sha256::new();
        h.update(data);
        hex::encode(h.finalize())
    }

    #[tokio::test]
    async fn test_assemble_file_non_chunked_local() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let path = dir.join("payload.bin");
        std::fs::write(&path, &payload).unwrap();

        let metadata = Metadata {
            file_hash: sha256_hex(&payload),
            original_url: url::Url::parse("https://example.com/file.bin").unwrap(),
            storage_provider: Provider::Local,
            storage_path: path.to_string_lossy().to_string(),
            original_file_size: payload.len() as u64,
            compressed_file_size: None,
            compression_ratio: None,
            mime_type: "application/octet-stream".into(),
            chunk_manifest: None,
            upload_date: mongodb::bson::DateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        };

        let cache = provider_cache_for_test();
        let mut stream = assemble_file(metadata, cache, None, None);
        let mut collected = Vec::new();
        while let Some(frame) = stream.next().await {
            match frame.unwrap() {
                Frame::Header(h) => {
                    assert_eq!(h.total_size, payload.len() as u64);
                    assert!(!h.is_chunked);
                }
                Frame::Data(b) => collected.extend_from_slice(&b),
            }
        }
        assert_eq!(collected, payload);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_assemble_file_chunked_gzip_local() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();

        // Build a 2-chunk manifest. Each chunk is 1024 bytes; total 2048.
        let payload: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();
        let chunk_a = &payload[..1024];
        let chunk_b = &payload[1024..];

        let chunk_a_path = dir.join("chunk_00000.bin.gz");
        let chunk_b_path = dir.join("chunk_00001.bin.gz");
        gzip_to_path(&chunk_a_path, chunk_a).await;
        gzip_to_path(&chunk_b_path, chunk_b).await;

        let chunk_ref_a = ChunkRef {
            hash: sha256_hex(chunk_a),
            size_original: 1024,
            size_compressed: None,
            storage_path: chunk_a_path.to_string_lossy().to_string(),
            compression: "gzip".to_string(),
            offset_start: 0,
            offset_end: 1023,
        };
        let chunk_ref_b = ChunkRef {
            hash: sha256_hex(chunk_b),
            size_original: 1024,
            size_compressed: None,
            storage_path: chunk_b_path.to_string_lossy().to_string(),
            compression: "gzip".to_string(),
            offset_start: 1024,
            offset_end: 2047,
        };

        let manifest = Manifest {
            chunks: vec![chunk_ref_a, chunk_ref_b],
            compression: Some("gzip".into()),
            original_size: 2048,
            compressed_size: 2048,
        };

        let metadata = Metadata {
            file_hash: sha256_hex(&payload),
            original_url: url::Url::parse("https://example.com/big.bin").unwrap(),
            storage_provider: Provider::Local,
            storage_path: dir.to_string_lossy().to_string(),
            original_file_size: 2048,
            compressed_file_size: Some(2048),
            compression_ratio: None,
            mime_type: "application/octet-stream".into(),
            chunk_manifest: Some(manifest),
            upload_date: mongodb::bson::DateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        };

        let cache = provider_cache_for_test();
        let mut stream = assemble_file(metadata, cache, None, None);
        let mut collected = Vec::new();
        let mut got_header = false;
        while let Some(frame) = stream.next().await {
            match frame.unwrap() {
                Frame::Header(h) => {
                    assert!(h.is_chunked);
                    got_header = true;
                }
                Frame::Data(b) => collected.extend_from_slice(&b),
            }
        }
        assert!(got_header);
        assert_eq!(collected, payload);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_assemble_file_chunked_with_range() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();

        let payload: Vec<u8> = (0..2048u32).map(|i| (i % 251) as u8).collect();
        let chunk_a = &payload[..1024];
        let chunk_b = &payload[1024..];

        let chunk_a_path = dir.join("chunk_00000.bin.gz");
        let chunk_b_path = dir.join("chunk_00001.bin.gz");
        gzip_to_path(&chunk_a_path, chunk_a).await;
        gzip_to_path(&chunk_b_path, chunk_b).await;

        let manifest = Manifest {
            chunks: vec![
                ChunkRef {
                    hash: sha256_hex(chunk_a),
                    size_original: 1024,
                    size_compressed: None,
                    storage_path: chunk_a_path.to_string_lossy().to_string(),
                    compression: "gzip".to_string(),
                    offset_start: 0,
                    offset_end: 1023,
                },
                ChunkRef {
                    hash: sha256_hex(chunk_b),
                    size_original: 1024,
                    size_compressed: None,
                    storage_path: chunk_b_path.to_string_lossy().to_string(),
                    compression: "gzip".to_string(),
                    offset_start: 1024,
                    offset_end: 2047,
                },
            ],
            compression: Some("gzip".into()),
            original_size: 2048,
            compressed_size: 2048,
        };

        let metadata = Metadata {
            file_hash: sha256_hex(&payload),
            original_url: url::Url::parse("https://example.com/big.bin").unwrap(),
            storage_provider: Provider::Local,
            storage_path: dir.to_string_lossy().to_string(),
            original_file_size: 2048,
            compressed_file_size: Some(2048),
            compression_ratio: None,
            mime_type: "application/octet-stream".into(),
            chunk_manifest: Some(manifest),
            upload_date: mongodb::bson::DateTime::now(),
            duplicate_reference_count: 1,
            update_date: None,
        };

        // Request the middle 100 bytes: [1000, 1099]
        // chunk_a covers [0, 1023] -> [1000, 1023]
        // chunk_b covers [1024, 2047] -> [1024, 1099]
        let cache = provider_cache_for_test();
        let mut stream = assemble_file(metadata, cache, Some(1000), Some(1099));
        let mut collected = Vec::new();
        while let Some(frame) = stream.next().await {
            if let Frame::Data(b) = frame.unwrap() {
                collected.extend_from_slice(&b);
            }
        }
        assert_eq!(collected, &payload[1000..1100]);

        std::fs::remove_dir_all(&dir).ok();
    }
}
