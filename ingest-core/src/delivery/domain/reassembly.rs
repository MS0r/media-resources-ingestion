//! Pure domain types and range math for file reassembly and delivery.

use bytes::Bytes;

use crate::storage::Metadata;

/// One frame of the reassembled stream.
///
/// The first frame is always `Header` — it carries enough metadata for
/// the caller to set `Content-Type`, `Content-Disposition`, etc.
/// Subsequent frames are `Data` (chunked raw bytes).
#[derive(Debug, Clone)]
pub enum AssembledFrame {
    Header(StreamHeader),
    Data(Bytes),
}

/// Compatibility alias for [`AssembledFrame`].
pub type Frame = AssembledFrame;

/// Header metadata emitted as the first frame of a reassembled file stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamHeader {
    pub file_hash: String,
    pub mime_type: String,
    /// Filename derived from the storage path's last segment.
    pub filename: String,
    pub total_size: u64,
    pub is_chunked: bool,
}

/// Compatibility alias for [`StreamHeader`].
pub type HeaderInfo = StreamHeader;

impl StreamHeader {
    /// Build a [`StreamHeader`] from durable [`Metadata`].
    pub fn from_metadata(metadata: &Metadata) -> Self {
        let filename = std::path::Path::new(&metadata.storage_path)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("download")
            .to_string();
        Self {
            file_hash: metadata.file_hash.clone(),
            mime_type: metadata.mime_type.clone(),
            filename,
            total_size: metadata.original_file_size,
            is_chunked: metadata.chunk_manifest.is_some(),
        }
    }
}

/// Optional inclusive byte range `[start, end]`.
///
/// `None` on either bound means unbounded on that side.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ByteRange {
    pub start: Option<u64>,
    pub end: Option<u64>,
}

/// Intersection of a [`ByteRange`] with a single chunk's `[offset_start, offset_end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkSlice {
    pub local_start: u64,
    pub local_end: u64,
    /// Number of decoded bytes to discard from the start of the chunk.
    pub skip: u64,
    /// Number of decoded bytes to emit from the chunk after `skip`.
    pub take: u64,
}

impl ByteRange {
    /// Construct a [`ByteRange`], rejecting inverted bounds (`start > end`).
    pub fn new(start: Option<u64>, end: Option<u64>) -> Result<Self, String> {
        let range = Self { start, end };
        range.validate()?;
        Ok(range)
    }

    /// Unbounded range covering the entire file.
    pub fn full() -> Self {
        Self {
            start: None,
            end: None,
        }
    }

    /// Validate that `start <= end` when both bounds are specified.
    pub fn validate(&self) -> Result<(), String> {
        if let (Some(start), Some(end)) = (self.start, self.end)
            && start > end
        {
            return Err(format!("range_start ({start}) > range_end ({end})"));
        }
        Ok(())
    }

    /// Intersect this requested range with an inclusive segment `[seg_start, seg_end]`.
    pub fn clip(&self, seg_start: u64, seg_end: u64) -> Option<(u64, u64)> {
        clip_range(seg_start, seg_end, self.start, self.end)
    }

    /// Compute the local skip/take slice for a chunk spanning `[offset_start, offset_end]`.
    pub fn intersect_chunk(&self, offset_start: u64, offset_end: u64) -> Option<ChunkSlice> {
        let (local_start, local_end) = self.clip(offset_start, offset_end)?;
        let skip = local_start - offset_start;
        let take = local_end - local_start + 1;
        Some(ChunkSlice {
            local_start,
            local_end,
            skip,
            take,
        })
    }
}

/// Clip an absolute byte range `[chunk_start, chunk_end]` to a
/// requested `[range_start, range_end]`. Returns `None` if the chunk
/// is entirely outside the range, otherwise the inclusive local range.
pub fn clip_range(
    chunk_start: u64,
    chunk_end: u64,
    range_start: Option<u64>,
    range_end: Option<u64>,
) -> Option<(u64, u64)> {
    let lo = range_start.unwrap_or(0).max(chunk_start);
    let hi = range_end.unwrap_or(u64::MAX).min(chunk_end);
    if lo > hi {
        return None;
    }
    Some((lo, hi))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_byte_range_validation() {
        assert!(ByteRange::new(None, None).is_ok());
        assert!(ByteRange::new(Some(10), None).is_ok());
        assert!(ByteRange::new(None, Some(10)).is_ok());
        assert!(ByteRange::new(Some(10), Some(10)).is_ok());
        assert!(ByteRange::new(Some(10), Some(20)).is_ok());

        let err = ByteRange::new(Some(21), Some(20)).unwrap_err();
        assert_eq!(err, "range_start (21) > range_end (20)");
    }

    #[test]
    fn test_intersect_chunk() {
        let range = ByteRange::new(Some(1000), Some(1099)).unwrap();
        assert_eq!(
            range.intersect_chunk(0, 1023),
            Some(ChunkSlice {
                local_start: 1000,
                local_end: 1023,
                skip: 1000,
                take: 24,
            })
        );
        assert_eq!(
            range.intersect_chunk(1024, 2047),
            Some(ChunkSlice {
                local_start: 1024,
                local_end: 1099,
                skip: 0,
                take: 76,
            })
        );
        assert_eq!(range.intersect_chunk(2048, 3071), None);
    }
}
