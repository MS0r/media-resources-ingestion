//! Pure compression planning rules and MIME/extension mappings.

use std::path::PathBuf;

use super::{
    CompressionOverride, GenericCompressionStrategy, ImageCompressionStrategy,
    VideoCompressionStrategy,
};

/// A compression plan — describes what to do with a file.
#[derive(Debug, Clone)]
pub enum CompressionPlan {
    /// No compression — keep the original bytes.
    Passthrough,
    /// Image compression with a specific strategy.
    Image(ImageCompressionStrategy),
    /// Video compression with a specific strategy.
    Video(VideoCompressionStrategy),
    /// Generic compression with a specific strategy.
    Generic(GenericCompressionStrategy),
}

/// The result of applying a compression plan.
#[derive(Debug)]
pub struct AppliedCompression {
    /// Path to the compressed file (may be the same as input for passthrough).
    pub output_path: PathBuf,
    /// Size of the compressed file in bytes.
    pub size: u64,
    /// Final MIME type after compression.
    pub mime: String,
    /// The strategy that was actually applied (may differ from requested).
    pub applied_strategy: GenericCompressionStrategy,
}

/// Decide what compression to apply based on the override and detected MIME type.
pub fn decide(
    override_strategy: Option<&CompressionOverride>,
    detected_mime: &str,
) -> CompressionPlan {
    match override_strategy {
        Some(CompressionOverride::Image(strategy)) => {
            if detected_mime.starts_with("image/") {
                CompressionPlan::Image(strategy.clone())
            } else {
                tracing::warn!(
                    "Image compression requested but MIME is {} — skipping",
                    detected_mime
                );
                CompressionPlan::Passthrough
            }
        }
        Some(CompressionOverride::Video(strategy)) => {
            if detected_mime.starts_with("video/") {
                CompressionPlan::Video(strategy.clone())
            } else {
                tracing::warn!(
                    "Video compression requested but MIME is {} — skipping",
                    detected_mime
                );
                CompressionPlan::Passthrough
            }
        }
        Some(CompressionOverride::Generic(strategy)) => CompressionPlan::Generic(strategy.clone()),
        Some(CompressionOverride::Universal(_)) | None => CompressionPlan::Passthrough,
    }
}

/// Pick a sensible default chunk compression strategy based on the source MIME type.
pub fn default_chunk_compression(mime: &str) -> GenericCompressionStrategy {
    match mime {
        // Archive formats
        "application/x-rar"
        | "application/vnd.rar"
        | "application/rar"
        | "application/zip"
        | "application/x-7z-compressed"
        | "application/x-tar"
        | "application/gzip"
        | "application/zstd" => GenericCompressionStrategy::OriginalFormat,
        // Already-compressed by nature — gzip would grow them
        "application/x-bzip2" | "application/x-xz" | "application/x-lz4" => {
            GenericCompressionStrategy::OriginalFormat
        }
        // Video
        "video/mp4" | "video/x-matroska" | "video/webm" | "video/quicktime" => {
            GenericCompressionStrategy::OriginalFormat
        }
        // Audio
        "audio/mpeg" | "audio/ogg" | "audio/flac" | "audio/mp4" | "audio/aac" => {
            GenericCompressionStrategy::OriginalFormat
        }
        // Image (most modern formats are already compressed)
        "image/jpeg" | "image/png" | "image/webp" | "image/avif" | "image/gif" => {
            GenericCompressionStrategy::OriginalFormat
        }
        // Documents
        "application/pdf" => GenericCompressionStrategy::OriginalFormat,
        // Compressible by default
        _ => GenericCompressionStrategy::Gzip,
    }
}

pub fn mime_to_extension(mime: &str) -> Option<&'static str> {
    match mime {
        "image/webp" => Some("webp"),
        "image/avif" => Some("avif"),
        "video/mp4" => Some("mp4"),
        "application/gzip" => Some("gz"),
        "application/zstd" => Some("zst"),
        "application/zip" => Some("zip"),
        "application/x-7z-compressed" => Some("7z"),
        "application/x-rar" => Some("rar"),
        _ => None,
    }
}

pub fn generic_compression_extension(strategy: &GenericCompressionStrategy) -> &'static str {
    match strategy {
        GenericCompressionStrategy::Gzip => "gz",
        GenericCompressionStrategy::Zstd => "zst",
        GenericCompressionStrategy::Zip => "zip",
        GenericCompressionStrategy::SevenZ => "7z",
        GenericCompressionStrategy::OriginalFormat | GenericCompressionStrategy::None => "",
    }
}

/// Map a `GenericCompressionStrategy` to the canonical name used in
/// `Manifest.compression` (the inverse of `generic_compression_extension`
/// and `compress_generic_local`).
pub fn generic_compression_name(strategy: &GenericCompressionStrategy) -> &'static str {
    match strategy {
        GenericCompressionStrategy::Gzip => "gzip",
        GenericCompressionStrategy::Zstd => "zstd",
        GenericCompressionStrategy::Zip => "zip",
        GenericCompressionStrategy::SevenZ => "7z",
        GenericCompressionStrategy::OriginalFormat | GenericCompressionStrategy::None => "",
    }
}

pub fn generic_compression_mime(strategy: &GenericCompressionStrategy) -> &'static str {
    match strategy {
        GenericCompressionStrategy::Gzip => "application/gzip",
        GenericCompressionStrategy::Zstd => "application/zstd",
        GenericCompressionStrategy::Zip => "application/zip",
        GenericCompressionStrategy::SevenZ => "application/x-7z-compressed",
        GenericCompressionStrategy::OriginalFormat | GenericCompressionStrategy::None => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decide_passthrough_for_universal() {
        let plan = decide(None, "application/octet-stream");
        assert!(matches!(plan, CompressionPlan::Passthrough));
    }

    #[test]
    fn test_decide_image_for_image_mime() {
        let override_strategy = Some(CompressionOverride::Image(ImageCompressionStrategy::Avif));
        let plan = decide(override_strategy.as_ref(), "image/png");
        assert!(matches!(plan, CompressionPlan::Image(_)));
    }

    #[test]
    fn test_decide_passthrough_for_image_on_video_mime() {
        let override_strategy = Some(CompressionOverride::Image(ImageCompressionStrategy::Avif));
        let plan = decide(override_strategy.as_ref(), "video/mp4");
        assert!(matches!(plan, CompressionPlan::Passthrough));
    }

    #[test]
    fn test_decide_video_for_video_mime() {
        let override_strategy = Some(CompressionOverride::Video(VideoCompressionStrategy::H264));
        let plan = decide(override_strategy.as_ref(), "video/mp4");
        assert!(matches!(plan, CompressionPlan::Video(_)));
    }

    #[test]
    fn test_decide_passthrough_for_video_on_image_mime() {
        let override_strategy = Some(CompressionOverride::Video(VideoCompressionStrategy::H264));
        let plan = decide(override_strategy.as_ref(), "image/png");
        assert!(matches!(plan, CompressionPlan::Passthrough));
    }

    #[test]
    fn test_decide_generic() {
        let override_strategy = Some(CompressionOverride::Generic(
            GenericCompressionStrategy::Gzip,
        ));
        let plan = decide(override_strategy.as_ref(), "text/plain");
        assert!(matches!(
            plan,
            CompressionPlan::Generic(GenericCompressionStrategy::Gzip)
        ));
    }

    #[test]
    fn test_default_chunk_compression_passthrough_for_compressed_formats() {
        let formats = [
            "application/x-rar",
            "application/zip",
            "application/x-7z-compressed",
            "video/mp4",
            "video/webm",
            "audio/mpeg",
            "image/jpeg",
            "image/png",
            "application/pdf",
        ];
        for mime in formats {
            let strategy = default_chunk_compression(mime);
            assert_eq!(
                strategy,
                GenericCompressionStrategy::OriginalFormat,
                "Expected OriginalFormat for {mime}"
            );
        }
    }

    #[test]
    fn test_default_chunk_compression_gzip_for_text() {
        let formats = ["text/plain", "text/html", "application/json", "text/csv"];
        for mime in formats {
            let strategy = default_chunk_compression(mime);
            assert_eq!(
                strategy,
                GenericCompressionStrategy::Gzip,
                "Expected Gzip for {mime}"
            );
        }
    }

    #[test]
    fn test_generic_compression_extension() {
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::Gzip),
            "gz"
        );
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::Zstd),
            "zst"
        );
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::Zip),
            "zip"
        );
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::SevenZ),
            "7z"
        );
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::OriginalFormat),
            ""
        );
        assert_eq!(
            generic_compression_extension(&GenericCompressionStrategy::None),
            ""
        );
    }

    #[test]
    fn test_generic_compression_mime() {
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::Gzip),
            "application/gzip"
        );
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::Zstd),
            "application/zstd"
        );
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::Zip),
            "application/zip"
        );
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::SevenZ),
            "application/x-7z-compressed"
        );
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::OriginalFormat),
            ""
        );
        assert_eq!(
            generic_compression_mime(&GenericCompressionStrategy::None),
            ""
        );
    }

    #[test]
    fn test_mime_to_extension() {
        assert_eq!(mime_to_extension("image/webp"), Some("webp"));
        assert_eq!(mime_to_extension("image/avif"), Some("avif"));
        assert_eq!(mime_to_extension("video/mp4"), Some("mp4"));
        assert_eq!(mime_to_extension("application/gzip"), Some("gz"));
        assert_eq!(mime_to_extension("application/zstd"), Some("zst"));
        assert_eq!(mime_to_extension("application/zip"), Some("zip"));
        assert_eq!(mime_to_extension("application/x-7z-compressed"), Some("7z"));
        assert_eq!(mime_to_extension("application/x-rar"), Some("rar"));
        assert_eq!(mime_to_extension("unknown/type"), None);
        assert_eq!(mime_to_extension(""), None);
    }
}
