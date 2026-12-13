use std::{
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use tokio::io::AsyncRead;

use crate::{
    compression::{
        adapters::{
            compress_generic_local, compress_image_local, compress_video_local,
            decompress_generic_reader,
        },
        app::ports::{MediaCompressor, StreamDecompressor},
        domain::{
            AppliedCompression, CompressionPlan, GenericCompressionStrategy,
            generic_compression_mime,
        },
    },
    shared::domain::error::JobErrorOutcome,
};

#[derive(Debug, Default, Clone, Copy)]
pub struct CompressionService;

#[async_trait]
impl MediaCompressor for CompressionService {
    async fn apply(
        &self,
        plan: &CompressionPlan,
        input_path: &Path,
        filename: &str,
        mime: &str,
        content_length: u64,
        quality: u8,
        timeout_secs: u64,
        cancel: Arc<AtomicBool>,
    ) -> Result<AppliedCompression, JobErrorOutcome> {
        apply(
            plan,
            input_path,
            filename,
            mime,
            content_length,
            quality,
            timeout_secs,
            cancel,
        )
        .await
    }
}

impl StreamDecompressor for CompressionService {
    fn decompress_stream(
        &self,
        input: Box<dyn AsyncRead + Unpin + Send>,
        compression: &str,
        max_bytes: u64,
    ) -> Pin<Box<dyn AsyncRead + Send>> {
        decompress_generic_reader(input, compression, max_bytes)
    }
}

/// Apply a compression plan to a file with timeout and size-fallback orchestration.
#[allow(clippy::too_many_arguments)]
pub async fn apply(
    plan: &CompressionPlan,
    input_path: &Path,
    filename: &str,
    mime: &str,
    content_length: u64,
    quality: u8,
    timeout_secs: u64,
    cancel: Arc<AtomicBool>,
) -> Result<AppliedCompression, JobErrorOutcome> {
    let compression_timeout = std::time::Duration::from_secs(timeout_secs);

    match plan {
        CompressionPlan::Passthrough => {
            let size = std::fs::metadata(input_path)
                .map(|m| m.len())
                .unwrap_or(content_length);
            Ok(AppliedCompression {
                output_path: input_path.to_path_buf(),
                size,
                mime: mime.to_string(),
                applied_strategy: GenericCompressionStrategy::OriginalFormat,
            })
        }
        CompressionPlan::Image(strategy) => {
            let strategy = strategy.clone();
            let input_path = input_path.to_path_buf();
            let mime = mime.to_string();
            let filename = filename.to_string();

            match tokio::time::timeout(
                compression_timeout,
                compress_image_local(
                    &filename,
                    &mime,
                    content_length,
                    quality,
                    &input_path.to_string_lossy(),
                    &strategy,
                ),
            )
            .await
            {
                Ok(Ok((path, size, final_mime))) => {
                    tracing::info!("Image compressed: {} -> {} bytes", content_length, size);
                    Ok(AppliedCompression {
                        output_path: PathBuf::from(path),
                        size,
                        mime: final_mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
                Ok(Err(e)) => {
                    tracing::warn!("Image compression failed: {e}, keeping original");
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
                Err(_elapsed) => {
                    tracing::warn!(
                        "Image compression timed out after {}s, keeping original",
                        timeout_secs
                    );
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
            }
        }
        CompressionPlan::Video(strategy) => {
            let strategy = strategy.clone();
            let input_path = input_path.to_path_buf();
            let mime = mime.to_string();
            let filename = filename.to_string();

            match tokio::time::timeout(
                compression_timeout,
                compress_video_local(
                    &filename,
                    &mime,
                    content_length,
                    quality,
                    &input_path.to_string_lossy(),
                    &strategy,
                    cancel.clone(),
                ),
            )
            .await
            {
                Ok(Ok((path, size, final_mime))) => {
                    tracing::info!("Video compressed: {} -> {} bytes", content_length, size);
                    Ok(AppliedCompression {
                        output_path: PathBuf::from(path),
                        size,
                        mime: final_mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
                Ok(Err(e)) => {
                    tracing::warn!("Video compression failed: {e}, keeping original");
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
                Err(_elapsed) => {
                    tracing::warn!(
                        "Video compression timed out after {}s, keeping original",
                        timeout_secs
                    );
                    cancel.store(true, Ordering::Relaxed);
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime,
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
            }
        }
        CompressionPlan::Generic(strategy) => {
            let strategy = strategy.clone();
            let input_path = input_path.to_path_buf();
            let filename = filename.to_string();

            match tokio::time::timeout(
                compression_timeout,
                compress_generic_local(
                    &input_path.to_string_lossy(),
                    &filename,
                    &strategy,
                    quality,
                    cancel.clone(),
                ),
            )
            .await
            {
                Ok(Ok((path, size, applied))) => {
                    let final_mime = if path == input_path.to_string_lossy() {
                        mime.to_string()
                    } else {
                        generic_compression_mime(&applied).to_string()
                    };
                    tracing::info!("Generic compressed: {} -> {} bytes", content_length, size);
                    Ok(AppliedCompression {
                        output_path: PathBuf::from(path),
                        size,
                        mime: final_mime,
                        applied_strategy: applied,
                    })
                }
                Ok(Err(e)) => {
                    tracing::warn!("Generic compression failed: {e}, keeping original");
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime: mime.to_string(),
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
                Err(_elapsed) => {
                    tracing::warn!(
                        "Generic compression timed out after {}s, keeping original",
                        timeout_secs
                    );
                    cancel.store(true, Ordering::Relaxed);
                    Ok(AppliedCompression {
                        output_path: input_path,
                        size: content_length,
                        mime: mime.to_string(),
                        applied_strategy: GenericCompressionStrategy::OriginalFormat,
                    })
                }
            }
        }
    }
}
