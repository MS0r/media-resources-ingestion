use std::{
    path::Path,
    pin::Pin,
    sync::{Arc, atomic::AtomicBool},
};

use async_trait::async_trait;
use tokio::io::AsyncRead;

use crate::{
    compression::domain::{AppliedCompression, CompressionPlan},
    shared::domain::error::JobErrorOutcome,
};

#[async_trait]
pub trait MediaCompressor: Send + Sync {
    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<AppliedCompression, JobErrorOutcome>;
}

pub trait StreamDecompressor: Send + Sync {
    fn decompress_stream(
        &self,
        input: Box<dyn AsyncRead + Unpin + Send>,
        compression: &str,
        max_bytes: u64,
    ) -> Pin<Box<dyn AsyncRead + Send>>;
}
