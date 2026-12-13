//! Application ports for the delivery phase.

use std::pin::Pin;

use futures_util::stream::Stream;

use crate::{
    delivery::domain::{AssembledFrame, ByteRange},
    shared::domain::error::JobError,
    storage::Metadata,
};

/// Boxed stream of reassembled file frames (`Header` followed by `Data`).
pub type ReassemblyStream = Pin<Box<dyn Stream<Item = Result<AssembledFrame, JobError>> + Send>>;

/// Port for streaming a stored file (single or chunked) back to a caller.
pub trait FileReassembler: Send + Sync {
    fn assemble(&self, metadata: Metadata, range: ByteRange) -> ReassemblyStream;
}
