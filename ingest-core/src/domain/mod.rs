//! Pure domain types — no IO, no service dependencies.

pub mod headers;
pub mod metadata;
pub mod progress;
pub mod source_auth;
pub mod status;

pub use headers::Headers;
pub use metadata::{ChunkRef, Manifest, Metadata};
pub use progress::{ProgressEvent, ProgressJobType, ProgressStatus};
pub use source_auth::{ResolvedSourceAuth, SourceAuth};
pub use status::{JobState, JobStatus, JobStatusFilter};
