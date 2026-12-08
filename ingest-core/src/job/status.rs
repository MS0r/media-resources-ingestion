//! Backwards-compatible re-export of the canonical state machine.
//!
//! Historically there were two `JobStatus` types: a simple string enum in
//! `domain` and a tagged payload enum in `job`. They have been unified into
//! [`crate::domain::JobState`]; runtime details now live on the job structs.

pub use crate::domain::status::{JobState, JobState as JobStatus};
