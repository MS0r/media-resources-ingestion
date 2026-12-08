//! Canonical job state machine.
//!
//! `JobState` is the single representation used by MongoDB, Redis, progress
//! events and the CLI. It always serialises as a flat lowercase string, which
//! keeps Mongo filters (`{"status": "pending"}`) simple and correct.
//!
//! Runtime details that used to live inside tagged enum variants
//! (`worker_id`, `started_at`, `finished_at`, `retry_after`) are explicit
//! optional fields on `FileJob` / `ChunkJob` instead.

use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Canonical job state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Pending,
    Running,
    AwaitingChunks,
    Retrying,
    Completed,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::AwaitingChunks => "awaiting_chunks",
            Self::Retrying => "retrying",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Terminal states never transition again.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Validate the explicit state machine. Used by tests and transition
    /// helpers; the persistence layer still performs conditional updates.
    pub fn can_transition_to(self, next: JobState) -> bool {
        use JobState::*;
        matches!(
            (self, next),
            // A job is enqueued, dequeued, cancelled while pending, or
            // manually retried while failed.
            (Pending, Running)
                | (Pending, Cancelled)
                | (Pending, Retrying)
                | (Pending, Failed)
                | (Pending, Pending)
                // Running can finish, spawn chunks, retry, fail, or be cancelled.
                | (Running, AwaitingChunks)
                | (Running, Completed)
                | (Running, Retrying)
                | (Running, Failed)
                | (Running, Cancelled)
                // Parent waiting on chunks either finalises or fails/cancels.
                | (AwaitingChunks, Completed)
                | (AwaitingChunks, Failed)
                | (AwaitingChunks, Cancelled)
                // Delayed retry becomes runnable again, can be cancelled, or
                // may be failed by an operator/manual retry path.
                | (Retrying, Running)
                | (Retrying, Pending)
                | (Retrying, Failed)
                | (Retrying, Cancelled)
                // Manual retry from a terminal failure.
                | (Failed, Pending)
                | (Failed, Retrying)
                // Cancellation / completion are terminal.
                | (Completed, Completed)
                | (Cancelled, Cancelled)
        )
    }
}

impl FromStr for JobState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "awaiting_chunks" | "awaitingchunks" => Ok(Self::AwaitingChunks),
            "retrying" => Ok(Self::Retrying),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" | "canceled" => Ok(Self::Cancelled),
            other => Err(format!("Unknown job status: '{other}'")),
        }
    }
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Backwards-compatible alias — the old name is still used by the CLI and
/// public re-exports.
pub type JobStatus = JobState;

/// Filter for `list_jobs` — a newtype around `JobState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobStatusFilter(pub JobState);

impl JobStatusFilter {
    pub fn as_str(self) -> &'static str {
        self.0.as_str()
    }
}

impl FromStr for JobStatusFilter {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(JobState::from_str(s)?))
    }
}

impl Serialize for JobStatusFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for JobStatusFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::from_str(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_job_state_as_str() {
        assert_eq!(JobState::Pending.as_str(), "pending");
        assert_eq!(JobState::Running.as_str(), "running");
        assert_eq!(JobState::AwaitingChunks.as_str(), "awaiting_chunks");
        assert_eq!(JobState::Retrying.as_str(), "retrying");
        assert_eq!(JobState::Completed.as_str(), "completed");
        assert_eq!(JobState::Failed.as_str(), "failed");
        assert_eq!(JobState::Cancelled.as_str(), "cancelled");
    }

    #[test]
    fn test_job_state_from_str() {
        assert_eq!(JobState::from_str("pending").unwrap(), JobState::Pending);
        assert_eq!(JobState::from_str("RUNNING").unwrap(), JobState::Running);
        assert_eq!(
            JobState::from_str("Completed").unwrap(),
            JobState::Completed
        );
        assert_eq!(
            JobState::from_str("awaiting_chunks").unwrap(),
            JobState::AwaitingChunks
        );
        assert!(JobState::from_str("unknown").is_err());
    }

    #[test]
    fn test_job_state_display() {
        assert_eq!(JobState::Pending.to_string(), "pending");
        assert_eq!(JobState::Failed.to_string(), "failed");
    }

    #[test]
    fn test_job_state_serde_roundtrip() {
        for status in [
            JobState::Pending,
            JobState::Running,
            JobState::AwaitingChunks,
            JobState::Retrying,
            JobState::Completed,
            JobState::Failed,
            JobState::Cancelled,
        ] {
            let json = serde_json::to_string(&status).unwrap();
            assert!(json.starts_with('"'), "expected flat string, got {json}");
            let deser: JobState = serde_json::from_str(&json).unwrap();
            assert_eq!(deser, status);
        }
    }

    #[test]
    fn test_valid_transitions() {
        use JobState::*;
        assert!(Pending.can_transition_to(Running));
        assert!(Running.can_transition_to(AwaitingChunks));
        assert!(AwaitingChunks.can_transition_to(Completed));
        assert!(Running.can_transition_to(Retrying));
        assert!(Retrying.can_transition_to(Pending));
        assert!(Failed.can_transition_to(Pending));
        assert!(Pending.can_transition_to(Cancelled));
        assert!(!Completed.can_transition_to(Running));
        assert!(!Cancelled.can_transition_to(Running));
        assert!(Completed.is_terminal());
        assert!(Failed.is_terminal());
        assert!(Cancelled.is_terminal());
        assert!(!AwaitingChunks.is_terminal());
    }

    #[test]
    fn test_job_status_filter_serde_roundtrip() {
        for status in [JobState::Pending, JobState::Running, JobState::Completed] {
            let filter = JobStatusFilter(status);
            let json = serde_json::to_string(&filter).unwrap();
            let deser: JobStatusFilter = serde_json::from_str(&json).unwrap();
            assert_eq!(deser.0, status);
        }
    }
}
