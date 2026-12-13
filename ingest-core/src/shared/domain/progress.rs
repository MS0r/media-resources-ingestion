//! Real-time progress event types published on Redis pub/sub and forwarded
//! to clients through the `WatchBatch` gRPC stream.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressJobType {
    FileJob,
    ChunkJob,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressStatus {
    Running,
    Done,
    Failed,
    Retrying,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub job_id: String,
    pub job_type: ProgressJobType,
    pub stage: String,
    pub current: u32,
    pub total: Option<u32>,
    pub status: ProgressStatus,
    pub message: Option<String>,
}
