//! Pure Redis shard hashing and worker ID derivation helpers.

use crc32fast::Hasher;

pub fn compute_shard(key: &str, shard_count: u32) -> u32 {
    let mut h = Hasher::new();
    h.update(key.as_bytes());
    h.finalize() % shard_count
}

pub fn shard_key(shard: u32) -> String {
    format!("jobs:pending:{{{shard}}}")
}

pub fn derive_worker_id() -> u32 {
    if let Ok(s) = std::env::var("INGEST_WORKER_ID") {
        if let Ok(n) = s.parse::<u32>() {
            return n;
        }
    }
    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown-host".to_string());
    let pid = std::process::id();
    let mut h = Hasher::new();
    h.update(hostname.as_bytes());
    h.update(&pid.to_le_bytes());
    h.finalize()
}
