# Media Resources Ingestion — Architecture, State Machines, & Refactoring Plan

This document provides:
1. **Investigation of Implicit State Machines** across `ingest-core`, `ingest-server`, and `ingest-cli`, including discovered state drift, dual-store inconsistencies, and broken transitions.
2. **Codebase Simplification & Optimization Audit** across all three crates (`ingest-core`, `ingest-cli`, `ingest-server`).
3. **Target System Architecture (Hexagonal / Ports & Adapters)** defining strict boundaries, data ownership, and crate responsibilities.
4. **Phased Execution Plan** to migrate the system cleanly while keeping all existing unit and integration tests passing.

---

## Part 1: Implicit State Machines Investigation

Currently, state transitions are scattered across `bootstrap.rs`, `services/redis.rs`, `services/mongo.rs`, `handlers/scheduler.rs`, `handlers/jobs/execute.rs`, and `grpc/server.rs`. Furthermore, state is split across **two uncoordinated stores** (MongoDB and Redis) using **two different representations**:
- `domain::status::JobStatus` (unit enum serialized to lowercase strings: `"pending"`, `"running"`, `"retrying"`, `"completed"`, `"failed"`, `"cancelled"`).
- `job::status::JobStatus` (tagged enum with payload variants: `Pending`, `Running { worker_id, started_at }`, `Retrying { attempt, retry_after }`, `Completed { finished_at }`, `Failed { reason, failed_at }`, `Cancelled`).

Because transitions are executed as ad-hoc imperative database/Redis calls rather than through a state machine model, several transition bugs and state drifts exist in the current implementation.

---

### 1.1 `FileJob` Lifecycle State Machine

#### States & Dual-Store Representation
| Logical State | MongoDB (`files_jobs.status`) | Redis (`jobs:state:<id>`) | Redis Queue / Lease Keys |
|---|---|---|---|
| **Pending** | `"pending"` (unit variant) | `status = "pending"`, `kind = "file"`, `retry_count = 0` | Member `"file:<id>"` in `jobs:pending:{shard}` (ZSET) |
| **Running (Single)** | *Stays `"pending"` (DRIFT!)* | `status = "running"` | `jobs:running:<id>` = `"worker<id>"` (TTL 3600s, 10s heartbeat) |
| **Running (Chunked Parent)** | *Stays `"pending"` (DRIFT!)* | *Stays `"running"` after lease expires!* | `jobs:counter:<id>` = `0..N`, `jobs:chunk_results:<id>` (Hash) |
| **Retrying** | *Stays `"pending"` (DRIFT!)* | `status = "retrying"`, `retry_count = k`, `retry_after = <iso>` | Intended: `jobs:delayed` -> `jobs:pending:{shard}` (Currently pushed directly to `jobs:pending:{shard}`!) |
| **Completed** | `{"completed": {"finished_at": ...}}` | `status = "completed"` | `jobs:running:<id>` deleted |
| **Failed** | `{"failed": {"reason": ..., "failed_at": ...}}` | `status = "failed"`, `error = <reason>` | `jobs:running:<id>` deleted |
| **Cancelled** | *Document DELETED from MongoDB!* | *Never updated (`status` stays `"pending"`)* | Removed from `jobs:pending:{shard}` via `ZREM` |

```
                   ┌───────────────┐
       enqueue ───>│    Pending    │<───────────────────────┐
                   └───────┬───────┘                        │
                           │                                │
             ┌─────────────┼─────────────┐                  │
             │ cancel      │ dequeue     │                  │
             ▼             ▼             │                  │
     ┌───────────────┐ ┌───────────────┐ │                  │
     │   Cancelled   │ │    Running    │─┼──────┐           │
     │ (Deleted in   │ └───────┬───────┘ │      │           │
     │    Mongo!)    │         │         │      │           │
     └───────────────┘         │         │      │           │
         ┌─────────────────────┼─────┐   │      │           │
         │ size <= thresh      │     │   │      │           │
         │ (or no Range)       │     │   │      │           │
         ▼                     │     │   │      │           │
 ┌───────────────┐             │     │   │      │           │
 │Single Download│             │     │   │      │           │
 │Dedup/Compress │             │     │   │      │           │
 └───┬───────┬───┘             │     │   │      │           │
     │       │                 │     │   │      │           │
     │       │ transient err   │     │   │      │           │
     │       │ (retry < max)   │     │   │      │           │
     │       ▼                 │     │   │      │           │
     │ ┌───────────┐           │     │   │      │           │
     │ │ Retrying  │───────────┼─────┼───┘      │           │
     │ └───────────┘           │     │          │           │
     │                         │     │          │           │
     │ size > thresh & Range   │     │ fatal /  │           │
     │ (ChunksSpawned)         │     │ retry=max│           │
     │                         ▼     │          ▼           │
     │             ┌───────────────┐ │  ┌───────────────┐   │
     │             │Awaiting Chunks│ │  │    Failed     │───┘
     │             │ (Implicit!)   │ │  └───────────────┘ manual retry
     │             └───┬───────┬───┘ │          ▲
     │                 │       │     │          │
     │      all chunks │       │ all chunks     │
     │      completed  │       │ failed         │
     │                 ▼       └────────────────┘
     │         ┌───────────────┐
     └────────>│   Completed   │
               └───────────────┘
```

#### Critical Bugs & Anomalies in `FileJob` State Machine
1. **MongoDB never records `Running` or `Retrying`**:
   - `RedisService::dequeue_job` sets `jobs:state:<id>.status = "running"`, and `RedisService::retry_job` sets `jobs:state:<id>.status = "retrying"`, but **neither updates MongoDB**.
   - As a result, `ingest status job <id>` and `ingest status jobs --filter running` / `--filter retrying` (which query MongoDB via `MongoService::get_file_job` and `MongoService::list_jobs`) **never return running or retrying jobs**!
2. **Delayed Retry Queue (`jobs:delayed`) is Dead Code**:
   - `scheduler_loop` calls `redis.promote_due_delayed(shard_count)` on every tick to promote due jobs from `jobs:delayed` to `jobs:pending:{shard}`.
   - However, `RedisService::retry_job` (`services/redis.rs:383`) **never writes to `jobs:delayed`**! Instead, it calls `conn.zadd(shard_key(shard), &member, 0)`, re-enqueueing the job into `jobs:pending:{shard}` for **immediate execution**, completely bypassing `backoff_secs` (`[5, 30, 120]`) and `retry_after`!
3. **Manual `RetryJob` RPC Corrupts State**:
   - In `grpc/server.rs:288-302`, `retry_job` resets MongoDB `status` to `Pending` and `retry_count = 0`, then calls `services.redis.retry_job(...)`.
   - `RedisService::retry_job` reads `retry_count` from Redis (which for an exhausted job is already `>= max_retries`), sees `retry_count >= self.max_retries`, and **immediately marks the job as `"failed"` in Redis** while MongoDB was just set to `"pending"`!
4. **Cancellation Deletes History & Leaves Stale Redis State**:
   - `MongoService::cancel_job` executes `delete_one({ "_id": job_id, "status": "pending" })` (`mongo.rs:361`), destroying the job document instead of transitioning `status` to `JobStatus::Cancelled`. (This makes `JobStatus::Cancelled` and `ingest status jobs --filter cancelled` completely unreachable).
   - `RedisService::cancel_job` removes the job from `jobs:pending:{shard}` but does not update `jobs:state:<id>.status` to `"cancelled"`.
5. **Implicit `AwaitingChunks` State & Premature Parent Lease Expiry**:
   - When a `FileJob` spawns chunks (`JobEffect::ChunksSpawned`), the `FileJob` task exits (`scheduler.rs:157`). Its heartbeat stops (`hb_done.store(true)`), and `jobs:running:<parent_id>` is **not** deleted, nor is a new state recorded.
   - If the worker restarts while chunks are still running, `recover_orphaned_jobs` scans `jobs:running:*`, finds `jobs:running:<parent_id>`, and **re-enqueues the parent `FileJob` from scratch**, spawning a second set of duplicate chunks!
6. **Partial Chunk Failure Leaves Parent `FileJob` Hung Forever**:
   - If 15 of 16 chunks succeed (`count = 15`) and the 16th chunk fails permanently after 3 retries:
     - `complete_chunk` only finalizes when `count == total_chunks` (`15 != 16`).
     - The failure handler in `scheduler.rs:305` checks `if live == 0` and fails the parent with `"All chunks failed permanently"` **even if 15 chunks succeeded**, OR if `live_chunk_count` fails/races, the parent stays in `"running"` forever.
     - Worse: `live_chunk_count` performs a full `SCAN` across **all `jobs:state:*` keys in the entire Redis database** (`redis.rs:608`) and issues an individual `HMGET` per key ($O(N)$ network round-trips!).

---

### 1.2 `ChunkJob` Lifecycle State Machine

```
                      ┌───────────────────┐
  ChunksSpawned ─────>│      Pending      │<──────────────────┐
  (Mongo save first,  └─────────┬─────────┘                   │
   then Redis ZADD)             │                             │
                                │ dequeue_job                 │
                                ▼                             │
                      ┌───────────────────┐                   │
                      │  Context Building │                   │
                      │ (5x50ms retries)  │                   │
                      └────┬─────────┬────┘                   │
             found in Mongo│         │ missing in Mongo       │
                           │         └────────────────────────┤
                           ▼          requeue_chunk_for_retry │
                  ┌───────────────────┐   (unbounded loop!)   │
                  │      Running      │                       │
                  │ (Range GET ->     │                       │
                  │  Compress ->      │                       │
                  │  Storage Upload)  │                       │
                  └──┬──────┬──────┬──┘                       │
                     │      │      │                          │
        ChunkStored  │      │      │ Retryable Error          │
                     │      │      │ (retry_count < max)      │
                     │      │      ▼                          │
                     │      │  ┌──────────────┐               │
                     │      │  │   Retrying   │───────────────┘
                     │      │  └──────────────┘
                     │      │
                     │      │ Fatal Error or retry_count >= max
                     │      ▼
                     │  ┌──────────────┐
                     │  │    Failed    │───> Checks live_chunk_count(parent)
                     │  └──────────────┘     If 0 -> Fail Parent & Cleanup
                     ▼
             ┌──────────────┐
             │  Completed   │───> Atomic HSET chunk_results + INCR counter
             └──────────────┘     If counter == total_chunks -> Finalize Parent
```

#### Critical Bugs & Anomalies in `ChunkJob` State Machine
1. **Unbounded Requeue Loop on Missing Mongo Document**:
   - In `scheduler.rs:191-237`, if `build_chunk_context` fails after 5×50ms retries, it calls `redis.requeue_chunk_for_retry`, which does **not** increment `retry_count` (contrary to the note in `AGENTS.md`). If the Mongo document was genuinely lost or deleted, the chunk loops infinitely at priority 0.
2. **Orphaned Chunk Recovery Routing Bug**:
   - `enqueue_chunk_job` routes chunks to shards using `compute_shard(&job.parent_job_id, shard_count)` (`redis.rs:182`).
   - However, `recover_orphaned_jobs` (`redis.rs:448`) computes the shard using `compute_shard(&job_id, shard_count)` instead of `parent_job_id`, breaking intra-file shard locality after crash recovery.
3. **Dead/Broken Crash Recovery Set (`jobs:chunks:*`)**:
   - `register_chunk` and `completed_chunks` (`redis.rs:585-600`) are **never called anywhere in the codebase**.
   - `cleanup_orphaned_chunks` (`redis.rs:720`) scans `jobs:chunks:*` using blocking `KEYS` (`redis.rs:703`), extracts the suffix as `file_hash`, and queries `mongo.get_file_job(file_hash)` (which queries `_id`, i.e., `job_id`, not `file_hash`!). This entire mechanism is dead and broken.

---

### 1.3 `Batch` Lifecycle State Machine

```
  enqueue() ───> [ Pending ]  (Never transitions to Running, Completed, Failed, or Cancelled!)
```

- `Batch` is created with `status: JobStatus::Pending` in MongoDB (`batches` collection) and `batches:state:<id> = { status: "pending" }` in Redis.
- **No code anywhere in the workspace ever updates `Batch.status` or `batches:state:<id>`!**
- When all jobs in a batch complete, fail, or are cancelled, `ingest status batch <id>` still reports `Status: pending` forever.
- `BatchStatus` should either be derived dynamically from its child `FileJob` states upon query (or updated atomically as jobs reach terminal states).

---

### 1.4 File Execution & Deduplication State Machine (`files_metadata`)

```
  [File Downloaded & SHA-256 Computed]
                  │
                  ▼
       upsert_file_metadata(hash)
      ($inc duplicate_reference_count: 1,
       $setOnInsert placeholder fields)
                  │
        ┌─────────┴─────────┐
        │ count == 1        │ count > 1
        ▼                   ▼
  [ Placeholder ]     [ Duplicate Hit ]
  url="placeholder.." (Delete temp file,
  path=""              mark FileJob Completed)
        │
        ├─> Compress (Image / Video / Generic / Passthrough)
        ├─> StorageProvider::health_check()
        ├─> StorageProvider::upload()
        │
        ▼ (If crash/error occurs above: Placeholder stays in Mongo forever!)
  complete_job(metadata)
  ($set real url, path, sizes, manifest)
        │
        ▼
  [ Materialized ]
```

#### Critical Bug in Deduplication State Machine
- **Poisoned Placeholder on Post-Dedup Failure**:
  - `upsert_file_metadata` inserts a placeholder document with `duplicate_reference_count = 1`, `storage_path = ""`, `original_url = "placeholder://pending"` **before** compression and storage upload (`execute.rs:409`).
  - If compression or storage upload fails (or the worker crashes before `complete_job`), the placeholder document remains in `files_metadata` with `duplicate_reference_count = 1`.
  - When the job retries (or a future job downloads the same file), `upsert_file_metadata` increments `duplicate_reference_count` to `2` and returns `UpsertResult::Duplicate`!
  - The retry **skips uploading the file** and marks the job as `Completed`, leaving `files_metadata` pointing to `storage_path = ""` and `original_url = "placeholder://pending"` forever!
- **Chunked Files Bypass Deduplication**:
  - Chunked files compute a Merkle root in `finalize_chunked_file` and call `db.complete_job`, which upserts `files_metadata` without setting `duplicate_reference_count` (leaving it `0` or unset on fresh chunked files).

---

### 1.5 Worker & Shutdown Lifecycle State Machine

```
  [ Boot ]
     │
     ├─> recover_orphaned_jobs()
     ├─> cleanup_orphaned_chunks()
     ├─> create_dir_all(temp_dir)
     ▼
  [ Active (scheduler_loop) ]
     │
     │ SIGINT (Shutdown::install)
     ├─> redis.delete_all_running()   <-- BUG: Deletes leases while tasks are still running!
     ├─> flag.store(true)
     ▼
  [ Draining (up to shutdown_grace_secs = 30s) ]
     │
     ├─> JoinSet tasks finish or abort_all()
     ▼
  [ Stopped ]
```

#### Critical Bug in Shutdown State Machine
- `Shutdown::install` (`worker/shutdown.rs:25`) calls `redis.delete_all_running().await` **immediately on SIGINT**, *before* the 30-second drain phase completes (`scheduler.rs:518-540`).
- If a second worker starts up during that 30-second window (e.g., rolling restart), it sees no `jobs:running:*` keys or recovers jobs while the shutting-down worker is still actively writing to temp files and uploading!
- `delete_all_running()` must run **after** the drain phase completes (or only delete leases for tasks that were aborted).

---

### 1.6 CLI Follow-Mode Progress State Machine (`ingest-cli`)

- `follow_job` (`ingest-cli/src/commands.rs:115-204`) checks `HGET jobs:state:<id> status` for `"completed"` or `"failed"`, then drops the connection and opens a new Pub/Sub connection to `SUBSCRIBE jobs:progress:<id>`.
- **Race Window (TOCTOU)**: If a fast job completes *between* the `HGET` check (line 128) and `pubsub.subscribe` (line 160), the terminal `ProgressStatus::Done` pub/sub message is missed and the CLI progress bar hangs forever!
- **Fix**: Subscribe to `jobs:progress:<id>` *first*, then check `HGET jobs:state:<id> status` (or stream progress via a server-streaming gRPC RPC).

---

## Part 2: Simplifications & Optimizations Across the 3 Crates

### 2.1 `ingest-core`

#### A. Unify Duplicate & Fragmented Types
1. **Five Error Types → Two Error Types**:
   - Currently: `AppError` (568 lines in `error.rs`, mostly unused in production code!), `ToolError`, `JobError`, `JobErrorOutcome`, and `AuthResolutionError`.
   - **Simplification**: Remove unused `AppError` (or replace `ToolError` with `AppError` everywhere) and keep a clean two-layer error design:
     - `CoreError` (infrastructure, config, auth, storage, gRPC status conversion, exit codes).
     - `JobExecutionError` (with explicit `.is_retryable()` classification).
2. **Two `JobStatus` Enums → Single Canonical State Model**:
   - Currently: `domain::status::JobStatus` (unit enum) vs `job::status::JobStatus` (payload enum).
   - Because `job::status::JobStatus` uses serde default externally-tagged representation with `#[serde(rename_all = "lowercase")]`:
     - Unit variants (`Pending`, `Cancelled`) serialize in BSON/JSON as strings: `"pending"`, `"cancelled"`.
     - Struct variants (`Running { .. }`, `Completed { .. }`, `Failed { .. }`, `Retrying { .. }`) serialize as nested objects: `{"completed": {"finished_at": ...}}`.
     - Look at `MongoService::list_jobs` (`mongo.rs:293`) vs `MongoService::cancel_job` (`mongo.rs:362`):
       - `JobStatusFilter::mongo_field()` returns `"status.pending"` and queries `{"status.pending": {"$exists": true}}` — **which NEVER matches pending jobs** because `JobStatus::Pending` serializes as `"status": "pending"`, NOT `{"status": {"pending": ...}}`!
   - **Simplification**: Replace both enums with a flat representation in `FileJob` / `ChunkJob`:
     - `status: JobState` (simple enum: `Pending`, `Running`, `AwaitingChunks`, `Retrying`, `Completed`, `Failed`, `Cancelled` — always serialized as a lowercase string in both Mongo and Redis!).
     - Metadata timestamps/details (`started_at`, `finished_at`, `retry_after`, `worker_id`, `error`) live as explicit optional fields on the job struct (note: `FileJob` *already* has `error: Option<String>`, `retry_count: u8`, `updated_at: DateTime<Utc>`!).
     - This immediately fixes the broken `list_jobs("--filter pending")` MongoDB query, eliminates `JobStatusFilter::mongo_field()`, and unifies `domain::JobStatus`, `job::JobStatus`, and `ingest_cli::cli::JobStatus`.
3. **Eliminate Dead Re-export Hub `models.rs`**:
   - `models.rs` is a grab-bag of `pub use` re-exports mixed with `Metadata`, `Manifest`, `ChunkRef`, and `ProgressEvent`.
   - Move `Metadata`, `Manifest`, `ChunkRef` to `domain::metadata` and `ProgressEvent` to `domain::progress`.

#### B. Scheduler & Redis Performance Optimizations
1. **Eliminate $O(N)$ `SCAN` in `live_chunk_count`**:
   - On every chunk failure, `scheduler.rs` calls `redis.live_chunk_count(&parent_id)`, which scans *every* `jobs:state:*` key in Redis and performs an `HMGET` per key.
   - **Optimization**: Maintain an atomic hash or counters per parent job: `jobs:chunk_tracker:<parent_id>` with fields `total`, `completed`, `failed`. Updating a chunk's terminal state uses an atomic Lua script or `HINCRBY`, checking `completed + failed == total` in $O(1)$ time with 1 round-trip!
2. **Pipeline Redis Commands**:
   - `enqueue_file_job` (4 sequential awaits), `enqueue_chunk_job` (5 sequential awaits), `dequeue_job` (3 sequential awaits after `BZPOPMAX`), `retry_job` (5 sequential awaits), `complete_job` (2 sequential awaits).
   - **Optimization**: Wrap multi-step state updates in `redis::pipe().atomic()`, cutting Redis round-trips by 3×–5× across the hot path.
3. **Reuse Multiplexed Redis Connection Instead of Re-connecting per Call**:
   - `RedisService` stores a `redis::Client` and calls `get_multiplexed_async_connection_with_config` on **every single method call** (`redis.rs:101`).
   - Creating a new TCP + TLS/RESP handshake on every Redis operation (including every 10s heartbeat per job, every progress event, every chunk enqueue) is a massive bottleneck.
   - **Optimization**: Initialize a shared `MultiplexedConnection` (which is `Clone`, lock-free, and multiplexed by design in `redis-rs`) at `RedisService::new` (with automatic reconnect on error), eliminating thousands of redundant TCP connections.
4. **MongoDB Connection Pool Redundancy**:
   - `mongodb::Client` in the official Rust driver **already has an internal connection pool** (configurable via `ClientOptions.min_pool_size` and `max_pool_size`) and is `Clone` (backed by `Arc`).
   - Wrapping `mongodb::Client` in `bb8` + `bb8_mongodb::MongodbConnectionManager` creates a **pool of pools**! Every `bb8` checkout manages a separate `mongodb::Client`.
   - **Optimization**: Remove `bb8` and `bb8-mongodb` dependencies completely. Configure `client_options.min_pool_size` and `max_pool_size` directly on `mongodb::Client` and store `Database` directly in `MongoService`.
5. **Deduplicate `scheduler.rs` (853 lines → ~250 lines)**:
   - In `scheduler.rs`, the post-execution match arms for `JobKind::File` (lines 83–184) and `JobKind::Chunk` (lines 246–510) repeat identical retry, fail, and progress-publishing blocks for `Ok(Ok(JobOutcome::Retry))` and `Ok(Err(JobErrorOutcome::Retryable))` and `Ok(Ok(JobOutcome::Fail))` and `Ok(Err(JobErrorOutcome::Fatal))`.
   - Unifying `Result<JobOutcome, JobErrorOutcome>` into `JobOutcome` inside `execute()` cuts the match arms in half.
6. **Reuse `wreq::Client` Across Auth and Storage Providers**:
   - `GDriveProvider`, `DropboxProvider`, `OAuthTokenProvider`, and `bootstrap::preflight_url` call `wreq::Client::new()` on every single request (losing connection pooling, TLS session resumption, and DNS caching).
   - **Optimization**: Pass the shared `Arc<wreq::Client>` into `ProviderCache`, `GDriveProvider`, `DropboxProvider`, and `OAuthTokenProvider`.
7. **Stream Storage Downloads Instead of Buffering Full Objects in Memory**:
   - `S3Provider::download`, `GDriveProvider::download`, and `DropboxProvider::download` call `.bytes().await` / `.collect().await` and load the entire file/chunk into a `Vec<u8>` in RAM (`s3.rs:77`, `gdrive.rs:228`, `dropbox.rs:128`).
   - `assemble.rs:220` also reads the entire compressed chunk into a `Vec<u8>` before passing it to `decompress_generic_reader`, even though `decompress_generic_reader` already accepts an `AsyncRead` and uses `SyncIoBridge` for streaming formats (`gzip`, `zstd`, passthrough)!
   - **Optimization**: Convert `response.bytes_stream()` into an `AsyncRead` via `tokio_util::io::StreamReader` in `S3Provider`, `GDriveProvider`, and `DropboxProvider`, and pass the `AsyncRead` directly to `decompress_generic_reader` in `assemble.rs`.
8. **Eliminate Stringly-Typed `__S3_PRESIGNED__` Hack**:
   - `resolve_source_auth` returns `Ok(Some(format!("__S3_PRESIGNED__{}", presigned_url)))` (`execute.rs:91`) and downstream functions check `auth.starts_with("__S3_PRESIGNED__")`.
   - **Simplification**: Return an enum `ResolvedSourceAuth { None, Bearer(String), PresignedUrl(Url) }`.
9. **Enforce Configured Scheduler Limits (`max_pending_jobs`, `max_per_host`)**:
   - `max_pending_jobs` and `max_per_host` are parsed from `.ingest/config.toml` and stored in `AppConfig`, but **never read or enforced anywhere**.
   - Either enforce `max_pending_jobs` at `Enqueue` and `max_per_host` via a per-host semaphore map in `DownloadService`, or remove dead config fields.
10. **Stop Re-opening Mongo & Redis Pools on Every `Enqueue` RPC**:
    - In `grpc/server.rs:120`, `IngestServer::enqueue` calls `bootstrap::enqueue(&config, &resources)`, which creates a **brand-new `RedisService` and `MongoService` (including running 7 `create_index` commands against MongoDB!) on every single `Enqueue` gRPC request** (`bootstrap.rs:67-89`)!
    - **Optimization**: Pass `&self.services` (`&MongoService` and `&RedisService`) into `enqueue`, completely eliminating per-request pool creation and index creation overhead.

---

### 2.2 `ingest-cli`

1. **Remove `ffmpeg-next` Dependency from `ingest-cli`**:
   - `ingest-cli/Cargo.toml` depends directly on `ffmpeg-next = "8.1.0"`, solely for one line in `ingest-cli/src/commands.rs:212` (`ffmpeg_next::init().ok();`), even though `ingest_core::grpc::serve()` *already* calls `ffmpeg_next::init().ok()` at line 505!
   - Removing `ffmpeg-next` from `ingest-cli/Cargo.toml` speeds up CLI builds and removes C library linkage from the thin client layer.
2. **Eliminate Direct Redis Dependency in CLI Follow Mode (Add `WatchBatch` gRPC Stream)**:
   - Currently, `ingest-cli` requires `REDIS_URI` in its local environment and connects directly to Redis Pub/Sub for `ingest run` follow mode (`commands.rs:55-62`). This breaks the gRPC client abstraction (a remote CLI user shouldn't need direct network access to the internal Redis instance).
   - **Simplification**: Add a `rpc WatchBatch(GetBatchStatusRequest) returns (stream ProgressEventProto)` server-streaming RPC to `ingest.proto`. The gRPC server subscribes to Redis pub/sub (and checks current state atomically) and streams progress events to the CLI over gRPC.
   - This removes `redis` from `ingest-cli/Cargo.toml` and makes `ingest-cli` a pure gRPC client!
3. **Fix Broken Exit Codes in `ingest-cli/src/main.rs`**:
   - The README documents exit codes `0`, `1`, `2`, `3`, `4`, `130`.
   - However, `commands.rs` erases all errors into `Box<dyn std::error::Error + Send + Sync>` (`commands.rs:13`) and `main.rs:123` always calls `std::process::exit(1)`.
   - **Fix**: Map gRPC `tonic::Code` (`InvalidArgument` -> 2, `Unavailable` -> 3, `Unauthenticated` -> 4) and local `CoreError` to their documented exit codes.
4. **Fix `is_pipe()` Auto-JSON Mode & Unused `Global.config`**:
   - `main.rs:76-81` prints `"Detected piped output, auto-switching to JSON mode"` to stderr when stdout is piped, but never switches output format.
   - `Global.config` (`-c / --config`, `cli.rs:42`) is parsed globally on every command, while `ServerArgs` defines a *second* `--config` flag (`cli.rs:106`). Unify them so `ingest server` uses `global.config`.
   - Either implement `DeleteFile` RPC in `ingest.proto` (deleting from `StorageProvider` + `files_metadata`) or remove the unimplemented `ingest files delete` subcommand.

---

### 2.3 `ingest-server`

1. **Remove Redundant `ffmpeg-next` Dependency**:
   - `ingest-server/Cargo.toml` lists `ffmpeg-next = "8.1.0"`, which is never imported in `ingest-server/src/main.rs`. Remove it from `ingest-server/Cargo.toml`.
2. **Replace Polling Shutdown Loop with `tokio::sync::watch`**:
   - In `ingest-core/src/grpc/server.rs:537-542`, shutdown is bridged to Tonic via a task that sleeps 100ms in a `while !shutdown_flag.load(...)` loop.
   - **Simplification**: Use `tokio::sync::watch::channel(false)` (or `tokio_util::sync::CancellationToken`) inside `Shutdown` so `serve_with_shutdown` and worker loops wake up instantaneously without polling.
3. **Await Worker Drain Before Exiting `serve()`**:
   - In `server.rs:529`, `let _worker_handle = worker.spawn();` is never awaited after `Server::builder()...serve_with_shutdown(...).await?` returns!
   - When SIGINT arrives, Tonic stops accepting requests and `serve()` returns immediately, **dropping the Tokio runtime and killing all in-flight worker tasks before their 30-second `shutdown_grace_secs` drain can run**!
   - **Fix**: Await `worker_handle.await` after `serve_with_shutdown` completes, and only then call `redis.delete_all_running()` and exit.

---

## Part 3: Defined System Architecture (Hexagonal / Ports & Adapters)

To prevent domain logic, persistence queries, and transport concerns from tangling, the workspace will follow a strict **Hexagonal (Ports & Adapters) Architecture**.

### 3.1 Workspace Crate Boundaries

```
┌────────────────────────────────────────────────────────────────────────────┐
│                                 WORKSPACE                                  │
│                                                                            │
│  ┌──────────────────────┐                        ┌──────────────────────┐  │
│  │      ingest-cli      │                        │    ingest-server     │  │
│  │  (Driving Adapter)   │                        │  (Driving Binary)    │  │
│  │                      │                        │                      │  │
│  │ - Clap CLI parsing   │      gRPC (Tonic)      │ - Env & logging init │  │
│  │ - Terminal UI / JSON │ ─────────────────────> │ - Boots gRPC Server  │  │
│  │ - OAuth browser flow │   (No direct Redis/    │   & Worker runtime   │  │
│  │ - Exit code mapping  │    Mongo connection)   │ - Graceful shutdown  │  │
│  └──────────┬───────────┘                        └──────────┬───────────┘  │
│             │                                               │              │
│             └───────────────────┐       ┌───────────────────┘              │
│                                 ▼       ▼                                  │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │                             ingest-core                              │  │
│  │                                                                      │  │
│  │  ┌────────────────────────────────────────────────────────────────┐  │  │
│  │  │ 1. DOMAIN LAYER (`domain/`) — Pure Rust, Zero I/O              │  │  │
│  │  │  - Explicit State Machines: `FileJob`, `ChunkJob`, `Batch`     │  │  │
│  │  │  - Value Objects: `Metadata`, `Manifest`, `ChunkRef`, `Headers`│  │  │
│  │  │  - Compression Plans & Rules (`CompressionPlan`, MIME rules)   │  │  │
│  │  │  - Config Resolution Rules (`AppConfig`, `IngestionConfig`)    │  │  │
│  │  └───────────────────────────────▲────────────────────────────────┘  │  │
│  │                                  │                                   │  │
│  │  ┌───────────────────────────────┴────────────────────────────────┐  │  │
│  │  │ 2. APPLICATION / PORTS LAYER (`app/`)                          │  │  │
│  │  │  - Traits (Ports): `JobRepository`, `QueuePort`,               │  │  │
│  │  │    `StorageProvider`, `SourceDownloader`, `ProgressSink`       │  │  │
│  │  │  - Use Cases / Services:                                       │  │  │
│  │  │    * `EnqueueUseCase` (validate, merge config, persist, queue) │  │  │
│  │  │    * `SchedulerEngine` (dequeue, lease heartbeat, dispatch)    │  │  │
│  │  │    * `FileExecutionPipeline` (preflight, split, dedup, store)  │  │  │
│  │  │    * `ChunkExecutionPipeline` (range fetch, compress, finalize)│  │  │
│  │  │    * `ReassemblyPipeline` (streaming range decompression)      │  │  │
│  │  └───────────────────────────────▲────────────────────────────────┘  │  │
│  │                                  │                                   │  │
│  │  ┌───────────────────────────────┴────────────────────────────────┐  │  │
│  │  │ 3. ADAPTERS LAYER (`adapters/`)                                │  │  │
│  │  │  - Driving: `grpc` (`IngestService` server + proto)            │  │  │
│  │  │  - Driven:                                                     │  │  │
│  │  │    * `mongo` (MongoDB `Database` repository implementation)    │  │  │
│  │  │    * `redis` (Multiplexed sharded queue, delayed ZSET, pubsub) │  │  │
│  │  │    * `storage` (`Local`, `S3`, `GDrive`, `Dropbox` streaming)  │  │  │
│  │  │    * `http` (`wreq` client, OAuth token refresh, S3 presign)   │  │  │
│  │  │    * `codecs` (`image`, `ffmpeg-next`, `flate2`, `zstd`, etc.) │  │  │
│  │  └────────────────────────────────────────────────────────────────┘  │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────┘
```

---

### 3.2 Data Ownership & Single Source of Truth Rules

A major source of bugs in the current system is storing `status`, `retry_count`, and `error` in both MongoDB and Redis without synchronization. The target architecture establishes strict **Data Ownership**:

| Concern | Authoritative Store | Role of Secondary Store |
|---|---|---|
| **Durable Job & Batch State** (`status`, `retry_count`, `error`, `spec`, timestamps) | **MongoDB** (`files_jobs`, `chunks_jobs`, `batches`) | Redis holds **only** ephemeral scheduling primitives (`jobs:pending:{shard}`, `jobs:delayed`, `jobs:running:<id>`) and atomic chunk coordination (`jobs:chunk_tracker:<parent_id>`). |
| **Deduplication & File Catalog** | **MongoDB** (`files_metadata`) | Written **only** after storage upload succeeds (or via two-phase reservation with TTL cleanup on failure so failed uploads never poison future dedup checks). |
| **Priority Queue & Delayed Backoff** | **Redis** (`jobs:pending:{shard}`, `jobs:delayed`) | `retry_job` pushes to `jobs:delayed` with score = `retry_at_ms`; `promote_due_delayed` atomically moves ready jobs via Lua script to `jobs:pending:{shard}`. |
| **Active Worker Leases** | **Redis** (`jobs:running:<id>`) | Renewed every 10s by `HeartbeatSupervisor`. Cleared on completion, failure, or **after** graceful shutdown drain finishes. |
| **Real-time Progress Events** | **Redis Pub/Sub** (`jobs:progress:<batch_id>` / `jobs:progress:<job_id>`) | Exposed to `ingest-cli` via gRPC `WatchBatch` streaming RPC. |

---

### 3.3 Explicit Domain State Machines (Target Design)

All state transitions will be enforced in `ingest-core/src/domain/state.rs` through validated transition methods on `FileJob` and `ChunkJob`:

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
```

#### Validated Transitions Table
| Current State | Event / Trigger | Next State | Side Effects (Coordinated via Repository/Queue Port) |
|---|---|---|---|
| `Pending` | `Dequeue(worker_id)` | `Running` | Set Mongo `status = "running"`, `worker_id`, `started_at`; create Redis lease `jobs:running:<id>` |
| `Pending` | `Cancel` | `Cancelled` | Set Mongo `status = "cancelled"`; `ZREM` from `jobs:pending:{shard}` & `jobs:delayed` |
| `Running` | `SpawnChunks(chunks)` | `AwaitingChunks` | Save `ChunkJob`s to Mongo; init Redis `jobs:chunk_tracker:<id>`; enqueue chunks to `jobs:pending:{shard}`; **release parent running lease** (`DEL jobs:running:<id>`) |
| `Running` | `Complete(metadata)` | `Completed` | Upsert `files_metadata`; set Mongo `status = "completed"`, `file_hash`, `finished_at`; `DEL jobs:running:<id>` |
| `Running` | `SkipDuplicate(hash)` | `Completed` | Increment `duplicate_reference_count`; set Mongo `status = "completed"`, `file_hash`; `DEL jobs:running:<id>` |
| `Running` | `TransientError` (`retry_count < max`) | `Retrying` | Increment `retry_count`; compute `retry_after`; set Mongo `status = "retrying"`; `ZADD jobs:delayed`; `DEL jobs:running:<id>` |
| `Running` | `FatalError` or `retry_count >= max` | `Failed` | Set Mongo `status = "failed"`, `error`, `failed_at`; `DEL jobs:running:<id>` |
| `Retrying` | `BackoffElapsed` | `Pending` | Lua script pops from `jobs:delayed` and `ZADD`s to `jobs:pending:{shard}`; Mongo updates to `Running` on next dequeue |
| `Retrying` | `Cancel` | `Cancelled` | Set Mongo `status = "cancelled"`; `ZREM` from `jobs:delayed` |
| `AwaitingChunks` | `LastChunkCompleted` | `Completed` | Assemble `Manifest`, compute Merkle root, upsert `files_metadata`, mark parent `Completed`, cleanup Redis tracker keys |
| `AwaitingChunks` | `ChunkFailedPermanently` | `Failed` | Cancel remaining pending chunks for parent; mark parent `Failed`; cleanup Redis tracker keys |
| `Failed` | `ManualRetry` | `Pending` | Reset `retry_count = 0`, `error = None`, `status = "pending"` in Mongo; `ZADD jobs:pending:{shard}` directly |

---

## Part 4: Phased Implementation Plan

### Phase 1: Domain State Machine & Error Unification (`ingest-core`)
1. **Unify `JobState` (`ingest-core/src/domain/status.rs` & `job/status.rs`)**:
   - Consolidate `domain::JobStatus` and `job::JobStatus` into a single `JobState` enum (`Pending`, `Running`, `AwaitingChunks`, `Retrying`, `Completed`, `Failed`, `Cancelled`) that serializes as a flat lowercase string in both MongoDB and Redis.
   - Move `started_at`, `finished_at`, `retry_after`, and `worker_id` onto `FileJob` and `ChunkJob` as optional struct fields alongside existing `retry_count`, `error`, and `updated_at`.
   - Fix `MongoService::list_jobs` filter query to match `doc! { "status": status.as_str() }` instead of broken `status.<variant>: { $exists: true }`.
2. **Fix State Machine Transitions**:
   - **Cancellation**: Change `MongoService::cancel_job` and `cancel_batch_jobs` from `delete_one`/`delete_many` to `update_one`/`update_many` setting `status = "cancelled"` (matching `Pending` or `Retrying`).
   - **Manual Retry (`RetryJob` RPC)**: In `grpc/server.rs`, call `redis.enqueue_file_job(&job, shard_count)` (after resetting `retry_count = 0` in Mongo and Redis) instead of `redis.retry_job(...)`.
   - **Delayed Retry Queue**: Fix `RedisService::retry_job` to insert into `jobs:delayed` with encoded `(retry_after_ts, shard)` score so `promote_due_delayed` actually enforces `backoff_secs`.
   - **Parent `AwaitingChunks` State**: Transition parent `FileJob` to `AwaitingChunks` and delete `jobs:running:<parent_id>` when chunks are spawned so crash recovery never re-runs a parent that already spawned chunks.
   - **Bounded Context-Build Requeue**: Increment `retry_count` (or a dedicated `context_retries` counter) in `requeue_chunk_for_retry` so missing Mongo chunk docs cannot loop infinitely.
   - **Fix Orphaned Chunk Shard Routing**: In `recover_orphaned_jobs`, read `parent_job_id` for chunks so `compute_shard` routes recovered chunks to their parent's shard.
   - **Fix Deduplication Placeholder Poisoning**: Replace the premature `$setOnInsert` placeholder in `upsert_file_metadata` with a pre-download/post-hash check (`get_file_metadata`), performing the atomic upsert + `$inc: { duplicate_reference_count: 1 }` inside `complete_job` *after* compression and upload succeed.
   - **Derive `Batch` Status**: Compute `Batch.status` dynamically in `get_batch_status` from the statuses of its child jobs (`Pending`, `Running`, `Completed`, `Failed`, `Cancelled`).
3. **Unify Errors (`ingest-core/src/error.rs`)**:
   - Merge `AppError` and `ToolError` into a single `CoreError` with `.exit_code()` and `From<CoreError> for tonic::Status`.
   - Unify `JobError` and `JobErrorOutcome` so `execute()` returns `JobOutcome` directly.

### Phase 2: Infrastructure & Hot-Path Optimizations (`ingest-core`)
1. **Remove `bb8` / `bb8-mongodb` Double Pooling**:
   - Use `mongodb::Client` and `mongodb::Database` directly in `MongoService` with `client_options.min_pool_size` and `max_pool_size`.
   - Reuse `self.services.db` and `self.services.redis` in `IngestServer::enqueue` (`bootstrap::enqueue`) instead of creating new connections and re-running `create_index` on every RPC call.
2. **Share Multiplexed Redis Connection & Pipeline Commands**:
   - Store a shared `MultiplexedConnection` in `RedisService` instead of opening a new connection per method call.
   - Pipeline `enqueue_file_job`, `enqueue_chunk_job`, `dequeue_job`, `retry_job`, and `complete_job`.
   - Replace `live_chunk_count` ($O(N)$ `SCAN` over `jobs:state:*`) and dead `jobs:chunks:*` (`KEYS`) with an $O(1)$ per-parent hash `jobs:chunk_tracker:<parent_id>`.
3. **True Streaming Downloads & Shared HTTP Client**:
   - Share `Services.http` (`Arc<wreq::Client>`) with `ProviderCache`, `GDriveProvider`, `DropboxProvider`, `OAuthTokenProvider`, and `preflight_url`.
   - Replace full-file in-memory buffering (`response.bytes().await`) in `S3Provider::download`, `GDriveProvider::download`, `DropboxProvider::download`, and `assemble.rs` with `tokio_util::io::StreamReader`.

### Phase 3: Server Lifecycle & Shutdown Correctness (`ingest-server` & `ingest-core::grpc`)
1. **Graceful Shutdown Sequencing**:
   - Replace the 100ms polling task in `grpc/server.rs` with `tokio::sync::watch`.
   - Do **not** call `redis.delete_all_running()` immediately in the SIGINT handler; instead, signal shutdown, wait for Tonic and `worker_handle.await` (which drains the `JoinSet` up to `shutdown_grace_secs`), and then delete any remaining running leases for aborted tasks.
2. **Clean Up `ingest-server/Cargo.toml`**:
   - Remove unused `ffmpeg-next` dependency from `ingest-server/Cargo.toml`.

### Phase 4: CLI Simplification & Pure gRPC Client (`ingest-cli`)
1. **Add `WatchBatch` Server-Streaming RPC**:
   - Add `rpc WatchBatch(GetBatchStatusRequest) returns (stream ProgressEvent)` to `ingest.proto`.
   - Implement race-free subscribe-then-check inside `IngestServer::watch_batch`.
   - Update `ingest-cli` `follow_batch` to stream from `client.watch_batch(...)`, removing `redis` and `ffmpeg-next` from `ingest-cli/Cargo.toml`.
2. **CLI UX & Exit Code Fixes**:
   - Preserve exit codes (`0`, `1`, `2`, `3`, `4`, `130`) in `ingest-cli/src/main.rs`.
   - Wire `is_pipe()` to actually switch output formatting to JSON when stdout is not a TTY.
   - Unify `--config` flag between `Global` and `ServerArgs`.
   - Implement `DeleteFile` RPC (or remove the stub `ingest files delete` subcommand).

---

## Verification & Testing Strategy

Every phase can be verified incrementally using the existing test suite:
1. `cargo test -p ingest-core --lib` — fast unit test verification for domain state transitions, config resolution, compression plans, and reassembly.
2. `cargo test -p ingest-core` — full integration suite via `testcontainers` (`chunk_e2e_test`, `chunk_finalize_test`, `download_file_test`, `redis_shard_test`, `run_integration_test`).
3. New unit & integration tests to add during implementation:
   - State transition invariant tests (`Pending -> Running -> Retrying -> Pending -> Completed`, `Pending -> Cancelled`, `Failed -> ManualRetry -> Pending`).
   - Delayed retry backoff timing test verifying `jobs:delayed` promotion.
   - Deduplication recovery test verifying that a failed upload does not leave a poisoned placeholder in `files_metadata`.
   - `Batch` status derivation test verifying transitions to `Completed` / `Failed` / `Cancelled`.
   - Graceful shutdown drain test verifying leases are held until tasks finish draining.
