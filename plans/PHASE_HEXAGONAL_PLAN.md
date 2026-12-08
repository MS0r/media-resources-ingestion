# Phase-Based Hexagonal Refactoring Plan (`ingest-core`)

## Goal

Reorganize `ingest-core` from flat technical folders (`handlers/`, `services/`, `providers/`, `job/`, `domain/`, `config/`, `auth/`, `compression/`, `grpc/`, `worker/`) into a **Vertical-Slice (Processing-Phase) Hexagonal Architecture**:

- **Top-level folders = Processing Phases** following the media ingestion lifecycle (`intake` → `acquisition` → `compression` → `storage` → `scheduling` → `delivery`), plus a small `shared/` kernel for truly cross-cutting types and connection handles.
- **Inside every phase = `domain/`, `app/`, `adapters/`**:
  - `domain/` — Pure Rust entities, value objects, enums, state rules, and pure functions (zero I/O, no Redis/Mongo/HTTP/FFmpeg).
  - `app/` — Use cases, pipelines, orchestration, and **port traits** (interfaces the phase needs from external systems).
  - `adapters/` — Concrete I/O implementations of those ports (MongoDB, Redis, `wreq`, `ffmpeg-next`, `image`, S3/GDrive/Dropbox/Local, Tonic gRPC, YAML/TOML/FS).

> **Pre-flight recommendation**: Your branch `refactor/architecture_states` currently has ~40 uncommitted modified files from the `plans/PLAN.md` implementation. Commit those changes first before starting this structural refactor so the git history cleanly separates behavioral fixes from file moves and module restructuring.

---

## Target Architecture & Dependency Rules

### Processing Phases & DAG

Dependencies flow strictly downward (no cycles between phases), and strictly inward inside each phase (`adapters → app → domain`):

```mermaid
flowchart TD
    delivery["6. delivery (Reassembly & gRPC API)"]
    scheduling["5. scheduling (Worker, Queue, Leases, Execution)"]
    intake["1. intake (Config, Validation & Enqueue)"]
    acquisition["2. acquisition (Source Auth & HTTP Download)"]
    compression["3. compression (Plans & Media Codecs)"]
    storage["4. storage (Dedup, Providers & Catalog)"]
    shared["shared (Kernel Types & Infra Handles)"]

    delivery --> intake
    delivery --> scheduling
    delivery --> compression
    delivery --> storage
    delivery --> shared

    scheduling --> intake
    scheduling --> acquisition
    scheduling --> compression
    scheduling --> storage
    scheduling --> shared

    intake --> acquisition
    intake --> compression
    intake --> storage
    intake --> shared

    acquisition --> shared
    compression --> shared
    storage --> shared
```

### Internal Rule per Phase

```text
<phase>/
├── mod.rs          # Public surface of the phase (re-exports)
├── domain/         # Pure types, value objects, invariants, pure logic (depends only on shared::domain)
├── app/            # Use cases + port traits (depends on self::domain + upstream phase domain/app)
└── adapters/       # Concrete I/O impls (depends on self::app + self::domain + shared::adapters)
```

---

## Complete Directory Layout

```text
ingest-core/src/
├── lib.rs                        # Public API re-exports (stable for ingest-cli & ingest-server)
│
├── shared/                       # Cross-cutting kernel & shared connection handles
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── error.rs              # CoreError (ToolError alias), JobError, JobErrorOutcome
│   │   ├── state.rs              # JobState (JobStatus alias), JobStatusFilter
│   │   ├── headers.rs            # Headers value object
│   │   └── progress.rs           # ProgressEvent, ProgressStatus
│   ├── app/
│   │   ├── mod.rs
│   │   └── services.rs           # Services composition root (wires phase adapters together)
│   └── adapters/
│       ├── mod.rs
│       ├── mongo.rs              # MongoConnection (Database handle, pool config, index bootstrap)
│       ├── redis.rs              # RedisConnection (shared MultiplexedConnection, retry helper, flush_db)
│       └── http.rs               # Shared wreq::Client builder
│
├── intake/                       # Phase 1: Configuration, Validation & Enqueue
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── config.rs             # AppConfig, RunConfig, TomlRawConfig, IngestionConfig, OutputFormat
│   │   ├── batch.rs              # Batch entity
│   │   └── file_job.rs           # FileJob, FileJobSpec
│   ├── app/
│   │   ├── mod.rs
│   │   ├── ports.rs              # IntakeJobRepo, IntakeQueue, UrlPreflighter traits
│   │   └── enqueue.rs            # enqueue() use case (config merge, validate, persist, queue)
│   └── adapters/
│       ├── mod.rs
│       ├── yaml_loader.rs        # YAML file loading & deserialization (from config/ingest_yaml.rs)
│       ├── toml_loader.rs        # TOML file loading (from config/toml.rs)
│       ├── mongo_repo.rs         # MongoIntakeRepo (save_batch, save_file_job, get_batch, derive_batch_status)
│       └── redis_queue.rs        # RedisIntakeQueue (enqueue_batch, enqueue_file_job)
│
├── acquisition/                  # Phase 2: Source Auth & Downloading
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── source_auth.rs        # SourceAuth, ResolvedSourceAuth, AuthResolutionError
│   │   └── download.rs           # DownloadSpec, PreflightInfo, RangeSpec
│   ├── app/
│   │   ├── mod.rs
│   │   ├── ports.rs              # AuthProvider, SourceDownloader traits
│   │   ├── auth_registry.rs      # AuthProviderRegistry, resolve_source_auth()
│   │   └── download_service.rs   # Download orchestration (single file, chunk range, preflight)
│   └── adapters/
│       ├── mod.rs
│       ├── oauth.rs              # OAuthTokenProvider (from auth/oauth.rs)
│       ├── device_auth.rs        # OAuth device flow & ~/.ingest/auth.toml (from auth/device_auth.rs)
│       ├── static_provider.rs    # StaticTokenProvider (from auth/static_provider.rs)
│       └── wreq_downloader.rs    # wreq HTTP streaming downloader + SHA-256 hashing (from handlers/jobs/download.rs)
│
├── compression/                  # Phase 3: Media Planning, Compression & Decompression
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── plan.rs               # CompressionPlan, MIME rules, default_chunk_compression
│   │   ├── image.rs              # ImageCompressionStrategy
│   │   ├── video.rs              # VideoCompressionStrategy
│   │   └── generic.rs            # GenericCompressionStrategy
│   ├── app/
│   │   ├── mod.rs
│   │   ├── ports.rs              # MediaCompressor, StreamDecompressor traits
│   │   └── service.rs            # Strategy dispatch, timeout & size-fallback orchestration
│   └── adapters/
│       ├── mod.rs
│       ├── image_codec.rs        # `image` crate adapter (split from handlers/jobs/compression.rs)
│       ├── video_codec.rs        # `ffmpeg-next` adapter (split from handlers/jobs/compression.rs)
│       └── generic_codec.rs      # gzip/zstd/zip/7z + decompress_generic_reader (split from compression.rs)
│
├── storage/                      # Phase 4: Deduplication, Storage Providers & Metadata Catalog
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── provider.rs           # Provider enum (Local, Gdrive, Dropbox, S3)
│   │   └── metadata.rs           # Metadata, Manifest, ChunkRef, Merkle-root helpers
│   ├── app/
│   │   ├── mod.rs
│   │   ├── ports.rs              # StorageProvider, MetadataCatalog traits
│   │   └── provider_cache.rs     # ProviderCache (resolves Provider -> Arc<dyn StorageProvider>)
│   └── adapters/
│       ├── mod.rs
│       ├── local.rs              # LocalStorage adapter (from storage.rs)
│       ├── s3.rs                 # S3Provider streaming adapter (from providers/s3.rs)
│       ├── gdrive.rs             # GDriveProvider streaming adapter (from providers/gdrive.rs)
│       ├── dropbox.rs            # DropboxProvider streaming adapter (from providers/dropbox.rs)
│       └── mongo_catalog.rs      # MongoMetadataCatalog (complete_job, get/list/find_materialised_file, file_exists)
│
├── scheduling/                   # Phase 5: Worker, Sharded Queue, Leases, Recovery & Job Execution
│   ├── mod.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── chunk_job.rs          # ChunkJob, ChunkJobSpec
│   │   ├── outcome.rs            # JobOutcome, JobEffect, JobKind
│   │   └── sharding.rs           # compute_shard, shard_key, derive_worker_id
│   ├── app/
│   │   ├── mod.rs
│   │   ├── ports.rs              # JobQueuePort, LeasePort, ChunkTrackerPort, JobStateRepo, ProgressSink
│   │   ├── worker.rs             # Worker lifecycle (recover orphans -> scheduler_loop)
│   │   ├── shutdown.rs           # Shutdown (SIGINT + tokio::sync::watch)
│   │   ├── heartbeat.rs          # HeartbeatSupervisor (10s lease renewal)
│   │   ├── scheduler.rs          # scheduler_loop (dequeue, dispatch, retry, chunk finalize)
│   │   ├── context_builder.rs    # build_file_context, build_chunk_context (from services/builder.rs)
│   │   ├── execute_file.rs       # FileJob pipeline: preflight -> split OR download -> dedup -> compress -> upload
│   │   └── execute_chunk.rs      # ChunkJob pipeline: range download -> compress -> upload
│   └── adapters/
│       ├── mod.rs
│       ├── redis_scheduler.rs    # Sharded BZPOPMAX, delayed ZSET, leases, chunk_tracker, progress pub/sub
│       └── mongo_jobs.rs         # FileJob & ChunkJob state transitions, cancel, retry, list
│
└── delivery/                     # Phase 6: Streaming Reassembly & gRPC API
    ├── mod.rs
    ├── domain/
    │   ├── mod.rs
    │   └── reassembly.rs         # StreamHeader, ByteRange, AssembledFrame
    ├── app/
    │   ├── mod.rs
    │   └── reassemble.rs         # Streaming single & chunked file reassembly (from handlers/assemble.rs)
    └── adapters/
        ├── mod.rs
        └── grpc/
            ├── mod.rs            # proto include + serve() export
            └── server.rs         # IngestServer (Tonic RPCs + WatchBatch + DownloadFile + serve())
```

---

## File-by-File Migration Map

Every existing file in `ingest-core/src/` maps cleanly to the new layout:

| Current Path | Target Path | Notes |
|---|---|---|
| `error.rs` | `shared/domain/error.rs` | Pure error types & exit codes |
| `domain/status.rs`, `job/status.rs` | `shared/domain/state.rs` | Merge `job/status.rs` re-export |
| `domain/headers.rs` | `shared/domain/headers.rs` | Pure value object |
| `domain/progress.rs` | `shared/domain/progress.rs` | Pure event model |
| `models.rs` | *(deleted)* | Re-exports moved to `lib.rs` (compat alias kept if needed) |
| `config/app.rs`, `config/run.rs` | `intake/domain/config.rs` | Config structs & merge rules |
| `config/ingest_yaml.rs` | `intake/domain/config.rs` + `intake/adapters/yaml_loader.rs` | Split pure types from FS/YAML I/O |
| `config/toml.rs` | `intake/domain/config.rs` + `intake/adapters/toml_loader.rs` | Split pure types from FS/TOML I/O |
| `job/batch.rs` | `intake/domain/batch.rs` | Pure entity |
| `job/file.rs` | `intake/domain/file_job.rs` | Pure entity |
| `bootstrap.rs` | `intake/app/enqueue.rs` | Uses `IntakeJobRepo` & `IntakeQueue` ports |
| `domain/source_auth.rs` | `acquisition/domain/source_auth.rs` | Pure auth enums |
| `auth/mod.rs` | `acquisition/app/ports.rs` + `acquisition/app/auth_registry.rs` | `AuthProvider` trait & registry |
| `auth/oauth.rs` | `acquisition/adapters/oauth.rs` | OAuth2 refresh adapter |
| `auth/device_auth.rs` | `acquisition/adapters/device_auth.rs` | Device flow + `~/.ingest/auth.toml` |
| `auth/static_provider.rs` | `acquisition/adapters/static_provider.rs` | Static bearer adapter |
| `handlers/jobs/download.rs` | `acquisition/app/download_service.rs` + `acquisition/adapters/wreq_downloader.rs` | Split orchestration from `wreq` HTTP I/O |
| `compression/plan.rs` | `compression/domain/plan.rs` | Pure planning rules |
| `compression/image.rs` | `compression/domain/image.rs` | Pure strategy enum |
| `compression/video.rs` | `compression/domain/video.rs` | Pure strategy enum |
| `compression/generic.rs` | `compression/domain/generic.rs` | Pure strategy enum |
| `handlers/jobs/compression.rs` (1,861 LOC) | `compression/app/service.rs` + `compression/adapters/{image,video,generic}_codec.rs` | Breaks up the largest file in the repo |
| `domain/metadata.rs` | `storage/domain/metadata.rs` | `Metadata`, `Manifest`, `ChunkRef` |
| `storage.rs` | `storage/domain/provider.rs` + `storage/app/{ports,provider_cache}.rs` + `storage/adapters/local.rs` | Separates trait, cache, and local FS adapter |
| `providers/s3.rs` | `storage/adapters/s3.rs` | S3 streaming adapter |
| `providers/gdrive.rs` | `storage/adapters/gdrive.rs` | GDrive streaming adapter |
| `providers/dropbox.rs` | `storage/adapters/dropbox.rs` | Dropbox streaming adapter |
| `job/chunk.rs` | `scheduling/domain/chunk_job.rs` | Pure entity |
| `job/job_outcome.rs` | `scheduling/domain/outcome.rs` | `JobOutcome`, `JobEffect` |
| `handlers/jobs/mod.rs` | `scheduling/domain/outcome.rs` + `scheduling/app/execute_*.rs` | `JobKind` & job dispatch |
| `handlers/jobs/execute.rs`, `handle.rs` | `scheduling/app/execute_file.rs` + `scheduling/app/execute_chunk.rs` | Splits file vs chunk execution pipelines |
| `handlers/scheduler.rs` | `scheduling/app/scheduler.rs` | Scheduler loop & chunk finalization |
| `worker/worker.rs` | `scheduling/app/worker.rs` | Worker bootstrap & loop |
| `worker/shutdown.rs` | `scheduling/app/shutdown.rs` | Signal & `watch` channel |
| `services/heartbeat.rs` | `scheduling/app/heartbeat.rs` | Lease renewal supervisor |
| `services/builder.rs` | `scheduling/app/context_builder.rs` + `shared/app/services.rs` | Separates composition root from context builders |
| `services/mongo.rs` (638 LOC) | `shared/adapters/mongo.rs` + `{intake,scheduling,storage}/adapters/mongo_*.rs` | Connection handle shared; queries split by phase |
| `services/redis.rs` (946 LOC) | `shared/adapters/redis.rs` + `scheduling/domain/sharding.rs` + `{intake,scheduling}/adapters/redis_*.rs` | Connection handle shared; queue/tracker split by phase |
| `handlers/assemble.rs` | `delivery/domain/reassembly.rs` + `delivery/app/reassemble.rs` | Streaming reassembly |
| `grpc/mod.rs`, `grpc/server.rs` | `delivery/adapters/grpc/{mod,server}.rs` | Driving gRPC adapter |

---

## Public API & Compatibility Strategy

External crates (`ingest-cli`, `ingest-server`) and integration tests (`ingest-core/tests/*.rs`) currently import:
- Top-level re-exports from `ingest_core::*` (`enqueue`, `RunConfig`, `TomlRawConfig`, `JobState`, `CoreError`, `ToolError`, `AppConfig`, `OutputFormat`, `MongoService`, `Provider`, `Shutdown`, `Worker`, `Metadata`, `Manifest`, `ChunkRef`, etc.)
- `ingest_core::grpc::{proto, serve}` (used by `ingest-cli` and `ingest-server`)
- `ingest_core::auth::*` (used by `ingest-cli/src/auth_commands.rs`)

**Strategy**:
1. Keep all top-level re-exports in `ingest-core/src/lib.rs` stable.
2. Re-export `pub use delivery::adapters::grpc;` (and `pub use acquisition::adapters::device_auth as ...` or update `ingest-cli/src/auth_commands.rs`) so `ingest-cli` and `ingest-server` continue compiling cleanly.
3. During the migration, keep a thin `MongoService` / `RedisService` facade (delegating to the split phase adapters) so `ingest-core/tests/*.rs` stay green at every step, then update test imports cleanly in Step 8.

---

## Incremental Execution Plan (Always-Green Steps)

Each step leaves the workspace compiling and unit tests passing (`cargo check --workspace && cargo test -p ingest-core --lib`):

1. **Step 1 — Create `shared/` kernel & infra handles**
   - Move `error.rs`, `domain/{status,headers,progress}.rs` into `shared/domain/`.
   - Extract `MongoConnection` and `RedisConnection` into `shared/adapters/{mongo,redis}.rs` and `shared/adapters/http.rs`.
   - Keep re-exports in old paths temporarily so nothing breaks.
2. **Step 2 — Extract `compression/` phase (`domain`, `app`, `adapters`)**
   - Move `compression/{plan,image,video,generic}.rs` into `compression/domain/`.
   - Split the 1,861-line `handlers/jobs/compression.rs` into `compression/app/service.rs` + `compression/adapters/{image_codec,video_codec,generic_codec}.rs`.
   - Verify all compression unit tests pass.
3. **Step 3 — Extract `acquisition/` phase (`domain`, `app`, `adapters`)**
   - Move `domain/source_auth.rs` → `acquisition/domain/source_auth.rs`.
   - Move `auth/{oauth,device_auth,static_provider}.rs` → `acquisition/adapters/`.
   - Move `AuthProvider` / `AuthProviderRegistry` → `acquisition/app/`.
   - Move `handlers/jobs/download.rs` → `acquisition/app/download_service.rs` + `acquisition/adapters/wreq_downloader.rs`.
4. **Step 4 — Extract `storage/` phase (`domain`, `app`, `adapters`)**
   - Move `domain/metadata.rs` → `storage/domain/metadata.rs`, `Provider` → `storage/domain/provider.rs`.
   - Move `StorageProvider` trait + `ProviderCache` → `storage/app/`.
   - Move `LocalStorage` and `providers/{s3,gdrive,dropbox}.rs` → `storage/adapters/`.
   - Extract metadata catalog queries from `services/mongo.rs` → `storage/adapters/mongo_catalog.rs`.
5. **Step 5 — Extract `intake/` phase (`domain`, `app`, `adapters`)**
   - Move `config/*`, `job/batch.rs`, `job/file.rs` → `intake/domain/` + `intake/adapters/{yaml_loader,toml_loader}.rs`.
   - Move `bootstrap.rs` → `intake/app/enqueue.rs` with `IntakeJobRepo` / `IntakeQueue` ports.
   - Extract batch/file-job enqueue methods into `intake/adapters/{mongo_repo,redis_queue}.rs`.
6. **Step 6 — Extract `scheduling/` phase (`domain`, `app`, `adapters`)**
   - Move `job/chunk.rs`, `job/job_outcome.rs`, `JobKind`, and shard math (`compute_shard`, `shard_key`) → `scheduling/domain/`.
   - Move `worker/*`, `services/heartbeat.rs`, `handlers/scheduler.rs`, `services/builder.rs`, and `handlers/jobs/{execute,handle}.rs` → `scheduling/app/`.
   - Move remaining job-state & queue/lease/tracker methods from `services/{mongo,redis}.rs` → `scheduling/adapters/{mongo_jobs,redis_scheduler}.rs`.
   - Wire `shared/app/services.rs` composition root.
7. **Step 7 — Extract `delivery/` phase (`domain`, `app`, `adapters`)**
   - Move `handlers/assemble.rs` → `delivery/domain/reassembly.rs` + `delivery/app/reassemble.rs`.
   - Move `grpc/{mod,server}.rs` → `delivery/adapters/grpc/`.
8. **Step 8 — Cleanup, Update Imports & Docs**
   - Remove empty legacy directories (`auth/`, `config/`, `domain/`, `grpc/`, `handlers/`, `job/`, `providers/`, `services/`, `worker/`, `models.rs`, `bootstrap.rs`, `storage.rs`, `error.rs`).
   - Update imports in `ingest-cli`, `ingest-server`, and `ingest-core/tests/*.rs` to use the clean public API.
   - Update `AGENTS.md` file path references to match the new layout.

---

## Verification Plan

After each step:
```bash
cargo fmt --check
cargo check --workspace
cargo test -p ingest-core --lib
```

After Step 8 (full verification):
```bash
cargo test -p ingest-core          # Full integration suite (testcontainers Mongo + Redis)
cargo build --workspace            # Verifies ingest-cli, ingest-server, ingest-core all build cleanly
```
