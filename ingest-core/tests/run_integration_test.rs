mod common;

use std::io::Write;
use std::path::PathBuf;

use chrono::Utc;
use common::Infra;
use ingest_core::OutputFormat;
use ingest_core::config::RunConfig;
use ingest_core::domain::JobState;
use ingest_core::enqueue;
use ingest_core::job::{Batch, FileJob, FileJobSpec, JobStatus};
use ingest_core::models::Metadata;
use ingest_core::models::load_config;
use ingest_core::storage::Provider;
use ingest_core::{AppConfig, MongoService, TomlRawConfig, ToolError};
use url::Url;

const TOML_TEST: &str = r#"
[scheduler]
file_workers = 2
chunk_workers = 4
max_pending_jobs = 100
max_per_host = 2
[compression]
threshold_mb = 512
quality = 95
[storage]
default_provider = "local"
default_path = "/tmp/ingest-inttest"
chunk_size = "128MB"
temp_dir = "/tmp/ingest-inttest"
"#;

fn setup_toml() -> TomlRawConfig {
    toml::from_str(TOML_TEST).expect("invalid test TOML")
}

fn temp_dir() -> PathBuf {
    std::env::temp_dir().join(uuid::Uuid::new_v4().to_string())
}

fn write_test_yaml(resources: &str) -> (PathBuf, PathBuf) {
    let dir = temp_dir();
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("test-ingest.yaml");
    let content = format!("resources:\n{}", resources);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(content.as_bytes()).unwrap();
    f.flush().unwrap();
    (dir, path)
}

fn build_app_config(
    yaml_path: PathBuf,
    no_follow: bool,
    dry_run: bool,
    infra: &Infra,
) -> (AppConfig, PathBuf) {
    let toml = setup_toml();
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let args = RunConfig {
        yaml_path: yaml_path.clone(),
        dry_run,
        priority: None,
        workers: None,
        follow: !no_follow,
        no_follow,
        output: OutputFormat::Json,
    };
    let cfg = AppConfig::from_sources(
        &yaml_config,
        toml,
        args,
        infra.redis_uri.clone(),
        infra.mongo_uri.clone(),
    );
    (cfg, yaml_path)
}

fn build_app_config_full(
    yaml_path: PathBuf,
    args: RunConfig,
    infra: &Infra,
) -> (AppConfig, PathBuf) {
    let toml = setup_toml();
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let cfg = AppConfig::from_sources(
        &yaml_config,
        toml,
        args,
        infra.redis_uri.clone(),
        infra.mongo_uri.clone(),
    );
    (cfg, yaml_path)
}

async fn count_jobs(mongo: &MongoService) -> usize {
    mongo.list_jobs(None, 10000).await.unwrap_or_default().len()
}

#[tokio::test]
async fn run_no_follow_creates_batch_and_jobs() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml(
        r#"  - url: https://example.com/img1.png
    name: img1
    dest:
      path: /tmp/ingest-inttest
  - url: https://example.com/img2.png
    name: img2
    dest:
      path: /tmp/ingest-inttest
"#,
    );

    let mongo = MongoService::new(&infra.mongo_uri, 1, 16)
        .await
        .expect("connect to MongoDB");
    let before = count_jobs(&mongo).await;

    let (config, yaml_path) = build_app_config(yaml_path, true, false, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let resources = yaml_config.resources;
    enqueue(&config, &resources)
        .await
        .expect("enqueue should succeed");

    let after = count_jobs(&mongo).await;
    assert_eq!(after, before + 2, "expected 2 new file jobs in MongoDB");
}

#[tokio::test]
async fn run_empty_yaml_is_accepted() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml("");

    let (config, yaml_path) = build_app_config(yaml_path, true, false, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    enqueue(&config, &yaml_config.resources)
        .await
        .expect("empty yaml should succeed");
}

#[tokio::test]
async fn run_duplicate_urls_rejected() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml(
        r#"  - url: https://example.com/dup.png
    name: dup1
    dest:
      path: /tmp/ingest-inttest
  - url: https://example.com/dup.png
    name: dup2
    dest:
      path: /tmp/ingest-inttest
"#,
    );

    let (config, yaml_path) = build_app_config(yaml_path, true, false, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let err = enqueue(&config, &yaml_config.resources).await.unwrap_err();

    assert!(matches!(err, ToolError::ValidationError(_)));
}

#[tokio::test]
async fn run_dry_run_local_file() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml(
        r#"  - url: file:///etc/hosts
    name: hosts
"#,
    );

    let args = RunConfig {
        yaml_path: yaml_path.clone(),
        dry_run: true,
        priority: None,
        workers: None,
        follow: false,
        no_follow: false,
        output: OutputFormat::Json,
    };
    let (config, yaml_path) = build_app_config_full(yaml_path, args, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    enqueue(&config, &yaml_config.resources)
        .await
        .expect("dry-run with existing file should succeed");
}

#[tokio::test]
async fn run_dry_run_missing_file_fails() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml(
        r#"  - url: file:///tmp/nonexistent-test-file-ingest-12345
    name: missing
"#,
    );

    let args = RunConfig {
        yaml_path: yaml_path.clone(),
        dry_run: true,
        priority: None,
        workers: None,
        follow: false,
        no_follow: false,
        output: OutputFormat::Json,
    };
    let (config, yaml_path) = build_app_config_full(yaml_path, args, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let err = enqueue(&config, &yaml_config.resources).await.unwrap_err();
    assert!(matches!(err, ToolError::ValidationError(_)));
}

#[tokio::test]
async fn run_dry_run_invalid_scheme_fails() {
    let infra = common::infra().await;
    let (_dir, yaml_path) = write_test_yaml(
        r#"  - url: "gopher://example.com/resource"
    name: badscheme
"#,
    );

    let args = RunConfig {
        yaml_path: yaml_path.clone(),
        dry_run: true,
        priority: None,
        workers: None,
        follow: false,
        no_follow: false,
        output: OutputFormat::Json,
    };
    let (config, yaml_path) = build_app_config_full(yaml_path, args, &infra);
    let yaml_config = load_config(&yaml_path).expect("load test YAML");
    let err = enqueue(&config, &yaml_config.resources).await.unwrap_err();
    assert!(matches!(err, ToolError::ValidationError(_)));
}

fn sample_file_job(id: &str, batch_id: &str, status: JobStatus) -> FileJob {
    let now = Utc::now();
    FileJob {
        _id: id.to_string(),
        batch_id: batch_id.to_string(),
        spec: FileJobSpec {
            id: id.to_string(),
            url: Url::parse("https://example.com/file.bin").unwrap(),
            name: None,
            dest: None,
            config: None,
        },
        priority: 0,
        status,
        retry_count: 0,
        created_at: now,
        updated_at: now,
        file_hash: None,
        error: None,
        worker_id: None,
        started_at: None,
        finished_at: None,
        retry_after: None,
        chunk_size: None,
    }
}

/// Batch status must be derived from child jobs, not the batch's stored
/// (never-updated) status field.
#[tokio::test]
async fn batch_status_is_derived_from_child_jobs() {
    let infra = common::infra().await;
    let mongo = MongoService::new(&infra.mongo_uri, 1, 16)
        .await
        .expect("mongo connect");

    let batch_id = uuid::Uuid::new_v4().to_string();
    let j1 = format!("job-a-{batch_id}");
    let j2 = format!("job-b-{batch_id}");
    let batch = Batch {
        _id: batch_id.clone(),
        created_at: Utc::now(),
        yaml_path: PathBuf::from("test.yaml"),
        status: JobStatus::Pending,
        job_ids: vec![j1.clone(), j2.clone()],
    };
    mongo.save_batch(&batch).await.unwrap();
    mongo
        .save_file_job(&sample_file_job(&j1, &batch_id, JobStatus::Pending))
        .await
        .unwrap();
    mongo
        .save_file_job(&sample_file_job(&j2, &batch_id, JobStatus::Pending))
        .await
        .unwrap();

    assert_eq!(
        mongo.derive_batch_status(&batch).await.unwrap(),
        JobState::Pending
    );

    mongo
        .mark_file_job_running(&j1, "worker-test")
        .await
        .unwrap();
    assert_eq!(
        mongo.derive_batch_status(&batch).await.unwrap(),
        JobState::Running
    );

    mongo.mark_job_completed(&j1).await.unwrap();
    assert_eq!(
        mongo.derive_batch_status(&batch).await.unwrap(),
        JobState::Pending,
        "one running job finished, the other is still pending"
    );

    mongo.mark_job_completed(&j2).await.unwrap();
    assert_eq!(
        mongo.derive_batch_status(&batch).await.unwrap(),
        JobState::Completed
    );
}

/// A legacy/empty placeholder row must not count as a dedup hit, otherwise a
/// failed upload poisons every future attempt for the same content.
#[tokio::test]
async fn empty_placeholder_is_not_a_dedup_hit() {
    let infra = common::infra().await;
    let mongo = MongoService::new(&infra.mongo_uri, 1, 16)
        .await
        .expect("mongo connect");

    let hash = format!("dedup-{}", uuid::Uuid::new_v4());
    let url = Url::parse("https://example.com/file.bin").unwrap();
    let placeholder = Metadata::new(
        hash.clone(),
        url.clone(),
        Provider::Local,
        String::new(),
        0,
        None,
        "application/octet-stream".into(),
    );
    mongo.insert_test_metadata(&placeholder).await.unwrap();

    assert!(
        mongo.find_materialised_file(&hash).await.unwrap().is_none(),
        "empty storage_path must not be treated as materialised"
    );

    // Successful upload writes the real metadata and increments the refcount.
    let real = Metadata::new(
        hash.clone(),
        url,
        Provider::Local,
        "/tmp/real-file.bin".into(),
        1024,
        None,
        "application/octet-stream".into(),
    );
    mongo.complete_job(real, "dedup-test-job").await.unwrap();

    let stored = mongo.get_file_metadata(&hash).await.unwrap().unwrap();
    assert_eq!(stored.storage_path, "/tmp/real-file.bin");
    assert_eq!(stored.duplicate_reference_count, 2);

    mongo.delete_test_metadata(&hash).await.ok();
}
