use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use colored::*;
use futures_util::StreamExt;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use ingest_core::ToolError;
use ingest_core::grpc::proto::ingest_service_client::IngestServiceClient;
use ingest_core::grpc::proto::*;
use tonic::transport::Endpoint;

use crate::cli;

type Result<T> = std::result::Result<T, ToolError>;

static JSON_MODE: AtomicBool = AtomicBool::new(false);

/// Switch machine-readable output on (used when stdout is piped).
pub fn set_json_mode(enabled: bool) {
    JSON_MODE.store(enabled, Ordering::Relaxed);
}

fn json_mode() -> bool {
    JSON_MODE.load(Ordering::Relaxed)
}

async fn connect(server_addr: &str) -> Result<IngestServiceClient<tonic::transport::Channel>> {
    let endpoint = Endpoint::from_shared(format!("http://{server_addr}"))
        .map_err(|e| ToolError::ConfigError(format!("invalid server address: {e}")))?;
    Ok(IngestServiceClient::connect(endpoint).await?)
}

pub async fn handle_run(args: cli::RunArgs, server_addr: &str) -> Result<()> {
    let yaml_content = std::fs::read_to_string(&args.yaml_path)
        .map_err(|e| ToolError::Message(format!("Failed to read YAML file: {e}")))?;

    let mut client = connect(server_addr).await?;

    let response = client
        .enqueue(EnqueueRequest {
            yaml_content,
            priority: args.priority.unwrap_or(0),
            file_workers: args.workers.unwrap_or(0),
            dry_run: args.dry_run,
        })
        .await?;

    let resp = response.into_inner();

    if args.dry_run || resp.job_count == 0 {
        return Ok(());
    }

    if json_mode() {
        println!(
            "{}",
            serde_json::json!({ "batch_id": resp.batch_id, "job_count": resp.job_count })
        );
    } else {
        println!("{} {}", "Batch ID:".cyan(), resp.batch_id);
    }

    let follow = args.follow || !args.no_follow;
    if !follow {
        println!(
            "{}",
            "Use `ingest status batch <id>` to track progress".yellow()
        );
        return Ok(());
    }

    follow_batch(&resp.batch_id, server_addr).await
}

/// Follow a batch through the server-streaming `WatchBatch` RPC. The CLI no
/// longer needs direct Redis access (or a REDIS_URI env var).
async fn follow_batch(batch_id: &str, server_addr: &str) -> Result<()> {
    let mut client = connect(server_addr).await?;
    let batch = client
        .get_batch_status(GetBatchStatusRequest {
            batch_id: batch_id.to_string(),
        })
        .await?
        .into_inner();

    let total_jobs = batch.job_ids.len();
    if total_jobs == 0 {
        println!("{}", "No jobs in batch".yellow());
        return Ok(());
    }

    let mp = MultiProgress::new();
    let mut bars: HashMap<String, (ProgressBar, usize)> = HashMap::new();
    for (i, job_id) in batch.job_ids.iter().enumerate() {
        let pb = mp.add(ProgressBar::new_spinner());
        pb.set_style(
            ProgressStyle::default_spinner()
                .template("{spinner:.green} [{elapsed}] {msg}")
                .map_err(|e| ToolError::Message(e.to_string()))?
                .tick_chars("⠁⠁⠉⠙⠚⠒⠂⠂⠒⠲⠴⠤⠄⠄⠤⠴⠲⠒⠂⠂⠒⠚⠙⠉⠈⠈"),
        );
        pb.enable_steady_tick(std::time::Duration::from_millis(80));
        pb.set_message(format!("[{}/{}] Queued...", i + 1, total_jobs));
        bars.insert(job_id.clone(), (pb, i + 1));
    }

    let mut stream = client
        .watch_batch(GetBatchStatusRequest {
            batch_id: batch_id.to_string(),
        })
        .await?
        .into_inner();

    let mut failed = false;
    while let Some(item) = stream.next().await {
        let event = item?;
        let label = event.job_id.chars().take(8).collect::<String>();
        if json_mode() {
            println!(
                "{}",
                serde_json::json!({
                    "job_id": event.job_id,
                    "job_type": event.job_type,
                    "stage": event.stage,
                    "current": event.current,
                    "total": event.total,
                    "status": event.status,
                    "message": event.message,
                })
            );
        }
        let Some((pb, idx)) = bars.get(&event.job_id) else {
            continue;
        };
        match event.status.as_str() {
            "done" => {
                pb.finish_with_message(format!("[{}/{}] ✓ {}", idx, total_jobs, event.message));
            }
            "failed" => {
                failed = true;
                pb.finish_with_message(format!("[{}/{}] ✗ {}", idx, total_jobs, event.message));
            }
            "retrying" => {
                pb.set_message(format!(
                    "[{}/{}] ↻ {}",
                    idx,
                    total_jobs,
                    if event.message.is_empty() {
                        event.stage
                    } else {
                        event.message
                    }
                ));
            }
            _ => {
                let msg = if event.message.is_empty() {
                    event.stage
                } else {
                    event.message
                };
                pb.set_message(format!("[{}/{}] {} ({})", idx, total_jobs, msg, label));
            }
        }
    }
    mp.clear().ok();

    if failed {
        eprintln!("{}", "One or more jobs failed".red());
        std::process::exit(1);
    }
    Ok(())
}

pub async fn handle_server(args: cli::ServerArgs, config_path: &Path) -> Result<()> {
    let addr = args
        .addr
        .parse()
        .map_err(|e| ToolError::ConfigError(format!("invalid listen address: {e}")))?;
    ingest_core::grpc::serve(addr, config_path).await?;
    Ok(())
}

pub async fn handle_status(scope: cli::StatusScope, server_addr: &str) -> Result<()> {
    let mut client = connect(server_addr).await?;

    match scope {
        cli::StatusScope::Batch { batch_id } => {
            let batch = client
                .get_batch_status(GetBatchStatusRequest {
                    batch_id: batch_id.clone(),
                })
                .await?
                .into_inner();
            if json_mode() {
                println!(
                    "{}",
                    serde_json::json!({
                        "batch_id": batch.batch_id,
                        "status": batch.status,
                        "created_at": batch.created_at,
                        "total_jobs": batch.total_jobs,
                        "job_ids": batch.job_ids,
                    })
                );
            } else {
                println!("Batch ID: {}", batch.batch_id);
                println!("Status: {}", batch.status);
                println!("Created: {}", batch.created_at);
                println!("Jobs: {}", batch.total_jobs);
            }
        }
        cli::StatusScope::Job { job_id } => {
            let job = client
                .get_job_status(GetJobStatusRequest {
                    job_id: job_id.clone(),
                })
                .await?
                .into_inner();
            if json_mode() {
                println!(
                    "{}",
                    serde_json::json!({
                        "job_id": job.job_id,
                        "batch_id": job.batch_id,
                        "status": job.status,
                        "url": job.url,
                        "error": job.error,
                        "retry_count": job.retry_count,
                        "created_at": job.created_at,
                    })
                );
            } else {
                println!("Job ID: {}", job.job_id);
                println!("Batch ID: {}", job.batch_id);
                println!("Status: {}", job.status);
                println!("URL: {}", job.url);
                if !job.error.is_empty() {
                    println!("Error: {}", job.error);
                }
                println!("Retries: {}", job.retry_count);
                println!("Created: {}", job.created_at);
            }
        }
        cli::StatusScope::Jobs(args) => {
            let filter = args.filter.map(|f| match f {
                cli::JobStatus::Pending => "pending",
                cli::JobStatus::Running => "running",
                cli::JobStatus::Completed => "completed",
                cli::JobStatus::Failed => "failed",
                cli::JobStatus::Retrying => "retrying",
                cli::JobStatus::Cancelled => "cancelled",
            });
            let jobs = client
                .list_jobs(ListJobsRequest {
                    filter: filter.unwrap_or_default().to_string(),
                    limit: args.limit as i32,
                })
                .await?
                .into_inner()
                .jobs;
            if json_mode() {
                let values: Vec<_> = jobs
                    .iter()
                    .map(|job| {
                        serde_json::json!({
                            "job_id": job.job_id,
                            "batch_id": job.batch_id,
                            "status": job.status,
                            "url": job.url,
                            "error": job.error,
                            "retry_count": job.retry_count,
                        })
                    })
                    .collect();
                println!("{}", serde_json::Value::Array(values));
            } else {
                if jobs.is_empty() {
                    println!("No jobs found");
                }
                for job in &jobs {
                    println!(
                        "Job: {} - Status: {} - URL: {}",
                        job.job_id, job.status, job.url
                    );
                }
            }
        }
    }
    Ok(())
}

pub async fn handle_cancel(scope: cli::CancelScope, server_addr: &str) -> Result<()> {
    let mut client = connect(server_addr).await?;

    match scope {
        cli::CancelScope::Batch { batch_id } => {
            let resp = client
                .cancel_batch(CancelBatchRequest {
                    batch_id: batch_id.clone(),
                })
                .await?
                .into_inner();
            println!("{}", resp.message);
        }
        cli::CancelScope::Job { job_id } => {
            let resp = client
                .cancel_job(CancelJobRequest {
                    job_id: job_id.clone(),
                })
                .await?
                .into_inner();
            if resp.success {
                println!("{}", resp.message);
            } else {
                eprintln!("{}", resp.message);
            }
        }
    }
    Ok(())
}

pub async fn handle_retry(scope: cli::RetryScope, server_addr: &str) -> Result<()> {
    let mut client = connect(server_addr).await?;

    match scope {
        cli::RetryScope::Job { job_id } => {
            let resp = client
                .retry_job(RetryJobRequest {
                    job_id: job_id.clone(),
                })
                .await?
                .into_inner();
            if resp.success {
                println!("{}", resp.message);
            } else {
                eprintln!("{}", resp.message);
            }
        }
    }
    Ok(())
}

async fn handle_download(
    client: &mut IngestServiceClient<tonic::transport::Channel>,
    hash: &str,
    output: Option<&str>,
    range_start: Option<u64>,
    range_end: Option<u64>,
) -> Result<()> {
    use std::io::Write;

    let request = DownloadFileRequest {
        hash: hash.to_string(),
        range_start,
        range_end,
    };
    let mut stream = client.download_file(request).await?.into_inner();

    // First message must be a header.
    let header = match stream.next().await {
        Some(Ok(chunk)) => match chunk.payload {
            Some(download_file_chunk::Payload::Header(h)) => h,
            Some(download_file_chunk::Payload::Data(_)) => {
                return Err(ToolError::Message("Server sent data before header".into()));
            }
            None => return Err(ToolError::Message("Server sent empty frame".into())),
        },
        Some(Err(e)) => return Err(e.into()),
        None => {
            return Err(ToolError::Message(
                "Server closed stream before sending header".into(),
            ));
        }
    };

    if !json_mode() {
        eprintln!(
            "{} {} ({} bytes, {})",
            "Downloading".green(),
            header.filename,
            header.total_size,
            if header.is_chunked {
                "chunked"
            } else {
                "single"
            },
        );
    }

    let mut file: Box<dyn Write + Send> = match output {
        Some(path) => {
            let f = std::fs::File::create(path)
                .map_err(|e| ToolError::Message(format!("Failed to create {path}: {e}")))?;
            Box::new(f)
        }
        None => Box::new(std::io::stdout()),
    };

    let mut bytes_written: u64 = 0;
    while let Some(msg) = stream.next().await {
        let chunk = msg?;
        match chunk.payload {
            Some(download_file_chunk::Payload::Data(bytes)) => {
                bytes_written += bytes.len() as u64;
                file.write_all(&bytes)
                    .map_err(|e| ToolError::Message(format!("Write failed: {e}")))?;
            }
            Some(download_file_chunk::Payload::Header(_)) => {}
            None => {}
        }
    }
    file.flush()
        .map_err(|e| ToolError::Message(format!("Flush failed: {e}")))?;

    if !json_mode() {
        eprintln!(
            "{} {} bytes to {}",
            "Downloaded".green(),
            bytes_written,
            output.unwrap_or("stdout"),
        );
    }
    Ok(())
}

pub async fn handle_files(scope: cli::FilesScope, server_addr: &str) -> Result<()> {
    let mut client = connect(server_addr).await?;

    match scope {
        cli::FilesScope::List(args) => {
            let files = client
                .list_files(ListFilesRequest {
                    mime_type: args.mime.unwrap_or_default(),
                    provider: args.provider.unwrap_or_default(),
                    limit: args.limit as i32,
                })
                .await?
                .into_inner()
                .files;
            if json_mode() {
                let values: Vec<_> = files
                    .iter()
                    .map(|f| {
                        serde_json::json!({
                            "file_hash": f.file_hash,
                            "mime_type": f.mime_type,
                            "original_file_size": f.original_file_size,
                            "storage_provider": f.storage_provider,
                        })
                    })
                    .collect();
                println!("{}", serde_json::Value::Array(values));
            } else {
                if files.is_empty() {
                    println!("No files found");
                }
                for f in &files {
                    println!(
                        "Hash: {} - MIME: {} - Size: {} bytes",
                        f.file_hash, f.mime_type, f.original_file_size
                    );
                }
            }
        }
        cli::FilesScope::Get { hash } => {
            let f = client
                .get_file(GetFileRequest { hash: hash.clone() })
                .await?
                .into_inner();
            if json_mode() {
                println!(
                    "{}",
                    serde_json::json!({
                        "file_hash": f.file_hash,
                        "original_url": f.original_url,
                        "storage_provider": f.storage_provider,
                        "storage_path": f.storage_path,
                        "original_file_size": f.original_file_size,
                        "compressed_file_size": f.compressed_file_size,
                        "compression_ratio": f.compression_ratio,
                        "mime_type": f.mime_type,
                        "upload_date": f.upload_date,
                    })
                );
            } else {
                println!("File Metadata:");
                println!("  Hash: {}", f.file_hash);
                println!("  URL: {}", f.original_url);
                println!("  Provider: {}", f.storage_provider);
                println!("  Path: {}", f.storage_path);
                println!("  Size: {} bytes", f.original_file_size);
                println!("  Compressed: {} bytes", f.compressed_file_size);
                println!("  Ratio: {:.2}", f.compression_ratio);
                println!("  MIME: {}", f.mime_type);
            }
        }
        cli::FilesScope::Download {
            hash,
            output,
            range_start,
            range_end,
        } => {
            handle_download(
                &mut client,
                &hash,
                output.as_deref(),
                range_start,
                range_end,
            )
            .await?;
        }
    }
    Ok(())
}
