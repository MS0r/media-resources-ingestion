use crate::shared::domain::error::CoreError;
use redis::{Client, aio::MultiplexedConnection};
use std::{sync::Arc, time::Duration};
use tokio::sync::OnceCell;

const MAX_REDIS_RETRIES: usize = 3;
const REDIS_BACKOFF_BASE_MS: u64 = 100;

/// Retry a Redis operation with exponential backoff.
/// Used to absorb transient connection drops / network blips.
pub async fn with_retry<F, Fut, T>(op_name: &'static str, mut f: F) -> Result<T, redis::RedisError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, redis::RedisError>>,
{
    let mut attempt = 0;
    loop {
        match f().await {
            Ok(v) => {
                if attempt > 0 {
                    tracing::debug!(op = op_name, attempt, "Redis op succeeded after retry");
                }
                return Ok(v);
            }
            Err(e) if attempt < MAX_REDIS_RETRIES => {
                let backoff_ms = REDIS_BACKOFF_BASE_MS * (1 << attempt);
                tracing::warn!(
                    op = op_name,
                    attempt,
                    backoff_ms,
                    error = %e,
                    "Redis op failed, retrying"
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                attempt += 1;
            }
            Err(e) => {
                tracing::error!(op = op_name, error = %e, "Redis op failed after retries");
                return Err(e);
            }
        }
    }
}

/// Shared Redis connection handle with a lazily initialized multiplexed connection.
#[derive(Clone)]
pub struct RedisConnection {
    client: Client,
    /// One multiplexed connection shared by every operation. Multiplexed
    /// connections are lock-free and clone cheaply, so we no longer open a
    /// fresh TCP handshake per command.
    conn: Arc<OnceCell<MultiplexedConnection>>,
}

impl RedisConnection {
    pub fn open(redis_uri: &str) -> Result<Self, redis::RedisError> {
        let client = Client::open(redis_uri)?;
        Ok(Self {
            client,
            conn: Arc::new(OnceCell::new()),
        })
    }

    pub async fn get_connection(&self) -> Result<MultiplexedConnection, redis::RedisError> {
        if let Some(conn) = self.conn.get() {
            return Ok(conn.clone());
        }
        // redis-rs defaults `response_timeout` to 500 ms, but `dequeue_job`
        // issues a BZPOPMAX that blocks up to 2 s server-side — without a
        // longer client timeout, every idle dequeue fails with
        // `RedisError(timed out)` instead of returning `Ok(None)`.
        let config =
            redis::AsyncConnectionConfig::new().set_response_timeout(Some(Duration::from_secs(3)));
        let conn = with_retry("get_connection", || {
            self.client
                .get_multiplexed_async_connection_with_config(&config)
        })
        .await?;
        let _ = self.conn.set(conn);
        Ok(self
            .conn
            .get()
            .expect("connection was just initialised")
            .clone())
    }

    pub async fn get_async_pubsub(&self) -> Result<redis::aio::PubSub, redis::RedisError> {
        self.client.get_async_pubsub().await
    }

    /// Flush the entire Redis database. **Test-only helper**.
    pub async fn flush_db(&self) -> Result<(), CoreError> {
        let mut conn = self.get_connection().await?;
        let _: String = redis::cmd("FLUSHDB").query_async(&mut conn).await?;
        Ok(())
    }
}
