//! HTTP/scheme URL preflight adapter backed by `wreq`.

use async_trait::async_trait;
use url::Url;

use super::super::app::ports::UrlPreflighter;

/// Concrete [`UrlPreflighter`] using a shared `wreq::Client`.
#[derive(Clone)]
pub struct WreqPreflighter {
    client: wreq::Client,
}

impl WreqPreflighter {
    pub fn new() -> Self {
        Self {
            client: wreq::Client::new(),
        }
    }
}

impl Default for WreqPreflighter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl UrlPreflighter for WreqPreflighter {
    async fn preflight_url(&self, url: &Url) -> Result<String, String> {
        preflight_url_with_client(url, &self.client).await
    }
}

/// Perform a preflight check on a URL (HEAD request for HTTP/HTTPS).
pub async fn preflight_url(url: &Url) -> Result<String, String> {
    let client = wreq::Client::new();
    preflight_url_with_client(url, &client).await
}

async fn preflight_url_with_client(url: &Url, client: &wreq::Client) -> Result<String, String> {
    if url.scheme() == "http" || url.scheme() == "https" {
        let response = client
            .head(url.as_str())
            .send()
            .await
            .map_err(|e| format!("Request failed: {e}"))?;

        if response.status().is_success() {
            let content_type = response
                .headers()
                .get(wreq::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("unknown");
            Ok(format!("content-type: {content_type}"))
        } else {
            Err(format!("HTTP {}", response.status()))
        }
    } else if url.scheme() == "ftp" {
        Ok("FTP URL (basic validation)".to_string())
    } else if url.scheme() == "file" {
        if let Ok(path) = url.to_file_path() {
            if path.exists() {
                Ok("local file exists".to_string())
            } else {
                Err("local file not found".to_string())
            }
        } else {
            Err("invalid file URL".to_string())
        }
    } else {
        Err(format!("Unsupported scheme: {}", url.scheme()))
    }
}
