use crate::shared::domain::error::CoreError;
use wreq::{
    Client,
    header::{ACCEPT, HeaderMap, HeaderValue},
};

/// Build the shared Chrome-emulating HTTP client used by downloads, OAuth, and
/// storage provider uploads/downloads.
pub fn build_http_client() -> Result<Client, CoreError> {
    let mut default_headers = HeaderMap::new();
    default_headers.insert(
        ACCEPT,
        HeaderValue::from_static("video/webm,video/mp4,application/octet-stream,image/*,*/*;q=0.8"),
    );

    Client::builder()
        .emulation(wreq_util::Emulation::Chrome124)
        .default_headers(default_headers)
        .build()
        .map_err(|e| CoreError::Message(format!("Failed to build HTTP client: {e}")))
}
