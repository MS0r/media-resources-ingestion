//! Pure download domain types and URL filename parsing.

use url::Url;

use crate::shared::domain::Headers;

use super::SourceAuth;

/// Pure specification for downloading a single resource.
#[derive(Debug, Clone)]
pub struct DownloadSpec {
    pub url: Url,
    pub name: Option<String>,
    pub headers: Option<Headers>,
    pub source_auth: SourceAuth,
}

impl DownloadSpec {
    pub fn new(url: Url) -> Self {
        Self {
            url,
            name: None,
            headers: None,
            source_auth: SourceAuth::Auto,
        }
    }

    pub fn with_name(mut self, name: Option<String>) -> Self {
        self.name = name;
        self
    }

    pub fn with_headers(mut self, headers: Option<Headers>) -> Self {
        self.headers = headers;
        self
    }

    pub fn with_source_auth(mut self, source_auth: SourceAuth) -> Self {
        self.source_auth = source_auth;
        self
    }
}

/// Metadata returned by a HEAD preflight request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightInfo {
    pub content_length: Option<u64>,
    pub accept_ranges: bool,
    pub mime_type: String,
}

/// Specification for downloading a single byte-range chunk.
#[derive(Debug, Clone)]
pub struct RangeSpec {
    pub url: Url,
    pub offset_start: u64,
    pub offset_end: u64,
    pub headers: Headers,
}

/// Metadata extracted from a HEAD or initial GET response. Used by
/// `execute.rs` to decide chunking and to drive `handle_new_file`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadInfo {
    pub filename: String,
    pub extension: String,
    pub content_length: u64,
    pub mime_type: String,
}

/// Outcome of a full-file download attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadOutcome {
    /// File finished downloading to `temp_path`.
    Completed {
        info: DownloadInfo,
        temp_path: String,
        hash: String,
        byte_count: u64,
        accept_ranges: bool,
    },
    /// Response headers indicate the file exceeds the chunk threshold and
    /// supports byte-range requests; caller should spawn chunk jobs instead.
    ChunkedRequired { total_size: u64, info: DownloadInfo },
    /// Streaming body exceeded `max_stream_bytes`; partial file was removed.
    ThresholdExceeded {
        byte_count: u64,
        accept_ranges: bool,
        info: DownloadInfo,
    },
}

/// Result of downloading a single byte-range chunk to a temporary file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkDownloadResult {
    pub temp_path: String,
    pub hash: String,
    pub byte_count: u64,
    pub mime_type: String,
}

/// Extract `(filename_stem, extension)` from the last non-empty path segment of a URL.
pub fn filename_from_url(url: &Url) -> (Option<String>, Option<String>) {
    let path = url
        .path_segments()
        .and_then(|segments| segments.filter(|s| !s.is_empty()).next_back())
        .map(|s| s.to_string());

    match path {
        None => (None, None),
        Some(p) => match p.rfind('.') {
            None => (Some(p), None),
            Some(dot_pos) => {
                let name = p[..dot_pos].to_string();
                let ext = p[dot_pos + 1..].to_string();
                (Some(name), Some(ext))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filename_from_url_with_extension() {
        let url = Url::parse("https://example.com/path/to/video.mp4").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, Some("video".to_string()));
        assert_eq!(ext, Some("mp4".to_string()));
    }

    #[test]
    fn test_filename_from_url_no_extension() {
        let url = Url::parse("https://example.com/path/to/README").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, Some("README".to_string()));
        assert_eq!(ext, None);
    }

    #[test]
    fn test_filename_from_url_trailing_slash() {
        let url = Url::parse("https://example.com/path/to/").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, Some("to".to_string()));
        assert_eq!(ext, None);
    }

    #[test]
    fn test_filename_from_url_root_path() {
        let url = Url::parse("https://example.com/").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, None);
        assert_eq!(ext, None);
    }

    #[test]
    fn test_filename_from_url_no_path() {
        let url = Url::parse("https://example.com").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, None);
        assert_eq!(ext, None);
    }

    #[test]
    fn test_filename_from_url_dotted_filename() {
        let url = Url::parse("https://example.com/.hidden").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, Some("".to_string()));
        assert_eq!(ext, Some("hidden".to_string()));
    }

    #[test]
    fn test_filename_from_url_multiple_extensions() {
        let url = Url::parse("https://example.com/archive.tar.gz").unwrap();
        let (name, ext) = filename_from_url(&url);
        // last dot is the split point
        assert_eq!(name, Some("archive.tar".to_string()));
        assert_eq!(ext, Some("gz".to_string()));
    }

    #[test]
    fn test_filename_from_url_root_file() {
        let url = Url::parse("https://example.com/file.txt").unwrap();
        let (name, ext) = filename_from_url(&url);
        assert_eq!(name, Some("file".to_string()));
        assert_eq!(ext, Some("txt".to_string()));
    }
}
