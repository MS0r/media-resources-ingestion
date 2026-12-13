//! TOML configuration loader adapter.

use std::path::PathBuf;

use crate::shared::domain::error::CoreError;

use super::super::domain::TomlRawConfig;

/// Load and parse the TOML config from the given path.
pub fn load_toml(path: &PathBuf) -> Result<TomlRawConfig, CoreError> {
    let toml_fs = std::fs::read_to_string(path)?;
    let config: TomlRawConfig = toml::from_str(&toml_fs)?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_toml_from_disk() {
        let tmp = std::env::temp_dir().join("intake-load-toml-test.toml");
        std::fs::write(
            &tmp,
            r#"
[scheduler]
file_workers = 2
chunk_workers = 4
max_pending_jobs = 100
max_per_host = 2

[compression]
threshold_mb = 64
quality = 80

[storage]
default_provider = "local"
default_path = "/tmp"
chunk_size = "16MB"
temp_dir = "/tmp/ingest"
"#,
        )
        .unwrap();
        let cfg = load_toml(&tmp).unwrap();
        assert_eq!(cfg.scheduler.file_workers, 2);
        assert_eq!(cfg.storage.chunk_size, "16MB");
        std::fs::remove_file(&tmp).ok();
    }

    #[test]
    fn test_load_toml_invalid_returns_error() {
        let tmp = std::env::temp_dir().join("intake-invalid-toml-test.toml");
        std::fs::write(&tmp, "not valid toml [[[").unwrap();
        let res = load_toml(&tmp);
        assert!(res.is_err());
        std::fs::remove_file(&tmp).ok();
    }
}
