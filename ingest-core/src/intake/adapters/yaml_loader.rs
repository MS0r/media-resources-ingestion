//! YAML configuration loader adapter.

use std::path::PathBuf;

use crate::shared::domain::error::CoreError;

use super::super::domain::IngestionConfig;

/// Read and parse a YAML config file from disk.
pub fn load_config(path: &PathBuf) -> Result<IngestionConfig, CoreError> {
    let content = std::fs::read_to_string(path)?;
    let request: IngestionConfig = match serde_yaml::from_str(&content) {
        Ok(config) => config,
        Err(e) => {
            tracing::error!("YAML parse error: {}", e);
            return Err(e.into());
        }
    };

    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_config_invalid_yaml() {
        let tmp = std::env::temp_dir().join("invalid-ingest-yaml.yaml");
        std::fs::write(&tmp, "this is not: valid: yaml: [").unwrap();
        let result = load_config(&tmp);
        assert!(result.is_err());
        std::fs::remove_file(&tmp).ok();
    }

    // Used so `load_config` import is kept in scope; the function is also
    // re-exported through `ingest_core::models::load_config`.
    #[test]
    fn test_load_config_is_callable() {
        let tmp = std::env::temp_dir().join("app-load-config-test.yaml");
        std::fs::write(&tmp, "resources:\n  - url: https://example.com/f.png\n").unwrap();
        let cfg = load_config(&tmp).unwrap();
        assert_eq!(cfg.resources.len(), 1);
        std::fs::remove_file(&tmp).ok();
    }
}
