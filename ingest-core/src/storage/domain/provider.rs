use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    #[default]
    Local,
    Gdrive,
    Dropbox,
    S3,
}

impl std::fmt::Display for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Provider::Local => write!(f, "local"),
            Provider::Gdrive => write!(f, "gdrive"),
            Provider::Dropbox => write!(f, "dropbox"),
            Provider::S3 => write!(f, "s3"),
        }
    }
}

impl From<String> for Provider {
    fn from(s: String) -> Self {
        match s.to_lowercase().as_str() {
            "gdrive" => Provider::Gdrive,
            "dropbox" => Provider::Dropbox,
            "s3" => Provider::S3,
            _ => Provider::Local,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_provider_default_is_local() {
        assert_eq!(Provider::default(), Provider::Local);
    }

    #[test]
    fn test_provider_display() {
        assert_eq!(Provider::Local.to_string(), "local");
        assert_eq!(Provider::Gdrive.to_string(), "gdrive");
        assert_eq!(Provider::Dropbox.to_string(), "dropbox");
        assert_eq!(Provider::S3.to_string(), "s3");
    }

    #[test]
    fn test_provider_from_string() {
        assert_eq!(Provider::from("local".to_string()), Provider::Local);
        assert_eq!(Provider::from("LOCAL".to_string()), Provider::Local);
        assert_eq!(Provider::from("gdrive".to_string()), Provider::Gdrive);
        assert_eq!(Provider::from("GDRIVE".to_string()), Provider::Gdrive);
        assert_eq!(Provider::from("dropbox".to_string()), Provider::Dropbox);
        assert_eq!(Provider::from("s3".to_string()), Provider::S3);
        assert_eq!(Provider::from("unknown".to_string()), Provider::Local);
        assert_eq!(Provider::from("".to_string()), Provider::Local);
    }

    #[test]
    fn test_provider_serde_roundtrip() {
        for p in [
            Provider::Local,
            Provider::Gdrive,
            Provider::Dropbox,
            Provider::S3,
        ] {
            let json = serde_json::to_string(&p).unwrap();
            let deserialized: Provider = serde_json::from_str(&json).unwrap();
            assert_eq!(deserialized, p);
        }
    }
}
