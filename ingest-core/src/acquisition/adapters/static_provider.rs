use async_trait::async_trait;

use crate::shared::domain::error::ToolError;

use super::super::app::ports::TokenProvider;

/// A static (fixed) token provider for simple API-key-style auth.
pub struct StaticTokenProvider {
    token: String,
    name: &'static str,
}

impl StaticTokenProvider {
    pub fn new(token: String, name: &'static str) -> Self {
        Self { token, name }
    }
}

#[async_trait]
impl TokenProvider for StaticTokenProvider {
    async fn access_token(&self) -> Result<String, ToolError> {
        Ok(self.token.clone())
    }

    fn name(&self) -> &'static str {
        self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_static_token_provider_returns_fixed_token() {
        let provider = StaticTokenProvider::new("secret-token".into(), "static-test");
        assert_eq!(provider.name(), "static-test");
        assert_eq!(provider.access_token().await.unwrap(), "secret-token");
    }
}
