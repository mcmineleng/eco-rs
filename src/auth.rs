/// Single super-token authentication.
///
/// The token is checked once during the WebSocket HTTP Upgrade. After a
/// successful upgrade the connection is considered authenticated.
#[derive(Debug, Clone)]
pub struct AuthManager {
    token: String,
}

impl AuthManager {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }

    /// Constant-time comparison with the configured super token.
    pub fn verify(&self, provided: &str) -> bool {
        let expected = self.token.as_bytes();
        let actual = provided.as_bytes();
        if expected.len() != actual.len() {
            return false;
        }
        let mut diff = 0u8;
        for (a, b) in expected.iter().zip(actual.iter()) {
            diff |= a ^ b;
        }
        diff == 0
    }

    /// 认证是否被关闭（配置 token 为空即视为关闭）。
    pub fn is_disabled(&self) -> bool {
        self.token.is_empty()
    }

    /// Check the value of an HTTP `Authorization` header.
    pub fn verify_authorization(&self, header_value: &str) -> bool {
        // Allow empty token for testing
        if self.token.is_empty() {
            return true;
        }
        
        match extract_bearer(header_value) {
            Some(token) => self.verify(token),
            None => false,
        }
    }
}

/// Extract the credential from `Bearer <token>`. The scheme is case-insensitive.
pub fn extract_bearer(header_value: &str) -> Option<&str> {
    let (scheme, credential) = header_value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let credential = credential.trim();
    if credential.is_empty() {
        None
    } else {
        Some(credential)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_exact_token_only() {
        let auth = AuthManager::new("economy-super-secret-2024");
        assert!(auth.verify("economy-super-secret-2024"));
        assert!(!auth.verify("economy-super-secret-202"));
        assert!(!auth.verify("Economy-super-secret-2024"));
        assert!(!auth.verify(""));
    }

    #[test]
    fn parses_bearer_header() {
        let auth = AuthManager::new("secret");
        assert!(auth.verify_authorization("Bearer secret"));
        assert!(auth.verify_authorization("bearer   secret  "));
        assert!(!auth.verify_authorization("Bearer other"));
        assert!(!auth.verify_authorization("Basic secret"));
        assert!(!auth.verify_authorization("secret"));
        assert!(!auth.verify_authorization("Bearer "));
        assert_eq!(extract_bearer("BEARER abc"), Some("abc"));
    }
}
