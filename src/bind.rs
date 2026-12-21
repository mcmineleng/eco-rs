use std::sync::Mutex;

use dashmap::DashMap;
use rand::rngs::OsRng;
use rand::Rng;

use crate::config::BindConfig;
use crate::models::{now, BindEntry};

const ALPHANUMERIC: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
const NUMERIC: &[u8] = b"0123456789";
const HEX: &[u8] = b"0123456789abcdef";

/// Stateless binding relay ("Bind Bus").
///
/// Codes and their target UIDs live only in memory. No binding relationship is
/// ever written to SQLite or JSON, and the bus never sees platform IDs.
pub struct BindBus {
    codes: DashMap<String, BindEntry>,
    /// uid -> currently valid code, used to invalidate an older code on re-initiate.
    by_uid: DashMap<String, String>,
    /// Serializes initiate/confirm/cleanup so a code is consumed atomically.
    op_lock: Mutex<()>,
    ttl: u64,
    charset: Vec<u8>,
    length: usize,
}

impl BindBus {
    pub fn new(config: &BindConfig) -> Result<Self, String> {
        let charset = match config.code_charset.trim().to_ascii_lowercase().as_str() {
            "alphanumeric" => ALPHANUMERIC.to_vec(),
            "numeric" => NUMERIC.to_vec(),
            "hex" => HEX.to_vec(),
            other => {
                return Err(format!(
                    "unsupported bind.code_charset {other:?}; expected alphanumeric, numeric or hex"
                ))
            }
        };
        if config.code_length == 0 {
            return Err("bind.code_length must be greater than 0".to_string());
        }
        Ok(Self {
            codes: DashMap::new(),
            by_uid: DashMap::new(),
            op_lock: Mutex::new(()),
            ttl: config.code_ttl,
            charset,
            length: config.code_length,
        })
    }

    /// Generate a fresh code for `uid`. Any previous code for the same UID is invalidated.
    pub fn initiate(&self, uid: &str) -> String {
        let _guard = self.lock();
        if let Some((_, old_code)) = self.by_uid.remove(uid) {
            self.codes.remove(&old_code);
        }

        let mut code = self.generate_code();
        while self.codes.contains_key(&code) {
            code = self.generate_code();
        }

        let expires_at = now().saturating_add(i64::try_from(self.ttl).unwrap_or(i64::MAX));
        let entry = BindEntry {
            code: code.clone(),
            uid: uid.to_string(),
            expires_at,
            consumed: false,
        };
        self.codes.insert(code.clone(), entry);
        self.by_uid.insert(uid.to_string(), code.clone());
        code
    }

    /// Consume `code` and return its UID.
    ///
    /// The code is removed whether it was valid, expired, or already consumed.
    pub fn confirm(&self, code: &str) -> Option<String> {
        let _guard = self.lock();
        let (_, entry) = self.codes.remove(code)?;

        let valid = !entry.consumed && entry.expires_at > now();
        if self
            .by_uid
            .get(&entry.uid)
            .map(|current| current.value() == code)
            .unwrap_or(false)
        {
            self.by_uid.remove(&entry.uid);
        }

        if valid {
            Some(entry.uid)
        } else {
            None
        }
    }

    /// Remove all expired codes. Called periodically by a background task.
    pub fn cleanup(&self) {
        let _guard = self.lock();
        let current = now();
        self.codes.retain(|_, entry| entry.expires_at > current);
        self.by_uid
            .retain(|_, code| self.codes.contains_key(code.as_str()));
    }

    pub fn active_code_count(&self) -> usize {
        self.codes.len()
    }

    fn generate_code(&self) -> String {
        let mut rng = OsRng;
        let mut code = String::with_capacity(self.length);
        for _ in 0..self.length {
            let index = rng.gen_range(0..self.charset.len());
            code.push(self.charset[index] as char);
        }
        code
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.op_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bus(ttl: u64, length: usize, charset: &str) -> BindBus {
        BindBus::new(&BindConfig {
            code_length: length,
            code_ttl: ttl,
            code_charset: charset.to_string(),
        })
        .unwrap()
    }

    #[test]
    fn initiate_then_confirm_once() {
        let bus = bus(300, 8, "alphanumeric");
        let code = bus.initiate("UID_123");
        assert_eq!(code.len(), 8);
        assert!(code.chars().all(|c| c.is_ascii_alphanumeric()));

        assert_eq!(bus.confirm(&code), Some("UID_123".to_string()));
        // Consumed codes are deleted immediately.
        assert_eq!(bus.confirm(&code), None);
        assert_eq!(bus.active_code_count(), 0);
    }

    #[test]
    fn initiating_again_invalidates_the_old_code() {
        let bus = bus(300, 10, "numeric");
        let first = bus.initiate("UID_1");
        assert!(first.chars().all(|c| c.is_ascii_digit()));
        let second = bus.initiate("UID_1");
        assert_ne!(first, second);
        assert_eq!(bus.confirm(&first), None);
        assert_eq!(bus.confirm(&second), Some("UID_1".to_string()));
    }

    #[test]
    fn expired_codes_are_rejected_and_removed() {
        let bus = bus(0, 6, "hex");
        let code = bus.initiate("UID_X");
        assert!(code.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(bus.confirm(&code), None);
        assert_eq!(bus.active_code_count(), 0);
    }

    #[test]
    fn cleanup_drops_expired_codes() {
        let bus = bus(0, 8, "alphanumeric");
        let code = bus.initiate("UID_OLD");
        bus.cleanup();
        assert_eq!(bus.active_code_count(), 0);
        assert_eq!(bus.confirm(&code), None);
    }

    #[test]
    fn confirms_are_atomic_under_concurrency() {
        use std::sync::Arc;
        let bus = Arc::new(bus(300, 8, "alphanumeric"));
        let code = bus.initiate("UID_RACE");
        let mut handles = Vec::new();
        for _ in 0..8 {
            let bus = bus.clone();
            let code = code.clone();
            handles.push(std::thread::spawn(move || bus.confirm(&code)));
        }
        let wins = handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .count();
        assert_eq!(wins, 1);
    }
}
