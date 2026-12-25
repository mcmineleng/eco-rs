use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use rand::distributions::{Alphanumeric, DistString};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_UDS_PATH: &str = "/run/qxeco/control.sock";
pub const DEFAULT_TOKEN_LENGTH: usize = 48;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub main_currency: Option<String>,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub bind: BindConfig,
    /// 加入码（钱包加入请求）配置。
    #[serde(default)]
    pub join: JoinConfig,
    /// 钱包加入码设置（与 `bind` 同一结构，字段缺省时沿用 `bind`）。
    /// Optional top-level alias for `server.listeners`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub listeners: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            storage: StorageConfig::default(),
            main_currency: None,
            auth: AuthConfig::default(),
            server: ServerConfig {
                listeners: vec![DEFAULT_UDS_PATH.to_string()],
                uds_path: None,
            },
            bind: BindConfig::default(),
            join: JoinConfig::default(),
            listeners: Vec::new(),
        }
    }
}

impl Config {
    /// Effective listener list.
    ///
    /// Resolution order:
    /// 1. `server.listeners`
    /// 2. top-level `listeners` (compatibility alias)
    /// 3. legacy `server.uds_path`
    /// 4. `/run/economy/control.sock`
    pub fn effective_listeners(&self) -> Vec<String> {
        if !self.server.listeners.is_empty() {
            return self.server.listeners.clone();
        }
        if !self.listeners.is_empty() {
            return self.listeners.clone();
        }
        if let Some(path) = self.server.uds_path.as_deref() {
            if !path.trim().is_empty() {
                return vec![path.to_string()];
            }
        }
        vec![DEFAULT_UDS_PATH.to_string()]
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let kind = self.storage.kind.trim().to_ascii_lowercase();
        if kind != "sqlite" && kind != "json" {
            return Err(ConfigError::Invalid(format!(
                "storage.type must be \"sqlite\" or \"json\", got {:?}",
                self.storage.kind
            )));
        }
        if self.storage.effective_path().trim().is_empty() {
            return Err(ConfigError::Invalid(
                "storage.path must not be empty".to_string(),
            ));
        }
        if self.effective_listeners().is_empty() {
            return Err(ConfigError::Invalid(
                "server.listeners must contain at least one listener".to_string(),
            ));
        }
        self.bind.validate()?;
        self.join.validate()?;
        Ok(())
    }

    fn save(&self, path: &Path) -> Result<(), ConfigError> {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent).map_err(|source| ConfigError::CreateDir {
            path: parent.to_path_buf(),
            source,
        })?;

        let mut text = serde_json::to_string_pretty(self)?;
        text.push('\n');

        let tmp_path = tmp_path_for(path);
        {
            let mut file = fs::File::create(&tmp_path).map_err(|source| ConfigError::Write {
                path: tmp_path.clone(),
                source,
            })?;
            file.write_all(text.as_bytes())
                .map_err(|source| ConfigError::Write {
                    path: tmp_path.clone(),
                    source,
                })?;
            file.sync_all().map_err(|source| ConfigError::Write {
                path: tmp_path.clone(),
                source,
            })?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // The config contains the super token.
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp_path, path).map_err(|source| ConfigError::Write {
            path: path.to_path_buf(),
            source,
        })?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    #[serde(rename = "type", default = "default_storage_type")]
    pub kind: String,
    #[serde(default)]
    pub path: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            kind: default_storage_type(),
            path: "data/eco.db".to_string(),
        }
    }
}

impl StorageConfig {
    pub fn effective_path(&self) -> &str {
        if !self.path.trim().is_empty() {
            return &self.path;
        }
        if self.kind.eq_ignore_ascii_case("json") {
            "data/eco.json"
        } else {
            "data/eco.db"
        }
    }
}

fn default_storage_type() -> String {
    "sqlite".to_string()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuthConfig {
    #[serde(default)]
    pub token: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Listener specifications. Examples:
    /// - `0.0.0.0:1234`, `127.0.0.1:8888`, `[::1]:1234`, `host:port` — TCP listener
    /// - `/run/economy/control.sock` — Unix socket, mode defaults to 0666
    /// - `600:/run/economy/control.sock` — Unix socket with an explicit octal mode
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        alias = "listen",
        alias = "listen_addresses"
    )]
    pub listeners: Vec<String>,
    /// Legacy single-UDS-path setting. Used only when no `listeners` are configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uds_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindConfig {
    #[serde(default = "default_code_length")]
    pub code_length: usize,
    #[serde(default = "default_code_ttl")]
    pub code_ttl: u64,
    #[serde(default = "default_code_charset")]
    pub code_charset: String,
}

/// 加入码配置（钱包加入请求）。与绑定码同构，独立命名以便分别调参。
pub type JoinConfig = BindConfig;

impl Default for BindConfig {
    fn default() -> Self {
        Self {
            code_length: default_code_length(),
            code_ttl: default_code_ttl(),
            code_charset: default_code_charset(),
        }
    }
}

impl BindConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.code_length == 0 || self.code_length > 128 {
            return Err(ConfigError::Invalid(
                "bind.code_length must be between 1 and 128".to_string(),
            ));
        }
        let charset = self.code_charset.trim().to_ascii_lowercase();
        if charset != "alphanumeric" && charset != "numeric" && charset != "hex" {
            return Err(ConfigError::Invalid(format!(
                "bind.code_charset must be \"alphanumeric\", \"numeric\" or \"hex\", got {:?}",
                self.code_charset
            )));
        }
        Ok(())
    }
}

fn default_code_length() -> usize {
    8
}

fn default_code_ttl() -> u64 {
    300
}

fn default_code_charset() -> String {
    "alphanumeric".to_string()
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to create config directory {path}: {source}")]
    CreateDir {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to write config file {path}: {source}")]
    Write {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse config file: {0}")]
    Parse(#[from] serde_json::Error),
    #[error("invalid config: {0}")]
    Invalid(String),
}

/// Load `config.json`, creating it with a random super token when absent.
///
/// If the file exists but has an empty/missing `auth.token`, a random token is
/// generated and written back to the file.
pub fn load_or_init(path: &Path) -> Result<Config, ConfigError> {
    let existing = match fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(ConfigError::Read {
                path: path.to_path_buf(),
                source,
            })
        }
    };

    let mut dirty = existing.is_none();
    let mut config: Config = match existing {
        Some(text) => serde_json::from_str(&text)?,
        None => Config::default(),
    };

    if config.auth.token.trim().is_empty() {
        config.auth.token = generate_token(DEFAULT_TOKEN_LENGTH);
        dirty = true;
    }
    if config.storage.path.trim().is_empty() {
        config.storage.path = if config.storage.kind.eq_ignore_ascii_case("json") {
            "data/eco.json".to_string()
        } else {
            "data/eco.db".to_string()
        };
        dirty = true;
    }
    config.validate()?;

    if dirty {
        config.save(path)?;
    }

    Ok(config)
}

pub fn generate_token(len: usize) -> String {
    Alphanumeric.sample_string(&mut OsRng, len.max(1))
}

fn tmp_path_for(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "config.json".to_string());
    path.with_file_name(format!(".{file_name}.{}.tmp", std::process::id()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_config_path(tag: &str) -> PathBuf {
        std::env::temp_dir()
            .join(format!("economy-config-test-{tag}-{}", uuid::Uuid::new_v4()))
            .join("config.json")
    }

    #[test]
    fn creates_default_config_with_random_token() {
        let path = temp_config_path("create");
        let cfg = load_or_init(&path).expect("load config");
        assert!(path.exists());
        assert_eq!(cfg.auth.token.len(), DEFAULT_TOKEN_LENGTH);
        assert_eq!(cfg.storage.kind, "sqlite");
        assert_eq!(cfg.bind.code_length, 8);
        assert_eq!(cfg.bind.code_ttl, 300);
        assert_eq!(cfg.bind.code_charset, "alphanumeric");
        assert_eq!(
            cfg.effective_listeners(),
            vec![DEFAULT_UDS_PATH.to_string()]
        );

        let on_disk: Config =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(on_disk.auth.token, cfg.auth.token);
        assert_eq!(on_disk.server.listeners, cfg.server.listeners);

        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn fills_missing_token_in_existing_config() {
        let path = temp_config_path("fill-token");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, r#"{"storage":{"type":"json","path":"data/custom.json"}}"#).unwrap();

        let cfg = load_or_init(&path).expect("load config");
        assert!(!cfg.auth.token.is_empty());
        assert_eq!(cfg.storage.kind, "json");
        assert_eq!(cfg.bind.code_ttl, 300);

        let saved: Config = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(saved.auth.token, cfg.auth.token);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn legacy_uds_path_is_supported() {
        let path = temp_config_path("legacy");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            r#"{"auth":{"token":"t"},"server":{"uds_path":"/run/economy/custom.sock"}}"#,
        )
        .unwrap();

        let cfg = load_or_init(&path).expect("load config");
        assert_eq!(cfg.effective_listeners(), vec!["/run/economy/custom.sock"]);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn rejects_unknown_bind_charset() {
        let path = temp_config_path("bad-charset");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            r#"{"auth":{"token":"t"},"bind":{"code_charset":"emoji"}}"#,
        )
        .unwrap();
        assert!(matches!(load_or_init(&path), Err(ConfigError::Invalid(_))));
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }
}