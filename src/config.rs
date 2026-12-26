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
    /// 存储后端配置
    #[serde(default, deserialize_with = "deserialize_storage_backends")]
    pub storage_backends: std::collections::HashMap<String, StorageConfig>,
    /// 默认存储后端ID
    #[serde(default = "default_storage_id")]
    pub storage: String,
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
        let mut storage_backends = std::collections::HashMap::new();
        storage_backends.insert("default".to_string(), StorageConfig::default());
        
        Self {
            storage_backends,
            storage: "default".to_string(),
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
        // 检查默认存储后端是否存在
        if !self.storage_backends.contains_key(&self.storage) {
            return Err(ConfigError::Invalid(format!(
                "storage backend '{}' not found",
                self.storage
            )));
        }
        
        // 检查所有存储后端配置
        for (id, config) in &self.storage_backends {
            let kind = config.kind.trim().to_ascii_lowercase();
            if kind != "sqlite" && kind != "json" && kind != "mysql" {
                return Err(ConfigError::Invalid(format!(
                    "storage backend '{}': type must be \"sqlite\", \"json\" or \"mysql\", got {:?}",
                    id, config.kind
                )));
            }
            if config.effective_path().trim().is_empty() {
                return Err(ConfigError::Invalid(
                    format!("storage backend '{}': path must not be empty", id)
                ));
            }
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
    
    /// 获取默认存储后端配置
    pub fn default_storage(&self) -> Option<&StorageConfig> {
        self.storage_backends.get(&self.storage)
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

/// 旧配置格式，用于向后兼容
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OldConfig {
    pub storage: StorageConfig,
    #[serde(default)]
    pub main_currency: Option<String>,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub bind: BindConfig,
    #[serde(default)]
    pub join: JoinConfig,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub listeners: Vec<String>,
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

fn default_storage_id() -> String {
    "default".to_string()
}

fn deserialize_storage_backends<'de, D>(deserializer: D) -> Result<std::collections::HashMap<String, StorageConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let map = std::collections::HashMap::<String, StorageConfig>::deserialize(deserializer)?;
    if map.is_empty() {
        // 如果没有配置storage_backends，尝试从旧的storage字段创建
        let mut old_config: Option<OldConfig> = None;
        if let Ok(text) = std::env::var("OLD_CONFIG_TEXT") {
            if let Ok(cfg) = serde_json::from_str::<OldConfig>(&text) {
                old_config = Some(cfg);
            }
        }
        
        if let Some(old_cfg) = old_config {
            let mut new_map = std::collections::HashMap::new();
            new_map.insert("default".to_string(), old_cfg.storage);
            return Ok(new_map);
        }
        
        // 如果没有旧配置，使用默认值
        let mut default_map = std::collections::HashMap::new();
        default_map.insert("default".to_string(), StorageConfig::default());
        Ok(default_map)
    } else {
        Ok(map)
    }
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
        Some(text) => {
            // 尝试解析为新格式
            match serde_json::from_str::<Config>(&text) {
                Ok(cfg) => cfg,
                Err(e) => {
                    // 如果新格式失败，尝试旧格式并转换
                    eprintln!("Failed to parse as new config: {}", e);
                    match serde_json::from_str::<OldConfig>(&text) {
                        Ok(old_config) => {
                            let mut new_config = Config::default();
                            new_config.auth = old_config.auth;
                            new_config.main_currency = old_config.main_currency;
                            new_config.server = old_config.server;
                            new_config.bind = old_config.bind;
                            new_config.join = old_config.join;
                            new_config.listeners = old_config.listeners;
                            
                            // 设置存储后端
                            new_config.storage_backends.insert("default".to_string(), old_config.storage);
                            
                            dirty = true;
                            new_config
                        }
                        Err(_) => {
                            // 如果两种格式都失败，使用默认配置
                            eprintln!("Failed to parse as old config too, using default");
                            Config::default()
                        }
                    }
                }
            }
        }
        None => Config::default(),
    };

    // 空 token 视为「关闭认证」，不再自动生成随机 token 写回。
    // 以前这里会自动填充，导致用户刻意清空 token 想关掉认证时，
    // 反而被换成一个新的随机 token，ctl 永远对不上（表现为莫名 401）。
    // 如需开启认证，显式在 config.json 里填一个非空 auth.token。
    if config.auth.token != config.auth.token.trim() {
        config.auth.token = config.auth.token.trim().to_string();
        dirty = true;
    }
    // 确保默认存储后端存在且配置正确
    if !config.storage_backends.contains_key(&config.storage) {
        config.storage_backends.insert(config.storage.clone(), StorageConfig::default());
        dirty = true;
    }
    
    let default_storage = config.storage_backends.get_mut(&config.storage).unwrap();
    if default_storage.path.trim().is_empty() {
        default_storage.path = if default_storage.kind.eq_ignore_ascii_case("json") {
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
        assert_eq!(cfg.default_storage().unwrap().kind, "sqlite");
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
        fs::write(&path, r#"{"storage_backends":{"default":{"type":"json","path":"data/custom.json"}},"storage":"default"}"#).unwrap();

        let cfg = load_or_init(&path).expect("load config");
        assert!(!cfg.auth.token.is_empty());
        assert_eq!(cfg.default_storage().unwrap().kind, "json");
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