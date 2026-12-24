//! Bus：按平台 ID 定址的轻量消息扇出。
//!
//! 连接升级时必须携带平台 ID（`X-Platform-Id`），服务端把每个连接登记到对应
//! 平台 ID 下。发送方携带目标平台 ID 与任意 `data`；不携带目标平台 ID 时广播给
//! 所有已连接客户端（不包含发送方自己）。
//!
//! 同时承载钱包事件的订阅推送（原 `broadcast_event` 的升级版：按钱包持有者过滤）。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::models::KNOWN_EVENTS;

pub const PLATFORM_ID_HEADER: &str = "X-Platform-Id";
pub const API_VERSION: &str = "1.0";

pub type ClientId = u64;

#[derive(Debug)]
pub struct ClientInfo {
    pub sender: mpsc::UnboundedSender<Message>,
    /// 连接级平台身份（握手头 X-Platform-Id）
    pub platform_id: String,
    /// 钱包事件订阅：wallet_id -> 事件类型集合。空集合 = 该钱包全部事件。
    pub subscriptions: HashMap<String, HashSet<String>>,
}

impl ClientInfo {
    /// 判断是否该把某钱包的某事件推给本连接。
    ///
    /// 规则：本连接的 puid 必须是该钱包的持有者之一，且订阅了该钱包对应事件。
    pub fn accepts(&self, wallet_id: &str, holders: &[String], puid: &str, event_type: &str) -> bool {
        // 只推给持有该钱包的人
        if !holders.iter().any(|h| h == puid) {
            return false;
        }
        match self.subscriptions.get(wallet_id) {
            Some(set) => set.is_empty() || set.contains(event_type),
            None => false,
        }
    }
}

#[derive(Default)]
pub struct BusRegistry {
    clients: DashMap<ClientId, ClientInfo>,
    by_platform: DashMap<String, HashSet<ClientId>>,
    next_id: AtomicU64,
}

impl BusRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, platform_id: String, sender: mpsc::UnboundedSender<Message>) -> ClientId {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        self.clients.insert(
            id,
            ClientInfo { sender, platform_id: platform_id.clone(), subscriptions: HashMap::new() },
        );
        self.by_platform.entry(platform_id).or_default().insert(id);
        id
    }

    pub fn unregister(&self, id: ClientId) {
        if let Some((_, info)) = self.clients.remove(&id) {
            if let Some(mut set) = self.by_platform.get_mut(&info.platform_id) {
                set.remove(&id);
            }
        }
    }

    pub fn platform_id_of(&self, id: ClientId) -> Option<String> {
        self.clients.get(&id).map(|c| c.platform_id.clone())
    }

    /// 某平台 ID 当前的在线连接数。
    pub fn platform_count(&self, pid: &str) -> usize {
        self.by_platform.get(pid).map(|s| s.len()).unwrap_or(0)
    }

  pub fn subscribe(&self, id: ClientId, wallet_id: &str, types: HashSet<String>) -> bool {
        if let Some(mut c) = self.clients.get_mut(&id) {
            c.subscriptions.insert(wallet_id.to_string(), types);
            true
        } else {
            false
        }
    }

  pub fn unsubscribe(&self, id: ClientId, wallet_id: &str) -> bool {
        if let Some(mut c) = self.clients.get_mut(&id) {
            c.subscriptions.remove(wallet_id);
            true
        } else {
            false
        }
    }

    pub fn subscribed_types(&self, id: ClientId, wallet_id: &str) -> Vec<String> {
        self.clients.get(&id).and_then(|c| c.subscriptions.get(wallet_id).cloned()).map(|s| {
            if s.is_empty() {
                KNOWN_EVENTS.iter().map(|x| x.to_string()).collect()
            } else {
                let mut v: Vec<String> = s.into_iter().collect();
                v.sort();
                v
            }
        }).unwrap_or_default()
    }

    fn deliver(&self, id: ClientId, text: &str) {
        if let Some(c) = self.clients.get(&id) {
            let _ = c.sender.send(Message::Text(text.to_string()));
        }
    }

    /// 向指定平台 ID 的所有连接推送；`exclude` 为发送方自身。返回送达连接数。
    pub fn send_to_platform(&self, platform_id: &str, payload: Value, exclude: Option<ClientId>) -> usize {
        let text = envelope("bus.message", payload);
        let mut n = 0;
        if let Some(set) = self.by_platform.get(platform_id) {
            for id in set.iter() {
                if Some(*id) == exclude {
                    continue;
                }
                self.deliver(*id, &text);
                n += 1;
            }
        }
        n
    }

    /// 广播给所有连接（不含发送方）。
    pub fn broadcast(&self, payload: Value, exclude: Option<ClientId>) -> usize {
        let text = envelope("bus.message", payload);
        let mut n = 0;
        for entry in self.clients.iter() {
            if Some(*entry.key()) == exclude {
                continue;
            }
            let _ = entry.value().sender.send(Message::Text(text.clone()));
            n += 1;
        }
        n
    }

    /// 钱包事件推送：按订阅过滤，只发给持有该钱包的 puid 对应连接。
    pub fn broadcast_wallet_event(&self, wallet_id: &str, holders: &[String], event_type: &str, data: Value) -> usize {
        let text = envelope(event_type, data);
        let mut n = 0;
        for entry in self.clients.iter() {
            let c = entry.value();
            if c.accepts(wallet_id, holders, &c.platform_id, event_type) {
                let _ = c.sender.send(Message::Text(text.clone()));
                n += 1;
            }
        }
        n
    }
}

/// 统一推送信封：`{api_version, action, data}`。
pub fn envelope(action: &str, data: Value) -> String {
    serde_json::json!({ "api_version": API_VERSION, "action": action, "data": data }).to_string()
}

/// 便于 Arc 共享的类型别名。
pub type SharedBus = Arc<BusRegistry>;
++ b/src/config.rs
    /// 多后端定义（id -> 连接信息）。顶层 "storage" 填这里的某个 id。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub storage_list: Vec<StorageEntry>,
    #[serde(default)]
    pub join: JoinConfig,
            storage_list: Vec::new(),
            join: JoinConfig::default(),
        let kind = self.storage.kind.trim().to_ascii_lowercase();
        if kind == "sqlite" || kind == "json" {
            if self.storage.effective_path().trim().is_empty() {
                return Err(ConfigError::Invalid(
                    "storage.path must not be empty".to_string(),
                ));
            }
        }
        if !self.storage_list.is_empty() {
            let default = self.storage.trim();
            if !default.is_empty() && !self.storage_list.iter().any(|e| e.id == default) {
                return Err(ConfigError::Invalid(format!(
                    "storage 指向的 id {default:?} 不在 storage_list 中"
                )));
            }
            for e in &self.storage_list {
                if e.id.trim().is_empty() {
                    return Err(ConfigError::Invalid("storage_list 存在空 id".into()));
                }
                e.spec.validate().map_err(|m| ConfigError::Invalid(format!("storage_list.{}: {m}", e.id)))?;
            }
}

/// storage_list 的一项：id + 连接信息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageEntry {
    pub id: String,
    #[serde(flatten)]
    pub spec: crate::storage::ConnectSpecSerde,
}

/// 加入码配置。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinConfig {
    #[serde(default = "default_code_length")]
    pub code_length: usize,
    #[serde(default = "default_code_ttl")]
    pub code_ttl_secs: u64,
    #[serde(default = "default_code_charset")]
    pub charset: String,
}

impl Default for JoinConfig {
    fn default() -> Self {
        Self { code_length: default_code_length(), code_ttl_secs: default_code_ttl(), charset: default_code_charset() }
    }
}

fn default_code_length() -> usize { 8 }
fn default_code_ttl() -> u64 { 300 }
fn default_code_charset() -> String { "ABCDEFGHJKLMNPQRSTUVWXYZ23456789".into() }
++ b/src/error_code.rs
//! 统一错误码定义。
//!
//! 错误码一律采用 `a.b.c` **字符串**点分格式，按分类细分：
//!
//! - `0.x.y`   协议 / 传输层
//! - `1.x.y`   鉴权与连接身份
//! - `2.x.y`   货币
//! - `3.x.y`   钱包与账本
//! - `4.x.y`   交易流水
//! - `5.x.y`   钱包加入（原绑定）
//! - `6.x.y`   存储后端
//! - `7.x.y`   Bus
//! - `9.x.y`   内部
//!
//! 这些常量只作为 `error.code` 的稳定机器标识；**人类可读文案走 i18n**
//! （见 `src/i18n.rs` 的 `C_BUILTIN` 与 `i18n/*.toml`），两者不混用。

// ── 0 协议 ────────────────────────────────────────────────
pub const PARSE_ERROR: &str = "0.1.1";
pub const INVALID_REQUEST: &str = "0.1.2";
pub const METHOD_NOT_FOUND: &str = "0.1.3";
pub const INVALID_PARAMS: &str = "0.1.4";
pub const API_VERSION_UNSUPPORTED: &str = "0.1.5";
pub const INVALID_OPERATION: &str = "0.2.1";

// ── 1 鉴权 / 连接身份 ─────────────────────────────────────
pub const AUTH_FAILED: &str = "1.1.1";
pub const PLATFORM_ID_REQUIRED: &str = "1.2.1";
pub const PLATFORM_ID_INVALID: &str = "1.2.2";

// ── 2 货币 ────────────────────────────────────────────────
pub const CURRENCY_NOT_FOUND: &str = "2.1.1";
pub const CURRENCY_EXISTS: &str = "2.1.2";
pub const CURRENCY_MAIN_LOCKED: &str = "2.2.1";
pub const INVALID_AMOUNT: &str = "2.3.1";

// ── 3 钱包 / 账本 ─────────────────────────────────────────
pub const WALLET_NOT_FOUND: &str = "3.1.1";
pub const WALLET_EXISTS: &str = "3.1.2";
pub const INSUFFICIENT_BALANCE: &str = "3.2.1";
pub const WALLET_NOT_A_HOLDER: &str = "3.3.1";

// ── 4 交易流水 ────────────────────────────────────────────
pub const TRANSACTION_NOT_FOUND: &str = "4.1.1";
pub const INVALID_CURSOR: &str = "4.2.1";

// ── 5 钱包加入 ────────────────────────────────────────────
pub const JOIN_CODE_NOT_FOUND: &str = "5.1.1";
pub const JOIN_CODE_EXPIRED: &str = "5.1.2";
pub const JOIN_CODE_ALREADY_CLAIMED: &str = "5.1.3";
pub const JOIN_REQUEST_ALREADY_CLAIMED: &str = "5.2.1";
pub const JOIN_IDENTITY_MISMATCH: &str = "5.3.1";

// ── 6 存储 ────────────────────────────────────────────────
pub const STORAGE_ERROR: &str = "6.0.1";
pub const STORAGE_BACKEND_NOT_FOUND: &str = "6.1.1";
pub const STORAGE_CONFIG_INVALID: &str = "6.1.2";

// ── 7 Bus ─────────────────────────────────────────────────
pub const BUS_TARGET_NOT_FOUND: &str = "7.1.1";

// ── 9 内部 ────────────────────────────────────────────────
pub const INTERNAL_ERROR: &str = "9.0.1";

/// 错误码 → i18n key。让 `code` 保持稳定机器名，文案仍走你原有的多语言体系。
pub fn i18n_key(code: &str) -> String {
    format!("err.{}", code.replace('.', "_"))
}

++ b/src/i18n.rs
    ("ctl.decimals_range", "decimals must be 0-18"),,
    // ---- a.b.c 结构化错误码文案（err.<code 点换下划线>）----
    ("err.parse_error", "parse error: ${var:msg}"),
    ("err.invalid_request", "invalid request: ${var:msg}"),
    ("err.method_not_found", "method not found: ${var:msg}"),
    ("err.invalid_params", "invalid params: ${var:msg}"),
    ("err.api_version_unsupported", "unsupported api_version: ${var:version}"),
    ("err.invalid_operation", "invalid operation: ${var:msg}"),
    ("err.auth_failed", "authentication failed"),
    ("err.platform_id_required", "X-Platform-Id header is required"),
    ("err.platform_id_invalid", "X-Platform-Id is invalid"),
    ("err.currency_not_found", "currency not found: ${var:id}"),
    ("err.currency_exists", "currency already exists: ${var:id}"),
    ("err.currency_main_locked", "main currency cannot be deleted"),
    ("err.invalid_amount", "invalid amount: ${var:msg}"),
    ("err.wallet_not_found", "wallet not found: ${var:wallet_id}"),
    ("err.wallet_exists", "wallet already exists: ${var:wallet_id}"),
    ("err.wallet_not_a_holder", "platform uid is not a holder of wallet ${var:wallet_id}"),
    ("err.insufficient_balance", "insufficient balance: have ${var:available}, need ${var:required}"),
    ("err.transaction_not_found", "transaction not found: ${var:id}"),
    ("err.invalid_cursor", "invalid cursor: ${var:cursor}"),
    ("err.join_code_not_found", "join code not found: ${var:code}"),
    ("err.join_code_expired", "join code expired"),
    ("err.join_code_already_claimed", "join code already claimed: ${var:code}"),
    ("err.join_request_not_found", "join request not found"),
    ("err.join_identity_mismatch", "join code does not match platform_uid"),
    ("err.storage_error", "storage error: ${var:msg}"),
    ("err.storage_backend_not_found", "storage backend not found: ${var:id}"),
    ("err.storage_config_invalid", "storage config invalid: ${var:msg}"),
    ("err.bus_target_not_found", "no online connection for platform_id ${var:platform_id}"),
    ("err.internal_error", "internal error: ${var:msg}"),
++ b/src/lib.rs
pub mod bind_storage;
pub mod bus;
pub mod error_code;
++ b/src/models.rs

// ==================== 钱包 / 加入模型（新增，不影响上方旧结构）====================

/// 钱包持有关系：一个 puid 持有一个钱包；同一 wid 可被多条持有，同一 puid 也可持多个。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletMembership {
    pub wallet_id: String,
    pub platform_uid: String,
    pub created_at: i64,
}

/// 钱包加入请求：欲添加端只给 platform_uid，由后端发 8 位码；
/// 任意其它客户端携带自己的 puid + wid + 附加数据即可响应。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WalletJoinRequest {
    pub code: String,
    /// 欲添加端的平台 UID
    pub platform_uid: String,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_by: Option<JoinClaim>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JoinClaim {
    /// 响应端的平台 UID
    pub platform_uid: String,
    /// 响应端指定的钱包 ID
    pub wallet_id: String,
    pub username: Option<String>,
    pub nickname: Option<String>,
    /// 附加数据：数组 / 字符串 / 数字 / 对象都行，由欲添加端自行解释
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    pub claimed_at: i64,
}

// 钱包相关事件名
pub const EVENT_WALLET_CREATED: &str = "wallet.created";
pub const EVENT_WALLET_JOIN_REQUESTED: &str = "wallet.join_requested";
pub const EVENT_WALLET_JOIN_CLAIMED: &str = "wallet.join_claimed";
pub const EVENT_WALLET_MEMBER_ADDED: &str = "wallet.member_added";
pub const EVENT_BALANCE_CHANGED: &str = "balance_changed";
pub const EVENT_BUS_MESSAGE: &str = "bus.message";
++ b/src/rpc.rs
pub use crate::error_code::{PARSE_ERROR, INVALID_REQUEST, METHOD_NOT_FOUND, INVALID_PARAMS, AUTH_FAILED, CURRENCY_NOT_FOUND, ACCOUNT_NOT_FOUND, INSUFFICIENT_BALANCE, STORAGE_ERROR, BIND_CODE_INVALID, JOIN_REQUEST_NOT_FOUND, JOIN_REQUEST_ALREADY_CLAIMED, JOIN_IDENTITY_MISMATCH, WALLET_NOT_FOUND, WALLET_EXISTS};
// 错误码统一定义在 crate::error_code（a.b.c 点分格式），这里再导出保持兼容。

pub const INVALID_REQUEST: &str = crate::error_code::INVALID_REQUEST;
pub const METHOD_NOT_FOUND: &str = crate::error_code::METHOD_NOT_FOUND;
pub const INVALID_PARAMS: &str = crate::error_code::INVALID_PARAMS;
pub const AUTH_FAILED: &str = crate::error_code::AUTH_FAILED;
pub const CURRENCY_NOT_FOUND: &str = crate::error_code::CURRENCY_NOT_FOUND;
pub const ACCOUNT_NOT_FOUND: &str = crate::error_code::ACCOUNT_NOT_FOUND;
pub const INSUFFICIENT_BALANCE: &str = crate::error_code::INSUFFICIENT_BALANCE;
pub const STORAGE_ERROR: &str = crate::error_code::STORAGE_ERROR;
pub const BIND_CODE_INVALID: &str = crate::error_code::BIND_CODE_INVALID;
pub const EVENT_JOIN_REQUESTED: &str = "wallet.join_requested";
pub const EVENT_MEMBER_ADDED: &str = "wallet.member_added";
    pub code: &'static str,
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
            StorageError::JoinRequestNotFound => {
                RpcError::new(JOIN_REQUEST_NOT_FOUND, "join request not found".to_string())
            }
            StorageError::JoinRequestClaimed => RpcError::new(
                JOIN_REQUEST_ALREADY_CLAIMED,
                "join request already claimed".to_string(),
            ),
            StorageError::JoinIdentityMismatch => {
                RpcError::new(JOIN_IDENTITY_MISMATCH, "join request identity mismatch".to_string())
            }
            StorageError::WalletNotFound(w) => {
                RpcError::new(WALLET_NOT_FOUND, format!("wallet not found: {w}"))
            }
            StorageError::WalletExists(w) => {
                RpcError::new(WALLET_EXISTS, format!("wallet already exists: {w}"))
            }
    let api_version_ok = matches!(object.get("api_version").and_then(Value::as_str), Some("1.0"));
            RpcError::new(INVALID_REQUEST, "Invalid Request: api_version must be \"1.0\""),
    let client_platform_id = state.clients.get(&client_id).map(|c| c.platform_id.clone()).unwrap_or_default();
        // ==== 1.0 钱包 / 加入 / Bus ====
        "wallet.create" => {
            let wid = req_str(&data, "wallet_id")?;
            let puid = req_str(&data, "platform_uid")?;
            if state.storage.wallet_exists(&wid).await? {
                return Err(RpcError::new(WALLET_EXISTS, format!("wallet already exists: {wid}")));
            }
            state.storage.create_wallet(&wid).await?;
            state.storage.add_holder(&wid, &puid).await?;
            Ok((json!({"wallet_id": wid, "platform_uid": puid, "created": true}), Vec::new()))
        }
        "wallet.add" => {
            // 欲添加端只发平台 UID（puid），后端出码落库
            let puid = req_str(&data, "platform_uid")?;
            let code = crate::bind_storage::generate_join_code(&state.join_code_charset, state.join_code_length);
            let expires_at = now().saturating_add(state.join_code_ttl as i64);
            let req = WalletJoinRequest { code: code.clone(), platform_uid: puid.clone(), expires_at, claimed_by: None };
            state.storage.save_join_request(&req).await?;
            let ev = Event { event: EVENT_JOIN_REQUESTED.into(), data: json!({"code": code, "platform_uid": puid, "expires_at": expires_at}), created_at: now() };
            let b = Broadcast { uid: puid.clone(), method: EVENT_JOIN_REQUESTED.to_string(), params: ev.data.clone() };
            Ok((json!({"code": code, "platform_uid": puid, "expires_at": expires_at}), vec![b]))
        }
        "wallet.respond" => {
            // 任意另一客户端响应：给 puid(响应端) + wid + username/nickname + 可选 data
            let code = req_str(&data, "code")?;
            let wid = req_str(&data, "wallet_id")?;
            let puid = req_str(&data, "platform_uid")?;
            let username = opt_str(&data, "username");
            let nickname = opt_str(&data, "nickname");
            let extra = data.get("data").filter(|v| !v.is_null());
            let claim = JoinClaim { platform_uid: puid.clone(), wallet_id: wid.clone(), username, nickname, data: extra.cloned(), claimed_at: now() };
            let req = state.storage.claim_join_request(&code, &claim).await.map_err(|e| RpcError::from(e))?;
            if !state.storage.wallet_exists(&wid).await? {
                return Err(RpcError::new(WALLET_NOT_FOUND, format!("wallet not found: {wid}")));
            }
            state.storage.add_holder(&wid, &puid).await?;
            // 给欲添加端：告诉他添加成功 + 对方 puid / 平台 ID(连接级) / 附加数据
            let target_uid = req.platform_uid.clone();
            let payload = json!({
                "code": code, "success": true, "wallet_id": wid,
                "platform_uid": puid, "platform_id": client_platform_id,
                "username": claim.username, "nickname": claim.nickname, "data": claim.data,
            });
            let b1 = Broadcast { uid: target_uid, method: "wallet.add_result".to_string(), params: payload };
            let b2 = Broadcast { uid: puid.clone(), method: EVENT_MEMBER_ADDED.to_string(), params: json!({"wallet_id": wid, "platform_uid": req.platform_uid}) };
            Ok((json!({"ok": true, "code": code, "wallet_id": wid}), vec![b1, b2]))
        }
        "bus.send" => {
            // 发送方携带平台 ID（连接级 X-Platform-Id）；data 任意；platform_id 缺省则发给所有
            let target = opt_str(&data, "platform_id");
            let payload = data.get("data").cloned().unwrap_or(Value::Null);
            let from = client_platform_id.clone();
            let (method, params, uid_key) = match target {
                Some(t) => ("bus.message".to_string(), json!({"from_platform_id": from, "platform_id": t, "data": payload}), t),
                None => ("bus.message".to_string(), json!({"from_platform_id": from, "data": payload, "broadcast": true}), String::new()),
            };
            // uid 为空 + 特殊标记：server 层按 platform_id 定向 / 全体扇出（Broadcast 扩展字段）
            let target_platform = if uid_key.is_empty() { None } else { Some(uid_key) };
            let bus_msg = serde_json::json!({"api_version":"1.0","action":"bus.message","data":params});
            let text = serde_json::to_string(&bus_msg).unwrap_or_default();
            let n = crate::server::broadcast_bus(&state.clients, target_platform.as_deref(), &from, text);
            Ok((json!({"delivered": n > 0, "delivered_to": n}), Vec::new()))
        }

fn req_str(d: &Value, k: &str) -> Result<String, RpcError> {
    serde_json::Value::as_str(d.get(k).ok_or_else(|| invalid_params(format!("missing {k}")))?)
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid_params(format!("{k} must be a non-empty string")))
}
fn opt_str(d: &Value, k: &str) -> Option<String> {
    d.get(k).and_then(serde_json::Value::as_str).filter(|s| !s.is_empty()).map(|s| s.to_string())
}
++ b/src/server.rs
use crate::bus::PLATFORM_ID_HEADER as PLATFORM_ID_HEADER_NAME;
    pub join_code_length: usize,
    pub join_code_ttl: i64,
    pub join_code_charset: String,
        let join = crate::config::JoinConfig::default();
        Self::new_with_join(storage, bind, auth, &join)
    }

    pub fn new_with_join(storage: Arc<dyn Storage>, bind: Arc<BindBus>, auth: Arc<AuthManager>, join: &crate::config::JoinConfig) -> Arc<Self> {
            join_code_length: join.code_length,
            join_code_ttl: join.code_ttl_secs as i64,
            join_code_charset: join.charset.clone(),
    /// 连接级平台身份（握手头 X-Platform-Id；合法非空 UTF-8）
    pub platform_id: String,
/// Bus 定向/广播推送：target=None 广播给除发送方外的所有连接；Some(pid) 只发该平台连接。返回送达数。
pub fn broadcast_bus(
    clients: &DashMap<u64, ClientInfo>,
    target_platform: Option<&str>,
    from_platform: &str,
    text: String,
) -> usize {
    let mut n = 0;
    for entry in clients.iter() {
        let c = entry.value();
        match target_platform {
            Some(t) => if c.platform_id == t && c.platform_id != from_platform {
                if c.sender.send(Message::Text(text.clone())).is_ok() { n += 1; }
            },
            None => if c.platform_id != from_platform && !c.platform_id.is_empty() {
                if c.sender.send(Message::Text(text.clone())).is_ok() { n += 1; }
            },
        }
    }
    n
}

    let captured_pid = std::sync::Arc::new(std::sync::Mutex::new(Option::<String>::None));
    let pid_slot = captured_pid.clone();
            if let Some(v) = request.headers().get(PLATFORM_ID_HEADER_NAME).and_then(|v| v.to_str().ok()) {
                let t = v.trim().to_string();
                if !t.is_empty() && !t.chars().any(|c| c.is_control()) && t.len() <= 255 {
                    if let Ok(mut g) = pid_slot.lock() { *g = Some(t); }
                }
            }

            return Ok(response);
    let platform_id = captured_pid.lock().ok().and_then(|g| g.clone()).unwrap_or_default();
            platform_id: platform_id.clone(),
