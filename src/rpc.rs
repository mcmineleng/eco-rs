use std::collections::{BTreeSet, HashMap, HashSet};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::models::{
    now, Currency, CurrencyUpdate, Event, WalletJoinRequest, WalletMembership,
};
use crate::bind_storage::generate_join_code;
use crate::server::{AppState, Broadcast, ClientInfo};
use crate::storage::StorageError;

// Protocol version + application error codes.
// 错误码统一定义在 `crate::error_code`（`a.b.c` 字符串），此处再导出以兼容既有引用。
pub use crate::error_code::{
    AUTH_FAILED, CURRENCY_NOT_FOUND, INSUFFICIENT_BALANCE, INVALID_PARAMS, INVALID_REQUEST,
    JOIN_CODE_NOT_FOUND, METHOD_NOT_FOUND, PARSE_ERROR, STORAGE_ERROR, WALLET_EXISTS,
    WALLET_LAST_HOLDER, WALLET_NOT_FOUND, WALLET_NOT_A_HOLDER,
};
/// 钱包/账户不存在。
pub const ACCOUNT_NOT_FOUND: &str = WALLET_NOT_FOUND;
/// 加入码无效（兼容别名）。
pub const BIND_CODE_INVALID: &str = JOIN_CODE_NOT_FOUND;

pub const EVENT_BALANCE_CHANGED: &str = "balance_changed";
pub const EVENT_JOIN_REQUESTED: &str = "wallet.join_requested";
pub const EVENT_JOIN_RESULT: &str = "wallet.add_result";
pub const EVENT_WALLET_REMOVED: &str = "wallet.removed";
const JOIN_CHARSET_ALNUM: &str = "ABCDEFGHJKMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789";
const JOIN_CHARSET_NUM: &str = "0123456789";
const JOIN_CHARSET_HEX: &str = "0123456789abcdef";
pub(crate) const KNOWN_EVENTS: [&str; 4] = [
    EVENT_BALANCE_CHANGED,
    EVENT_JOIN_REQUESTED,
    EVENT_JOIN_RESULT,
    EVENT_WALLET_REMOVED,
];

const DEFAULT_TX_LIMIT: i64 = 20;
const MAX_TX_LIMIT: i64 = 200;
const MAX_CURRENCY_ID_LEN: usize = 200;
const MAX_SYMBOL_LEN: usize = 200;
const MAX_DISPLAY_NAME_LEN: usize = 200;
const MAX_DISPLAY_NAME_KEY_LEN: usize = 64;
/// Max characters per locale entry in `description` (generous: descriptions
/// can hold paragraphs, unlike the short `display_names`).
const MAX_DESCRIPTION_LEN: usize = 2000;
const MAX_DESCRIPTION_KEY_LEN: usize = 64;

#[derive(Debug)]
pub struct RpcError {
    pub code: &'static str,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }
}

impl From<StorageError> for RpcError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::CurrencyNotFound(id) => {
                RpcError::new(CURRENCY_NOT_FOUND, format!("currency not found: {id}"))
            }
            StorageError::AccountNotFound { uid, currency } => RpcError::new(
                ACCOUNT_NOT_FOUND,
                format!("account not found: {uid}/{currency}"),
            ),
            StorageError::InsufficientBalance {
                uid,
                currency,
                available,
                required,
            } => RpcError::new(
                INSUFFICIENT_BALANCE,
                format!(
                    "insufficient balance for {uid} in {currency}: have {available}, need {required}"
                ),
            )
            .with_data(json!({
                "uid": uid,
                "currency": currency,
                "available": available,
                "required": required,
            })),
            StorageError::WalletNotFound(msg) => {
                RpcError::new(WALLET_NOT_FOUND, format!("wallet not found: {msg}"))
            }
            StorageError::WalletExists(msg) => {
                RpcError::new(WALLET_EXISTS, format!("wallet already exists: {msg}"))
            }
            StorageError::NotWalletHolder { puid, wallet_id } => RpcError::new(
                WALLET_NOT_A_HOLDER,
                format!("{puid} does not hold {wallet_id}"),
            ),
            StorageError::LastWalletHolder(wid) => {
                RpcError::new(WALLET_LAST_HOLDER, format!("cannot remove the last holder of {wid}"))
            }
            StorageError::CurrencyExists(id) => {
                RpcError::new(STORAGE_ERROR, format!("currency already exists: {id}"))
            }
            StorageError::InvalidAmount(msg)
            | StorageError::InvalidCursor(msg)
            | StorageError::InvalidOperation(msg) => {
                RpcError::new(INVALID_PARAMS, format!("Invalid params: {msg}"))
            }
            StorageError::Backend(msg) => {
                RpcError::new(STORAGE_ERROR, format!("storage error: {msg}"))
            }
            StorageError::Config(msg) => {
                RpcError::new(STORAGE_ERROR, format!("storage config error: {msg}"))
            }
            StorageError::Io(err) => RpcError::new(STORAGE_ERROR, format!("storage I/O error: {err}")),
            StorageError::Serialization(err) => {
                RpcError::new(STORAGE_ERROR, format!("storage serialization error: {err}"))
            }
        }
    }
}

#[derive(Debug)]
pub struct RpcOutcome {
    /// `None` for notifications (requests without an `id`).
    pub response: Option<Value>,
    pub broadcasts: Vec<Broadcast>,
}

impl RpcOutcome {
    fn response(payload: Value) -> Self {
        Self {
            response: Some(payload),
            broadcasts: Vec::new(),
        }
    }

    fn notification(broadcasts: Vec<Broadcast>) -> Self {
        Self {
            response: None,
            broadcasts,
        }
    }
}

/// Error response for a frame that is not valid request text (used by the
/// server for malformed binary frames and similar transport-level errors).
pub fn invalid_request_outcome(message: impl Into<String>) -> RpcOutcome {
    RpcOutcome::response(error_response(
        Value::Null,
        RpcError::new(INVALID_REQUEST, message),
    ))
}

/// Handle one incoming text frame (api_version/action/data envelope).
pub async fn handle_text(state: &AppState, client_id: u64, text: &str) -> RpcOutcome {
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(err) => {
            return RpcOutcome::response(error_response(
                Value::Null,
                RpcError::new(PARSE_ERROR, format!("Parse error: {err}")),
            ))
        }
    };

    let Some(object) = value.as_object() else {
        // Batch requests (arrays) are not part of this protocol.
        return RpcOutcome::response(error_response(
            Value::Null,
            RpcError::new(
                INVALID_REQUEST,
                "Invalid Request: expected a single request object",
            ),
        ));
    };

    let id_present = object.contains_key("id");
    let raw_id = object.get("id").cloned();
    let valid_id = match &raw_id {
        None => false,
        Some(id) => id.is_string() || id.is_number() || id.is_null(),
    };
    if id_present && !valid_id {
        return RpcOutcome::response(error_response(
            Value::Null,
            RpcError::new(INVALID_REQUEST, "Invalid Request: id must be string, number or null"),
        ));
    }
    let response_id = raw_id.clone().unwrap_or(Value::Null);
    let is_notification = !id_present;

    let action = match object.get("action").and_then(Value::as_str) {
        Some(action) if !action.is_empty() => action.to_string(),
        _ => {
            return RpcOutcome::response(error_response(
                response_id,
                RpcError::new(INVALID_REQUEST, "Invalid Request: action must be a non-empty string"),
            ))
        }
    };

    let data = match object.get("data") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => {
            if is_notification {
                return RpcOutcome::notification(Vec::new());
            }
            return RpcOutcome::response(error_response(
                response_id,
                RpcError::new(INVALID_PARAMS, "Invalid data: data must be an object"),
            ));
        }
    };

    let actor_platform = state.clients.get(&client_id).and_then(|c| c.platform_id.clone());
    match dispatch(state, client_id, &action, data, actor_platform).await {
        Ok((result, broadcasts)) => {
            if is_notification {
                RpcOutcome::notification(broadcasts)
            } else {
                RpcOutcome {
                    response: Some(success_response(response_id, result)),
                    broadcasts,
                }
            }
        }
        Err(err) => {
            if is_notification {
                RpcOutcome::notification(Vec::new())
            } else {
                RpcOutcome::response(error_response(response_id, err))
            }
        }
    }
}

fn success_response(id: Value, result: Value) -> Value {
    json!({
        "api_version": "1.0",
        "result": result,
        "id": id,
    })
}

fn error_response(id: Value, err: RpcError) -> Value {
    let mut error = Map::new();
    error.insert("code".to_string(), Value::from(err.code));
    error.insert("message".to_string(), Value::String(err.message));
    if let Some(data) = err.data {
        error.insert("data".to_string(), data);
    }
    json!({
        "api_version": "1.0",
        "error": Value::Object(error),
        "id": id,
    })
}

fn parse_params<T: DeserializeOwned>(params: Map<String, Value>) -> Result<T, RpcError> {
    serde_json::from_value(Value::Object(params))
        .map_err(|err| RpcError::new(INVALID_PARAMS, format!("Invalid params: {err}")))
}

fn invalid_params(message: impl Into<String>) -> RpcError {
    RpcError::new(INVALID_PARAMS, format!("Invalid params: {}", message.into()))
}

fn require_non_empty(field: &str, value: &str) -> Result<(), RpcError> {
    if value.trim().is_empty() {
        Err(invalid_params(format!("{field} must not be empty")))
    } else {
        Ok(())
    }
}

fn validate_currency_id(field: &str, value: &str) -> Result<(), RpcError> {
    require_non_empty(field, value)?;
    if value.chars().count() > MAX_CURRENCY_ID_LEN {
        return Err(invalid_params(format!(
            "{field} must be at most {MAX_CURRENCY_ID_LEN} characters"
        )));
    }
    if value.chars().any(|ch| ch.is_control()) {
        return Err(invalid_params(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(())
}

fn validate_amount(amount: i64) -> Result<(), RpcError> {
    if amount <= 0 {
        Err(invalid_params("amount must be a positive integer"))
    } else {
        Ok(())
    }
}

fn validate_decimals(decimals: u8) -> Result<(), RpcError> {
    if decimals > 18 {
        Err(invalid_params("decimals must be between 0 and 18"))
    } else {
        Ok(())
    }
}

fn validate_symbol(value: &str) -> Result<(), RpcError> {
    if value.chars().count() > MAX_SYMBOL_LEN {
        return Err(invalid_params(format!(
            "symbol must be at most {MAX_SYMBOL_LEN} characters"
        )));
    }
    if value.chars().any(|ch| ch.is_control()) {
        return Err(invalid_params("symbol must not contain control characters"));
    }
    Ok(())
}

fn validate_display_names(map: &HashMap<String, String>) -> Result<(), RpcError> {
    for (key, value) in map {
        if key.trim().is_empty() {
            return Err(invalid_params(
                "display_names keys must not be empty (use a locale tag like \"zh\")",
            ));
        }
        if key.chars().count() > MAX_DISPLAY_NAME_KEY_LEN {
            return Err(invalid_params(format!(
                "display_names key {key:?} must be at most {MAX_DISPLAY_NAME_KEY_LEN} characters"
            )));
        }
        if key.chars().any(|ch| ch.is_control()) {
            return Err(invalid_params(format!(
                "display_names key {key:?} must not contain control characters"
            )));
        }
        if value.chars().count() > MAX_DISPLAY_NAME_LEN {
            return Err(invalid_params(format!(
                "display_names value for {key:?} must be at most {MAX_DISPLAY_NAME_LEN} characters"
            )));
        }
        if value.chars().any(|ch| ch.is_control()) {
            return Err(invalid_params(format!(
                "display_names value for {key:?} must not contain control characters"
            )));
        }
    }
    Ok(())
}

/// A control char is allowed in `description` only if it is "printable
/// whitespace": newline (`\n`), carriage return (`\r`) or tab (`\t`).
/// Everything else in the C0/C1 range (TTY control chars like bell, ESC,
/// backspace, cursor movement, DEL, …) is rejected, because it has no
/// meaningful representation in Minecraft / chat boxes.
fn is_allowed_description_char(ch: char) -> bool {
    if ch.is_control() {
        matches!(ch, '\n' | '\r' | '\t')
    } else {
        true
    }
}

fn validate_description(map: &HashMap<String, String>) -> Result<(), RpcError> {
    for (key, value) in map {
        if key.trim().is_empty() {
            return Err(invalid_params(
                "description keys must not be empty (use a locale tag like \"zh\")",
            ));
        }
        if key.chars().count() > MAX_DESCRIPTION_KEY_LEN {
            return Err(invalid_params(format!(
                "description key {key:?} must be at most {MAX_DESCRIPTION_KEY_LEN} characters"
            )));
        }
        if key.chars().any(|ch| ch.is_control()) {
            return Err(invalid_params(format!(
                "description key {key:?} must not contain control characters"
            )));
        }
        if value.chars().count() > MAX_DESCRIPTION_LEN {
            return Err(invalid_params(format!(
                "description value for {key:?} must be at most {MAX_DESCRIPTION_LEN} characters"
            )));
        }
        if let Some(bad) = value.chars().find(|ch| !is_allowed_description_char(*ch)) {
            return Err(invalid_params(format!(
                "description value for {key:?} must not contain TTY control characters (only \\n, \\r and \\t are allowed as escapes); found U+{:04X}",
                bad as u32
            )));
        }
    }
    Ok(())
}

async fn resolve_currency(
    state: &AppState,
    requested: Option<String>,
) -> Result<String, RpcError> {
    match requested {
        Some(currency) => {
            if currency.trim().is_empty() {
                return Err(invalid_params("currency must not be empty"));
            }
            Ok(currency)
        }
        None => match state.storage.get_main_currency().await? {
            Some(currency) if !currency.trim().is_empty() => Ok(currency),
            _ => Err(RpcError::new(
                CURRENCY_NOT_FOUND,
                "no main currency configured",
            )),
        },
    }
}

fn events_to_broadcasts(events: Vec<Event>) -> Vec<Broadcast> {
    events
        .into_iter()
        .filter_map(|event| {
            let uid = event.target_uid()?.to_string();
            Some(Broadcast {
                uid,
                method: event.event,
                params: event.data,
            })
        })
        .collect()
}

fn to_value<T: serde::Serialize>(value: &T) -> Result<Value, RpcError> {
    serde_json::to_value(value)
        .map_err(|err| RpcError::new(STORAGE_ERROR, format!("serialization error: {err}")))
}

#[derive(Debug, Deserialize)]
struct CurrencyCreateParams {
    id: String,
    #[serde(default)]
    display_names: HashMap<String, String>,
    #[serde(default)]
    description: HashMap<String, String>,
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    decimals: u8,
}

#[derive(Debug, Deserialize)]
struct CurrencyUpdateParams {
    id: String,
    #[serde(default)]
    new_id: Option<String>,
    #[serde(default)]
    display_names: Option<HashMap<String, String>>,
    #[serde(default)]
    description: Option<HashMap<String, String>>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    decimals: Option<u8>,
}

#[derive(Debug, Deserialize)]
struct CurrencyIdParams {
    id: String,
}

#[derive(Debug, Default, Deserialize)]
struct EmptyParams {}

#[derive(Debug, Deserialize)]
struct TransferParams {
    from: String,
    to: String,
    amount: i64,
    #[serde(default)]
    currency: Option<String>,
    #[serde(default)]
    memo: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MintParams {
    to: String,
    amount: i64,
    #[serde(default)]
    currency: Option<String>,
    #[serde(default)]
    memo: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BurnParams {
    from: String,
    amount: i64,
    #[serde(default)]
    currency: Option<String>,
    #[serde(default)]
    memo: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TransactionListParams {
    uid: String,
    #[serde(default)]
    currency: Option<String>,
    #[serde(default)]
    limit: Option<i64>,
    #[serde(default)]
    cursor: Option<String>,
}

// ── 钱包相关参数 ────────────────────────────────────
#[derive(Debug, Default, Deserialize)]
struct WalletCreateParams {
    /// 显式指定钱包 ID；不传则服务端生成。
    #[serde(default)]
    wallet_id: Option<String>,
    /// 以哪个 platform_uid 的身份创建。
    platform_uid: Option<String>,
    /// 显式以其它平台身份操作。
    #[serde(default)]
    platform_id: Option<String>,
    /// 是否置为默认钱包。
    #[serde(default)]
    is_default: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct WalletListParams {
    #[serde(default)]
    platform_uid: Option<String>,
    #[serde(default)]
    platform_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct WalletRefParams {
    #[serde(default)]
    wallet_id: Option<String>,
    #[serde(default)]
    platform_uid: Option<String>,
    #[serde(default)]
    platform_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct WalletAddParams {
    platform_uid: String,
    #[serde(default)]
    platform_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct WalletRespondParams {
    code: String,
    wallet_id: String,
    #[serde(default)]
    platform_uid: Option<String>,
    #[serde(default)]
    platform_id: Option<String>,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    nickname: Option<String>,
    #[serde(default)]
    data: Option<Value>,
}

/// 解析操作身份：(platform_id, platform_uid)。
/// `platform_id` 显式传入时视为以他人客户端身份操作；不传则用连接自身。
fn resolve_actor(
    client_platform: Option<&str>,
    explicit_pid: Option<String>,
    explicit_puid: Option<String>,
) -> Result<(Option<String>, String), RpcError> {
    let pid = explicit_pid
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .or_else(|| client_platform.map(|v| v.to_string()));
    let puid = explicit_puid
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid_params("platform_uid is required"))?;
    require_non_empty("platform_uid", &puid)?;
    Ok((pid, puid))
}

fn public_wallet(m: &WalletMembership) -> Value {
    json!({
        "wallet_id": m.wallet_id,
        "is_default": m.is_default,
        "created_at": m.created_at,
    })
}

/// 钱包 ID 规范化：去空白并做基本合法性校验，返回原值（钱包 ID 即主键，无需映射）。
fn require_wallet(raw: &str) -> Result<&str, RpcError> {
    let trimmed = raw.trim();
    require_non_empty("wallet_id", trimmed)?;
    Ok(trimmed)
}

async fn dispatch(
    state: &AppState,
    _client_id: u64,
    method: &str,
    params: Map<String, Value>,
    actor_platform: Option<String>,
) -> Result<(Value, Vec<Broadcast>), RpcError> {
    match method {
        "wallet.create" => {
            let p: WalletCreateParams = parse_params(params)?;
            let (pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, p.platform_uid)?;
            let wid = p.wallet_id.as_deref().map(|v| v.trim()).filter(|v| !v.is_empty());
            if let Some(w) = wid {
                require_non_empty("wallet_id", w)?;
            }
            let membership = state
                .storage
                .create_wallet(wid, &puid, p.is_default.unwrap_or(false))
                .await?;
            let mut result = public_wallet(&membership);
            if let Some(obj) = result.as_object_mut() {
                obj.insert("platform_uid".into(), json!(puid));
                if let Some(v) = pid { obj.insert("platform_id".into(), json!(v)); }
            }
            Ok((result, Vec::new()))
        }
        "wallet.list" => {
            let p: WalletListParams = parse_params(params)?;
            let (_pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, p.platform_uid)?;
            let wallets = state.storage.list_wallets(&puid).await?;
            let default_wallet_id = state.storage.get_default_wallet(&puid).await?;
            Ok((
                json!({
                    "wallets": wallets,
                    "default_wallet_id": default_wallet_id,
                    "platform_uid": puid,
                }),
                Vec::new(),
            ))
        }
        "wallet.default" => {
            let p: WalletRefParams = parse_params(params)?;
            let (_pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, p.platform_uid)?;
            match p.wallet_id.as_deref().map(|v| v.trim()).filter(|v| !v.is_empty()) {
                Some(wid) => {
                    state.storage.set_default_wallet(&puid, wid).await?;
                    Ok((json!({"wallet_id": wid, "is_default": true, "platform_uid": puid}), Vec::new()))
                }
                None => {
                    let wid = state.storage.get_default_wallet(&puid).await?;
                    Ok((json!({"wallet_id": wid, "platform_uid": puid}), Vec::new()))
                }
            }
        }
        "wallet.remove" => {
            let p: WalletRefParams = parse_params(params)?;
            let (_pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, p.platform_uid)?;
            let wid = state.storage.resolve_wallet(&puid, p.wallet_id.as_deref()).await?;
            let outcome = state.storage.remove_wallet(&puid, &wid).await?;
            let mut broadcasts = Vec::new();
            if !outcome.has_other_holders {
                broadcasts.push(Broadcast {
                    uid: wid.clone(),
                    method: EVENT_WALLET_REMOVED.into(),
                    params: json!({"wallet_id": wid, "platform_uid": puid}),
                });
            }
            Ok((json!({"ok": true, "wallet_id": wid, "removed": true}), broadcasts))
        }
        "wallet.add" => {
            let p: WalletAddParams = parse_params(params)?;
            let (pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, Some(p.platform_uid))?;
            let cfg = state.config.join.clone();
            let code = generate_join_code(&cfg.code_charset, cfg.code_length);
            let now_ts = now();
            let req = WalletJoinRequest {
                code: code.clone(),
                platform_uid: puid.clone(),
                created_at: now_ts,
                expires_at: now_ts + cfg.code_ttl as i64,
                claimed: false,
                responder_puid: None,
                responder_platform_id: None,
                wallet_id: None,
                username: None,
                nickname: None,
                data: None,
            };
            state.storage.save_join_request(req.clone()).await?;
            let evt = json!({
                "code": code,
                "platform_uid": puid,
                "platform_id": pid,
                "expires_at": req.expires_at,
            });
            Ok((
                json!({"code": code, "expires_at": req.expires_at, "platform_uid": req.platform_uid}),
                vec![Broadcast { uid: code.clone(), method: EVENT_JOIN_REQUESTED.into(), params: evt }],
            ))
        }
        "wallet.respond" => {
            let p: WalletRespondParams = parse_params(params)?;
            let (pid, puid) = resolve_actor(actor_platform.as_deref(), p.platform_id, p.platform_uid)?;
            let wid = require_wallet(&p.wallet_id)?.to_string();
            if !state.storage.holds_wallet(&puid, &wid).await? {
                return Err(RpcError::new(WALLET_NOT_A_HOLDER, format!("{puid} does not hold {wid}")));
            }
            let claimed = state
                .storage
                .claim_join_request(
                    p.code.trim(),
                    &puid,
                    pid.as_deref().unwrap_or(""),
                    &wid,
                    p.username.clone(),
                    p.nickname.clone(),
                    p.data.clone(),
                )
                .await?;
            // 通知欲添加端：添加成功 + 对方身份 + 附加数据
            let result_evt = json!({
                "code": claimed.code,
                "wallet_id": wid,
                "platform_id": claimed.responder_platform_id,
                "platform_uid": puid,
                "username": claimed.username,
                "nickname": claimed.nickname,
                "data": claimed.data,
            });
            Ok((
                json!({"ok": true, "code": claimed.code, "wallet_id": wid}),
                vec![Broadcast {
                    uid: claimed.code.clone(),
                    method: EVENT_JOIN_RESULT.into(),
                    params: result_evt,
                }],
            ))
        }
        "currency.create" => {
            let p: CurrencyCreateParams = parse_params(params)?;
            validate_currency_id("id", &p.id)?;
            validate_decimals(p.decimals)?;
            validate_symbol(&p.symbol)?;
            validate_display_names(&p.display_names)?;
            validate_description(&p.description)?;
            let currency = Currency {
                id: p.id,
                display_names: p.display_names,
                description: p.description,
                symbol: p.symbol,
                decimals: p.decimals,
                created_at: now(),
                total_supply: 0,
            };
            let created = state.storage.create_currency(currency).await?;
            Ok((to_value(&created)?, Vec::new()))
        }
        "currency.update" => {
            let p: CurrencyUpdateParams = parse_params(params)?;
            validate_currency_id("id", &p.id)?;
            if let Some(new_id) = p.new_id.as_deref() {
                validate_currency_id("new_id", new_id)?;
            }
            if let Some(decimals) = p.decimals {
                validate_decimals(decimals)?;
            }
            if let Some(symbol) = p.symbol.as_deref() {
                validate_symbol(symbol)?;
            }
            if let Some(display_names) = p.display_names.as_ref() {
                validate_display_names(display_names)?;
            }
            if let Some(description) = p.description.as_ref() {
                validate_description(description)?;
            }
            let update = CurrencyUpdate {
                new_id: p.new_id,
                display_names: p.display_names,
                description: p.description,
                symbol: p.symbol,
                decimals: p.decimals,
            };
            let updated = state.storage.update_currency(&p.id, update).await?;
            Ok((to_value(&updated)?, Vec::new()))
        }
        "currency.get" => {
            let p: CurrencyIdParams = parse_params(params)?;
            validate_currency_id("id", &p.id)?;
            let currency = state.storage.get_currency(&p.id).await?;
            Ok((to_value(&currency)?, Vec::new()))
        }
        "currency.list" => {
            let _: EmptyParams = parse_params(params)?;
            let currencies = state.storage.list_currencies().await?;
            let main_currency = state.storage.get_main_currency().await?;
            Ok((
                json!({
                    "currencies": to_value(&currencies)?,
                    "main_currency": main_currency,
                }),
                Vec::new(),
            ))
        }
        "currency.set_main" => {
            let p: CurrencyIdParams = parse_params(params)?;
            validate_currency_id("id", &p.id)?;
            // The storage layer accepts any id so config can seed a main
            // currency before it is created; the RPC requires it to exist.
            state.storage.get_currency(&p.id).await?;
            state.storage.set_main_currency(&p.id).await?;
            Ok((json!({"ok": true, "main_currency": p.id}), Vec::new()))
        }
        "currency.delete" => {
            let p: CurrencyIdParams = parse_params(params)?;
            validate_currency_id("id", &p.id)?;
            state.storage.delete_currency(&p.id).await?;
            Ok((json!({"ok": true}), Vec::new()))
        }
        "transfer" => {
            let p: TransferParams = parse_params(params)?;
            require_wallet(&p.from)?;
            require_wallet(&p.to)?;
            if p.from == p.to {
                return Err(invalid_params("from and to must be different accounts"));
            }
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_transfer(require_wallet(&p.from)?, require_wallet(&p.to)?, &currency, p.amount, p.memo)
                .await?;
            let result = json!({
                "tx_id": outcome.tx.id,
                "success": true,
                "from_balance": outcome.from_balance.unwrap_or(0),
                "to_balance": outcome.to_balance.unwrap_or(0),
            });
            Ok((result, events_to_broadcasts(outcome.events)))
        }
        "mint" => {
            let p: MintParams = parse_params(params)?;
            require_wallet(&p.to)?;
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_mint(require_wallet(&p.to)?, &currency, p.amount, p.memo)
                .await?;
            let new_balance = outcome.to_balance.unwrap_or(0);
            let result = json!({
                "tx_id": outcome.tx.id,
                "success": true,
                "currency": currency,
                "to_balance": new_balance,
                "balance": new_balance,
            });
            Ok((result, events_to_broadcasts(outcome.events)))
        }
        "burn" => {
            let p: BurnParams = parse_params(params)?;
            require_wallet(&p.from)?;
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_burn(require_wallet(&p.from)?, &currency, p.amount, p.memo)
                .await?;
            let new_balance = outcome.from_balance.unwrap_or(0);
            let result = json!({
                "tx_id": outcome.tx.id,
                "success": true,
                "currency": currency,
                "from_balance": new_balance,
                "balance": new_balance,
            });
            Ok((result, events_to_broadcasts(outcome.events)))
        }
        "transaction.list" => {
            let p: TransactionListParams = parse_params(params)?;
            require_wallet(&p.uid)?;
            let currency = resolve_currency(state, p.currency).await?;
            let limit = p.limit.unwrap_or(DEFAULT_TX_LIMIT);
            if limit <= 0 {
                return Err(invalid_params("limit must be a positive integer"));
            }
            let limit = limit.min(MAX_TX_LIMIT);
            let cursor = p.cursor.filter(|cursor| !cursor.is_empty());

            // Fetch one extra row to determine whether another page exists.
            let mut transactions = state
                .storage
                .list_transactions(require_wallet(&p.uid)?, &currency, limit + 1, cursor.as_deref())
                .await?;
            let has_more = transactions.len() as i64 > limit;
            if has_more {
                transactions.truncate(limit as usize);
            }
            let next_cursor = if has_more {
                transactions.last().map(|tx| tx.id.clone())
            } else {
                None
            };
            Ok((
                json!({
                    "transactions": to_value(&transactions)?,
                    "next_cursor": next_cursor,
                }),
                Vec::new(),
            ))
        }
        other => Err(RpcError::new(
            METHOD_NOT_FOUND,
            format!("Method not found: {other}"),
        )),
    }
}

fn normalize_event_types(
    event_types: Option<Vec<String>>,
) -> Result<Option<HashSet<String>>, RpcError> {
    let Some(event_types) = event_types else {
        return Ok(None);
    };
    if event_types.is_empty() {
        return Ok(None);
    }
    let unique: BTreeSet<String> = event_types.into_iter().collect();
    for event_type in &unique {
        if !KNOWN_EVENTS.contains(&event_type.as_str()) {
            return Err(invalid_params(format!(
                "unknown event type {event_type:?}; expected one of {:?}",
                KNOWN_EVENTS
            )));
        }
    }
    Ok(Some(unique.into_iter().collect()))
}
