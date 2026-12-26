use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Current Unix timestamp in seconds.
pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Current Unix timestamp in seconds (alias for now).
pub fn now_ts() -> i64 {
    now()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Currency {
    pub id: String,
    #[serde(default)]
    pub display_names: HashMap<String, String>,
    /// Multi-language description. Key is a locale tag (e.g. "zh", "en"),
    /// value is free text. Newlines / tabs / escapes are allowed, but TTY
    /// control characters are rejected (see `validate_description`).
    #[serde(default)]
    pub description: HashMap<String, String>,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub decimals: u8,
    pub created_at: i64,
    #[serde(default)]
    pub total_supply: i64,
}

/// Fields that can be changed by `currency.update`.
#[derive(Debug, Clone, Default)]
pub struct CurrencyUpdate {
    pub new_id: Option<String>,
    /// Entries in this map are merged into the existing `display_names`.
    pub display_names: Option<HashMap<String, String>>,
    /// Entries in this map are merged into the existing `description`.
    pub description: Option<HashMap<String, String>>,
    pub symbol: Option<String>,
    pub decimals: Option<u8>,
}

impl CurrencyUpdate {
    pub fn is_empty(&self) -> bool {
        self.new_id.is_none()
            && self.display_names.is_none()
            && self.description.is_none()
            && self.symbol.is_none()
            && self.decimals.is_none()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Account {
    pub uid: String,
    pub currency: String,
    pub balance: i64,
    #[serde(default)]
    pub frozen: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TxType {
    Transfer,
    Mint,
    Burn,
}

impl TxType {
    pub fn as_str(self) -> &'static str {
        match self {
            TxType::Transfer => "transfer",
            TxType::Mint => "mint",
            TxType::Burn => "burn",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "transfer" => Some(TxType::Transfer),
            "mint" => Some(TxType::Mint),
            "burn" => Some(TxType::Burn),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Transaction {
    pub id: String,
    pub tx_type: TxType,
    pub from: Option<String>,
    pub to: Option<String>,
    pub amount: i64,
    pub currency: String,
    pub memo: Option<String>,
    pub created_at: i64,
}

/// Result of the low-level balance-only transfer operation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransferResult {
    pub from_balance: i64,
    pub to_balance: i64,
}

/// Result of one atomic ledger operation (transfer / mint / burn).
#[derive(Debug, Clone)]
pub struct LedgerOutcome {
    pub tx: Transaction,
    /// The balance of `from` after the operation, if the operation had a source account.
    pub from_balance: Option<i64>,
    /// The balance of `to` after the operation, if the operation had a destination account.
    pub to_balance: Option<i64>,
    /// Events that were persisted as part of the same atomic operation, ready to be pushed.
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub event: String,
    pub data: Value,
    pub created_at: i64,
}

impl Event {
    pub fn balance_changed(
        uid: &str,
        currency: &str,
        old_balance: i64,
        new_balance: i64,
        delta: i64,
        reason: &str,
        created_at: i64,
    ) -> Self {
        let data = BalanceChangedData {
            uid: uid.to_string(),
            currency: currency.to_string(),
            old_balance,
            new_balance,
            delta,
            reason: reason.to_string(),
        };
        Self {
            event: "balance_changed".to_string(),
            data: serde_json::to_value(data).expect("serializing BalanceChangedData cannot fail"),
            created_at,
        }
    }

    /// UID this event belongs to (`data.uid`).
    pub fn target_uid(&self) -> Option<&str> {
        self.data.get("uid").and_then(Value::as_str)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BalanceChangedData {
    pub uid: String,
    pub currency: String,
    pub old_balance: i64,
    pub new_balance: i64,
    pub delta: i64,
    pub reason: String,
}

/// In-memory bind code entry. Never persisted.
#[derive(Debug, Clone)]
pub struct BindEntry {
    pub code: String,
    pub uid: String,
    pub expires_at: i64,
    pub consumed: bool,
}

// ── 钱包模型 ────────────────────────────────────────────
/// 钱包持有关系的一行：某个 `platform_uid` 持有某个 `wallet_id`。
/// 同一个 `wallet_id` 可以被多个 `platform_uid` 持有；同一个 `platform_uid`
/// 也可以持有多个钱包。是否默认钱包记在 `is_default` 上。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletMembership {
    pub wallet_id: String,
    pub platform_uid: String,
    #[serde(default)]
    pub is_default: bool,
    pub created_at: i64,
}

/// 加入请求：欲添加端只提供自己的 `platform_uid`，由服务端生成 8 位码，
/// 任意已连接客户端可携 `platform_uid` + `wallet_id` + 附加数据应答。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletJoinRequest {
    pub code: String,
    pub platform_uid: String,
    pub created_at: i64,
    pub expires_at: i64,
    #[serde(default)]
    pub claimed: bool,
    /// 应答方平台 UID（应答写入后填充）。
    #[serde(default)]
    pub responder_puid: Option<String>,
    /// 应答方所在平台 ID。
    #[serde(default)]
    pub responder_platform_id: Option<String>,
    /// 应答方给出的钱包 ID。
    #[serde(default)]
    pub wallet_id: Option<String>,
    /// 标准附加字段。
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub nickname: Option<String>,
    /// 自定义附加数据，任意 JSON（数组 / 字符串 / 数字 / 对象均可）。
    #[serde(default)]
    pub data: Option<Value>,
}

/// 钱包列表项。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletSummary {
    pub wallet_id: String,
    #[serde(default)]
    pub is_default: bool,
    pub created_at: i64,
}
