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
pub const WALLET_ID_REQUIRED: &str = "3.1.3";
pub const DEFAULT_WALLET_NOT_SET: &str = "3.1.4";
pub const INSUFFICIENT_BALANCE: &str = "3.2.1";
pub const WALLET_NOT_A_HOLDER: &str = "3.3.1";
pub const WALLET_LAST_HOLDER: &str = "3.3.2";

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

