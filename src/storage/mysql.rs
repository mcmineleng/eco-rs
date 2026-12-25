//! MySQL / MariaDB 存储后端。
//!
//! 与 SQLite 后端共用同一套 sqlx 调用方式，仅处理方言差异：
//! - MySQL 没有 `BEGIN IMMEDIATE`；账本原子性用 `SELECT ... FOR UPDATE`
//!   行锁在事务内完成，保证并发转账不互相覆盖。
//! - 没有 `RETURNING`；时间戳用 `DATE_FORMAT` 输出 ISO-8601。
//! - 表字符集统一 `utf8mb4`，避免 emoji / 部分中文写入失败。
//! - DDL 会隐式提交事务，因此建表不在业务事务里执行。
//!
//! 仅在 `cargo build --features mysql` 时编译。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::mysql::{MySqlPoolOptions, MySqlSslMode};
use sqlx::{MySql, Pool, Transaction};

use super::{
    BalanceLeg, LedgerOutcome, Storage, StorageError, WalletBalance, WalletJoinRequest, WalletMembership,
};
use crate::models::{
    Amount, Currency, CurrencyUpdate, Event, JoinClaim, Transaction as Tx, TxType, WalletSummary,
};
use crate::storage::RemoveWalletOutcome;
use crate::storage::wallet_sql::impl_wallet_sql_mysql;

// 供 `wallet_sql` 共用宏调用（宏在独立模块展开，需要一个 crate 内可见的错误转换入口）。
#[doc(hidden)]
pub(crate) fn map_db(err: sqlx::Error) -> StorageError {
    StorageError::Backend(err.to_string())
}

const SCHEMA: &[&str] = &[
    r#"CREATE TABLE IF NOT EXISTS currencies (
  id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci PRIMARY KEY,
  display_names TEXT NOT NULL,
  description TEXT NOT NULL,
  symbol VARCHAR(16) NOT NULL DEFAULT '',
  decimals TINYINT UNSIGNED NOT NULL DEFAULT 0,
  created_at DATETIME(6) NOT NULL,
  total_supply BIGINT NOT NULL DEFAULT 0
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"#,
    r#"CREATE TABLE IF NOT EXISTS qxeco_meta (
  k VARCHAR(32) PRIMARY KEY,
  v VARCHAR(255) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"#,
    r#"CREATE TABLE IF NOT EXISTS wallets (
  wallet_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL,
  platform_uid VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL,
  is_default TINYINT(1) NOT NULL DEFAULT 0,
  created_at BIGINT NOT NULL,
  PRIMARY KEY (wallet_id, platform_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"#,
    r#"CREATE TABLE IF NOT EXISTS balances (
  wallet_id VARCHAR(64) NOT NULL,
  currency VARCHAR(64) NOT NULL,
  balance BIGINT NOT NULL DEFAULT 0,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (wallet_id, currency)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"#,
    r#"CREATE TABLE IF NOT EXISTS transactions (
  id VARCHAR(64) PRIMARY KEY,
  tx_type VARCHAR(16) NOT NULL,
  from_wallet VARCHAR(64),
  to_wallet VARCHAR(64),
  amount BIGINT NOT NULL,
  currency VARCHAR(64) NOT NULL,
  memo TEXT,
  created_at DATETIME(6) NOT NULL,
  INDEX idx_tx_wallet (from_wallet, to_wallet, currency)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"#,
    r#"CREATE TABLE IF NOT EXISTS events (
  seq BIGINT AUTO_INCREMENT PRIMARY KEY,
  wallet_id VARCHAR(64) NOT NULL,
  event VARCHAR(64) NOT NULL,
  data TEXT NOT NULL,
  created_at DATETIME(6) NOT NULL,
  INDEX idx_events_wallet (wallet_id, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"#,
    r#"CREATE TABLE IF NOT EXISTS join_requests (
  code VARCHAR(32) PRIMARY KEY,
  platform_uid VARCHAR(255) NOT NULL,
  expires_at BIGINT NOT NULL,
  claimed_by_uid VARCHAR(255),
  claimed_wallet_id VARCHAR(64),
  claimed_username VARCHAR(255),
  claimed_nickname VARCHAR(255),
  claimed_data TEXT,
  claimed_at BIGINT,
  created_at BIGINT NOT NULL,
  claimed TINYINT(1) NOT NULL DEFAULT 0,
  responder_platform_id VARCHAR(255) CHARACTER SET utf8mb4 NULL,
  username VARCHAR(255) CHARACTER SET utf8mb4 NULL,
  nickname VARCHAR(255) CHARACTER SET utf8mb4 NULL,
  data TEXT,
  INDEX idx_join_uid (platform_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"#,
];

/// MySQL 连接参数（由 `storage_list[].connect` 解析）。
#[derive(Debug, Clone, serde::Deserialize)]
pub struct MySqlConnect {
    /// `tcp` 或 `unix`
    #[serde(rename = "type", default = "default_kind")]
    pub kind: String,
    #[serde(default)]
    pub address: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub max_connections: Option<u32>,
}

fn default_kind() -> String { "tcp".to_string() }

impl MySqlConnect {
    pub fn validate(&self) -> Result<(), String> {
        if self.kind != "tcp" && self.kind != "unix" {
            return Err(format!("connect.type 非法: {}", self.kind));
        }
        if self.kind == "tcp" && self.address.as_ref().map(|s| s.trim().is_empty()).unwrap_or(true) {
            return Err("tcp 需要 address".into());
        }
        Ok(())
    }

    pub fn dsn(&self) -> String {
        let user = self.username.clone().filter(|s| !s.is_empty()).or_else(current_user).unwrap_or_else(|| "qxeco".to_string());
        let auth = if let Some(pw) = self.password.as_ref().filter(|s| !s.is_empty()) {
            format!("{user}:{pw}@")
        } else {
            format!("{user}@")
        };
        let db = self.database.clone().filter(|s| !s.is_empty()).unwrap_or_else(|| "qxeco".to_string());
        if self.kind.eq_ignore_ascii_case("unix") {
            let sock = self.address.clone().filter(|s| !s.is_empty()).unwrap_or_else(|| "/tmp/mysql.sock".to_string());
            format!("mysql://{auth}localhost/{db}?socket={sock}")
        } else {
            let addr = self.address.clone().filter(|s| !s.is_empty()).unwrap_or_else(|| "127.0.0.1:3306".to_string());
            format!("mysql://{auth}{addr}/{db}")
        }
    }
}

#[cfg(unix)]
fn current_user() -> Option<String> { std::env::var("USER").ok() }
#[cfg(not(unix))]
fn current_user() -> Option<String> { std::env::var("USERNAME").ok() }

pub struct MySqlStorage { pool: Pool<MySql> }

impl MySqlStorage {
    pub async fn new(cfg: &MySqlConnect) -> Result<Self, StorageError> {
        cfg.validate().map_err(StorageError::Config)?;
        let dsn = cfg.dsn();
        let pool = MySqlPoolOptions::new()
            .max_connections(cfg.max_connections.unwrap_or(10))
            .connect_with(
                dsn.parse::<sqlx::mysql::MySqlConnectOptions>()
                    .map_err(|e| StorageError::Config(format!("MySQL DSN 非法: {e}")))?
                    .ssl_mode(MySqlSslMode::Preferred),
            )
            .await
            .map_err(|e| StorageError::Backend(format!("MySQL 连接失败: {e}")))?;
        for ddl in SCHEMA {
            sqlx::raw_sql(ddl).execute(&pool).await.map_err(|e| StorageError::Backend(format!("建表失败: {e}")))?;
        }
        Ok(Self { pool })
    }

    /// 供 storage_list 运行时建连使用。
    pub async fn from_dsn(dsn: &str) -> Result<Self, StorageError> {
        let pool = MySqlPoolOptions::new()
            .max_connections(10)
            .connect(dsn)
            .await
            .map_err(|e| StorageError::Backend(format!("MySQL 连接失败: {e}")))?;
        for ddl in SCHEMA {
            sqlx::raw_sql(ddl).execute(&pool).await.map_err(|e| StorageError::Backend(format!("建表失败: {e}")))?;
        }
        Ok(Self { pool })
    }

    async fn begin(&self) -> Result<Transaction<'_, MySql>, StorageError> {
        self.pool.begin().await.map_err(|e| StorageError::Backend(e.to_string()))
    }

    async fn ensure_wallet(tx: &mut Transaction<'_, MySql>, wid: &str) -> Result<(), StorageError> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM wallets WHERE wallet_id=?").bind(wid)
            .fetch_one(&mut **tx).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        if n == 0 { return Err(StorageError::WalletNotFound(wid.into())); }
        Ok(())
    }

    async fn ensure_currency(tx: &mut Transaction<'_, MySql>, cur: &str) -> Result<(), StorageError> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currencies WHERE id=?").bind(cur)
            .fetch_one(&mut **tx).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        if n == 0 { return Err(StorageError::CurrencyNotFound(cur.into())); }
        Ok(())
    }
}

fn parse_ts(s: String) -> DateTime<Utc> {
    chrono::NaiveDateTime::parse_from_str(&s, "%Y-%m-%d %H:%M:%S%.f")
        .map(|n| n.and_utc())
        .or_else(|_| DateTime::parse_from_rfc3339(&s).map(|t| t.with_timezone(&Utc)))
        .unwrap_or_else(|_| Utc::now())
}

fn fmt_ts(t: DateTime<Utc>) -> String { t.format("%Y-%m-%d %H:%M:%S%.6f").to_string() }

impl_wallet_sql_mysql!(MySqlStorage);

// 行映射：写具体 Row 类型，不用泛型（sqlx 的 ColumnIndex/Decode 在泛型上下文无法单态化）。
impl MySqlStorage {
    pub(crate) fn row_to_wallet_summary(
        r: &sqlx::mysql::MySqlRow,
    ) -> crate::storage::WalletSummary {
        crate::storage::WalletSummary {
            wallet_id: r.try_get::<String, _>("wallet_id").unwrap_or_default(),
            is_default: r
                .try_get::<i64, _>("is_default")
                .map(|v| v != 0)
                .unwrap_or(false),
            created_at: r.try_get::<i64, _>("created_at").unwrap_or(0),
        }
    }

    pub(crate) fn row_to_join_request(
        r: &sqlx::mysql::MySqlRow,
    ) -> Result<crate::storage::WalletJoinRequest, crate::storage::StorageError> {
        let data: Option<String> = r.try_get("data").ok().flatten();
        Ok(crate::storage::WalletJoinRequest {
            code: r.try_get("code").map_err(map_db)?,
            platform_uid: r.try_get("platform_uid").map_err(map_db)?,
            created_at: r.try_get("created_at").map_err(map_db)?,
            expires_at: r.try_get("expires_at").map_err(map_db)?,
            claimed: r
                .try_get::<i64, _>("claimed")
                .map(|v| v != 0)
                .map_err(map_db)?,
            responder_puid: r.try_get("responder_puid").ok().flatten(),
            responder_platform_id: r.try_get("responder_platform_id").ok().flatten(),
            wallet_id: r.try_get("wallet_id").ok().flatten(),
            username: r.try_get("username").ok().flatten(),
            nickname: r.try_get("nickname").ok().flatten(),
            data: data.map(|s| serde_json::from_str(&s)).transpose()?,
        })
    }
}


impl Storage for MySqlStorage {
    async fn create_currency(&self, c: Currency) -> Result<(), StorageError> {
        let r = sqlx::query("INSERT INTO currencies(id,display_names,description,symbol,decimals,created_at,total_supply) VALUES(?,?,?,?,?,?,0)")
            .bind(&c.id).bind(serde_json::to_string(&c.display_names)?).bind(serde_json::to_string(&c.description)?)
            .bind(&c.symbol).bind(c.decimals as i64).bind(fmt_ts(c.created_at))
            .execute(&self.pool).await;
        match r {
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Err(StorageError::CurrencyExists(c.id)),
            Err(e) => Err(StorageError::Backend(e.to_string())),
            Ok(_) => Ok(()),
        }
    }

    async fn get_currency(&self, id: &str) -> Result<Option<Currency>, StorageError> {
        let row: Option<(String, String, String, String, i64, String, i64)> =
            sqlx::query_as("SELECT id,display_names,description,symbol,decimals,created_at,total_supply FROM currencies WHERE id=?")
            .bind(id).fetch_optional(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        row.map(cur_from_row).transpose()
    }

    async fn list_currencies(&self) -> Result<Vec<Currency>, StorageError> {
        let rows: Vec<(String, String, String, String, i64, String, i64)> =
            sqlx::query_as("SELECT id,display_names,description,symbol,decimals,created_at,total_supply FROM currencies ORDER BY id")
            .fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        rows.into_iter().map(cur_from_row).collect()
    }

    async fn update_currency(&self, id: &str, patch: CurrencyUpdate) -> Result<(), StorageError> {
        let mut tx = self.begin().await?;
        Self::ensure_currency(&mut tx, id).await?;
        let old_id = id.to_string();
        let new_id = patch.new_id.clone().filter(|s| !s.is_empty() && s != &old_id);
        let target = new_id.clone().unwrap_or_else(|| old_id.clone());
        if let Some(ref nid) = new_id {
            let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM currencies WHERE id=?").bind(nid)
                .fetch_one(&mut *tx).await.map_err(|e| StorageError::Backend(e.to_string()))?;
            if n > 0 { return Err(StorageError::CurrencyExists(nid.clone())); }
        }
        let dn = patch.display_names.map(|v| serde_json::to_string(&v)).transpose()?;
        let de = patch.description.map(|v| serde_json::to_string(&v)).transpose()?;
        let r = sqlx::query("UPDATE currencies SET id=?, display_names=COALESCE(?,display_names), description=COALESCE(?,description), symbol=COALESCE(?,symbol), decimals=COALESCE(?,decimals) WHERE id=?")
            .bind(&target).bind(dn).bind(de).bind(patch.symbol).bind(patch.decimals.map(|v| v as i64)).bind(&old_id)
            .execute(&mut *tx).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        if r.rows_affected() == 0 { return Err(StorageError::CurrencyNotFound(old_id)); }
        if new_id.is_some() {
            sqlx::query("UPDATE balances SET currency=? WHERE currency=?").bind(&target).bind(&old_id).execute(&mut *tx).await.ok();
            sqlx::query("UPDATE transactions SET currency=? WHERE currency=?").bind(&target).bind(&old_id).execute(&mut *tx).await.ok();
            sqlx::query("UPDATE qxeco_meta SET v=? WHERE k='main_currency' AND v=?").bind(&target).bind(&old_id).execute(&mut *tx).await.ok();
        }
        tx.commit().await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn delete_currency(&self, id: &str) -> Result<(), StorageError> {
        let r = sqlx::query("DELETE FROM currencies WHERE id=?").bind(id).execute(&self.pool).await
            .map_err(|e| StorageError::Backend(e.to_string()))?;
        if r.rows_affected() == 0 { return Err(StorageError::CurrencyNotFound(id.into())); }
        sqlx::query("DELETE FROM qxeco_meta WHERE k='main_currency' AND v=?").bind(id).execute(&self.pool).await.ok();
        Ok(())
    }

    async fn get_main_currency(&self) -> Result<Option<String>, StorageError> {
        Ok(sqlx::query_scalar("SELECT v FROM qxeco_meta WHERE k='main_currency'").fetch_optional(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?)
    }

    async fn set_main_currency(&self, id: &str) -> Result<(), StorageError> {
        if self.get_currency(id).await?.is_none() { return Err(StorageError::CurrencyNotFound(id.into())); }
        sqlx::query("INSERT INTO qxeco_meta(k,v) VALUES('main_currency',?) ON DUPLICATE KEY UPDATE v=VALUES(v)")
            .bind(id).execute(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn get_balance(&self, wallet_id: &str, currency: &str) -> Result<Option<WalletBalance>, StorageError> {
        let row: Option<(i64, String)> = sqlx::query_as("SELECT balance,created_at FROM balances WHERE wallet_id=? AND currency=?")
            .bind(wallet_id).bind(currency).fetch_optional(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(row.map(|(b, c)| WalletBalance { wallet_id: wallet_id.into(), currency: currency.into(), balance: b, created_at: parse_ts(c) }))
    }

    async fn list_balances(&self, wallet_id: &str) -> Result<Vec<WalletBalance>, StorageError> {
        let rows: Vec<(String, i64, String)> = sqlx::query_as("SELECT currency,balance,created_at FROM balances WHERE wallet_id=? ORDER BY currency")
            .bind(wallet_id).fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(rows.into_iter().map(|(c, b, t)| WalletBalance { wallet_id: wallet_id.into(), currency: c, balance: b, created_at: parse_ts(t) }).collect())
    }

    async fn apply_transfer(&self, from: &str, to: &str, currency: &str, amount: Amount, memo: Option<&str>) -> Result<LedgerOutcome, StorageError> {
        if amount <= 0 { return Err(StorageError::InvalidAmount("amount must be a positive integer".into())); }
        let mut tx = self.begin().await?;
        Self::ensure_wallet(&mut tx, from).await?;
        Self::ensure_wallet(&mut tx, to).await?;
        Self::ensure_currency(&mut tx, currency).await?;
        let old_from: Option<(i64,)> = sqlx::query_as("SELECT balance FROM balances WHERE wallet_id=? AND currency=? FOR UPDATE").bind(from).bind(currency).fetch_optional(&mut *tx).await?;
        let old_from = old_from.map(|x| x.0).unwrap_or(0);
        if old_from < amount { return Err(StorageError::InsufficientBalance { available: old_from, required: amount }); }
        let old_to: Option<(i64,)> = sqlx::query_as("SELECT balance FROM balances WHERE wallet_id=? AND currency=? FOR UPDATE").bind(to).bind(currency).fetch_optional(&mut *tx).await?;
        let old_to = old_to.map(|x| x.0).unwrap_or(0);
        let new_from = old_from.checked_sub(amount).ok_or_else(|| StorageError::InvalidAmount("balance underflow".into()))?;
        let new_to = old_to.checked_add(amount).ok_or_else(|| StorageError::InvalidAmount("balance overflow".into()))?;
        upsert_balance(&mut tx, from, currency, new_from).await?;
        upsert_balance(&mut tx, to, currency, new_to).await?;
        let t = insert_tx(&mut tx, TxType::Transfer, Some(from), Some(to), currency, amount, memo).await?;
        let e1 = Event::balance_changed(from, currency, old_from, new_from, -amount, "transfer");
        let e2 = Event::balance_changed(to, currency, old_to, new_to, amount, "transfer");
        insert_event(&mut tx, from, &e1).await?;
        insert_event(&mut tx, to, &e2).await?;
        tx.commit().await?;
        Ok(LedgerOutcome {
            tx: t,
            legs: vec![
                BalanceLeg { wallet_id: from.into(), currency: currency.into(), old_balance: old_from, new_balance: new_from, delta: -amount },
                BalanceLeg { wallet_id: to.into(), currency: currency.into(), old_balance: old_to, new_balance: new_to, delta: amount },
            ],
            events: vec![e1, e2],
        })
    }

    async fn apply_mint(&self, to: &str, currency: &str, amount: Amount, memo: Option<&str>) -> Result<LedgerOutcome, StorageError> {
        if amount <= 0 { return Err(StorageError::InvalidAmount("amount must be a positive integer".into())); }
        let mut tx = self.begin().await?;
        Self::ensure_wallet(&mut tx, to).await?;
        Self::ensure_currency(&mut tx, currency).await?;
        let old: Option<(i64,)> = sqlx::query_as("SELECT balance FROM balances WHERE wallet_id=? AND currency=? FOR UPDATE").bind(to).bind(currency).fetch_optional(&mut *tx).await?;
        let old = old.map(|x| x.0).unwrap_or(0);
        let new = old.checked_add(amount).ok_or_else(|| StorageError::InvalidAmount("balance overflow".into()))?;
        upsert_balance(&mut tx, to, currency, new).await?;
        sqlx::query("UPDATE currencies SET total_supply=total_supply+? WHERE id=?").bind(amount).bind(currency).execute(&mut *tx).await?;
        let t = insert_tx(&mut tx, TxType::Mint, None, Some(to), currency, amount, memo).await?;
        let e = Event::balance_changed(to, currency, old, new, amount, "mint");
        insert_event(&mut tx, to, &e).await?;
        tx.commit().await?;
        Ok(LedgerOutcome { tx: t, legs: vec![BalanceLeg { wallet_id: to.into(), currency: currency.into(), old_balance: old, new_balance: new, delta: amount }], events: vec![e] })
    }

    async fn apply_burn(&self, from: &str, currency: &str, amount: Amount, memo: Option<&str>) -> Result<LedgerOutcome, StorageError> {
        if amount <= 0 { return Err(StorageError::InvalidAmount("amount must be a positive integer".into())); }
        let mut tx = self.begin().await?;
        Self::ensure_wallet(&mut tx, from).await?;
        Self::ensure_currency(&mut tx, currency).await?;
        let old: Option<(i64,)> = sqlx::query_as("SELECT balance FROM balances WHERE wallet_id=? AND currency=? FOR UPDATE").bind(from).bind(currency).fetch_optional(&mut *tx).await?;
        let old = old.map(|x| x.0).unwrap_or(0);
        if old < amount { return Err(StorageError::InsufficientBalance { available: old, required: amount }); }
        let new = old - amount;
        upsert_balance(&mut tx, from, currency, new).await?;
        sqlx::query("UPDATE currencies SET total_supply=total_supply-? WHERE id=?").bind(amount).bind(currency).execute(&mut *tx).await?;
        let t = insert_tx(&mut tx, TxType::Burn, Some(from), None, currency, amount, memo).await?;
        let e = Event::balance_changed(from, currency, old, new, -amount, "burn");
        insert_event(&mut tx, from, &e).await?;
        tx.commit().await?;
        Ok(LedgerOutcome { tx: t, legs: vec![BalanceLeg { wallet_id: from.into(), currency: currency.into(), old_balance: old, new_balance: new, delta: -amount }], events: vec![e] })
    }

    async fn list_transactions(&self, wallet_id: &str, currency: &str, limit: usize, cursor: Option<&str>) -> Result<Vec<Tx>, StorageError> {
        let rows: Vec<(String, String, Option<String>, Option<String>, i64, String, Option<String>, String)> =
            sqlx::query_as("SELECT id,tx_type,from_wallet,to_wallet,amount,currency,memo,DATE_FORMAT(created_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM transactions WHERE (from_wallet=? OR to_wallet=?) AND currency=? AND id>? ORDER BY id LIMIT ?")
            .bind(wallet_id).bind(wallet_id).bind(currency).bind(cursor.unwrap_or("")).bind(limit as i64)
            .fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        if cursor.is_some() && rows.is_empty() {
            let exists: Option<(String,)> = sqlx::query_as("SELECT id FROM transactions WHERE id=?").bind(cursor.unwrap_or("")).fetch_optional(&self.pool).await?;
            if exists.is_none() { return Err(StorageError::InvalidCursor(cursor.unwrap_or("").into())); }
        }
        rows.into_iter().map(tx_from_row).collect()
    }

    async fn record_transaction(&self, typ: TxType, from: Option<&str>, to: Option<&str>, currency: &str, amount: Amount, memo: Option<&str>) -> Result<Tx, StorageError> {
        let mut tx = self.begin().await?;
        let t = insert_tx(&mut tx, typ, from, to, currency, amount, memo).await?;
        tx.commit().await?;
        Ok(t)
    }

    async fn push_event(&self, wallet_id: &str, event: &Event) -> Result<(), StorageError> {
        let mut tx = self.begin().await?;
        insert_event(&mut tx, wallet_id, event).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_events(&self, wallet_id: &str, since: i64) -> Result<Vec<Event>, StorageError> {
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT event,data,DATE_FORMAT(created_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM events WHERE wallet_id=? AND seq>? ORDER BY seq")
            .bind(wallet_id).bind(since).fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        rows.into_iter().map(|(ev, d, ca)| Ok(Event { event: ev, data: serde_json::from_str(&d)?, created_at: parse_ts(ca) })).collect()
    }

    // 钱包持有关系 / 加入请求：具体逻辑由 impl_wallet_sql_mysql! 生成为固有方法，
    // 这里做 trait 转发，避免两套实现分叉。
    async fn create_wallet(
        &self,
        wallet_id: Option<&str>,
        platform_uid: &str,
        is_default: bool,
    ) -> Result<WalletMembership, StorageError> {
        Self::create_wallet(self, wallet_id, platform_uid, is_default).await
    }

    async fn list_wallets(&self, platform_uid: &str) -> Result<Vec<WalletSummary>, StorageError> {
        Self::list_wallets(self, platform_uid).await
    }

    async fn get_default_wallet(&self, platform_uid: &str) -> Result<Option<String>, StorageError> {
        Self::get_default_wallet(self, platform_uid).await
    }

    async fn set_default_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<(), StorageError> {
        Self::set_default_wallet(self, platform_uid, wallet_id).await
    }

    async fn resolve_wallet(
        &self,
        platform_uid: &str,
        wallet_id: Option<&str>,
    ) -> Result<String, StorageError> {
        Self::resolve_wallet(self, platform_uid, wallet_id).await
    }

    async fn holds_wallet(&self, platform_uid: &str, wallet_id: &str) -> Result<bool, StorageError> {
        Self::holds_wallet(self, platform_uid, wallet_id).await
    }

    async fn remove_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<RemoveWalletOutcome, StorageError> {
        Self::remove_wallet(self, platform_uid, wallet_id).await
    }

    async fn wallet_holders(&self, wallet_id: &str) -> Result<Vec<String>, StorageError> {
        Self::wallet_holders(self, wallet_id).await
    }

    async fn save_join_request(&self, r: WalletJoinRequest) -> Result<(), StorageError> {
        Self::save_join_request(self, r).await
    }

    async fn get_join_request(&self, code: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        Self::get_join_request(self, code).await
    }

    async fn claim_join_request(
        &self,
        code: &str,
        responder_puid: &str,
        responder_platform_id: &str,
        wallet_id: &str,
        username: Option<String>,
        nickname: Option<String>,
        data: Option<serde_json::Value>,
    ) -> Result<WalletJoinRequest, StorageError> {
        Self::claim_join_request(
            self,
            code,
            responder_puid,
            responder_platform_id,
            wallet_id,
            username,
            nickname,
            data,
        )
        .await
    }

    async fn purge_expired_join_requests(&self, now_ts: i64) -> Result<u64, StorageError> {
        Self::purge_expired_join_requests(self, now_ts).await
    }

    #[allow(dead_code)]
    async fn save_join_request_legacy(&self, r: &WalletJoinRequest) -> Result<(), StorageError> {
        sqlx::query("INSERT INTO join_requests(code,platform_uid,expires_at,claimed_by_uid,claimed_wallet_id,claimed_username,claimed_nickname,claimed_data,claimed_at) VALUES(?,?,?,?,?,?,?,?,?)")
            .bind(&r.code).bind(&r.platform_uid).bind(fmt_ts(r.expires_at))
            .bind(r.claimed_by.as_ref().map(|c| &c.platform_uid)).bind(r.claimed_by.as_ref().map(|c| &c.wallet_id))
            .bind(r.claimed_by.as_ref().and_then(|c| c.username.as_ref())).bind(r.claimed_by.as_ref().and_then(|c| c.nickname.as_ref()))
            .bind(r.claimed_by.as_ref().and_then(|c| c.data.as_ref()).map(|v| v.to_string())).bind(r.claimed_by.as_ref().map(|c| fmt_ts(c.claimed_at)))
            .execute(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn get_join_request(&self, code: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        let row: Option<JoinReqRow> = sqlx::query_as("SELECT code,platform_uid,DATE_FORMAT(expires_at,'%Y-%m-%dT%H:%i:%s.%fZ'),claimed_by_uid,claimed_wallet_id,claimed_username,claimed_nickname,claimed_data,DATE_FORMAT(claimed_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM join_requests WHERE code=?")
            .bind(code).fetch_optional(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        row.map(req_from_row).transpose()
    }

    async fn find_join_request_by_uid(&self, platform_uid: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        let rows: Vec<JoinReqRow> = sqlx::query_as("SELECT code,platform_uid,DATE_FORMAT(expires_at,'%Y-%m-%dT%H:%i:%s.%fZ'),claimed_by_uid,claimed_wallet_id,claimed_username,claimed_nickname,claimed_data,DATE_FORMAT(claimed_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM join_requests WHERE platform_uid=? AND claimed_by_uid IS NULL ORDER BY expires_at DESC")
            .bind(platform_uid).fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(rows.into_iter().filter_map(|r| req_from_row(r).ok()).find(|r| r.expires_at > Utc::now()))
    }

    #[allow(dead_code)]
    async fn claim_join_request_legacy(
        &self,
        code: &str,
        claim: &JoinClaim,
    ) -> Result<WalletJoinRequest, StorageError> {
        let r = sqlx::query("UPDATE join_requests SET claimed_by_uid=?,claimed_wallet_id=?,claimed_username=?,claimed_nickname=?,claimed_data=?,claimed_at=? WHERE code=? AND claimed_by_uid IS NULL")
            .bind(&claim.platform_uid).bind(&claim.wallet_id).bind(&claim.username).bind(&claim.nickname)
            .bind(claim.data.as_ref().map(|v| v.to_string())).bind(fmt_ts(claim.claimed_at)).bind(code)
            .execute(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        if r.rows_affected() == 0 { return Err(StorageError::JoinRequestClaimed); }
        self.get_join_request(code).await?.ok_or(StorageError::JoinRequestNotFound)
    }

    async fn delete_join_request(&self, code: &str) -> Result<(), StorageError> {
        sqlx::query("DELETE FROM join_requests WHERE code=?").bind(code).execute(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        Ok(())
    }

    async fn list_join_requests(&self) -> Result<Vec<WalletJoinRequest>, StorageError> {
        let rows: Vec<JoinReqRow> = sqlx::query_as("SELECT code,platform_uid,DATE_FORMAT(expires_at,'%Y-%m-%dT%H:%i:%s.%fZ'),claimed_by_uid,claimed_wallet_id,claimed_username,claimed_nickname,claimed_data,DATE_FORMAT(claimed_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM join_requests ORDER BY expires_at")
            .fetch_all(&self.pool).await.map_err(|e| StorageError::Backend(e.to_string()))?;
        rows.into_iter().map(req_from_row).collect()
    }
}

type JoinReqRow = (String, String, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>);

fn cur_from_row((id, dn, de, sym, dec, ca, ts): (String, String, String, String, i64, String, i64)) -> Result<Currency, StorageError> {
    Ok(Currency {
        id,
        display_names: serde_json::from_str(&dn)?,
        description: serde_json::from_str(&de)?,
        symbol: sym,
        decimals: dec as u8,
        created_at: parse_ts(ca),
        total_supply: ts,
    })
}

fn req_from_row((code, uid, exp, cu, cw, un, nn, da, ca): JoinReqRow) -> Result<WalletJoinRequest, StorageError> {
    let claimed_by = match (cu, cw) {
        (Some(u), Some(w)) => Some(JoinClaim {
            platform_uid: u,
            wallet_id: w,
            username: un,
            nickname: nn,
            data: da.map(|s| serde_json::from_str(&s)).transpose()?,
            claimed_at: ca.map(parse_ts).unwrap_or_else(Utc::now),
        }),
        _ => None,
    };
    Ok(WalletJoinRequest { code, platform_uid: uid, expires_at: parse_ts(exp), claimed_by })
}

async fn upsert_balance(tx: &mut Transaction<'_, MySql>, wid: &str, cur: &str, new: i64) -> Result<(), StorageError> {
    sqlx::query("INSERT INTO balances(wallet_id,currency,balance,created_at) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE balance=?")
        .bind(wid).bind(cur).bind(new).bind(fmt_ts(Utc::now())).bind(new)
        .execute(&mut **tx).await?;
    Ok(())
}

async fn insert_tx(
    tx: &mut Transaction<'_, MySql>,
    typ: TxType,
    from: Option<&str>,
    to: Option<&str>,
    currency: &str,
    amount: Amount,
    memo: Option<&str>,
) -> Result<Tx, StorageError> {
    let id = format!("tx-{:016x}", Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64);
    sqlx::query("INSERT INTO transactions(id,tx_type,from_wallet,to_wallet,amount,currency,memo,created_at) VALUES(?,?,?,?,?,?,?,?)")
        .bind(&id).bind(serde_json::to_string(&typ)?.trim_matches('"')).bind(from).bind(to).bind(amount).bind(currency).bind(memo).bind(fmt_ts(Utc::now()))
        .execute(&mut **tx).await?;
    Ok(Tx { id, tx_type: typ, from_wallet: from.map(|s| s.into()), to_wallet: to.map(|s| s.into()), amount, currency: currency.into(), memo: memo.map(|s| s.into()), created_at: Utc::now() })
}

async fn insert_event(tx: &mut Transaction<'_, MySql>, wallet_id: &str, e: &Event) -> Result<(), StorageError> {
    sqlx::query("INSERT INTO events(wallet_id,event,data,created_at) VALUES(?,?,?,?)")
        .bind(wallet_id).bind(&e.event).bind(e.data.to_string()).bind(fmt_ts(e.created_at))
        .execute(&mut **tx).await?;
    Ok(())
}

fn tx_from_row((id, typ, from, to, amount, currency, memo, ca): (String, String, Option<String>, Option<String>, i64, String, Option<String>, String)) -> Result<Tx, StorageError> {
    let tx_type: TxType = serde_json::from_str(&format!("\"{typ}\""))?;
    Ok(Tx { id, tx_type, from_wallet: from, to_wallet: to, amount, currency, memo, created_at: parse_ts(ca) })
}
