use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
};
use sqlx::{Acquire, Row, SqliteConnection, SqlitePool};
use uuid::Uuid;


use crate::models::{
    now, Account, Currency, CurrencyUpdate, Event, LedgerOutcome, Transaction, TransferResult,
    TxType, WalletJoinRequest, WalletMembership, WalletSummary,
};

use crate::storage::{
    checked_add, checked_sub, validate_non_negative_amount, validate_positive_amount,
    validate_transfer_parties, RemoveWalletOutcome, Storage, StorageError,
};

// 供 `wallet_sql` 共用宏调用：`db` 是本模块私有 fn，宏在其它模块展开，需要一个可见入口。
#[doc(hidden)]
pub(crate) fn map_db(err: sqlx::Error) -> StorageError {
    db(err)
}

const SELECT_CURRENCY: &str =
    "SELECT id, display_names, description, symbol, decimals, created_at, total_supply FROM currencies";

const SELECT_ACCOUNT: &str =
    "SELECT uid, currency, balance, frozen, created_at FROM accounts";

const SELECT_TRANSACTION: &str =
    "SELECT id, tx_type, from_uid, to_uid, amount, currency, memo, created_at FROM transactions";

pub struct SqliteStorage {
    pool: SqlitePool,
}

impl SqliteStorage {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        if path.as_os_str().is_empty() {
            return Err(StorageError::Config(
                "sqlite storage path must not be empty".to_string(),
            ));
        }
        let path_text = path.to_string_lossy();
        let is_memory = path_text == ":memory:";

        if !is_memory {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    tokio::fs::create_dir_all(parent).await.map_err(|err| {
                        StorageError::Io(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            format!("Failed to create directory {} for SQLite storage: {}", parent.display(), err)
                        ))
                    })?;
                }
            }
        }

        let mut options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        if !is_memory {
            options = options
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal);
        }

        let pool = SqlitePoolOptions::new()
            .max_connections(if is_memory { 1 } else { 5 })
            .connect_with(options)
            .await
            .map_err(db)?;

        let storage = Self { pool };
        storage.init_schema().await?;
        Ok(storage)
    }

    async fn init_schema(&self) -> Result<(), StorageError> {
        let statements = [
            r#"
            CREATE TABLE IF NOT EXISTS currencies (
                id TEXT PRIMARY KEY NOT NULL,
                display_names TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '{}',
                symbol TEXT NOT NULL,
                decimals INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                total_supply INTEGER NOT NULL DEFAULT 0
            )
            "#,
            r#"
            CREATE TABLE IF NOT EXISTS accounts (
                uid TEXT NOT NULL,
                currency TEXT NOT NULL,
                balance INTEGER NOT NULL DEFAULT 0,
                frozen INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (uid, currency),
                FOREIGN KEY (currency) REFERENCES currencies(id) ON UPDATE CASCADE ON DELETE CASCADE
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_accounts_currency ON accounts(currency)",
            r#"
            CREATE TABLE IF NOT EXISTS wallet_memberships (
                wallet_id TEXT NOT NULL,
                platform_uid TEXT NOT NULL,
                is_default INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (wallet_id, platform_uid)
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_wallet_memberships_uid ON wallet_memberships(platform_uid)",
            r#"
            CREATE TABLE IF NOT EXISTS wallet_join_requests (
                code TEXT PRIMARY KEY,
                platform_uid TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                claimed INTEGER NOT NULL DEFAULT 0,
                responder_puid TEXT,
                responder_platform_id TEXT,
                wallet_id TEXT,
                username TEXT,
                nickname TEXT,
                data TEXT
            )
            "#,
            r#"
            CREATE TABLE IF NOT EXISTS transactions (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE,
                tx_type TEXT NOT NULL,
                from_uid TEXT,
                to_uid TEXT,
                amount INTEGER NOT NULL,
                currency TEXT NOT NULL,
                memo TEXT,
                created_at INTEGER NOT NULL,
                FOREIGN KEY (currency) REFERENCES currencies(id) ON UPDATE CASCADE ON DELETE CASCADE
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_transactions_currency_from ON transactions(currency, from_uid, seq)",
            "CREATE INDEX IF NOT EXISTS idx_transactions_currency_to ON transactions(currency, to_uid, seq)",
            r#"
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event TEXT NOT NULL,
                uid TEXT NOT NULL,
                data TEXT NOT NULL,
                created_at INTEGER NOT NULL
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_events_uid_created ON events(uid, created_at)",
            r#"
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            )
            "#,
        ];
        for statement in statements {
            sqlx::query(statement)
                .execute(&self.pool)
                .await
                .map_err(db)?;
        }
        // Best-effort migration: add `description` to pre-existing tables.
        // Ignored when the column already exists.
        let _ = sqlx::query(
            "ALTER TABLE currencies ADD COLUMN description TEXT NOT NULL DEFAULT '{}'",
        )
        .execute(&self.pool)
        .await;
        Ok(())
    }

    async fn begin_immediate(&self) -> Result<sqlx::Transaction<'static, sqlx::Sqlite>, StorageError> {
        self.pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db)
    }
}

fn db(err: sqlx::Error) -> StorageError {
    StorageError::Backend(err.to_string())
}

fn is_unique_violation(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => db_err.is_unique_violation(),
        _ => false,
    }
}

fn validate_currency_id(id: &str) -> Result<(), StorageError> {
    if id.is_empty() {
        Err(StorageError::InvalidOperation(
            "currency id must not be empty".to_string(),
        ))
    } else {
        Ok(())
    }
}

fn row_to_currency(row: &SqliteRow) -> Result<Currency, StorageError> {
    let id: String = row.try_get("id").map_err(db)?;
    let names_json: String = row.try_get("display_names").map_err(db)?;
    let display_names = serde_json::from_str(&names_json)?;
    let desc_json: String = row.try_get("description").map_err(db)?;
    let description = serde_json::from_str(&desc_json)?;
    let symbol: String = row.try_get("symbol").map_err(db)?;
    let decimals_raw: i64 = row.try_get("decimals").map_err(db)?;
    let decimals = u8::try_from(decimals_raw).map_err(|_| {
        StorageError::Backend(format!("invalid decimals value {decimals_raw} in database"))
    })?;
    let created_at: i64 = row.try_get("created_at").map_err(db)?;
    let total_supply: i64 = row.try_get("total_supply").map_err(db)?;
    Ok(Currency {
        id,
        display_names,
        description,
        symbol,
        decimals,
        created_at,
        total_supply,
    })
}

fn row_to_account(row: &SqliteRow) -> Result<Account, StorageError> {
    Ok(Account {
        uid: row.try_get("uid").map_err(db)?,
        currency: row.try_get("currency").map_err(db)?,
        balance: row.try_get("balance").map_err(db)?,
        frozen: row.try_get("frozen").map_err(db)?,
        created_at: row.try_get("created_at").map_err(db)?,
    })
}

fn row_to_transaction(row: &SqliteRow) -> Result<Transaction, StorageError> {
    let id: String = row.try_get("id").map_err(db)?;
    let tx_type_raw: String = row.try_get("tx_type").map_err(db)?;
    let tx_type = TxType::parse(&tx_type_raw).ok_or_else(|| {
        StorageError::Backend(format!("unknown transaction type {tx_type_raw:?} in database"))
    })?;
    Ok(Transaction {
        id,
        tx_type,
        from: row.try_get("from_uid").map_err(db)?,
        to: row.try_get("to_uid").map_err(db)?,
        amount: row.try_get("amount").map_err(db)?,
        currency: row.try_get("currency").map_err(db)?,
        memo: row.try_get("memo").map_err(db)?,
        created_at: row.try_get("created_at").map_err(db)?,
    })
}

async fn currency_exists(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<bool, StorageError> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM currencies WHERE id = ?)",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    Ok(exists != 0)
}

async fn fetch_currency(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<Currency, StorageError> {
    let sql = format!("{SELECT_CURRENCY} WHERE id = ?");
    let row = sqlx::query(&sql)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
    match row {
        Some(row) => row_to_currency(&row),
        None => Err(StorageError::CurrencyNotFound(id.to_string())),
    }
}

/// Create the account lazily and return its current balance.
/// The caller must already have verified that the currency exists.
async fn ensure_account(
    conn: &mut SqliteConnection,
    uid: &str,
    currency: &str,
) -> Result<i64, StorageError> {
    sqlx::query(
        "INSERT INTO accounts (uid, currency, balance, frozen, created_at) VALUES (?, ?, 0, 0, ?) \
         ON CONFLICT(uid, currency) DO NOTHING",
    )
    .bind(uid)
    .bind(currency)
    .bind(now())
    .execute(&mut *conn)
    .await
    .map_err(db)?;

    sqlx::query_scalar("SELECT balance FROM accounts WHERE uid = ? AND currency = ?")
        .bind(uid)
        .bind(currency)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)
}

async fn set_account_balance(
    conn: &mut SqliteConnection,
    uid: &str,
    currency: &str,
    balance: i64,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE accounts SET balance = ? WHERE uid = ? AND currency = ?")
        .bind(balance)
        .bind(uid)
        .bind(currency)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    Ok(())
}

async fn set_total_supply(
    conn: &mut SqliteConnection,
    currency: &str,
    total_supply: i64,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE currencies SET total_supply = ? WHERE id = ?")
        .bind(total_supply)
        .bind(currency)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    Ok(())
}

async fn insert_transaction(
    conn: &mut SqliteConnection,
    tx: &Transaction,
) -> Result<(), StorageError> {
    let result = sqlx::query(
        "INSERT INTO transactions (id, tx_type, from_uid, to_uid, amount, currency, memo, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&tx.id)
    .bind(tx.tx_type.as_str())
    .bind(tx.from.as_deref())
    .bind(tx.to.as_deref())
    .bind(tx.amount)
    .bind(&tx.currency)
    .bind(tx.memo.as_deref())
    .bind(tx.created_at)
    .execute(&mut *conn)
    .await;

    result.map_err(|err| {
        if is_unique_violation(&err) {
            StorageError::Backend(format!("transaction {} already exists", tx.id))
        } else {
            db(err)
        }
    })?;
    Ok(())
}

async fn insert_event(
    conn: &mut SqliteConnection,
    event: &Event,
) -> Result<(), StorageError> {
    let uid = event.target_uid().ok_or_else(|| {
        StorageError::InvalidOperation("event data must contain a string uid".to_string())
    })?;
    let data = serde_json::to_string(&event.data)?;
    sqlx::query("INSERT INTO events (event, uid, data, created_at) VALUES (?, ?, ?, ?)")
        .bind(&event.event)
        .bind(uid)
        .bind(data)
        .bind(event.created_at)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    Ok(())
}

async fn get_main_currency_conn(conn: &mut SqliteConnection) -> Result<Option<String>, StorageError> {
    sqlx::query_scalar("SELECT value FROM meta WHERE key = 'main_currency'")
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)
}

async fn set_main_currency_conn(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO meta (key, value) VALUES ('main_currency', ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(id)
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    Ok(())
}

async fn cascade_event_currency(
    conn: &mut SqliteConnection,
    old_id: &str,
    new_id: &str,
) -> Result<(), StorageError> {
    let rows = sqlx::query("SELECT seq, data FROM events WHERE event = 'balance_changed'")
        .fetch_all(&mut *conn)
        .await
        .map_err(db)?;
    for row in rows {
        let seq: i64 = row.try_get("seq").map_err(db)?;
        let data: String = row.try_get("data").map_err(db)?;
        let mut value: Value = serde_json::from_str(&data)?;
        let matches = value.get("currency").and_then(Value::as_str) == Some(old_id);
        if matches {
            if let Some(object) = value.as_object_mut() {
                object.insert("currency".to_string(), Value::String(new_id.to_string()));
            }
            let updated = serde_json::to_string(&value)?;
            sqlx::query("UPDATE events SET data = ? WHERE seq = ?")
                .bind(updated)
                .bind(seq)
                .execute(&mut *conn)
                .await
                .map_err(db)?;
        }
    }
    Ok(())
}

async fn delete_events_for_currency(
    conn: &mut SqliteConnection,
    currency: &str,
) -> Result<(), StorageError> {
    let rows = sqlx::query("SELECT seq, data FROM events WHERE event = 'balance_changed'")
        .fetch_all(&mut *conn)
        .await
        .map_err(db)?;
    for row in rows {
        let seq: i64 = row.try_get("seq").map_err(db)?;
        let data: String = row.try_get("data").map_err(db)?;
        let value: Value = serde_json::from_str(&data)?;
        if value.get("currency").and_then(Value::as_str) == Some(currency) {
            sqlx::query("DELETE FROM events WHERE seq = ?")
                .bind(seq)
                .execute(&mut *conn)
                .await
                .map_err(db)?;
        }
    }
    Ok(())
}



#[async_trait]
impl Storage for SqliteStorage {
    async fn create_currency(&self, currency: Currency) -> Result<Currency, StorageError> {
        validate_currency_id(&currency.id)?;
        let names = serde_json::to_string(&currency.display_names)?;
        let desc = serde_json::to_string(&currency.description)?;
        let mut tx = self.begin_immediate().await?;

        if currency_exists(&mut tx, &currency.id).await? {
            return Err(StorageError::CurrencyExists(currency.id));
        }

        let insert = sqlx::query(
            "INSERT INTO currencies (id, display_names, description, symbol, decimals, created_at, total_supply) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&currency.id)
        .bind(names)
        .bind(desc)
        .bind(&currency.symbol)
        .bind(i64::from(currency.decimals))
        .bind(currency.created_at)
        .bind(currency.total_supply)
        .execute(&mut *tx)
        .await;

        if let Err(err) = insert {
            if is_unique_violation(&err) {
                return Err(StorageError::CurrencyExists(currency.id));
            }
            return Err(db(err));
        }

        if get_main_currency_conn(&mut tx).await?.is_none() {
            set_main_currency_conn(&mut tx, &currency.id).await?;
        }

        tx.commit().await.map_err(db)?;
        Ok(currency)
    }

    async fn get_currency(&self, id: &str) -> Result<Currency, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        fetch_currency(&mut conn, id).await
    }

    async fn list_currencies(&self) -> Result<Vec<Currency>, StorageError> {
        let sql = format!("{SELECT_CURRENCY} ORDER BY created_at ASC, rowid ASC");
        let rows = sqlx::query(&sql)
            .fetch_all(&self.pool)
            .await
            .map_err(db)?;
        rows.iter().map(row_to_currency).collect()
    }

    async fn update_currency(
        &self,
        id: &str,
        update: CurrencyUpdate,
    ) -> Result<Currency, StorageError> {
        let mut tx = self.begin_immediate().await?;
        let mut updated = fetch_currency(&mut tx, id).await?;

        if update.is_empty() {
            tx.commit().await.map_err(db)?;
            return Ok(updated);
        }

        let old_id = updated.id.clone();
        if let Some(new_id) = update.new_id.as_deref() {
            validate_currency_id(new_id)?;
            if new_id != old_id {
                if currency_exists(&mut tx, new_id).await? {
                    return Err(StorageError::CurrencyExists(new_id.to_string()));
                }

                // With foreign_keys=ON this cascades accounts.currency and
                // transactions.currency. The explicit statements below keep
                // behavior identical even on a database with FK cascades off.
                sqlx::query("UPDATE currencies SET id = ? WHERE id = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| {
                        if is_unique_violation(&err) {
                            StorageError::CurrencyExists(new_id.to_string())
                        } else {
                            db(err)
                        }
                    })?;
                sqlx::query("UPDATE accounts SET currency = ? WHERE currency = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                sqlx::query("UPDATE transactions SET currency = ? WHERE currency = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                cascade_event_currency(&mut tx, &old_id, new_id).await?;
                sqlx::query("UPDATE meta SET value = ? WHERE key = 'main_currency' AND value = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                updated.id = new_id.to_string();
            }
        }

        if let Some(names) = update.display_names {
            updated.display_names.extend(names);
        }
        if let Some(desc) = update.description {
            updated.description.extend(desc);
        }
        if let Some(symbol) = update.symbol {
            updated.symbol = symbol;
        }
        if let Some(decimals) = update.decimals {
            updated.decimals = decimals;
        }

        let names = serde_json::to_string(&updated.display_names)?;
        let desc = serde_json::to_string(&updated.description)?;
        sqlx::query(
            "UPDATE currencies SET display_names = ?, description = ?, symbol = ?, decimals = ? WHERE id = ?",
        )
        .bind(names)
        .bind(desc)
        .bind(&updated.symbol)
        .bind(i64::from(updated.decimals))
        .bind(&updated.id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;

        tx.commit().await.map_err(db)?;
        Ok(updated)
    }

    async fn delete_currency(&self, id: &str) -> Result<(), StorageError> {
        let mut tx = self.begin_immediate().await?;
        if !currency_exists(&mut tx, id).await? {
            return Err(StorageError::CurrencyNotFound(id.to_string()));
        }

        // Foreign-key cascades remove accounts and transactions. The explicit
        // deletes are harmless no-ops when cascades already ran.
        sqlx::query("DELETE FROM currencies WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query("DELETE FROM accounts WHERE currency = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query("DELETE FROM transactions WHERE currency = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        delete_events_for_currency(&mut tx, id).await?;
        sqlx::query("DELETE FROM meta WHERE key = 'main_currency' AND value = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;

        tx.commit().await.map_err(db)?;
        Ok(())
    }

    async fn get_main_currency(&self) -> Result<Option<String>, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        get_main_currency_conn(&mut conn).await
    }

    async fn set_main_currency(&self, id: &str) -> Result<(), StorageError> {
        validate_currency_id(id)?;
        let mut conn = self.pool.acquire().await.map_err(db)?;
        set_main_currency_conn(&mut conn, id).await
    }

    async fn get_or_create_account(
        &self,
        uid: &str,
        currency: &str,
    ) -> Result<Account, StorageError> {
        let mut tx = self.begin_immediate().await?;
        if !currency_exists(&mut tx, currency).await? {
            return Err(StorageError::CurrencyNotFound(currency.to_string()));
        }
        ensure_account(&mut tx, uid, currency).await?;
        let sql = format!("{SELECT_ACCOUNT} WHERE uid = ? AND currency = ?");
        let row = sqlx::query(&sql)
            .bind(uid)
            .bind(currency)
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let account = row_to_account(&row)?;
        tx.commit().await.map_err(db)?;
        Ok(account)
    }

    async fn get_balance(&self, uid: &str, currency: &str) -> Result<i64, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        if !currency_exists(&mut conn, currency).await? {
            return Err(StorageError::CurrencyNotFound(currency.to_string()));
        }
        let balance: Option<i64> = sqlx::query_scalar(
            "SELECT balance FROM accounts WHERE uid = ? AND currency = ?",
        )
        .bind(uid)
        .bind(currency)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        Ok(balance.unwrap_or(0))
    }

    async fn add_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut tx = self.begin_immediate().await?;
        let currency_row = fetch_currency(&mut tx, currency).await?;
        let old_balance = ensure_account(&mut tx, uid, currency).await?;
        let new_balance = checked_add(old_balance, delta)?;
        let new_supply = checked_add(currency_row.total_supply, delta)?;

        set_account_balance(&mut tx, uid, currency, new_balance).await?;
        set_total_supply(&mut tx, currency, new_supply).await?;
        tx.commit().await.map_err(db)?;
        Ok(new_balance)
    }

    async fn sub_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut tx = self.begin_immediate().await?;
        let currency_row = fetch_currency(&mut tx, currency).await?;
        let old_balance = ensure_account(&mut tx, uid, currency).await?;
        if old_balance < delta {
            return Err(StorageError::InsufficientBalance {
                uid: uid.to_string(),
                currency: currency.to_string(),
                available: old_balance,
                required: delta,
            });
        }
        let new_balance = checked_sub(old_balance, delta)?;
        let new_supply = checked_sub(currency_row.total_supply, delta)?;

        set_account_balance(&mut tx, uid, currency, new_balance).await?;
        set_total_supply(&mut tx, currency, new_supply).await?;
        tx.commit().await.map_err(db)?;
        Ok(new_balance)
    }

    async fn transfer(
        &self,
        from: &str,
        to: &str,
        currency: &str,
        amount: i64,
    ) -> Result<TransferResult, StorageError> {
        validate_positive_amount(amount)?;
        validate_transfer_parties(from, to)?;
        let mut tx = self.begin_immediate().await?;
        fetch_currency(&mut tx, currency).await?;

        let from_old = ensure_account(&mut tx, from, currency).await?;
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = ensure_account(&mut tx, to, currency).await?;
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        set_account_balance(&mut tx, from, currency, from_new).await?;
        set_account_balance(&mut tx, to, currency, to_new).await?;
        tx.commit().await.map_err(db)?;

        Ok(TransferResult {
            from_balance: from_new,
            to_balance: to_new,
        })
    }

    async fn apply_transfer(
        &self,
        from: &str,
        to: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        validate_transfer_parties(from, to)?;
        let mut tx = self.begin_immediate().await?;
        fetch_currency(&mut tx, currency).await?;

        let from_old = ensure_account(&mut tx, from, currency).await?;
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = ensure_account(&mut tx, to, currency).await?;
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        set_account_balance(&mut tx, from, currency, from_new).await?;
        set_account_balance(&mut tx, to, currency, to_new).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Transfer,
            from: Some(from.to_string()),
            to: Some(to.to_string()),
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let events = vec![
            Event::balance_changed(
                from,
                currency,
                from_old,
                from_new,
                -amount,
                "transfer",
                created_at,
            ),
            Event::balance_changed(
                to,
                currency,
                to_old,
                to_new,
                amount,
                "transfer",
                created_at,
            ),
        ];
        for event in &events {
            insert_event(&mut tx, event).await?;
        }

        tx.commit().await.map_err(db)?;
        Ok(LedgerOutcome {
            tx: transaction,
            from_balance: Some(from_new),
            to_balance: Some(to_new),
            events,
        })
    }

    async fn apply_mint(
        &self,
        to: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        let mut tx = self.begin_immediate().await?;
        let currency_row = fetch_currency(&mut tx, currency).await?;
        let old_balance = ensure_account(&mut tx, to, currency).await?;
        let new_balance = checked_add(old_balance, amount)?;
        let new_supply = checked_add(currency_row.total_supply, amount)?;

        set_account_balance(&mut tx, to, currency, new_balance).await?;
        set_total_supply(&mut tx, currency, new_supply).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Mint,
            from: None,
            to: Some(to.to_string()),
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let event = Event::balance_changed(
            to,
            currency,
            old_balance,
            new_balance,
            amount,
            "mint",
            created_at,
        );
        insert_event(&mut tx, &event).await?;

        tx.commit().await.map_err(db)?;
        Ok(LedgerOutcome {
            tx: transaction,
            from_balance: None,
            to_balance: Some(new_balance),
            events: vec![event],
        })
    }

    async fn apply_burn(
        &self,
        from: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        let mut tx = self.begin_immediate().await?;
        let currency_row = fetch_currency(&mut tx, currency).await?;
        let old_balance = ensure_account(&mut tx, from, currency).await?;
        if old_balance < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: old_balance,
                required: amount,
            });
        }
        let new_balance = checked_sub(old_balance, amount)?;
        let new_supply = checked_sub(currency_row.total_supply, amount)?;

        set_account_balance(&mut tx, from, currency, new_balance).await?;
        set_total_supply(&mut tx, currency, new_supply).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Burn,
            from: Some(from.to_string()),
            to: None,
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let event = Event::balance_changed(
            from,
            currency,
            old_balance,
            new_balance,
            -amount,
            "burn",
            created_at,
        );
        insert_event(&mut tx, &event).await?;

        tx.commit().await.map_err(db)?;
        Ok(LedgerOutcome {
            tx: transaction,
            from_balance: Some(new_balance),
            to_balance: None,
            events: vec![event],
        })
    }

    async fn record_transaction(&self, tx: Transaction) -> Result<Transaction, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        if !currency_exists(&mut conn, &tx.currency).await? {
            return Err(StorageError::CurrencyNotFound(tx.currency));
        }
        insert_transaction(&mut conn, &tx).await?;
        Ok(tx)
    }

    async fn list_transactions(
        &self,
        uid: &str,
        currency: &str,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<Vec<Transaction>, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        if !currency_exists(&mut conn, currency).await? {
            return Err(StorageError::CurrencyNotFound(currency.to_string()));
        }

        let limit = limit.max(0);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let cursor_seq: Option<i64> = match cursor {
            Some(cursor) if !cursor.is_empty() => {
                let row = sqlx::query(
                    "SELECT seq, currency, from_uid, to_uid FROM transactions WHERE id = ?",
                )
                .bind(cursor)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db)?;
                let Some(row) = row else {
                    return Err(StorageError::InvalidCursor(cursor.to_string()));
                };
                let seq: i64 = row.try_get("seq").map_err(db)?;
                let tx_currency: String = row.try_get("currency").map_err(db)?;
                let from_uid: Option<String> = row.try_get("from_uid").map_err(db)?;
                let to_uid: Option<String> = row.try_get("to_uid").map_err(db)?;
                let touches = tx_currency == currency
                    && (from_uid.as_deref() == Some(uid) || to_uid.as_deref() == Some(uid));
                if !touches {
                    return Err(StorageError::InvalidCursor(cursor.to_string()));
                }
                Some(seq)
            }
            _ => None,
        };

        let rows = match cursor_seq {
            Some(seq) => {
                let sql = format!(
                    "{SELECT_TRANSACTION} WHERE currency = ? AND (from_uid = ? OR to_uid = ?) \
                     AND seq < ? ORDER BY seq DESC LIMIT ?"
                );
                sqlx::query(&sql)
                    .bind(currency)
                    .bind(uid)
                    .bind(uid)
                    .bind(seq)
                    .bind(limit)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(db)?
            }
            None => {
                let sql = format!(
                    "{SELECT_TRANSACTION} WHERE currency = ? AND (from_uid = ? OR to_uid = ?) \
                     ORDER BY seq DESC LIMIT ?"
                );
                sqlx::query(&sql)
                    .bind(currency)
                    .bind(uid)
                    .bind(uid)
                    .bind(limit)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(db)?
            }
        };

        rows.iter().map(row_to_transaction).collect()
    }

    async fn push_event(&self, event: Event) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        insert_event(&mut conn, &event).await
    }

    async fn get_events(&self, uid: &str, since: i64) -> Result<Vec<Event>, StorageError> {
        let rows = sqlx::query(
            "SELECT event, data, created_at FROM events WHERE uid = ? AND created_at >= ? ORDER BY seq ASC",
        )
        .bind(uid)
        .bind(since)
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let event: String = row.try_get("event").map_err(db)?;
            let data: String = row.try_get("data").map_err(db)?;
            let created_at: i64 = row.try_get("created_at").map_err(db)?;
            events.push(Event {
                event,
                data: serde_json::from_str(&data)?,
                created_at,
            });
        }
        Ok(events)
    }

    // === Wallet（钱包持有关系）===
    async fn create_wallet(
        &self,
        wallet_id: Option<&str>,
        platform_uid: &str,
        is_default: bool,
    ) -> Result<WalletMembership, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        let mut tx = conn.begin().await.map_err(db)?;
        let wid = match wallet_id {
            Some(v) if !v.trim().is_empty() => v.to_string(),
            _ => loop {
                let wid_owned = format!("w_{}", uuid::Uuid::new_v4().as_simple());
                let cnt: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
                )
                .bind(&wid_owned)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
                if cnt == 0 {
                    break wid_owned;
                }
            },
        };
        let exists: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
        )
        .bind(&wid)
        .bind(platform_uid)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if exists > 0 {
            return Err(StorageError::WalletExists(wid.to_string()));
        }
        let any: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE platform_uid = ?",
        )
        .bind(platform_uid)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let make_default = is_default || any == 0;
        if make_default {
            sqlx::query("UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?")
                .bind(platform_uid)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        let created_at = crate::models::now_ts();
        sqlx::query(
            "INSERT INTO wallet_memberships (wallet_id, platform_uid, is_default, created_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&wid)
        .bind(platform_uid)
        .bind(make_default as i64)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(WalletMembership {
            wallet_id: wid.to_string(),
            platform_uid: platform_uid.to_string(),
            is_default: make_default,
            created_at,
        })
    }

    async fn list_wallets(&self, platform_uid: &str) -> Result<Vec<WalletSummary>, StorageError> {
        let rows = sqlx::query(
            "SELECT wallet_id, is_default, created_at FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, wallet_id ASC",
        )
        .bind(platform_uid)
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        Ok(rows
            .into_iter()
            .map(|r| WalletSummary {
                wallet_id: r.get("wallet_id"),
                is_default: r.get::<i64, _>("is_default") != 0,
                created_at: r.get("created_at"),
            })
            .collect())
    }

    async fn get_default_wallet(&self, platform_uid: &str) -> Result<Option<String>, StorageError> {
        let v: Option<String> = sqlx::query_scalar(
            "SELECT wallet_id FROM wallet_memberships WHERE platform_uid = ? ORDER BY is_default DESC, created_at ASC LIMIT 1",
        )
        .bind(platform_uid)
        .fetch_optional(&self.pool)
        .await
        .map_err(db)?;
        Ok(v)
    }

    async fn set_default_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        let mut tx = conn.begin().await.map_err(db)?;
        let cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
        )
        .bind(wallet_id)
        .bind(platform_uid)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if cnt == 0 {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.into(),
                wallet_id: wallet_id.into(),
            });
        }
        sqlx::query("UPDATE wallet_memberships SET is_default = 0 WHERE platform_uid = ?")
            .bind(platform_uid)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query(
            "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
        )
        .bind(wallet_id)
        .bind(platform_uid)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    async fn holds_wallet(&self, platform_uid: &str, wallet_id: &str) -> Result<bool, StorageError> {
        let cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
        )
        .bind(wallet_id)
        .bind(platform_uid)
        .fetch_one(&self.pool)
        .await
        .map_err(db)?;
        Ok(cnt > 0)
    }

    async fn remove_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<RemoveWalletOutcome, StorageError> {
        let cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ?",
        )
        .bind(wallet_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db)?;
        if cnt <= 1 {
            return Err(StorageError::LastWalletHolder(
                wallet_id.to_string(),
            ));
        }
        let d = sqlx::query(
            "DELETE FROM wallet_memberships WHERE wallet_id = ? AND platform_uid = ?",
        )
        .bind(wallet_id)
        .bind(platform_uid)
        .execute(&self.pool)
        .await
        .map_err(db)?
        .rows_affected();
        if d == 0 {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.into(),
                wallet_id: wallet_id.into(),
            });
        }
        // 若删掉的是该钱包的默认持有者，把剩余里最早的一个补成默认
        let def: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM wallet_memberships WHERE wallet_id = ? AND is_default = 1",
        )
        .bind(wallet_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db)?;
        if def == 0 {
            let uid: Option<String> = sqlx::query_scalar(
                "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ? ORDER BY created_at ASC LIMIT 1",
            )
            .bind(wallet_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db)?;
            if let Some(u) = uid {
                sqlx::query(
                    "UPDATE wallet_memberships SET is_default = 1 WHERE wallet_id = ? AND platform_uid = ?",
                )
                .bind(wallet_id)
                .bind(&u)
                .execute(&self.pool)
                .await
                .map_err(db)?;
            }
        }
        Ok(RemoveWalletOutcome {
            has_other_holders: cnt > 1,
        })
    }

    async fn wallet_holders(&self, wallet_id: &str) -> Result<Vec<String>, StorageError> {
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT platform_uid FROM wallet_memberships WHERE wallet_id = ?",
        )
        .bind(wallet_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db)?;
        Ok(rows)
    }

    // === Wallet join request（加入请求）===
    async fn save_join_request(&self, req: WalletJoinRequest) -> Result<(), StorageError> {
        let data = req.data.map(|v| v.to_string());
        // SQLite 用 INSERT OR REPLACE
        let sql = "INSERT OR REPLACE INTO wallet_join_requests (code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data) VALUES (?,?,?,?,?,?,?,?,?,?,?)";
        sqlx::query(sql)
            .bind(req.code)
            .bind(req.platform_uid)
            .bind(req.created_at)
            .bind(req.expires_at)
            .bind(req.claimed as i64)
            .bind(req.responder_puid)
            .bind(req.responder_platform_id)
            .bind(req.wallet_id)
            .bind(req.username)
            .bind(req.nickname)
            .bind(data)
            .execute(&self.pool)
            .await
            .map_err(db)?;
        Ok(())
    }

    async fn get_join_request(&self, code: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        let row = sqlx::query(
            "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
        )
        .bind(code)
        .fetch_optional(&self.pool)
        .await
        .map_err(db)?;
        Ok(match row {
            Some(r) => Some(SqliteStorage::row_to_join_request(&r)?),
            None => None,
        })
    }

    async fn claim_join_request(
        &self,
        code: &str,
        responder_puid: &str,
        responder_platform_id: &str,
        wallet_id: &str,
        username: Option<String>,
        nickname: Option<String>,
        data: Option<Value>,
    ) -> Result<WalletJoinRequest, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        let mut tx = conn.begin().await.map_err(db)?;
        let row = sqlx::query(
            "SELECT code, platform_uid, created_at, expires_at, claimed, responder_puid, responder_platform_id, wallet_id, username, nickname, data FROM wallet_join_requests WHERE code = ?",
        )
        .bind(code)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?
        .ok_or_else(|| {
            StorageError::InvalidOperation(format!(
                "join code not found: {code}"
            ))
        })?;
        let req = SqliteStorage::row_to_join_request(&row)?;
        if req.claimed {
            return Err(StorageError::InvalidOperation(
                "join request already claimed".into(),
            ));
        }
        if req.expires_at < crate::models::now_ts() {
            return Err(StorageError::InvalidOperation(
                "join code expired".into(),
            ));
        }
        let d = data.as_ref().map(|v| v.to_string());
        sqlx::query(
            "UPDATE wallet_join_requests SET claimed = 1, responder_puid = ?, responder_platform_id = ?, wallet_id = ?, username = ?, nickname = ?, data = ? WHERE code = ?",
        )
        .bind(responder_puid)
        .bind(responder_platform_id)
        .bind(wallet_id)
        .bind(&username)
        .bind(&nickname)
        .bind(d)
        .bind(code)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(WalletJoinRequest {
            claimed: true,
            responder_puid: Some(responder_puid.into()),
            responder_platform_id: Some(responder_platform_id.into()),
            wallet_id: Some(wallet_id.into()),
            username,
            nickname,
            data,
            ..req
        })
    }

    async fn purge_expired_join_requests(&self, now_ts: i64) -> Result<u64, StorageError> {
        let d = sqlx::query("DELETE FROM wallet_join_requests WHERE expires_at < ?")
            .bind(now_ts)
            .execute(&self.pool)
            .await
            .map_err(db)?
            .rows_affected();
        Ok(d)
    }
}


impl SqliteStorage {

    pub(crate) fn row_to_join_request(
        r: &sqlx::sqlite::SqliteRow,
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



#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;

    fn temp_db(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "economy-sqlite-test-{tag}-{}.db",
            Uuid::new_v4()
        ))
    }

    fn star() -> Currency {
        Currency {
            id: "star".to_string(),
            display_names: HashMap::from([("zh_CN".to_string(), "星星币".to_string())]),
            description: HashMap::new(),
            symbol: "⭐".to_string(),
            decimals: 0,
            created_at: now(),
            total_supply: 0,
        }
    }

    #[tokio::test]
    async fn ledger_operations_and_reload() {
        let path = temp_db("ledger");
        let storage = SqliteStorage::new(&path).await.unwrap();
        storage.create_currency(star()).await.unwrap();
        assert_eq!(
            storage.get_main_currency().await.unwrap(),
            Some("star".to_string())
        );

        let minted = storage.apply_mint("alice", "star", 1000, None).await.unwrap();
        assert_eq!(minted.to_balance, Some(1000));
        let moved = storage
            .apply_transfer("alice", "bob", "star", 300, Some("gift".into()))
            .await
            .unwrap();
        assert_eq!(moved.from_balance, Some(700));
        assert_eq!(moved.to_balance, Some(300));
        let burned = storage.apply_burn("bob", "star", 50, None).await.unwrap();
        assert_eq!(burned.from_balance, Some(250));

        let moved_again = storage
            .apply_transfer("alice", "bob", "star", 25, None)
            .await
            .unwrap();
        assert_eq!(moved_again.from_balance, Some(675));
        assert_eq!(moved_again.to_balance, Some(275));

        let currency = storage.get_currency("star").await.unwrap();
        assert_eq!(currency.total_supply, 950);
        assert_eq!(storage.get_events("alice", 0).await.unwrap().len(), 3);

        let page1 = storage
            .list_transactions("bob", "star", 2, None)
            .await
            .unwrap();
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].tx_type, TxType::Transfer);
        let page2 = storage
            .list_transactions("bob", "star", 2, Some(&page1[1].id))
            .await
            .unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].tx_type, TxType::Transfer);

        let reloaded = SqliteStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "star").await.unwrap(), 675);
        assert_eq!(
            reloaded.get_main_currency().await.unwrap(),
            Some("star".into())
        );

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn concurrent_transfers_do_not_lose_money() {
        use std::sync::Arc;
        let path = temp_db("concurrent");
        let storage = Arc::new(SqliteStorage::new(&path).await.unwrap());
        storage.create_currency(star()).await.unwrap();
        storage.apply_mint("alice", "star", 1000, None).await.unwrap();

        let mut handles = Vec::new();
        for index in 0..20 {
            let storage = storage.clone();
            handles.push(tokio::spawn(async move {
                storage
                    .apply_transfer(
                        "alice",
                        &format!("user-{index}"),
                        "star",
                        10,
                        None,
                    )
                    .await
            }));
        }
        for handle in handles {
            handle.await.unwrap().unwrap();
        }

        assert_eq!(storage.get_balance("alice", "star").await.unwrap(), 800);
        let currency = storage.get_currency("star").await.unwrap();
        assert_eq!(currency.total_supply, 1000);
        let alice_events = storage.get_events("alice", 0).await.unwrap();
        assert_eq!(alice_events.len(), 21);
        for index in 0..20 {
            assert_eq!(
                storage
                    .get_balance(&format!("user-{index}"), "star")
                    .await
                    .unwrap(),
                10
            );
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn currency_rename_cascades() {
        let path = temp_db("rename");
        let storage = SqliteStorage::new(&path).await.unwrap();
        storage.create_currency(star()).await.unwrap();
        storage.apply_mint("alice", "star", 10, None).await.unwrap();

        let updated = storage
            .update_currency(
                "star",
                CurrencyUpdate {
                    new_id: Some("gem".to_string()),
                    display_names: Some(HashMap::from([(
                        "en_US".to_string(),
                        "Gem".to_string(),
                    )])),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.id, "gem");
        assert_eq!(
            updated.display_names.get("en_US").map(String::as_str),
            Some("Gem")
        );
        assert_eq!(updated.display_names.get("zh_CN").map(String::as_str), Some("星星币"));
        assert_eq!(storage.get_main_currency().await.unwrap(), Some("gem".into()));
        assert_eq!(storage.get_balance("alice", "gem").await.unwrap(), 10);
        assert!(matches!(
            storage.get_currency("star").await,
            Err(StorageError::CurrencyNotFound(_))
        ));
        let txs = storage
            .list_transactions("alice", "gem", 10, None)
            .await
            .unwrap();
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].currency, "gem");

        let reloaded = SqliteStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "gem").await.unwrap(), 10);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }
}
