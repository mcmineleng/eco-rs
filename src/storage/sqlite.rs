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
    now, Account, Coin, CoinUpdate, Event, LedgerOutcome, Transaction, PayResult,
    TxType, WalletJoinRequest, WalletMembership, WalletSummary,
};

use crate::storage::{
    checked_add, checked_sub, validate_non_negative_amount, validate_positive_amount,
    validate_pay_parties, RemoveWalletOutcome, Storage, StorageError,
};

// 供 `wallet_sql` 共用宏调用：`db` 是本模块私有 fn，宏在其它模块展开，需要一个可见入口。
#[doc(hidden)]
pub(crate) fn map_db(err: sqlx::Error) -> StorageError {
    db(err)
}

const SELECT_COIN: &str =
    "SELECT id, display_names, description, symbol, decimals, created_at, total_supply FROM coins";

const SELECT_ACCOUNT: &str =
    "SELECT uid, coin, balance, frozen, created_at FROM accounts";

const SELECT_TRANSACTION: &str =
    "SELECT id, tx_type, from_uid, to_uid, amount, coin, memo, created_at FROM transactions";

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
            CREATE TABLE IF NOT EXISTS coins (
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
                coin TEXT NOT NULL,
                balance INTEGER NOT NULL DEFAULT 0,
                frozen INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                PRIMARY KEY (uid, coin),
                FOREIGN KEY (coin) REFERENCES coins(id) ON UPDATE CASCADE ON DELETE CASCADE
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_accounts_coin ON accounts(coin)",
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
                coin TEXT NOT NULL,
                memo TEXT,
                created_at INTEGER NOT NULL,
                FOREIGN KEY (coin) REFERENCES coins(id) ON UPDATE CASCADE ON DELETE CASCADE
            )
            "#,
            "CREATE INDEX IF NOT EXISTS idx_transactions_coin_from ON transactions(coin, from_uid, seq)",
            "CREATE INDEX IF NOT EXISTS idx_transactions_coin_to ON transactions(coin, to_uid, seq)",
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
            "ALTER TABLE coins ADD COLUMN description TEXT NOT NULL DEFAULT '{}'",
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

fn validate_coin_id(id: &str) -> Result<(), StorageError> {
    if id.is_empty() {
        Err(StorageError::InvalidOperation(
            "coin id must not be empty".to_string(),
        ))
    } else {
        Ok(())
    }
}

fn row_to_coin(row: &SqliteRow) -> Result<Coin, StorageError> {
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
    Ok(Coin {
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
        coin: row.try_get("coin").map_err(db)?,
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
        coin: row.try_get("coin").map_err(db)?,
        memo: row.try_get("memo").map_err(db)?,
        created_at: row.try_get("created_at").map_err(db)?,
    })
}

async fn coin_exists(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<bool, StorageError> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM coins WHERE id = ?)",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    Ok(exists != 0)
}

async fn fetch_coin(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<Coin, StorageError> {
    let sql = format!("{SELECT_COIN} WHERE id = ?");
    let row = sqlx::query(&sql)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
    match row {
        Some(row) => row_to_coin(&row),
        None => Err(StorageError::CoinNotFound(id.to_string())),
    }
}

/// Create the account lazily and return its current balance.
/// The caller must already have verified that the coin exists.
async fn ensure_account(
    conn: &mut SqliteConnection,
    uid: &str,
    coin: &str,
) -> Result<i64, StorageError> {
    sqlx::query(
        "INSERT INTO accounts (uid, coin, balance, frozen, created_at) VALUES (?, ?, 0, 0, ?) \
         ON CONFLICT(uid, coin) DO NOTHING",
    )
    .bind(uid)
    .bind(coin)
    .bind(now())
    .execute(&mut *conn)
    .await
    .map_err(db)?;

    sqlx::query_scalar("SELECT balance FROM accounts WHERE uid = ? AND coin = ?")
        .bind(uid)
        .bind(coin)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)
}

async fn set_account_balance(
    conn: &mut SqliteConnection,
    uid: &str,
    coin: &str,
    balance: i64,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE accounts SET balance = ? WHERE uid = ? AND coin = ?")
        .bind(balance)
        .bind(uid)
        .bind(coin)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    Ok(())
}

async fn set_total_supply(
    conn: &mut SqliteConnection,
    coin: &str,
    total_supply: i64,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE coins SET total_supply = ? WHERE id = ?")
        .bind(total_supply)
        .bind(coin)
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
        "INSERT INTO transactions (id, tx_type, from_uid, to_uid, amount, coin, memo, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&tx.id)
    .bind(tx.tx_type.as_str())
    .bind(tx.from.as_deref())
    .bind(tx.to.as_deref())
    .bind(tx.amount)
    .bind(&tx.coin)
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

async fn get_main_coin_conn(conn: &mut SqliteConnection) -> Result<Option<String>, StorageError> {
    sqlx::query_scalar("SELECT value FROM meta WHERE key = 'main_coin'")
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)
}

async fn set_main_coin_conn(
    conn: &mut SqliteConnection,
    id: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO meta (key, value) VALUES ('main_coin', ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(id)
    .execute(&mut *conn)
    .await
    .map_err(db)?;
    Ok(())
}

async fn cascade_event_coin(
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
        let matches = value.get("coin").and_then(Value::as_str) == Some(old_id);
        if matches {
            if let Some(object) = value.as_object_mut() {
                object.insert("coin".to_string(), Value::String(new_id.to_string()));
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

async fn delete_events_for_coin(
    conn: &mut SqliteConnection,
    coin: &str,
) -> Result<(), StorageError> {
    let rows = sqlx::query("SELECT seq, data FROM events WHERE event = 'balance_changed'")
        .fetch_all(&mut *conn)
        .await
        .map_err(db)?;
    for row in rows {
        let seq: i64 = row.try_get("seq").map_err(db)?;
        let data: String = row.try_get("data").map_err(db)?;
        let value: Value = serde_json::from_str(&data)?;
        if value.get("coin").and_then(Value::as_str) == Some(coin) {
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
    async fn create_coin(&self, coin: Coin) -> Result<Coin, StorageError> {
        validate_coin_id(&coin.id)?;
        let names = serde_json::to_string(&coin.display_names)?;
        let desc = serde_json::to_string(&coin.description)?;
        let mut tx = self.begin_immediate().await?;

        if coin_exists(&mut tx, &coin.id).await? {
            return Err(StorageError::CoinExists(coin.id));
        }

        let insert = sqlx::query(
            "INSERT INTO coins (id, display_names, description, symbol, decimals, created_at, total_supply) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&coin.id)
        .bind(names)
        .bind(desc)
        .bind(&coin.symbol)
        .bind(i64::from(coin.decimals))
        .bind(coin.created_at)
        .bind(coin.total_supply)
        .execute(&mut *tx)
        .await;

        if let Err(err) = insert {
            if is_unique_violation(&err) {
                return Err(StorageError::CoinExists(coin.id));
            }
            return Err(db(err));
        }

        if get_main_coin_conn(&mut tx).await?.is_none() {
            set_main_coin_conn(&mut tx, &coin.id).await?;
        }

        tx.commit().await.map_err(db)?;
        Ok(coin)
    }

    async fn get_coin(&self, id: &str) -> Result<Coin, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        fetch_coin(&mut conn, id).await
    }

    async fn list_coins(&self) -> Result<Vec<Coin>, StorageError> {
        let sql = format!("{SELECT_COIN} ORDER BY created_at ASC, rowid ASC");
        let rows = sqlx::query(&sql)
            .fetch_all(&self.pool)
            .await
            .map_err(db)?;
        rows.iter().map(row_to_coin).collect()
    }

    async fn update_coin(
        &self,
        id: &str,
        update: CoinUpdate,
    ) -> Result<Coin, StorageError> {
        let mut tx = self.begin_immediate().await?;
        let mut updated = fetch_coin(&mut tx, id).await?;

        if update.is_empty() {
            tx.commit().await.map_err(db)?;
            return Ok(updated);
        }

        let old_id = updated.id.clone();
        if let Some(new_id) = update.new_id.as_deref() {
            validate_coin_id(new_id)?;
            if new_id != old_id {
                if coin_exists(&mut tx, new_id).await? {
                    return Err(StorageError::CoinExists(new_id.to_string()));
                }

                // With foreign_keys=ON this cascades accounts.coin and
                // transactions.coin. The explicit statements below keep
                // behavior identical even on a database with FK cascades off.
                sqlx::query("UPDATE coins SET id = ? WHERE id = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| {
                        if is_unique_violation(&err) {
                            StorageError::CoinExists(new_id.to_string())
                        } else {
                            db(err)
                        }
                    })?;
                sqlx::query("UPDATE accounts SET coin = ? WHERE coin = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                sqlx::query("UPDATE transactions SET coin = ? WHERE coin = ?")
                    .bind(new_id)
                    .bind(&old_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                cascade_event_coin(&mut tx, &old_id, new_id).await?;
                sqlx::query("UPDATE meta SET value = ? WHERE key = 'main_coin' AND value = ?")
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
            "UPDATE coins SET display_names = ?, description = ?, symbol = ?, decimals = ? WHERE id = ?",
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

    async fn delete_coin(&self, id: &str) -> Result<(), StorageError> {
        let mut tx = self.begin_immediate().await?;
        if !coin_exists(&mut tx, id).await? {
            return Err(StorageError::CoinNotFound(id.to_string()));
        }

        // Foreign-key cascades remove accounts and transactions. The explicit
        // deletes are harmless no-ops when cascades already ran.
        sqlx::query("DELETE FROM coins WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query("DELETE FROM accounts WHERE coin = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query("DELETE FROM transactions WHERE coin = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        delete_events_for_coin(&mut tx, id).await?;
        sqlx::query("DELETE FROM meta WHERE key = 'main_coin' AND value = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;

        tx.commit().await.map_err(db)?;
        Ok(())
    }

    async fn get_main_coin(&self) -> Result<Option<String>, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        get_main_coin_conn(&mut conn).await
    }

    async fn set_main_coin(&self, id: &str) -> Result<(), StorageError> {
        validate_coin_id(id)?;
        let mut conn = self.pool.acquire().await.map_err(db)?;
        set_main_coin_conn(&mut conn, id).await
    }

    async fn get_or_create_account(
        &self,
        uid: &str,
        coin: &str,
    ) -> Result<Account, StorageError> {
        let mut tx = self.begin_immediate().await?;
        if !coin_exists(&mut tx, coin).await? {
            return Err(StorageError::CoinNotFound(coin.to_string()));
        }
        ensure_account(&mut tx, uid, coin).await?;
        let sql = format!("{SELECT_ACCOUNT} WHERE uid = ? AND coin = ?");
        let row = sqlx::query(&sql)
            .bind(uid)
            .bind(coin)
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let account = row_to_account(&row)?;
        tx.commit().await.map_err(db)?;
        Ok(account)
    }

    async fn get_balance(&self, uid: &str, coin: &str) -> Result<i64, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        if !coin_exists(&mut conn, coin).await? {
            return Err(StorageError::CoinNotFound(coin.to_string()));
        }
        let balance: Option<i64> = sqlx::query_scalar(
            "SELECT balance FROM accounts WHERE uid = ? AND coin = ?",
        )
        .bind(uid)
        .bind(coin)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        Ok(balance.unwrap_or(0))
    }

    async fn add_balance(
        &self,
        uid: &str,
        coin: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut tx = self.begin_immediate().await?;
        let coin_row = fetch_coin(&mut tx, coin).await?;
        let old_balance = ensure_account(&mut tx, uid, coin).await?;
        let new_balance = checked_add(old_balance, delta)?;
        let new_supply = checked_add(coin_row.total_supply, delta)?;

        set_account_balance(&mut tx, uid, coin, new_balance).await?;
        set_total_supply(&mut tx, coin, new_supply).await?;
        tx.commit().await.map_err(db)?;
        Ok(new_balance)
    }

    async fn sub_balance(
        &self,
        uid: &str,
        coin: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut tx = self.begin_immediate().await?;
        let coin_row = fetch_coin(&mut tx, coin).await?;
        let old_balance = ensure_account(&mut tx, uid, coin).await?;
        if old_balance < delta {
            return Err(StorageError::InsufficientBalance {
                uid: uid.to_string(),
                coin: coin.to_string(),
                available: old_balance,
                required: delta,
            });
        }
        let new_balance = checked_sub(old_balance, delta)?;
        let new_supply = checked_sub(coin_row.total_supply, delta)?;

        set_account_balance(&mut tx, uid, coin, new_balance).await?;
        set_total_supply(&mut tx, coin, new_supply).await?;
        tx.commit().await.map_err(db)?;
        Ok(new_balance)
    }

    async fn pay(
        &self,
        from: &str,
        to: &str,
        coin: &str,
        amount: i64,
    ) -> Result<PayResult, StorageError> {
        validate_positive_amount(amount)?;
        validate_pay_parties(from, to)?;
        let mut tx = self.begin_immediate().await?;
        fetch_coin(&mut tx, coin).await?;

        let from_old = ensure_account(&mut tx, from, coin).await?;
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                coin: coin.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = ensure_account(&mut tx, to, coin).await?;
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        set_account_balance(&mut tx, from, coin, from_new).await?;
        set_account_balance(&mut tx, to, coin, to_new).await?;
        tx.commit().await.map_err(db)?;

        Ok(PayResult {
            from_balance: from_new,
            to_balance: to_new,
        })
    }

    async fn apply_pay(
        &self,
        from: &str,
        to: &str,
        coin: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        validate_pay_parties(from, to)?;
        let mut tx = self.begin_immediate().await?;
        fetch_coin(&mut tx, coin).await?;

        let from_old = ensure_account(&mut tx, from, coin).await?;
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                coin: coin.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = ensure_account(&mut tx, to, coin).await?;
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        set_account_balance(&mut tx, from, coin, from_new).await?;
        set_account_balance(&mut tx, to, coin, to_new).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Pay,
            from: Some(from.to_string()),
            to: Some(to.to_string()),
            amount,
            coin: coin.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let events = vec![
            Event::balance_changed(
                from,
                coin,
                from_old,
                from_new,
                -amount,
                "pay",
                created_at,
            ),
            Event::balance_changed(
                to,
                coin,
                to_old,
                to_new,
                amount,
                "pay",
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

    async fn apply_add(
        &self,
        to: &str,
        coin: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        let mut tx = self.begin_immediate().await?;
        let coin_row = fetch_coin(&mut tx, coin).await?;
        let old_balance = ensure_account(&mut tx, to, coin).await?;
        let new_balance = checked_add(old_balance, amount)?;
        let new_supply = checked_add(coin_row.total_supply, amount)?;

        set_account_balance(&mut tx, to, coin, new_balance).await?;
        set_total_supply(&mut tx, coin, new_supply).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Add,
            from: None,
            to: Some(to.to_string()),
            amount,
            coin: coin.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let event = Event::balance_changed(
            to,
            coin,
            old_balance,
            new_balance,
            amount,
            "add",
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

    async fn apply_remove(
        &self,
        from: &str,
        coin: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError> {
        validate_positive_amount(amount)?;
        let mut tx = self.begin_immediate().await?;
        let coin_row = fetch_coin(&mut tx, coin).await?;
        let old_balance = ensure_account(&mut tx, from, coin).await?;
        if old_balance < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                coin: coin.to_string(),
                available: old_balance,
                required: amount,
            });
        }
        let new_balance = checked_sub(old_balance, amount)?;
        let new_supply = checked_sub(coin_row.total_supply, amount)?;

        set_account_balance(&mut tx, from, coin, new_balance).await?;
        set_total_supply(&mut tx, coin, new_supply).await?;

        let created_at = now();
        let transaction = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Remove,
            from: Some(from.to_string()),
            to: None,
            amount,
            coin: coin.to_string(),
            memo,
            created_at,
        };
        insert_transaction(&mut tx, &transaction).await?;

        let event = Event::balance_changed(
            from,
            coin,
            old_balance,
            new_balance,
            -amount,
            "remove",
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
        if !coin_exists(&mut conn, &tx.coin).await? {
            return Err(StorageError::CoinNotFound(tx.coin));
        }
        insert_transaction(&mut conn, &tx).await?;
        Ok(tx)
    }

    async fn list_transactions(
        &self,
        uid: &str,
        coin: &str,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<Vec<Transaction>, StorageError> {
        let mut conn = self.pool.acquire().await.map_err(db)?;
        if !coin_exists(&mut conn, coin).await? {
            return Err(StorageError::CoinNotFound(coin.to_string()));
        }

        let limit = limit.max(0);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let cursor_seq: Option<i64> = match cursor {
            Some(cursor) if !cursor.is_empty() => {
                let row = sqlx::query(
                    "SELECT seq, coin, from_uid, to_uid FROM transactions WHERE id = ?",
                )
                .bind(cursor)
                .fetch_optional(&mut *conn)
                .await
                .map_err(db)?;
                let Some(row) = row else {
                    return Err(StorageError::InvalidCursor(cursor.to_string()));
                };
                let seq: i64 = row.try_get("seq").map_err(db)?;
                let tx_coin: String = row.try_get("coin").map_err(db)?;
                let from_uid: Option<String> = row.try_get("from_uid").map_err(db)?;
                let to_uid: Option<String> = row.try_get("to_uid").map_err(db)?;
                let touches = tx_coin == coin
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
                    "{SELECT_TRANSACTION} WHERE coin = ? AND (from_uid = ? OR to_uid = ?) \
                     AND seq < ? ORDER BY seq DESC LIMIT ?"
                );
                sqlx::query(&sql)
                    .bind(coin)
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
                    "{SELECT_TRANSACTION} WHERE coin = ? AND (from_uid = ? OR to_uid = ?) \
                     ORDER BY seq DESC LIMIT ?"
                );
                sqlx::query(&sql)
                    .bind(coin)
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

    fn star() -> Coin {
        Coin {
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
        storage.create_coin(star()).await.unwrap();
        assert_eq!(
            storage.get_main_coin().await.unwrap(),
            Some("star".to_string())
        );

        let added = storage.apply_add("alice", "star", 1000, None).await.unwrap();
        assert_eq!(added.to_balance, Some(1000));
        let moved = storage
            .apply_pay("alice", "bob", "star", 300, Some("gift".into()))
            .await
            .unwrap();
        assert_eq!(moved.from_balance, Some(700));
        assert_eq!(moved.to_balance, Some(300));
        let removed = storage.apply_remove("bob", "star", 50, None).await.unwrap();
        assert_eq!(removed.from_balance, Some(250));

        let moved_again = storage
            .apply_pay("alice", "bob", "star", 25, None)
            .await
            .unwrap();
        assert_eq!(moved_again.from_balance, Some(675));
        assert_eq!(moved_again.to_balance, Some(275));

        let coin = storage.get_coin("star").await.unwrap();
        assert_eq!(coin.total_supply, 950);
        assert_eq!(storage.get_events("alice", 0).await.unwrap().len(), 3);

        let page1 = storage
            .list_transactions("bob", "star", 2, None)
            .await
            .unwrap();
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].tx_type, TxType::Pay);
        let page2 = storage
            .list_transactions("bob", "star", 2, Some(&page1[1].id))
            .await
            .unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].tx_type, TxType::Pay);

        let reloaded = SqliteStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "star").await.unwrap(), 675);
        assert_eq!(
            reloaded.get_main_coin().await.unwrap(),
            Some("star".into())
        );

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn concurrent_payments_do_not_lose_money() {
        use std::sync::Arc;
        let path = temp_db("concurrent");
        let storage = Arc::new(SqliteStorage::new(&path).await.unwrap());
        storage.create_coin(star()).await.unwrap();
        storage.apply_add("alice", "star", 1000, None).await.unwrap();

        let mut handles = Vec::new();
        for index in 0..20 {
            let storage = storage.clone();
            handles.push(tokio::spawn(async move {
                storage
                    .apply_pay(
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
        let coin = storage.get_coin("star").await.unwrap();
        assert_eq!(coin.total_supply, 1000);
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
    async fn coin_rename_cascades() {
        let path = temp_db("rename");
        let storage = SqliteStorage::new(&path).await.unwrap();
        storage.create_coin(star()).await.unwrap();
        storage.apply_add("alice", "star", 10, None).await.unwrap();

        let updated = storage
            .update_coin(
                "star",
                CoinUpdate {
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
        assert_eq!(storage.get_main_coin().await.unwrap(), Some("gem".into()));
        assert_eq!(storage.get_balance("alice", "gem").await.unwrap(), 10);
        assert!(matches!(
            storage.get_coin("star").await,
            Err(StorageError::CoinNotFound(_))
        ));
        let txs = storage
            .list_transactions("alice", "gem", 10, None)
            .await
            .unwrap();
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].coin, "gem");

        let reloaded = SqliteStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "gem").await.unwrap(), 10);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }
}
