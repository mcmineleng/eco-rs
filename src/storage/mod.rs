use std::sync::Arc;

use async_trait::async_trait;
use thiserror::Error;

use crate::models::{
    Account, Currency, CurrencyUpdate, Event, LedgerOutcome, Transaction, TransferResult,
};

pub mod json;
pub mod sqlite;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("currency already exists: {0}")]
    CurrencyExists(String),
    #[error("currency not found: {0}")]
    CurrencyNotFound(String),
    #[error("account not found: {uid}/{currency}")]
    AccountNotFound { uid: String, currency: String },
    #[error("insufficient balance for {uid} in {currency}: have {available}, need {required}")]
    InsufficientBalance {
        uid: String,
        currency: String,
        available: i64,
        required: i64,
    },
    #[error("invalid amount: {0}")]
    InvalidAmount(String),
    #[error("invalid cursor: {0}")]
    InvalidCursor(String),
    #[error("invalid operation: {0}")]
    InvalidOperation(String),
    #[error("storage backend error: {0}")]
    Backend(String),
    #[error("storage configuration error: {0}")]
    Config(String),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

#[async_trait]
pub trait Storage: Send + Sync {
    // === Currency ===
    async fn create_currency(&self, currency: Currency) -> Result<Currency, StorageError>;
    async fn get_currency(&self, id: &str) -> Result<Currency, StorageError>;
    async fn list_currencies(&self) -> Result<Vec<Currency>, StorageError>;
    async fn update_currency(
        &self,
        id: &str,
        update: CurrencyUpdate,
    ) -> Result<Currency, StorageError>;
    async fn delete_currency(&self, id: &str) -> Result<(), StorageError>;
    async fn get_main_currency(&self) -> Result<Option<String>, StorageError>;
    async fn set_main_currency(&self, id: &str) -> Result<(), StorageError>;

    // === Account ===
    async fn get_or_create_account(
        &self,
        uid: &str,
        currency: &str,
    ) -> Result<Account, StorageError>;
    async fn get_balance(&self, uid: &str, currency: &str) -> Result<i64, StorageError>;
    async fn add_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError>;
    async fn sub_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError>;
    async fn transfer(
        &self,
        from: &str,
        to: &str,
        currency: &str,
        amount: i64,
    ) -> Result<TransferResult, StorageError>;

    // === Atomic ledger operations (balance + transaction + events) ===
    async fn apply_transfer(
        &self,
        from: &str,
        to: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError>;
    async fn apply_mint(
        &self,
        to: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError>;
    async fn apply_burn(
        &self,
        from: &str,
        currency: &str,
        amount: i64,
        memo: Option<String>,
    ) -> Result<LedgerOutcome, StorageError>;

    // === Transaction ===
    async fn record_transaction(&self, tx: Transaction) -> Result<Transaction, StorageError>;
    async fn list_transactions(
        &self,
        uid: &str,
        currency: &str,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<Vec<Transaction>, StorageError>;

    // === Event ===
    async fn push_event(&self, event: Event) -> Result<(), StorageError>;
    async fn get_events(&self, uid: &str, since: i64) -> Result<Vec<Event>, StorageError>;
}

/// Create the configured storage backend.
pub async fn create_storage(
    kind: &str,
    path: &str,
) -> Result<Arc<dyn Storage>, StorageError> {
    match kind.trim().to_ascii_lowercase().as_str() {
        "sqlite" => Ok(Arc::new(sqlite::SqliteStorage::new(path).await?)),
        "json" => Ok(Arc::new(json::JsonStorage::new(path).await?)),
        other => Err(StorageError::Config(format!(
            "unsupported storage type {other:?}; expected \"sqlite\" or \"json\""
        ))),
    }
}

pub(crate) fn validate_positive_amount(amount: i64) -> Result<(), StorageError> {
    if amount > 0 {
        Ok(())
    } else {
        Err(StorageError::InvalidAmount(
            "amount must be a positive integer".to_string(),
        ))
    }
}

pub(crate) fn validate_non_negative_amount(amount: i64) -> Result<(), StorageError> {
    if amount >= 0 {
        Ok(())
    } else {
        Err(StorageError::InvalidAmount(
            "amount must not be negative".to_string(),
        ))
    }
}

pub(crate) fn validate_transfer_parties(from: &str, to: &str) -> Result<(), StorageError> {
    if from.is_empty() || to.is_empty() {
        return Err(StorageError::InvalidOperation(
            "from and to must not be empty".to_string(),
        ));
    }
    if from == to {
        return Err(StorageError::InvalidOperation(
            "from and to must be different accounts".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn checked_add(a: i64, b: i64) -> Result<i64, StorageError> {
    a.checked_add(b)
        .ok_or_else(|| StorageError::InvalidAmount("amount causes integer overflow".to_string()))
}

pub(crate) fn checked_sub(a: i64, b: i64) -> Result<i64, StorageError> {
    a.checked_sub(b)
        .ok_or_else(|| StorageError::InvalidAmount("amount causes integer underflow".to_string()))
}
