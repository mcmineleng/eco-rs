use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::models::{
    now, Account, Currency, CurrencyUpdate, Event, LedgerOutcome, Transaction, TransferResult,
    TxType, WalletJoinRequest, WalletMembership, WalletSummary,
};
use crate::storage::{
    checked_add, checked_sub, validate_non_negative_amount, validate_positive_amount,
    validate_transfer_parties, RemoveWalletOutcome, Storage, StorageError,
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct JsonState {
    #[serde(default)]
    currencies: Vec<Currency>,
    /// uid -> currency -> account
    #[serde(default)]
    accounts: BTreeMap<String, BTreeMap<String, Account>>,
    #[serde(default)]
    transactions: Vec<Transaction>,
    #[serde(default)]
    events: Vec<StoredEvent>,
    #[serde(default)]
    main_currency: Option<String>,
    /// wallet_id -> platform_uid -> 是否默认
    #[serde(default)]
    wallets: BTreeMap<String, BTreeMap<String, bool>>,
    /// platform_uid -> wallet_id -> 是否默认（反向索引，便于列表）
    #[serde(default)]
    holders: BTreeMap<String, BTreeMap<String, bool>>,
    /// 加入码 -> 加入请求
    #[serde(default)]
    join_requests: BTreeMap<String, WalletJoinRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredEvent {
    uid: String,
    event: Event,
}

impl JsonState {
    fn find_currency(&self, id: &str) -> Option<&Currency> {
        self.currencies.iter().find(|currency| currency.id == id)
    }

    fn find_currency_mut(&mut self, id: &str) -> Option<&mut Currency> {
        self.currencies.iter_mut().find(|currency| currency.id == id)
    }

    fn ensure_currency(&self, id: &str) -> Result<(), StorageError> {
        if self.find_currency(id).is_some() {
            Ok(())
        } else {
            Err(StorageError::CurrencyNotFound(id.to_string()))
        }
    }

    fn account(&self, uid: &str, currency: &str) -> Option<&Account> {
        self.accounts
            .get(uid)
            .and_then(|accounts| accounts.get(currency))
    }

    fn account_mut(&mut self, uid: &str, currency: &str) -> Option<&mut Account> {
        self.accounts
            .get_mut(uid)
            .and_then(|accounts| accounts.get_mut(currency))
    }

    /// Create the account lazily if it does not exist. The currency must exist.
    fn ensure_account(&mut self, uid: &str, currency: &str) -> Result<(), StorageError> {
        self.ensure_currency(currency)?;
        let accounts = self.accounts.entry(uid.to_string()).or_default();
        accounts
            .entry(currency.to_string())
            .or_insert_with(|| Account {
                uid: uid.to_string(),
                currency: currency.to_string(),
                balance: 0,
                frozen: 0,
                created_at: now(),
            });
        Ok(())
    }

    fn push_event(&mut self, event: Event) -> Result<(), StorageError> {
        let uid = event
            .target_uid()
            .ok_or_else(|| {
                StorageError::InvalidOperation("event data must contain a string uid".to_string())
            })?
            .to_string();
        self.events.push(StoredEvent { uid, event });
        Ok(())
    }
}

pub struct JsonStorage {
    path: PathBuf,
    state: RwLock<JsonState>,
}

// 注：本固有 impl 块中的钱包/加入请求方法与下方 `impl Storage for JsonStorage`
// 的同名 trait 方法共存；实际调用经 trait 分发，故这批固有方法被视为 dead_code。
// 保留为可直接按具体类型调用的便利 API，故整块关闭 dead_code。
#[allow(dead_code)]
impl JsonStorage {
    pub async fn new(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await.map_err(|err| {
                    StorageError::Io(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("Failed to create directory {} for JSON storage: {}", parent.display(), err)
                    ))
                })?;
            }
        }

        let state = match tokio::fs::read(&path).await {
            Ok(bytes) => {
                if bytes.iter().all(|byte| byte.is_ascii_whitespace()) {
                    return Err(StorageError::Backend(format!(
                        "JSON storage file {} is empty/corrupt",
                        path.display()
                    )));
                }
                serde_json::from_slice::<JsonState>(&bytes).map_err(|err| {
                    StorageError::Backend(format!(
                        "failed to parse JSON storage file {}: {err}",
                        path.display()
                    ))
                })?
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let state = JsonState::default();
                persist_state(&path, &state).await?;
                state
            }
            Err(err) => return Err(StorageError::Io(err)),
        };

        Ok(Self {
            path,
            state: RwLock::new(state),
        })
    }

    // ── 钱包持有关系 ──────────────────────────────────
    fn gen_wallet_id() -> String {
        format!("w_{}", format!("{}", &uuid::Uuid::new_v4().simple().to_string()[..12]))
    }

    async fn create_wallet(
        &self,
        wallet_id: Option<&str>,
        platform_uid: &str,
        is_default: bool,
    ) -> Result<WalletMembership, StorageError> {
        let mut guard = self.state.write().await;
        let wid = match wallet_id {
            Some(v) => {
                let t = v.trim();
                if t.is_empty() {
                    return Err(StorageError::WalletNotFound("wallet_id is empty".into()));
                }
                t.to_string()
            }
            None => loop {
                let candidate = Self::gen_wallet_id();
                if !guard.wallets.contains_key(&candidate) {
                    break candidate;
                }
            },
        };
        let is_first = !guard.holders.contains_key(platform_uid)
            || guard.holders.get(platform_uid).unwrap().is_empty();
        let make_default = is_default || is_first;
        if make_default {
            if let Some(entry) = guard.holders.get_mut(platform_uid) {
                for v in entry.values_mut() {
                    *v = false;
                }
            }
        }
        guard
            .wallets
            .entry(wid.clone())
            .or_default()
            .insert(platform_uid.to_string(), make_default);
        guard
            .holders
            .entry(platform_uid.to_string())
            .or_default()
            .insert(wid.clone(), make_default);
        let created_at = now();
        persist_state(&self.path, &guard).await?;
        Ok(WalletMembership {
            wallet_id: wid,
            platform_uid: platform_uid.to_string(),
            is_default: make_default,
            created_at,
        })
    }

    async fn list_wallets(&self, platform_uid: &str) -> Result<Vec<WalletSummary>, StorageError> {
        let guard = self.state.read().await;
        let Some(map) = guard.holders.get(platform_uid) else {
            return Ok(Vec::new());
        };
        let mut out: Vec<WalletSummary> = map
            .iter()
            .map(|(wid, &is_default)| WalletSummary {
                wallet_id: wid.clone(),
                is_default,
                created_at: guard
                    .wallets
                    .get(wid)
                    .and_then(|m| m.values().next())
                    .copied()
                    .and_then(|d| if d { Some(0i64) } else { None })
                    .unwrap_or_else(|| crate::models::now()),
            })
            .collect();
        out.sort_by(|a, b| {
            b.is_default
                .cmp(&a.is_default)
                .then(a.wallet_id.cmp(&b.wallet_id))
        });
        Ok(out)
    }

    async fn get_default_wallet(&self, platform_uid: &str) -> Result<Option<String>, StorageError> {
        let guard = self.state.read().await;
        Ok(guard
            .holders
            .get(platform_uid)
            .and_then(|map| map.iter().find(|&(_, &d)| d).map(|(w, _)| w.clone()))
            .or_else(|| {
                guard
                    .holders
                    .get(platform_uid)
                    .and_then(|map| map.keys().next().cloned())
            }))
    }

    async fn set_default_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        let Some(map) = guard.holders.get_mut(platform_uid) else {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.to_string(),
                wallet_id: wallet_id.to_string(),
            });
        };
        if !map.contains_key(wallet_id) {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.to_string(),
                wallet_id: wallet_id.to_string(),
            });
        }
        for v in map.values_mut() {
            *v = false;
        }
        map.insert(wallet_id.to_string(), true);
        if let Some(rev) = guard.wallets.get_mut(wallet_id) {
            for v in rev.values_mut() {
                *v = false;
            }
            rev.insert(platform_uid.to_string(), true);
        }
        persist_state(&self.path, &guard).await?;
        Ok(())
    }

    async fn holds_wallet(&self, platform_uid: &str, wallet_id: &str) -> Result<bool, StorageError> {
        let guard = self.state.read().await;
        Ok(guard
            .holders
            .get(platform_uid)
            .map(|m| m.contains_key(wallet_id))
            .unwrap_or(false))
    }

    async fn remove_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<RemoveWalletOutcome, StorageError> {
        let mut guard = self.state.write().await;
        let held = guard
            .holders
            .get(platform_uid)
            .map(|m| m.contains_key(wallet_id))
            .unwrap_or(false);
        if !held {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.to_string(),
                wallet_id: wallet_id.to_string(),
            });
        }
        let holder_count = guard.wallets.get(wallet_id).map(|m| m.len()).unwrap_or(0);
        if holder_count <= 1 {
            return Err(StorageError::LastWalletHolder(wallet_id.to_string()));
        }
        guard
            .holders
            .get_mut(platform_uid)
            .unwrap()
            .remove(wallet_id);
        if let Some(rev) = guard.wallets.get_mut(wallet_id) {
            rev.remove(platform_uid);
            // 若被移除的是默认，把剩下第一个补成默认
            if !rev.values().any(|&d| d) {
                if let Some((_, v)) = rev.iter_mut().next() {
                    *v = true;
                }
                if let Some(m) = guard.holders.get_mut(platform_uid) {
                    if let Some((_, d)) = m.iter_mut().next() {
                        *d = true;
                    }
                }
            }
        }
        persist_state(&self.path, &guard).await?;
        Ok(RemoveWalletOutcome {
            has_other_holders: holder_count > 1,
        })
    }

    async fn wallet_holders(&self, wallet_id: &str) -> Result<Vec<String>, StorageError> {
        let guard = self.state.read().await;
        Ok(guard
            .wallets
            .get(wallet_id)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default())
    }

    // ── 加入请求 ────────────────────────────────────
    async fn save_join_request(&self, req: WalletJoinRequest) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        guard.join_requests.insert(req.code.clone(), req);
        persist_state(&self.path, &guard).await?;
        Ok(())
    }

    async fn get_join_request(&self, code: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        let guard = self.state.read().await;
        Ok(guard.join_requests.get(code).cloned())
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
        let mut guard = self.state.write().await;
        let req = guard
            .join_requests
            .get_mut(code)
            .ok_or_else(|| StorageError::InvalidOperation(format!("join code not found: {code}")))?;
        if req.claimed {
            return Err(StorageError::InvalidOperation("join request already claimed".into()));
        }
        if req.expires_at < now() {
            return Err(StorageError::InvalidOperation("join code expired".into()));
        }
        req.claimed = true;
        req.responder_puid = Some(responder_puid.to_string());
        req.responder_platform_id = Some(responder_platform_id.to_string());
        req.wallet_id = Some(wallet_id.to_string());
        req.username = username;
        req.nickname = nickname;
        req.data = data;
        let cloned = req.clone();
        persist_state(&self.path, &guard).await?;
        Ok(cloned)
    }

    async fn purge_expired_join_requests(&self, now_ts: i64) -> Result<u64, StorageError> {
        let mut guard = self.state.write().await;
        let before = guard.join_requests.len();
        guard.join_requests.retain(|_, v| v.expires_at >= now_ts);
        let removed = before.saturating_sub(guard.join_requests.len()) as u64;
        if removed > 0 {
            persist_state(&self.path, &guard).await?;
        }
        Ok(removed)
    }
}

async fn persist_state(path: &Path, state: &JsonState) -> Result<(), StorageError> {
    let text = serde_json::to_string_pretty(state)?;
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "eco.json".to_string());
    let tmp_path = path.with_file_name(format!(".{file_name}.{}.tmp", std::process::id()));

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }

    let write_result: Result<(), std::io::Error> = async {
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        file.write_all(text.as_bytes()).await?;
        file.flush().await?;
        file.sync_all().await?;
        Ok(())
    }
    .await;

    if let Err(err) = write_result {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(StorageError::Io(err));
    }

    if let Err(err) = tokio::fs::rename(&tmp_path, path).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(StorageError::Io(err));
    }
    Ok(())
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

fn transaction_touches(tx: &Transaction, uid: &str, currency: &str) -> bool {
    tx.currency == currency
        && (tx.from.as_deref() == Some(uid) || tx.to.as_deref() == Some(uid))
}

#[async_trait]
impl Storage for JsonStorage {
    async fn create_currency(&self, currency: Currency) -> Result<Currency, StorageError> {
        validate_currency_id(&currency.id)?;
        // Hold the write lock across persist + publish so concurrent writers
        // cannot overwrite each other's committed state.
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        if next.find_currency(&currency.id).is_some() {
            return Err(StorageError::CurrencyExists(currency.id));
        }
        if next.main_currency.is_none() {
            next.main_currency = Some(currency.id.clone());
        }
        next.currencies.push(currency.clone());
        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(currency)
    }

    async fn get_currency(&self, id: &str) -> Result<Currency, StorageError> {
        let state = self.state.read().await;
        state
            .find_currency(id)
            .cloned()
            .ok_or_else(|| StorageError::CurrencyNotFound(id.to_string()))
    }

    async fn list_currencies(&self) -> Result<Vec<Currency>, StorageError> {
        Ok(self.state.read().await.currencies.clone())
    }

    async fn update_currency(
        &self,
        id: &str,
        update: CurrencyUpdate,
    ) -> Result<Currency, StorageError> {
        let mut guard = self.state.write().await;
        if update.is_empty() {
            return guard
                .find_currency(id)
                .cloned()
                .ok_or_else(|| StorageError::CurrencyNotFound(id.to_string()));
        }
        let mut next = guard.clone();

        if let Some(new_id) = update.new_id.as_deref() {
            validate_currency_id(new_id)?;
        }

        let index = next
            .currencies
            .iter()
            .position(|currency| currency.id == id)
            .ok_or_else(|| StorageError::CurrencyNotFound(id.to_string()))?;
        let old_id = next.currencies[index].id.clone();

        if let Some(new_id) = update.new_id.clone() {
            if new_id != old_id {
                if next.find_currency(&new_id).is_some() {
                    return Err(StorageError::CurrencyExists(new_id));
                }

                // Cascade the account currency key. If an orphaned destination
                // bucket already exists, merge would hide funds, so refuse.
                let uids: Vec<String> = next.accounts.keys().cloned().collect();
                for uid in &uids {
                    if let Some(accounts) = next.accounts.get(uid) {
                        if accounts.contains_key(&new_id) {
                            return Err(StorageError::CurrencyExists(new_id));
                        }
                    }
                }
                for uid in &uids {
                    if let Some(accounts) = next.accounts.get_mut(uid) {
                        if let Some(mut account) = accounts.remove(&old_id) {
                            account.currency = new_id.clone();
                            accounts.insert(new_id.clone(), account);
                        }
                    }
                }
                next.accounts.retain(|_, accounts| !accounts.is_empty());

                for tx in &mut next.transactions {
                    if tx.currency == old_id {
                        tx.currency = new_id.clone();
                    }
                }
                for stored in &mut next.events {
                    if stored.event.event == "balance_changed" {
                        if let Some(object) = stored.event.data.as_object_mut() {
                            if object.get("currency").and_then(Value::as_str)
                                == Some(old_id.as_str())
                            {
                                object.insert("currency".to_string(), Value::String(new_id.clone()));
                            }
                        }
                    }
                }
                if next.main_currency.as_deref() == Some(old_id.as_str()) {
                    next.main_currency = Some(new_id.clone());
                }
                next.currencies[index].id = new_id;
            }
        }

        let currency = &mut next.currencies[index];
        if let Some(names) = update.display_names {
            currency.display_names.extend(names);
        }
        if let Some(desc) = update.description {
            currency.description.extend(desc);
        }
        if let Some(symbol) = update.symbol {
            currency.symbol = symbol;
        }
        if let Some(decimals) = update.decimals {
            currency.decimals = decimals;
        }
        let updated = currency.clone();

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(updated)
    }

    async fn delete_currency(&self, id: &str) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        if guard.find_currency(id).is_none() {
            return Err(StorageError::CurrencyNotFound(id.to_string()));
        }
        let mut next = guard.clone();

        next.currencies.retain(|currency| currency.id != id);
        for accounts in next.accounts.values_mut() {
            accounts.remove(id);
        }
        next.accounts.retain(|_, accounts| !accounts.is_empty());
        next.transactions.retain(|tx| tx.currency != id);
        next.events.retain(|stored| {
            !(stored.event.event == "balance_changed"
                && stored.event.data.get("currency").and_then(Value::as_str) == Some(id))
        });
        if next.main_currency.as_deref() == Some(id) {
            next.main_currency = None;
        }

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(())
    }

    async fn get_main_currency(&self) -> Result<Option<String>, StorageError> {
        Ok(self.state.read().await.main_currency.clone())
    }

    async fn set_main_currency(&self, id: &str) -> Result<(), StorageError> {
        validate_currency_id(id)?;
        let mut guard = self.state.write().await;
        if guard.main_currency.as_deref() == Some(id) {
            return Ok(());
        }
        let mut next = guard.clone();
        next.main_currency = Some(id.to_string());
        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(())
    }

    async fn get_or_create_account(
        &self,
        uid: &str,
        currency: &str,
    ) -> Result<Account, StorageError> {
        {
            let state = self.state.read().await;
            state.ensure_currency(currency)?;
            if let Some(account) = state.account(uid, currency) {
                return Ok(account.clone());
            }
        }

        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        next.ensure_account(uid, currency)?;
        let account = next
            .account(uid, currency)
            .cloned()
            .expect("account was just created");
        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(account)
    }

    async fn get_balance(&self, uid: &str, currency: &str) -> Result<i64, StorageError> {
        let state = self.state.read().await;
        state.ensure_currency(currency)?;
        Ok(state.account(uid, currency).map(|a| a.balance).unwrap_or(0))
    }

    async fn add_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(uid, currency)?;
        let old_balance = next.account(uid, currency).map(|a| a.balance).unwrap_or(0);
        let new_balance = checked_add(old_balance, delta)?;
        let old_supply = next
            .find_currency(currency)
            .map(|c| c.total_supply)
            .ok_or_else(|| StorageError::CurrencyNotFound(currency.to_string()))?;
        let new_supply = checked_add(old_supply, delta)?;

        next.account_mut(uid, currency)
            .expect("account exists")
            .balance = new_balance;
        next.find_currency_mut(currency)
            .expect("currency exists")
            .total_supply = new_supply;

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(new_balance)
    }

    async fn sub_balance(
        &self,
        uid: &str,
        currency: &str,
        delta: i64,
    ) -> Result<i64, StorageError> {
        validate_non_negative_amount(delta)?;
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(uid, currency)?;
        let old_balance = next.account(uid, currency).map(|a| a.balance).unwrap_or(0);
        if old_balance < delta {
            return Err(StorageError::InsufficientBalance {
                uid: uid.to_string(),
                currency: currency.to_string(),
                available: old_balance,
                required: delta,
            });
        }
        let new_balance = checked_sub(old_balance, delta)?;
        let old_supply = next
            .find_currency(currency)
            .map(|c| c.total_supply)
            .ok_or_else(|| StorageError::CurrencyNotFound(currency.to_string()))?;
        let new_supply = checked_sub(old_supply, delta)?;

        next.account_mut(uid, currency)
            .expect("account exists")
            .balance = new_balance;
        next.find_currency_mut(currency)
            .expect("currency exists")
            .total_supply = new_supply;

        persist_state(&self.path, &next).await?;
        *guard = next;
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
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(from, currency)?;
        next.ensure_account(to, currency)?;

        let from_old = next.account(from, currency).map(|a| a.balance).unwrap_or(0);
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = next.account(to, currency).map(|a| a.balance).unwrap_or(0);
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        next.account_mut(from, currency).expect("account exists").balance = from_new;
        next.account_mut(to, currency).expect("account exists").balance = to_new;

        persist_state(&self.path, &next).await?;
        *guard = next;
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
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(from, currency)?;
        next.ensure_account(to, currency)?;

        let from_old = next.account(from, currency).map(|a| a.balance).unwrap_or(0);
        if from_old < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: from_old,
                required: amount,
            });
        }
        let to_old = next.account(to, currency).map(|a| a.balance).unwrap_or(0);
        let from_new = checked_sub(from_old, amount)?;
        let to_new = checked_add(to_old, amount)?;

        next.account_mut(from, currency).expect("account exists").balance = from_new;
        next.account_mut(to, currency).expect("account exists").balance = to_new;

        let created_at = now();
        let tx = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Transfer,
            from: Some(from.to_string()),
            to: Some(to.to_string()),
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        next.transactions.push(tx.clone());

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
            next.push_event(event.clone())?;
        }

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(LedgerOutcome {
            tx,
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
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(to, currency)?;
        let old_balance = next.account(to, currency).map(|a| a.balance).unwrap_or(0);
        let new_balance = checked_add(old_balance, amount)?;
        let old_supply = next
            .find_currency(currency)
            .map(|c| c.total_supply)
            .ok_or_else(|| StorageError::CurrencyNotFound(currency.to_string()))?;
        let new_supply = checked_add(old_supply, amount)?;

        next.account_mut(to, currency).expect("account exists").balance = new_balance;
        next.find_currency_mut(currency)
            .expect("currency exists")
            .total_supply = new_supply;

        let created_at = now();
        let tx = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Mint,
            from: None,
            to: Some(to.to_string()),
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        next.transactions.push(tx.clone());

        let event = Event::balance_changed(
            to,
            currency,
            old_balance,
            new_balance,
            amount,
            "mint",
            created_at,
        );
        next.push_event(event.clone())?;

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(LedgerOutcome {
            tx,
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
        let mut guard = self.state.write().await;
        let mut next = guard.clone();

        next.ensure_account(from, currency)?;
        let old_balance = next.account(from, currency).map(|a| a.balance).unwrap_or(0);
        if old_balance < amount {
            return Err(StorageError::InsufficientBalance {
                uid: from.to_string(),
                currency: currency.to_string(),
                available: old_balance,
                required: amount,
            });
        }
        let new_balance = checked_sub(old_balance, amount)?;
        let old_supply = next
            .find_currency(currency)
            .map(|c| c.total_supply)
            .ok_or_else(|| StorageError::CurrencyNotFound(currency.to_string()))?;
        let new_supply = checked_sub(old_supply, amount)?;

        next.account_mut(from, currency).expect("account exists").balance = new_balance;
        next.find_currency_mut(currency)
            .expect("currency exists")
            .total_supply = new_supply;

        let created_at = now();
        let tx = Transaction {
            id: Uuid::new_v4().to_string(),
            tx_type: TxType::Burn,
            from: Some(from.to_string()),
            to: None,
            amount,
            currency: currency.to_string(),
            memo,
            created_at,
        };
        next.transactions.push(tx.clone());

        let event = Event::balance_changed(
            from,
            currency,
            old_balance,
            new_balance,
            -amount,
            "burn",
            created_at,
        );
        next.push_event(event.clone())?;

        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(LedgerOutcome {
            tx,
            from_balance: Some(new_balance),
            to_balance: None,
            events: vec![event],
        })
    }

    async fn record_transaction(&self, tx: Transaction) -> Result<Transaction, StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        if next.transactions.iter().any(|existing| existing.id == tx.id) {
            return Err(StorageError::Backend(format!(
                "transaction {} already exists",
                tx.id
            )));
        }
        next.transactions.push(tx.clone());
        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(tx)
    }

    async fn list_transactions(
        &self,
        uid: &str,
        currency: &str,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<Vec<Transaction>, StorageError> {
        let state = self.state.read().await;
        state.ensure_currency(currency)?;

        let end = match cursor {
            Some(cursor) if !cursor.is_empty() => {
                let position = state
                    .transactions
                    .iter()
                    .position(|tx| tx.id == cursor)
                    .ok_or_else(|| StorageError::InvalidCursor(cursor.to_string()))?;
                if !transaction_touches(&state.transactions[position], uid, currency) {
                    return Err(StorageError::InvalidCursor(cursor.to_string()));
                }
                position
            }
            _ => state.transactions.len(),
        };

        let limit = usize::try_from(limit.max(0)).unwrap_or(usize::MAX);
        Ok(state.transactions[..end]
            .iter()
            .rev()
            .filter(|tx| transaction_touches(tx, uid, currency))
            .take(limit)
            .cloned()
            .collect())
    }

    async fn push_event(&self, event: Event) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        next.push_event(event)?;
        persist_state(&self.path, &next).await?;
        *guard = next;
        Ok(())
    }

    async fn get_events(&self, uid: &str, since: i64) -> Result<Vec<Event>, StorageError> {
        let state = self.state.read().await;
        Ok(state
            .events
            .iter()
            .filter(|stored| stored.uid == uid && stored.event.created_at >= since)
            .map(|stored| stored.event.clone())
            .collect())
    }

    // === Wallet（钱包持有关系）===
    async fn create_wallet(
        &self,
        wallet_id: Option<&str>,
        platform_uid: &str,
        is_default: bool,
    ) -> Result<WalletMembership, StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        let wid = match wallet_id {
            Some(v) if !v.trim().is_empty() => v.trim().to_string(),
            _ => {
                let mut attempts = 0;
                loop {
                    let wid = format!("w_{}", uuid::Uuid::new_v4().as_simple());
                    if !next.wallets.contains_key(&wid) {
                        break wid;
                    }
                    attempts += 1;
                    if attempts > 100 {
                        return Err(StorageError::Backend("failed to generate unique wallet id".to_string()));
                    }
                }
            },
        };
        
        if next.wallets.contains_key(&wid) && next.wallets[&wid].contains_key(platform_uid) {
            return Err(StorageError::WalletExists(wid.clone()));
        }
        
        let any = next.holders.contains_key(platform_uid);
        let make_default = is_default || !any;
        
        // Add to wallets
        next.wallets.entry(wid.clone()).or_default().insert(platform_uid.to_string(), make_default);
        
        // Add to holders (reverse index)
        next.holders.entry(platform_uid.to_string()).or_default().insert(wid.clone(), make_default);
        
        // If this is the first wallet for this platform or should be default, make it default
        if make_default {
            // Remove default status from other wallets for this platform
            if let Some(platform_wallets) = next.holders.get_mut(platform_uid) {
                for (wallet_id, _) in platform_wallets.iter_mut() {
                    if let Some(wallet_platforms) = next.wallets.get_mut(wallet_id) {
                        wallet_platforms.insert(platform_uid.to_string(), false);
                    }
                }
            }
        }
        
        let created_at = crate::models::now_ts();
        
        persist_state(&self.path, &next).await?;
        *guard = next;
        
        Ok(WalletMembership {
            wallet_id: wid,
            platform_uid: platform_uid.to_string(),
            is_default: make_default,
            created_at,
        })
    }

    async fn list_wallets(&self, platform_uid: &str) -> Result<Vec<WalletSummary>, StorageError> {
        let state = self.state.read().await;
        let mut wallets = Vec::new();
        
        if let Some(platform_wallets) = state.holders.get(platform_uid) {
            for (wallet_id, is_default) in platform_wallets {
                wallets.push(WalletSummary {
                    wallet_id: wallet_id.clone(),
                    is_default: *is_default,
                    created_at: 0, // We don't store creation time in JSON version
                });
            }
        }
        
        // Sort by is_default (desc) and wallet_id (asc)
        wallets.sort_by(|a, b| {
            if a.is_default != b.is_default {
                b.is_default.cmp(&a.is_default)
            } else {
                a.wallet_id.cmp(&b.wallet_id)
            }
        });
        
        Ok(wallets)
    }

    async fn get_default_wallet(&self, platform_uid: &str) -> Result<Option<String>, StorageError> {
        let state = self.state.read().await;
        
        if let Some(platform_wallets) = state.holders.get(platform_uid) {
            for (wallet_id, is_default) in platform_wallets {
                if *is_default {
                    return Ok(Some(wallet_id.clone()));
                }
            }
        }
        
        Ok(None)
    }

    async fn set_default_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        // Check if the platform holds this wallet
        if !next.holders.contains_key(platform_uid) 
            || !next.holders[platform_uid].contains_key(wallet_id) {
            return Err(StorageError::NotWalletHolder {
                puid: platform_uid.into(),
                wallet_id: wallet_id.into(),
            });
        }
        
        // Remove default status from all other wallets for this platform
        if let Some(platform_wallets) = next.holders.get_mut(platform_uid) {
            for (wid, _) in platform_wallets.iter_mut() {
                if let Some(wallet_platforms) = next.wallets.get_mut(wid) {
                    wallet_platforms.insert(platform_uid.to_string(), false);
                }
            }
        }
        
        // Set the new default wallet
        if let Some(wallet_platforms) = next.wallets.get_mut(wallet_id) {
            wallet_platforms.insert(platform_uid.to_string(), true);
        }
        if let Some(platform_wallets) = next.holders.get_mut(platform_uid) {
            platform_wallets.insert(wallet_id.to_string(), true);
        }
        
        persist_state(&self.path, &next).await?;
        *guard = next;
        
        Ok(())
    }

    async fn holds_wallet(&self, platform_uid: &str, wallet_id: &str) -> Result<bool, StorageError> {
        let state = self.state.read().await;
        Ok(state.holders.get(platform_uid)
            .map(|wallets| wallets.contains_key(wallet_id))
            .unwrap_or(false))
    }

    async fn remove_wallet(
        &self,
        platform_uid: &str,
        wallet_id: &str,
    ) -> Result<RemoveWalletOutcome, StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        // Count total holders for this wallet
        let mut total_holders = 0;
        if let Some(wallet_platforms) = next.wallets.get(wallet_id) {
            total_holders = wallet_platforms.len();
        }
        
        if total_holders <= 1 {
            return Err(StorageError::LastWalletHolder(wallet_id.to_string()));
        }
        
        // Remove from wallets
        if let Some(wallet_platforms) = next.wallets.get_mut(wallet_id) {
            wallet_platforms.remove(platform_uid);
            if wallet_platforms.is_empty() {
                next.wallets.remove(wallet_id);
            }
        }
        
        // Remove from holders
        if let Some(platform_wallets) = next.holders.get_mut(platform_uid) {
            platform_wallets.remove(wallet_id);
            if platform_wallets.is_empty() {
                next.holders.remove(platform_uid);
            }
        }
        
        // If this was the default wallet, make the earliest remaining wallet default
        if let Some(wallet_platforms) = next.wallets.get(wallet_id) {
            if let Some(was_default) = wallet_platforms.get(platform_uid) {
                if *was_default {
                    // Find the earliest remaining wallet for this platform
                    let new_default_id = if let Some(platform_wallets) = next.holders.get(platform_uid) {
                        platform_wallets.iter().next().map(|(id, _)| id.clone())
                    } else {
                        None
                    };
                    
                    if let Some(new_default_id) = new_default_id {
                        // Set the new default
                        if let Some(wallet_platforms) = next.wallets.get_mut(&new_default_id) {
                            wallet_platforms.insert(platform_uid.to_string(), true);
                        }
                        if let Some(platform_wallets) = next.holders.get_mut(platform_uid) {
                            platform_wallets.insert(new_default_id, true);
                        }
                    }
                }
            }
        }
        
        persist_state(&self.path, &next).await?;
        *guard = next;
        
        Ok(RemoveWalletOutcome {
            has_other_holders: total_holders > 1,
        })
    }

    async fn wallet_holders(&self, wallet_id: &str) -> Result<Vec<String>, StorageError> {
        let state = self.state.read().await;
        let mut holders = Vec::new();
        
        if let Some(wallet_platforms) = state.wallets.get(wallet_id) {
            for (platform_uid, _) in wallet_platforms {
                holders.push(platform_uid.clone());
            }
        }
        
        Ok(holders)
    }

    // === Wallet join request（加入请求）===
    async fn save_join_request(&self, req: WalletJoinRequest) -> Result<(), StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        next.join_requests.insert(req.code.clone(), req);
        
        persist_state(&self.path, &next).await?;
        *guard = next;
        
        Ok(())
    }

    async fn get_join_request(&self, code: &str) -> Result<Option<WalletJoinRequest>, StorageError> {
        let state = self.state.read().await;
        Ok(state.join_requests.get(code).cloned())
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
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        let mut req = match next.join_requests.remove(code) {
            Some(req) => req,
            None => return Err(StorageError::InvalidOperation(format!("join code not found: {code}"))),
        };
        
        if req.claimed {
            return Err(StorageError::InvalidOperation("join request already claimed".into()));
        }
        
        if req.expires_at < crate::models::now_ts() {
            return Err(StorageError::InvalidOperation("join code expired".into()));
        }
        
        // Update the request with claim information
        req.claimed = true;
        req.responder_puid = Some(responder_puid.to_string());
        req.responder_platform_id = Some(responder_platform_id.to_string());
        req.wallet_id = Some(wallet_id.to_string());
        req.username = username;
        req.nickname = nickname;
        req.data = data;
        
        // Put it back
        next.join_requests.insert(code.to_string(), req.clone());
        
        persist_state(&self.path, &next).await?;
        *guard = next;
        
        Ok(req)
    }

    async fn purge_expired_join_requests(&self, now_ts: i64) -> Result<u64, StorageError> {
        let mut guard = self.state.write().await;
        let mut next = guard.clone();
        
        let initial_count = next.join_requests.len();
        next.join_requests.retain(|_, req| req.expires_at >= now_ts);
        
        let purged_count = initial_count - next.join_requests.len();
        
        if purged_count > 0 {
            persist_state(&self.path, &next).await?;
            *guard = next;
        }
        
        Ok(purged_count as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::CurrencyUpdate;
    use std::collections::HashMap;
    use std::path::PathBuf;

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir()
            .join(format!("economy-json-test-{tag}-{}.json", Uuid::new_v4()))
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
    async fn ledger_operations_are_consistent() {
        let path = temp_path("ledger");
        let storage = JsonStorage::new(&path).await.unwrap();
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
        assert_eq!(moved.events.len(), 2);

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
        assert_eq!(storage.get_balance("alice", "star").await.unwrap(), 675);
        assert_eq!(storage.get_balance("bob", "star").await.unwrap(), 275);

        assert!(matches!(
            storage.apply_transfer("bob", "alice", "star", 276, None).await,
            Err(StorageError::InsufficientBalance { .. })
        ));
        assert_eq!(storage.get_balance("bob", "star").await.unwrap(), 275);

        let bob_txs = storage
            .list_transactions("bob", "star", 10, None)
            .await
            .unwrap();
        assert_eq!(bob_txs.len(), 3);
        assert_eq!(bob_txs[0].tx_type, TxType::Transfer);
        assert_eq!(bob_txs[1].tx_type, TxType::Burn);
        assert_eq!(bob_txs[2].tx_type, TxType::Transfer);

        let page1 = storage
            .list_transactions("bob", "star", 2, None)
            .await
            .unwrap();
        assert_eq!(page1.len(), 2);
        let page2 = storage
            .list_transactions("bob", "star", 2, Some(&page1[1].id))
            .await
            .unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].tx_type, TxType::Transfer);

        // Reload from disk and verify persistence.
        let reloaded = JsonStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "star").await.unwrap(), 675);
        assert_eq!(reloaded.get_main_currency().await.unwrap(), Some("star".into()));
        assert_eq!(reloaded.get_events("alice", 0).await.unwrap().len(), 3);

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn currency_rename_cascades() {
        let path = temp_path("rename");
        let storage = JsonStorage::new(&path).await.unwrap();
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
        assert_eq!(updated.display_names.get("zh_CN").map(String::as_str), Some("星星币"));
        assert_eq!(updated.display_names.get("en_US").map(String::as_str), Some("Gem"));
        assert_eq!(storage.get_main_currency().await.unwrap(), Some("gem".into()));
        assert_eq!(storage.get_balance("alice", "gem").await.unwrap(), 10);
        assert!(matches!(
            storage.get_currency("star").await,
            Err(StorageError::CurrencyNotFound(_))
        ));
        let txs = storage.list_transactions("alice", "gem", 10, None).await.unwrap();
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].currency, "gem");

        let reloaded = JsonStorage::new(&path).await.unwrap();
        assert_eq!(reloaded.get_balance("alice", "gem").await.unwrap(), 10);
        let _ = tokio::fs::remove_file(&path).await;
    }
}
