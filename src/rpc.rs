use std::collections::{BTreeSet, HashMap, HashSet};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::models::{now, Currency, CurrencyUpdate, Event};
use crate::server::{AppState, Broadcast};
use crate::storage::StorageError;

// Protocol version + application error codes.
pub const PARSE_ERROR: i32 = -32700;
pub const INVALID_REQUEST: i32 = -32600;
pub const METHOD_NOT_FOUND: i32 = -32601;
pub const INVALID_PARAMS: i32 = -32602;
pub const AUTH_FAILED: i32 = -32001;
pub const CURRENCY_NOT_FOUND: i32 = -32002;
pub const ACCOUNT_NOT_FOUND: i32 = -32003;
pub const INSUFFICIENT_BALANCE: i32 = -32004;
pub const STORAGE_ERROR: i32 = -32005;
pub const BIND_CODE_INVALID: i32 = -32006;

pub const EVENT_BALANCE_CHANGED: &str = "balance_changed";
pub const EVENT_BIND_CONFIRMED: &str = "bind.confirmed";
const KNOWN_EVENTS: [&str; 2] = [EVENT_BALANCE_CHANGED, EVENT_BIND_CONFIRMED];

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
    pub code: i32,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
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

    let api_version_ok = object.get("api_version").and_then(Value::as_str) == Some("2.0");
    if !api_version_ok {
        return RpcOutcome::response(error_response(
            response_id,
            RpcError::new(INVALID_REQUEST, "Invalid Request: api_version must be \"2.0\""),
        ));
    }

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

    match dispatch(state, client_id, &action, data).await {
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
        "api_version": "2.0",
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
        "api_version": "2.0",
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
struct AccountBalanceParams {
    uid: String,
    #[serde(default)]
    currency: Option<String>,
}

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

#[derive(Debug, Deserialize)]
struct SubscribeParams {
    uid: String,
    #[serde(default)]
    event_types: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct UnsubscribeParams {
    uid: String,
}

#[derive(Debug, Deserialize)]
struct BindInitiateParams {
    uid: String,
}

#[derive(Debug, Deserialize)]
struct BindConfirmParams {
    code: String,
}

async fn dispatch(
    state: &AppState,
    client_id: u64,
    method: &str,
    params: Map<String, Value>,
) -> Result<(Value, Vec<Broadcast>), RpcError> {
    match method {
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
        "account.balance" => {
            let p: AccountBalanceParams = parse_params(params)?;
            require_non_empty("uid", &p.uid)?;
            let currency = resolve_currency(state, p.currency).await?;
            let account = state
                .storage
                .get_or_create_account(&p.uid, &currency)
                .await?;
            Ok((
                json!({
                    "balance": account.balance,
                    "currency": account.currency,
                }),
                Vec::new(),
            ))
        }
        "transfer" => {
            let p: TransferParams = parse_params(params)?;
            require_non_empty("from", &p.from)?;
            require_non_empty("to", &p.to)?;
            if p.from == p.to {
                return Err(invalid_params("from and to must be different accounts"));
            }
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_transfer(&p.from, &p.to, &currency, p.amount, p.memo)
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
            require_non_empty("to", &p.to)?;
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_mint(&p.to, &currency, p.amount, p.memo)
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
            require_non_empty("from", &p.from)?;
            validate_amount(p.amount)?;
            let currency = resolve_currency(state, p.currency).await?;
            let outcome = state
                .storage
                .apply_burn(&p.from, &currency, p.amount, p.memo)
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
            require_non_empty("uid", &p.uid)?;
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
                .list_transactions(&p.uid, &currency, limit + 1, cursor.as_deref())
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
        "subscribe" => {
            let p: SubscribeParams = parse_params(params)?;
            require_non_empty("uid", &p.uid)?;
            let filter = normalize_event_types(p.event_types)?;

            let mut client = state.clients.get_mut(&client_id).ok_or_else(|| {
                RpcError::new(STORAGE_ERROR, "client connection is no longer registered")
            })?;
            match filter {
                None => {
                    // Empty filter set means "all events".
                    client.subscriptions.insert(p.uid.clone(), HashSet::new());
                }
                Some(types) => {
                    let set = client.subscriptions.entry(p.uid.clone()).or_default();
                    // If the client already subscribed to all events, keep it that way.
                    if !set.is_empty() {
                        set.extend(types);
                    }
                }
            }
            let event_types: Vec<String> = match client.subscriptions.get(&p.uid) {
                Some(set) if set.is_empty() => KNOWN_EVENTS.iter().map(|s| s.to_string()).collect(),
                Some(set) => {
                    let mut sorted: Vec<String> = set.iter().cloned().collect();
                    sorted.sort();
                    sorted
                }
                None => Vec::new(),
            };
            drop(client);
            Ok((
                json!({
                    "ok": true,
                    "uid": p.uid,
                    "event_types": event_types,
                }),
                Vec::new(),
            ))
        }
        "unsubscribe" => {
            let p: UnsubscribeParams = parse_params(params)?;
            require_non_empty("uid", &p.uid)?;
            if let Some(mut client) = state.clients.get_mut(&client_id) {
                client.subscriptions.remove(&p.uid);
            }
            Ok((json!({"ok": true, "uid": p.uid}), Vec::new()))
        }
        "bind.initiate" => {
            let p: BindInitiateParams = parse_params(params)?;
            require_non_empty("uid", &p.uid)?;
            let code = state.bind.initiate(&p.uid);
            Ok((json!({"code": code}), Vec::new()))
        }
        "bind.confirm" => {
            let p: BindConfirmParams = parse_params(params)?;
            match state.bind.confirm(&p.code) {
                Some(uid) => {
                    let broadcasts = vec![Broadcast {
                        uid: uid.clone(),
                        method: EVENT_BIND_CONFIRMED.to_string(),
                        params: json!({"uid": uid}),
                    }];
                    Ok((json!({"ok": true, "uid": uid}), broadcasts))
                }
                None => Ok((json!({"ok": false, "uid": Value::Null}), Vec::new())),
            }
        }
        other => Err(RpcError::new(
            METHOD_NOT_FOUND,
            format!("Method not found: {other}"),
        )),
    }
}

/// `None` means subscribe to every event. An empty array is treated like an
/// omitted filter ("all events").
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
