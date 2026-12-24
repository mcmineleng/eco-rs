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
