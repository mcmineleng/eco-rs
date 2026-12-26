use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio_tungstenite::{client_async, connect_async};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request, Response,
};
use tokio_tungstenite::tungstenite::http::header::{self, HeaderValue};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use crate::auth::AuthManager;
use crate::bus::PLATFORM_ID_HEADER;
use crate::bind::BindBus;
use crate::rpc;
use crate::storage::Storage;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("invalid listener specification {spec:?}: {reason}")]
    InvalidSpec { spec: String, reason: String },
    #[error("failed to prepare listener {spec}: {reason}")]
    Prepare { spec: String, reason: String },
    #[error("failed to bind listener {spec}: {source}")]
    Bind {
        spec: String,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenerKind {
    Tcp(SocketAddr),
    Unix { path: PathBuf, mode: u32 },
    /// 继承一个已 bind/listen 的文件描述符(如 systemd socket 激活), 格式为 `fd:N`。
    /// 服务端不会自己 bind, 而是直接在其上 accept。仅在 Unix 上受支持。
    Fd(i32),
}

#[derive(Debug, Clone)]
pub struct ListenerSpec {
    /// The configuration entry this listener was expanded from.
    pub label: String,
    pub kind: ListenerKind,
}

pub enum BoundListenerKind {
    Tcp(TcpListener),
    Unix(UnixListener),
}

pub struct BoundListener {
    pub spec: ListenerSpec,
    pub listener: BoundListenerKind,
}

pub struct BoundListeners {
    pub listeners: Vec<BoundListener>,
    /// Unix socket files created by this process, removed on shutdown.
    pub unix_paths: Vec<PathBuf>,
}

/// Parse listener specifications.
///
/// Supported forms:
/// - `0.0.0.0:1234`, `127.0.0.1:8888`, `[::1]:1234`, `host:port` — TCP listener
/// - `/path/to.sock` — Unix socket, mode defaults to 0666
/// - `600:/path/to.sock` — Unix socket with an explicit octal mode
pub fn parse_listener_specs(specs: &[String]) -> Result<Vec<ListenerSpec>, ServerError> {
    let mut tcp_by_port: HashMap<u16, Vec<ListenerSpec>> = HashMap::new();
    let mut seen_unix: HashSet<PathBuf> = HashSet::new();
    let mut result = Vec::new();

    // First pass: collect all listeners and resolve conflicts
    for raw in specs {
        let spec = parse_one_listener(raw)?;
        match &spec.kind {
            ListenerKind::Tcp(addr) => {
                tcp_by_port.entry(addr.port()).or_insert_with(Vec::new).push(spec);
            }
            ListenerKind::Unix { path, .. } => {
                if !seen_unix.insert(path.clone()) {
                    continue;
                }
                result.push(spec);
            }
            ListenerKind::Fd(_) => {
                result.push(spec);
            }
        }
    }
    
    // Second pass: build result while maintaining original order and resolving conflicts
    let mut processed_tcp_ports = HashSet::new();
    
    for raw in specs {
        let spec = parse_one_listener(raw)?;
        match &spec.kind {
            ListenerKind::Tcp(addr) => {
                let port = addr.port();
                if !processed_tcp_ports.contains(&port) {
                    let listeners = &tcp_by_port[&port];
                    
                    // Find if there's a wildcard listener for this port
                    let wildcard = listeners.iter().find(|l| {
                        if let ListenerKind::Tcp(wildcard_addr) = &l.kind {
                            wildcard_addr.ip() == std::net::Ipv4Addr::UNSPECIFIED
                        } else {
                            false
                        }
                    });
                    
                    if let Some(wildcard_listener) = wildcard {
                        result.push(wildcard_listener.clone());
                    } else {
                        // Add all specific listeners for this port
                        for listener in listeners {
                            if let ListenerKind::Tcp(listener_addr) = &listener.kind {
                                if listener_addr.ip() != std::net::Ipv4Addr::UNSPECIFIED {
                                    result.push(listener.clone());
                                }
                            }
                        }
                    }
                    
                    processed_tcp_ports.insert(port);
                }
            }
            ListenerKind::Unix { .. } => {
                // Unix listeners are already added in first pass
            }
            ListenerKind::Fd(_) => {
                // Fd listeners are already added in first pass
            }
        }
    }
    
    Ok(result)
}

fn invalid_spec(spec: &str, reason: impl Into<String>) -> ServerError {
    ServerError::InvalidSpec {
        spec: spec.to_string(),
        reason: reason.into(),
    }
}

fn parse_one_listener(raw: &str) -> Result<ListenerSpec, ServerError> {
    let spec = raw.trim();
    if spec.is_empty() {
        return Err(invalid_spec(raw, "listener must not be empty"));
    }

    // `fd:N` — 继承一个已监听的文件描述符(systemd socket 激活等)。必须在 TCP/UDS
    // 解析之前处理, 否则 `fd:3` 会被误当成 mode=fd 的 Unix 路径。
    if let Some(rest) = spec.strip_prefix("fd:") {
        let fd = rest
            .parse::<i32>()
            .map_err(|_| invalid_spec(raw, "fd: 后必须跟非负整数文件描述符, 如 fd:3"))?;
        if fd < 0 {
            return Err(invalid_spec(raw, "fd 不能为负数"));
        }
        return Ok(ListenerSpec {
            label: spec.to_string(),
            kind: ListenerKind::Fd(fd),
        });
    }

    // Try to parse as TCP address first
    if let Ok(addr) = spec.parse::<SocketAddr>() {
        return Ok(ListenerSpec {
            label: spec.to_string(),
            kind: ListenerKind::Tcp(addr),
        });
    }

    // If not a SocketAddr, parse as Unix socket
    let (mode, path) = parse_unix_path(spec)?;
    if path.is_empty() {
        return Err(invalid_spec(spec, "Unix socket path must not be empty"));
    }

    Ok(ListenerSpec {
        label: spec.to_string(),
        kind: ListenerKind::Unix {
            path: PathBuf::from(path),
            mode,
        },
    })
}

/// Parse the Unix socket path. A leading all-digit field before `:` is an
/// octal socket mode; without it the mode defaults to 0666.
fn parse_unix_path(spec: &str) -> Result<(u32, &str), ServerError> {
    if let Some((maybe_mode, after)) = spec.split_once(':') {
        if !maybe_mode.is_empty() && maybe_mode.bytes().all(|byte| byte.is_ascii_digit()) {
            if maybe_mode.len() > 4 {
                return Err(invalid_spec(
                    spec,
                    "Unix socket mode must be an octal number between 0 and 7777",
                ));
            }
            let mode = u32::from_str_radix(maybe_mode, 8)
                .map_err(|_| invalid_spec(spec, format!("invalid octal socket mode {maybe_mode:?}")))?;
            if mode > 0o7777 {
                return Err(invalid_spec(
                    spec,
                    "Unix socket mode must be an octal number between 0 and 7777",
                ));
            }
            return Ok((mode, after));
        }
    }
    Ok((0o666, spec))
}

/// Bind every resolved listener. If any bind fails, sockets created earlier in
/// this call are removed again.
pub async fn bind_listeners(specs: Vec<ListenerSpec>) -> Result<BoundListeners, ServerError> {
    let mut listeners = Vec::new();
    let mut unix_paths: Vec<PathBuf> = Vec::new();

    for spec in specs {
        match &spec.kind {
            ListenerKind::Tcp(addr) => {
                let listener = TcpListener::bind(addr).await.map_err(|source| ServerError::Bind {
                    spec: spec.label.clone(),
                    source,
                })?;
                listeners.push(BoundListener {
                    spec,
                    listener: BoundListenerKind::Tcp(listener),
                });
            }
            ListenerKind::Unix { path, mode } => {
                prepare_unix_socket(path, &spec.label).await?;
                let listener = UnixListener::bind(path).map_err(|source| ServerError::Bind {
                    spec: spec.label.clone(),
                    source,
                })?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if let Err(source) =
                        std::fs::set_permissions(path, std::fs::Permissions::from_mode(*mode))
                    {
                        let _ = std::fs::remove_file(path);
                        return Err(ServerError::Bind {
                            spec: spec.label.clone(),
                            source,
                        });
                    }
                }
                unix_paths.push(path.clone());
                listeners.push(BoundListener {
                    spec,
                    listener: BoundListenerKind::Unix(listener),
                });
            }
            ListenerKind::Fd(fd) => {
                let listener = listener_from_fd(*fd, &spec.label)?;
                listeners.push(BoundListener {
                    spec,
                    listener,
                });
            }
        }
    }

    let mut groups: BTreeMap<String, usize> = BTreeMap::new();
    for bound in &listeners {
        let actual = match &bound.listener {
            BoundListenerKind::Tcp(listener) => listener
                .local_addr()
                .map(|addr| addr.to_string())
                .unwrap_or_else(|_| "?".to_string()),
            BoundListenerKind::Unix(listener) => listener
                .local_addr()
                .ok()
                .and_then(|addr| addr.as_pathname().map(|path| path.display().to_string()))
                .unwrap_or_else(|| "?".to_string()),
        };
        debug!(listener = %bound.spec.label, address = %actual, "listener bound");
        *groups.entry(bound.spec.label.clone()).or_insert(0) += 1;
    }
    for (label, count) in groups {
        info!(listener = %label, sockets = count, "listening");
    }

    Ok(BoundListeners {
        listeners,
        unix_paths,
    })
}

/// 从一个已继承的文件描述符(systemd socket 激活等)构造监听对象, 不执行 bind。
/// 会探测该 fd 究竟是 TCP 还是 Unix 监听套接字: 先按 TCP 试探 `local_addr()`,
/// 失败再回收 fd 按 Unix 试探。fd 无效(未 listen / 已关闭 / 类型不符)时返回 Bind 错误,
/// 由调用方向上传播使进程报错退出——这正是 systemd socket 激活期望的行为。
#[cfg(unix)]
fn listener_from_fd(fd: i32, label: &str) -> Result<BoundListenerKind, ServerError> {
    use std::os::unix::io::{FromRawFd, IntoRawFd};

    // 先当作 TCP 监听套接字试探
    let tcp = unsafe { std::net::TcpListener::from_raw_fd(fd) };
    if tcp.local_addr().is_ok() {
        let t = tcp;
        if let Err(source) = t.set_nonblocking(true) {
            let _ = t.into_raw_fd();
            return Err(ServerError::Bind {
                spec: label.to_string(),
                source,
            });
        }
        let listener = tokio::net::TcpListener::from_std(t).map_err(|source| ServerError::Bind {
            spec: label.to_string(),
            source,
        })?;
        return Ok(BoundListenerKind::Tcp(listener));
    }

    // 不是 TCP: 回收 fd(避免 TcpListener drop 时 close), 再按 Unix 试探
    let fd2 = tcp.into_raw_fd();
    let uds = unsafe { std::os::unix::net::UnixListener::from_raw_fd(fd2) };
    if uds.local_addr().is_ok() {
        let u = uds;
        if let Err(source) = u.set_nonblocking(true) {
            let _ = u.into_raw_fd();
            return Err(ServerError::Bind {
                spec: label.to_string(),
                source,
            });
        }
        let listener = tokio::net::UnixListener::from_std(u).map_err(|source| ServerError::Bind {
            spec: label.to_string(),
            source,
        })?;
        return Ok(BoundListenerKind::Unix(listener));
    }

    let _ = uds.into_raw_fd();
    Err(ServerError::Bind {
        spec: label.to_string(),
        source: std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("fd:{fd} 不是有效的 TCP/Unix 监听套接字(可能未 listen、已关闭或类型不符)"),
        ),
    })
}

#[cfg(not(unix))]
fn listener_from_fd(_fd: i32, label: &str) -> Result<BoundListenerKind, ServerError> {
    Err(ServerError::InvalidSpec {
        spec: label.to_string(),
        reason: "fd: 监听器仅在 Unix 上受支持".to_string(),
    })
}

/// State shared by all connections.
pub struct AppState {
    pub storage: Arc<dyn Storage>,
    pub bind: Arc<BindBus>,
    pub auth: Arc<AuthManager>,
    pub clients: Arc<DashMap<u64, ClientInfo>>,
    /// 加入码配置（wallet.add 生成码时用）。
    pub join_cfg: crate::config::JoinConfig,
    next_client_id: AtomicU64,
}

impl AppState {
    pub fn new(
        storage: Arc<dyn Storage>,
        bind: Arc<BindBus>,
        auth: Arc<AuthManager>,
        join_cfg: crate::config::JoinConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            storage,
            join_cfg,
            bind,
            auth,
            clients: Arc::new(DashMap::new()),
            next_client_id: AtomicU64::new(1),
        })
    }

    fn next_client_id(&self) -> u64 {
        self.next_client_id.fetch_add(1, Ordering::Relaxed)
    }
}

pub struct ClientInfo {
    pub sender: mpsc::UnboundedSender<Message>,
    /// 连接握手时上报的平台 ID（`X-Platform-Id` 头）。
    pub platform_id: Option<String>,
    /// 钱包 -> 事件类型过滤。空集合 = 该钱包全部事件。
    pub subscriptions: HashMap<String, HashSet<String>>,
}

impl ClientInfo {
    /// 该连接是否接收某条钱包定向事件：订阅了对应钱包，且事件类型过滤通过。
    pub fn accepts(&self, wallet_id: &str, event: &str) -> bool {
        match self.subscriptions.get(wallet_id) {
            None => false,
            Some(types) => types.is_empty() || types.contains(event),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Broadcast {
    pub uid: String,
    pub method: String,
    pub params: Value,
}

/// Push a notification to every authenticated connection subscribed to
/// `uid` for `method` (respecting the per-subscription event type filter).
pub fn broadcast_event(state: &AppState, broadcast: Broadcast) {
    let notification = json!({
        "api_version": "1.0",
        "action": broadcast.method,
        "data": broadcast.params,
    });
    let text = match serde_json::to_string(&notification) {
        Ok(text) => text,
        Err(err) => {
            error!(error = %err, "failed to serialize push notification");
            return;
        }
    };

    let mut delivered = 0usize;
    for entry in state.clients.iter() {
        let client = entry.value();
if client.accepts(&broadcast.uid, &broadcast.method) {
            if client.sender.send(Message::Text(text.clone())).is_ok() {
                delivered += 1;
            }
        }
    }
    debug!(
        uid = %broadcast.uid,
        method = %broadcast.method,
        delivered,
        "broadcast event"
    );
}

/// Bind and serve all configured listeners until `shutdown` becomes true (or
/// the shutdown sender is dropped). Removes Unix socket files on exit.
pub async fn serve_bound(
    bound: BoundListeners,
    state: Arc<AppState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let BoundListeners {
        listeners,
        unix_paths,
    } = bound;

    let mut accept_tasks = Vec::with_capacity(listeners.len());
    for bound_listener in listeners {
        let label = bound_listener.spec.label.clone();
        let state = state.clone();
        let shutdown_rx = shutdown.clone();
        let task = match bound_listener.listener {
            BoundListenerKind::Tcp(listener) => {
                tokio::spawn(accept_tcp(listener, label, state, shutdown_rx))
            }
            BoundListenerKind::Unix(listener) => {
                tokio::spawn(accept_unix(listener, label, state, shutdown_rx))
            }
        };
        accept_tasks.push(task);
    }

    loop {
        if *shutdown.borrow() {
            break;
        }
        if shutdown.changed().await.is_err() {
            break;
        }
    }

    for task in accept_tasks {
        if let Err(err) = task.await {
            warn!(error = %err, "accept task ended with an error");
        }
    }
    for path in unix_paths {
        if let Err(err) = tokio::fs::remove_file(&path).await {
            if err.kind() != std::io::ErrorKind::NotFound {
                warn!(path = %path.display(), error = %err, "failed to remove Unix socket");
            }
        }
    }
    info!("server stopped");
}

async fn accept_tcp(
    listener: TcpListener,
    label: String,
    state: Arc<AppState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = result {
                    if err.is_panic() {
                        warn!(error = %err, "connection task panicked");
                    }
                }
            }
            result = listener.accept() => {
                match result {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let state = state.clone();
                        let label = label.clone();
                        let shutdown_rx = shutdown.clone();
                        connections.spawn(async move {
                            handle_connection(
                                stream,
                                state,
                                label,
                                format!("tcp://{peer}"),
                                shutdown_rx,
                            )
                            .await;
                        });
                    }
                    Err(err) => {
                        warn!(listener = %label, error = %err, "TCP accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }

    drop(listener);
    let wait_for_connections = async {
        while connections.join_next().await.is_some() {}
    };
    if tokio::time::timeout(SHUTDOWN_GRACE, wait_for_connections)
        .await
        .is_err()
    {
        connections.abort_all();
    }
}

async fn accept_unix(
    listener: UnixListener,
    label: String,
    state: Arc<AppState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = result {
                    if err.is_panic() {
                        warn!(error = %err, "connection task panicked");
                    }
                }
            }
            result = listener.accept() => {
                match result {
                    Ok((stream, _peer)) => {
                        let state = state.clone();
                        let client_label = format!("{}#client", label);
                        let shutdown_rx = shutdown.clone();
                        let label_for_connection = label.clone();
                        connections.spawn(async move {
                            handle_connection(
                                stream,
                                state,
                                label_for_connection,
                                client_label,
                                shutdown_rx,
                            )
                            .await;
                        });
                    }
                    Err(err) => {
                        warn!(listener = %label, error = %err, "Unix accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }

    drop(listener);
    let wait_for_connections = async {
        while connections.join_next().await.is_some() {}
    };
    if tokio::time::timeout(SHUTDOWN_GRACE, wait_for_connections)
        .await
        .is_err()
    {
        connections.abort_all();
    }
}

/// 校验并归一化握手阶段的平台 ID：必须存在、是合法 UTF-8、长度 1..=200。
fn parse_platform_id(value: Option<&HeaderValue>) -> Result<Option<String>, StatusCode> {
    let Some(value) = value else {
        return Err(StatusCode::BAD_REQUEST);
    };
    let text = match value.to_str() {
        Ok(text) => text,
        Err(_) => return Err(StatusCode::BAD_REQUEST),
    };
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.len() > 200 {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Some(trimmed.to_string()))
}

fn unauthorized_response() -> ErrorResponse {
    const BODY: &str = "Unauthorized\n";
    let mut response = ErrorResponse::new(Some(BODY.to_string()));
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("13"));
    response
}

struct ClientGuard {
    clients: Arc<DashMap<u64, ClientInfo>>,
    id: u64,
    peer: String,
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.clients.remove(&self.id);
        info!(client_id = self.id, peer = %self.peer, "client disconnected");
    }
}

async fn handle_connection<S>(
    stream: S,
    state: Arc<AppState>,
    listener_label: String,
    peer_label: String,
    mut shutdown: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let auth = state.auth.clone();
    let auth_peer = peer_label.clone();
    let auth_listener = listener_label.clone();
    let platform_id_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let platform_slot_for_callback = platform_id_slot.clone();
    let callback = move |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
        match parse_platform_id(request.headers().get(PLATFORM_ID_HEADER)) {
            Ok(value) => *platform_slot_for_callback.lock().unwrap_or_else(|e| e.into_inner()) = value,
            Err(status) => {
                warn!(listener = %auth_listener, peer = %auth_peer, header = PLATFORM_ID_HEADER, "WebSocket upgrade rejected: platform id missing or invalid");
                let mut resp: Response = response.map(|_| ());
                *resp.status_mut() = status;
                return Err(resp.map(|_| None));
            }
        }
        // 配置 token 为空 => 认证关闭，放行（与 AuthManager::verify_authorization 的空 token 语义一致）
        let authorized = if auth.is_disabled() {
            true
        } else {
            request
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(|value| auth.verify_authorization(value))
                .unwrap_or(false)
        };
        if authorized {
            debug!(listener = %auth_listener, peer = %auth_peer, "WebSocket upgrade authenticated");
            Ok(response)
        } else {
            warn!(listener = %auth_listener, peer = %auth_peer, "WebSocket upgrade rejected: missing or invalid bearer token");
            Err(unauthorized_response())
        }
    };

    let ws = match tokio::time::timeout(HANDSHAKE_TIMEOUT, accept_hdr_async(stream, callback)).await
    {
        Ok(Ok(ws)) => ws,
        Ok(Err(err)) => {
            debug!(listener = %listener_label, peer = %peer_label, error = %err, "WebSocket handshake failed");
            return;
        }
        Err(_) => {
            warn!(listener = %listener_label, peer = %peer_label, "WebSocket handshake timed out");
            return;
        }
    };

    let (mut sink, mut incoming) = ws.split();
    let (sender, mut receiver) = mpsc::unbounded_channel::<Message>();
    let client_id = state.next_client_id();
    state.clients.insert(
        client_id,
        ClientInfo {
            sender,
            platform_id: platform_id_slot.lock().unwrap_or_else(|e| e.into_inner()).clone(),
            subscriptions: HashMap::new(),
        },
    );
    let _guard = ClientGuard {
        clients: state.clients.clone(),
        id: client_id,
        peer: peer_label.clone(),
    };
    info!(client_id, listener = %listener_label, peer = %peer_label, "client connected");

    loop {
        if *shutdown.borrow() {
            let _ = sink.send(Message::Close(None)).await;
            break;
        }

        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                let _ = sink.send(Message::Close(None)).await;
                break;
            }
            outbound = receiver.recv() => {
                match outbound {
                    Some(message) => {
                        if let Err(err) = sink.send(message).await {
                            debug!(client_id, error = %err, "failed to send queued message");
                            break;
                        }
                    }
                    None => break,
                }
            }
            frame = incoming.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        let outcome = rpc::handle_text(&state, client_id, text.as_str()).await;
                        if let Some(response) = outcome.response {
                            match serde_json::to_string(&response) {
                                Ok(text) => {
                                    if let Err(err) = sink.send(Message::Text(text)).await {
                                        debug!(client_id, error = %err, "failed to send RPC response");
                                        break;
                                    }
                                }
                                Err(err) => {
                                    error!(client_id, error = %err, "failed to serialize RPC response");
                                    break;
                                }
                            }
                        }
                        // The response (if any) is sent first; events caused by
                        // this request are pushed afterwards.
                        for notification in outcome.broadcasts {
                            broadcast_event(&state, notification);
                        }
                    }
                    Some(Ok(Message::Binary(_))) => {
                        let outcome = rpc::invalid_request_outcome(
                            "Invalid Request: binary frames are not supported; send JSON text frames",
                        );
                        if let Some(response) = outcome.response {
                            if let Ok(text) = serde_json::to_string(&response) {
                                if let Err(err) = sink.send(Message::Text(text)).await {
                                    debug!(client_id, error = %err, "failed to send RPC error");
                                    break;
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(err) = sink.send(Message::Pong(payload)).await {
                            debug!(client_id, error = %err, "failed to send pong");
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) => {
                        let _ = sink.send(Message::Close(None)).await;
                        break;
                    }
                    Some(Err(err)) => {
                        debug!(client_id, error = %err, "WebSocket receive error");
                        break;
                    }
                    None => break,
                }
            }
        }
    }
}

/// Resolve when SIGINT or SIGTERM is received.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => info!("received SIGINT, shutting down"),
                    _ = terminate.recv() => info!("received SIGTERM, shutting down"),
                }
            }
            Err(err) => {
                warn!(error = %err, "failed to install SIGTERM handler; listening for SIGINT only");
                let _ = tokio::signal::ctrl_c().await;
                info!("received SIGINT, shutting down");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("received Ctrl-C, shutting down");
    }
}

async fn prepare_unix_socket(path: &Path, spec: &str) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|err| ServerError::Prepare {
                    spec: spec.to_string(),
                    reason: format!("cannot create socket directory {}: {err}", parent.display()),
                })?;
        }
    }

    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => {
            use std::os::unix::fs::FileTypeExt;
            if !metadata.file_type().is_socket() {
                return Err(ServerError::Prepare {
                    spec: spec.to_string(),
                    reason: format!(
                        "{} exists and is not a Unix socket; refusing to remove it",
                        path.display()
                    ),
                });
            }
            // Stale socket files (left by a crash) are removed. A socket that
            // still accepts connections means another server is running.
            match UnixStream::connect(path).await {
                Ok(_) => {
                    return Err(ServerError::Prepare {
                        spec: spec.to_string(),
                        reason: format!("Unix socket {} is already in use", path.display()),
                    })
                }
                Err(_) => {
                    tokio::fs::remove_file(path)
                        .await
                        .map_err(|err| ServerError::Prepare {
                            spec: spec.to_string(),
                            reason: format!(
                                "cannot remove stale Unix socket {}: {err}",
                                path.display()
                            ),
                        })?;
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(ServerError::Prepare {
                spec: spec.to_string(),
                reason: format!("cannot inspect {}: {err}", path.display()),
            })
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn specs(values: &[&str]) -> Vec<ListenerSpec> {
        parse_listener_specs(&values.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn parses_tcp_addresses() {
        let parsed = specs(&["0.0.0.0:1235", "127.0.0.1:11111", "[::1]:2222"]);
        assert_eq!(parsed.len(), 3);
        assert_eq!(
            parsed[0].kind,
            ListenerKind::Tcp("0.0.0.0:1235".parse().unwrap())
        );
        assert_eq!(
            parsed[1].kind,
            ListenerKind::Tcp("127.0.0.1:11111".parse().unwrap())
        );
        assert_eq!(
            parsed[2].kind,
            ListenerKind::Tcp("[::1]:2222".parse().unwrap())
        );
    }

    #[test]
    fn parses_unix_default_and_explicit_modes() {
        let parsed = specs(&["/tmp/economy.sock"]);
        assert_eq!(parsed.len(), 1);
        assert_eq!(
            parsed[0].kind,
            ListenerKind::Unix {
                path: PathBuf::from("/tmp/economy.sock"),
                mode: 0o666
            }
        );

        let parsed = specs(&["600:/tmp/economy.sock"]);
        assert_eq!(
            parsed[0].kind,
            ListenerKind::Unix {
                path: PathBuf::from("/tmp/economy.sock"),
                mode: 0o600
            }
        );

        let parsed = specs(&["0660:/tmp/economy.sock"]);
        assert_eq!(
            parsed[0].kind,
            ListenerKind::Unix {
                path: PathBuf::from("/tmp/economy.sock"),
                mode: 0o660
            }
        );
    }

    #[test]
    fn rejects_invalid_unix_modes() {
        let bad = vec!["888:/tmp/a.sock".to_string()];
        assert!(matches!(
            parse_listener_specs(&bad),
            Err(ServerError::InvalidSpec { .. })
        ));
        let bad = vec!["12345:/tmp/a.sock".to_string()];
        assert!(matches!(
            parse_listener_specs(&bad),
            Err(ServerError::InvalidSpec { .. })
        ));
    }

    #[test]
    fn deduplicates_identical_listeners() {
        let parsed = specs(&[
            "0.0.0.0:1234",
            "0.0.0.0:1234",
            "/tmp/a.sock",
            "600:/tmp/a.sock",
        ]);
        assert_eq!(parsed.len(), 2);
    }

    #[test]
    fn tcp_overrides_localhost_same_port() {
        // If both 0.0.0.0:1234 and 127.0.0.1:1234 are specified, 0.0.0.0 wins
        let parsed = specs(&["0.0.0.0:1234", "127.0.0.1:1234"]);
        assert_eq!(parsed.len(), 1);
        assert_eq!(
            parsed[0].kind,
            ListenerKind::Tcp("0.0.0.0:1234".parse().unwrap())
        );
    }
}
// ---------------- 控制客户端 (ctl) ----------------

/// ctl 连接目标
#[derive(Debug, Clone)]
pub enum ClientTarget {
    Tcp(String),
    Unix(PathBuf),
    /// 复用一个已连接的 fd(`--address fd:N`), 直接在其上做 WS 读写。
    Fd(i32),
}

/// 以客户端身份连接服务端, 发送一条已序列化好的请求文本, 等待并返回响应文本(解析为 JSON)。
/// `token` 为 Some 时带上 `Authorization: Bearer <token>` 头; 空 token 不带头(服务端允许空 token)。
/// `platform_id` 用于设置 `X-Platform-Id` 头。
pub async fn client_request(
    target: ClientTarget,
    token: Option<&str>,
    platform_id: Option<&str>,
    request_text: &str,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    match target {
        ClientTarget::Tcp(addr) => {
            let url = format!("ws://{addr}");
            let mut req = url.clone().into_client_request()?;
            if let Some(t) = token.filter(|s| !s.is_empty()) {
                let hv = format!("Bearer {t}").parse().map_err(|_| "无效的 token")?;
                req.headers_mut().insert(header::AUTHORIZATION, hv);
            }
            if let Some(pid) = platform_id.filter(|s| !s.is_empty()) {
                let hv = HeaderValue::from_str(pid).map_err(|_| "无效的 platform id")?;
                req.headers_mut().insert(PLATFORM_ID_HEADER, hv);
            }
            let (ws, _) = connect_async(req).await?;
            let (mut sink, mut incoming) = ws.split();
            sink.send(Message::Text(request_text.to_string())).await?;
            read_one_response(&mut incoming).await
        }
        ClientTarget::Unix(path) => {
            let sock = UnixStream::connect(&path).await?;
            let mut req = "ws://localhost/".into_client_request()?;
            if let Some(t) = token.filter(|s| !s.is_empty()) {
                let hv = format!("Bearer {t}").parse().map_err(|_| "无效的 token")?;
                req.headers_mut().insert(header::AUTHORIZATION, hv);
            }
            if let Some(pid) = platform_id.filter(|s| !s.is_empty()) {
                let hv = HeaderValue::from_str(pid).map_err(|_| "无效的 platform id")?;
                req.headers_mut().insert(PLATFORM_ID_HEADER, hv);
            }
            let (ws, _) = client_async(req, sock).await?;
            let (mut sink, mut incoming) = ws.split();
            sink.send(Message::Text(request_text.to_string())).await?;
            read_one_response(&mut incoming).await
        }
        ClientTarget::Fd(fd) => {
            #[cfg(unix)]
            {
                let mut req = "ws://localhost/".into_client_request()?;
                if let Some(t) = token.filter(|s| !s.is_empty()) {
                    let hv = format!("Bearer {t}").parse().map_err(|_| "无效的 token")?;
                    req.headers_mut().insert(header::AUTHORIZATION, hv);
                }
                if let Some(pid) = platform_id.filter(|s| !s.is_empty()) {
                    let hv = HeaderValue::from_str(pid).map_err(|_| "无效的 platform id")?;
                    req.headers_mut().insert(PLATFORM_ID_HEADER, hv);
                }
                match connected_stream_from_fd(fd)? {
                    FdStream::Tcp(s) => {
                        let (ws, _) = client_async(req, s).await?;
                        let (mut sink, mut incoming) = ws.split();
                        sink.send(Message::Text(request_text.to_string())).await?;
                        read_one_response(&mut incoming).await
                    }
                    FdStream::Unix(s) => {
                        let (ws, _) = client_async(req, s).await?;
                        let (mut sink, mut incoming) = ws.split();
                        sink.send(Message::Text(request_text.to_string())).await?;
                        read_one_response(&mut incoming).await
                    }
                }
            }
            #[cfg(not(unix))]
            {
                let _ = (fd, token, request_text);
                Err("fd: 连接仅在 Unix 上受支持".into())
            }
        }
    }
}

/// ctl 侧复用 fd 时的已连接流类型(TCP 或 Unix), 用于在其上直接跑 WS 握手。
#[cfg(unix)]
enum FdStream {
    Tcp(tokio::net::TcpStream),
    Unix(tokio::net::UnixStream),
}

/// 把一个已连接的 fd 包成 tokio 的 TCP/Unix 流。先按已连接 TCP 试探 `peer_addr()`,
/// 失败再回收 fd 按 Unix 试探。fd 无效或未连接时返回错误。
#[cfg(unix)]
fn connected_stream_from_fd(
    fd: i32,
) -> Result<FdStream, Box<dyn std::error::Error + Send + Sync>> {
    use std::os::unix::io::{FromRawFd, IntoRawFd};

    let tcp = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    if tcp.peer_addr().is_ok() {
        let t = tcp;
        t.set_nonblocking(true)?;
        return Ok(FdStream::Tcp(tokio::net::TcpStream::from_std(t)?));
    }

    let fd2 = tcp.into_raw_fd();
    let uds = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd2) };
    if uds.peer_addr().is_ok() {
        let u = uds;
        u.set_nonblocking(true)?;
        return Ok(FdStream::Unix(tokio::net::UnixStream::from_std(u)?));
    }
    let _ = uds.into_raw_fd();
    Err(format!("fd:{fd} 不是已连接的 TCP/Unix socket(可能未连接、已关闭或类型不符)").into())
}

async fn read_one_response(
    incoming: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    while let Some(frame) = incoming.next().await {
        match frame? {
            Message::Text(t) => {
                let v: Value = serde_json::from_str(&t)?;
                return Ok(v);
            }
            Message::Ping(_) => {
                // 客户端侧短期使用, 忽略
            }
            Message::Close(_) => return Err("连接已关闭且未收到响应".into()),
            _ => {}
        }
    }
    Err("连接结束且未收到响应".into())
}
