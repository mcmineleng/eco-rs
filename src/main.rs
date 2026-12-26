use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use std::collections::HashMap;

use economy_server::auth::AuthManager;
use economy_server::bind::BindBus;
use economy_server::config::{self, Config};
use economy_server::i18n::{self, t, t_vars};
use economy_server::server::{self, AppState};
use economy_server::storage;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

mod output;

const DEFAULT_CTL_SOCK: &str = "/run/qxeco/control.sock";

#[tokio::main]
async fn main() {
    i18n::init_i18n();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let parsed = Mode::parse(&args);
    // ctl / help 是短命命令：不初始化 tracing 日志（避免污染 stdout/stderr 与机器输出）。
    let is_ctl = matches!(parsed, Ok(Mode::Ctl { .. }));
    if !is_ctl {
        init_tracing();
    }
    let result = match parsed {
        Ok(Mode::Help) => {
            print_help();
            Ok(())
        }
        Ok(Mode::Server { opts }) => run_server(opts, false).await,
        Ok(Mode::StartServer { opts }) => run_server(opts, true).await,
        Ok(Mode::Ctl { address, json, no_human_fmt, rest }) => run_ctl(address, json, no_human_fmt, rest).await,
        Err(msg) => {
            eprintln!("qxeco: {msg}");
            eprintln!("{}", t("cli.help_hint"));
            std::process::exit(2);
        }
    };
    if let Err(err) = result {
        if !is_ctl {
            error!(error = %err, "fatal error");
        }
        eprintln!("{}", t_vars("cli.fatal", kv("msg", err.to_string())));
        std::process::exit(1);
    }
}

/// 构造单变量 HashMap, 便于 t_vars 调用。
fn kv(key: &str, val: String) -> HashMap<String, String> {
    let mut m = HashMap::new();
    m.insert(key.to_string(), val);
    m
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("qxeco=info,tower_http=warn,sqlx=warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_thread_ids(true)
        .with_thread_names(true)
        .with_ansi(false)
        .try_init();
}

// ---------------- CLI 解析 ----------------

enum Mode {
    Help,
    Server { opts: ServerOpts },
    StartServer { opts: ServerOpts },
    Ctl { address: Option<String>, json: bool, no_human_fmt: bool, rest: Vec<String> },
}

#[derive(Default)]
struct ServerOpts {
    config_path: Option<PathBuf>,
    overrides: Vec<(String, String)>,
}

impl Mode {
    fn parse(args: &[String]) -> Result<Mode, String> {
        if args.first().map(|s| s.as_str()) == Some("--help")
            || args.first().map(|s| s.as_str()) == Some("-h")
        {
            return Ok(Mode::Help);
        }

        // 找到模式长选项的位置；没找到则默认 ctl。
        let mut idx = 0;
        while idx < args.len() {
            let a = args[idx].as_str();
            if a == "--server" || a == "--start-server" {
                let start_server = a == "--start-server";
                let mut opts = ServerOpts::default();
                idx += 1;
                // --config / --config=<path> / --config-<key>=<val> 只认紧跟在后面的
                while idx < args.len() {
                    let cur = args[idx].as_str();
                    if cur == "--config" {
                        let v = args
                            .get(idx + 1)
                            .ok_or_else(|| t("err.need_config_path"))?
                            .clone();
                        opts.config_path = Some(PathBuf::from(v));
                        idx += 2;
                    } else if let Some(rest) = cur.strip_prefix("--config=") {
                        opts.config_path = Some(PathBuf::from(rest));
                        idx += 1;
                    } else if let Some(kvrest) = cur.strip_prefix("--config-") {
                        let (k, v) = kvrest.split_once('=').ok_or_else(|| {
                            t_vars("err.config_key_format", kv("arg", cur.to_string()))
                        })?;
                        if k.trim().is_empty() {
                            return Err(t("err.config_key_empty"));
                        }
                        opts.overrides.push((k.to_string(), v.to_string()));
                        idx += 1;
                    } else {
                        break;
                    }
                }
                return Ok(if start_server {
                    Mode::StartServer { opts }
                } else {
                    Mode::Server { opts }
                });
            } else if a == "--ctl" {
                // --ctl [子命令...]，其后可跟 --address
                return parse_ctl(&args[idx + 1..]);
            } else {
                idx += 1;
            }
        }
        // 没有任何模式长选项 -> 默认 ctl
        parse_ctl(args)
    }
}

fn parse_ctl(args: &[String]) -> Result<Mode, String> {
    let mut address: Option<String> = None;
    let mut json = false;
    let mut no_human_fmt = false;
    let mut rest: Vec<String> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if a == "--address" {
            let v = args
                .get(i + 1)
                .ok_or_else(|| t("err.need_address"))?
                .clone();
            address = Some(v);
            i += 2;
        } else if let Some(v) = a.strip_prefix("--address=") {
            address = Some(v.to_string());
            i += 1;
        } else if a == "--json" {
            // 兼容保留：JSON 恒定走 stdout，故此处为 no-op（不再抑制人类输出）。
            json = true;
            i += 1;
        } else if a == "--no-human-fmt" {
            no_human_fmt = true;
            i += 1;
        } else {
            rest.push(args[i].clone());
            i += 1;
        }
    }
    Ok(Mode::Ctl { address, json, no_human_fmt, rest })
}

fn print_help() {
    println!(
        r#"qxeco - 经济系统服务 (服务端 + 控制客户端)

用法:
  qxeco --server [--config <path>] [--config-<key>=<值>...]   前台启动服务端
  qxeco --start-server [--config <path>] [--config-<key>=<值>...]
                                                             后台启动服务端(孤儿进程)后退出
  qxeco --ctl [--address <addr>] <子命令> [参数...]          控制客户端
  qxeco <子命令> [参数...]                                   等同于 --ctl

服务端参数(必须紧跟在 --server/--start-server 之后):
  --config <path>            指定 config.json 路径
  --config-<key>=<值>       本次启动覆盖配置项, 可多次
     例: --config-server.listeners=["127.0.0.1:12345"]
         --config-server.listeners=["fd:3"]   (继承已监听 fd, systemd socket 激活)
         --config-auth.token=abc

客户端:
  --address <addr>          连接地址, 默认 unix:{DEFAULT_CTL_SOCK}
     TCP:  127.0.0.1:12345
     Unix: unix:/tmp/123456.sock  或  unix:///tmp/123456.sock
     Fd:   fd:3              复用已连接的 fd(在其上直接跑 WS)
  --json                    (兼容保留) JSON 恒定输出到 stdout
  --no-human-fmt            关闭人类可读输出(默认走 stderr); 管道取 JSON 时常用
  输出流: JSON→stdout(机器/管道), 人类可读→stderr(人眼); 两者可同时存在

子命令一览:
  currency list
  currency get <id>
  currency create <id> [symbol] [decimals]
  currency set-main <id>
  currency update <id> [--symbol S] [--decimals N]
  currency delete <id>
  balance <uid> [currency]
  mint <to> <amount> [currency]
  burn <from> <to> <amount> [currency]
  transfer <from> <to> <amount> [currency]
  tx <uid> [currency] [limit]
  subscribe <wallet_id> [event_types...]
  unsubscribe <wallet_id>
  wallet create [wid] [--default|--no-default] [--platform <pid>]
  wallet list [--platform <pid>]
  wallet default <wid> [--platform <pid>]
  wallet remove [wid] [--platform <pid>]
  wallet add <puid> [wid] [--platform <pid>]
  wallet respond <code> <puid> <wid> [--username U] [--nickname N]
  wallet holders <wid>
  raw <json>                直接发送一条原始请求

说明: 显式传 --platform <pid> 即以该平台身份代操作; 不传则用连接自身身份。
      wid/钱包ID 不传时默认操作该 puid 的默认钱包。

环境变量: ECONOMY_CONFIG(默认配置路径), RUST_LOG"#
    );
}

// ---------------- 服务端 ----------------

struct Resolved {
    config_path: PathBuf,
    cfg: Config,
}

fn resolve_config(opts: &ServerOpts) -> Result<Resolved, Box<dyn std::error::Error>> {
    let config_path = opts
        .config_path
        .clone()
        .or_else(|| std::env::var("ECONOMY_CONFIG").ok().filter(|s| !s.trim().is_empty()).map(PathBuf::from))
        .unwrap_or_else(|| std::env::current_dir().unwrap().join("config").join("config.json"));

    let mut cfg = config::load_or_init(&config_path)?;
    for (k, v) in &opts.overrides {
        apply_override(&mut cfg, k, v)?;
    }
    cfg.validate().map_err(|e| format!("配置校验失败: {e}"))?;
    Ok(Resolved { config_path, cfg })
}

/// 把 --config-<key>=<值> 合并进配置。值优先按 JSON 解析(支持数组/对象/数字/布尔),
/// 解析失败则当作字符串。key 支持点分路径, 如 server.listeners。
fn apply_override(cfg: &mut Config, key: &str, raw: &str) -> Result<(), String> {
    let val: serde_json::Value = serde_json::from_str(raw).unwrap_or_else(|_| serde_json::Value::String(raw.to_string()));
    let mut obj = serde_json::to_value(cfg.clone()).map_err(|e| format!("配置序列化失败: {e}"))?;
    {
        let mut cursor = &mut obj;
        let parts: Vec<&str> = key.split('.').collect();
        for (i, part) in parts.iter().enumerate() {
            if i + 1 == parts.len() {
                if let Some(map) = cursor.as_object_mut() {
                    map.insert(part.to_string(), val.clone());
                } else {
                    return Err(format!("配置路径 {key} 的父级不是对象"));
                }
            } else {
                if cursor.get(*part).is_none() {
                    cursor
                        .as_object_mut()
                        .ok_or_else(|| format!("配置路径 {key} 的父级不是对象"))?
                        .insert(part.to_string(), serde_json::Value::Object(Default::default()));
                }
                cursor = cursor
                    .as_object_mut()
                    .ok_or_else(|| format!("配置路径 {key} 的父级不是对象"))?
                    .get_mut(*part)
                    .ok_or_else(|| format!("配置路径 {key} 不存在"))?;
            }
        }
    }
    *cfg = serde_json::from_value(obj).map_err(|e| format!("覆盖配置 {key} 失败: {e}"))?;
    Ok(())
}

async fn run_server(
    opts: ServerOpts,
    daemonize: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_config(&opts)?;
    let cfg = resolved.cfg;

    if daemonize {
        let pid = daemon_spawn(&opts)?;
        // 父进程: 已派生出孤儿进程, 直接退出
        println!(
            "{}",
            t_vars(
                "server.started_bg",
                {
                    let mut m = HashMap::new();
                    m.insert("pid".to_string(), pid.to_string());
                    m.insert("path".to_string(), resolved.config_path.display().to_string());
                    m
                }
            )
        );
        return Ok(());
    }

    tokio::fs::create_dir_all("config").await.ok();
    tokio::fs::create_dir_all("data").await.ok();
    if let Some(parent) = resolved.config_path.parent() {
        tokio::fs::create_dir_all(parent).await.ok();
    }
    // 默认控制 socket 目录
    tokio::fs::create_dir_all("/run/qxeco").await.ok();

    let listener_specs = server::parse_listener_specs(&cfg.effective_listeners())?;
    let default_storage = cfg.default_storage().ok_or("no default storage configured")?;
    let storage_path = default_storage.effective_path();
    info!(storage = %default_storage.kind, path = %storage_path, "creating storage backend");
    let storage = storage::create_storage(&default_storage.kind, storage_path).await?;
    if let Some(main_currency) = cfg.main_currency.as_deref() {
        if !main_currency.trim().is_empty() {
            storage.set_main_currency(main_currency).await?;
            info!(main_currency, "main currency seeded from configuration");
        }
    }

    let auth = Arc::new(AuthManager::new(cfg.auth.token.clone()));
    let bind = Arc::new(BindBus::new(&cfg.bind).map_err(|msg| format!("invalid bind configuration: {msg}"))?);
    let bound = server::bind_listeners(listener_specs).await?;
    info!(listeners = cfg.effective_listeners().len(), "qxeco server starting");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cleanup_period = Duration::from_secs((cfg.bind.code_ttl / 2).clamp(1, 30));
    let cleanup_bind = bind.clone();
    let mut cleanup_shutdown = shutdown_rx.clone();
    let cleanup_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(cleanup_period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => cleanup_bind.cleanup(),
                _ = cleanup_shutdown.changed() => break,
            }
        }
    });

    let state = AppState::new(storage, bind, auth, cfg.join.clone());
    let signal_shutdown = shutdown_tx.clone();
    let signal_task = tokio::spawn(async move {
        server::shutdown_signal().await;
        let _ = signal_shutdown.send(true);
    });

    server::serve_bound(bound, state, shutdown_rx).await;
    let _ = signal_task.await;
    let _ = cleanup_task.await;
    drop(shutdown_tx);
    warn!("qxeco server exited");
    Ok(())
}

/// 以孤儿进程方式在后台重新启动自身: 重新 spawn 一个 `qxeco --server ...` 子进程,
/// 标准IO 全部重定向到空设备(Unix 为 /dev/null, Windows 为 NUL), 随后本进程直接退出。
/// 父进程退出后子进程被 init(PID 1) 收养成为孤儿进程。
///
/// 注意: 这里 spawn 出来的子进程跑的是 `--server`, 而 `--server`(run_server) 本身
/// 永远是纯前台逻辑, 不做任何 fork/setsid。脱离终端的动作只发生在本函数(spawn 时),
/// 因此 `--server` 前台启动的行为完全不受影响。
///
/// "彻底脱离控制终端"按平台用各自的原生机制(cfg 隔离):
///   - Unix:    pre_exec 里调 rustix::process::setsid()(Linux 走 linux_raw 直发 syscall,
///              纯 Rust 不链 libc) 成为新会话首进程, 彻底不继承控制终端;
///              再配合 process_group(0) 双保险。
///   - Windows: DETACHED_PROCESS 让子进程不继承父控制台(等价 setsid 的精神),
///              CREATE_NEW_PROCESS_GROUP 隔离 Ctrl+C 广播, CREATE_NO_WINDOW 不弹窗。
fn daemon_spawn(opts: &ServerOpts) -> Result<u32, Box<dyn std::error::Error>> {
    use std::process::{Command, Stdio};

    let exe = std::env::current_exe()?;

    let mut cmd = Command::new(&exe);
    cmd.arg("--server");
    // 透传本次启动的服务端参数, 保证后台进程与前台行为一致
    if let Some(ref p) = opts.config_path {
        cmd.arg(format!("--config={}", p.display()));
    }
    for (k, v) in &opts.overrides {
        cmd.arg(format!("--config-{}={}", k, v));
    }
    // 标准IO 全部丢弃: Stdio::null() 在 Unix 走 /dev/null, Windows 走 NUL
    cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    if let Ok(cwd) = std::env::current_dir() {
        cmd.current_dir(cwd);
    }

    // 平台级彻底脱离控制终端
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // 新进程组: 终端关闭时的 SIGHUP 只发给前台进程组, 不会波及后台服务
        cmd.process_group(0);
        // setsid(): fork 后、exec 前在子进程内执行, 成为新会话首进程, 彻底脱离控制终端。
        // 这是 unsafe 的 pre_exec, 只在子进程里跑, 不影响父进程; 且此处仅调用 async-signal-safe
        // 的 setsid(2), 符合 pre_exec 的约束。
        //
        // 用 rustix 封装 (Linux 上走 linux_raw 后端直发 syscall, 纯 Rust 不链 libc),
        // 免去手写 asm。
        //
        // 注意: 在部分受限环境(容器/沙盒/某些 seccomp 配置)下 setsid(2) 会被拒绝,
        // 返回 EPERM(Operation not permitted)。此时不应让整个 spawn 失败 ——
        // 进程组隔离已由上面的 process_group(0) 保证, setsid 只是额外的会话隔离,
        // 降级为"忽略失败"继续启动, 子进程仍可正常提供服务。
        // EPERM 在 Linux/POSIX 上恒为 1, 这里硬编码以免为单个常量引入 libc 直接依赖。
        const EPERM: i32 = 1;
        unsafe {
            cmd.pre_exec(|| {
                match rustix::process::setsid() {
                    Ok(_) => Ok(()),
                    Err(err) if err.raw_os_error() == EPERM => {
                        // 受限环境: 放弃 setsid, 但不阻断启动
                        Ok(())
                    }
                    Err(err) => Err(std::io::Error::from_raw_os_error(err.raw_os_error())),
                }
            });
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        // DETACHED_PROCESS: 子进程不继承父控制台(等价 Unix setsid 脱离 tty 的精神)
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
    }

    let child = cmd.spawn()?;
    Ok(child.id())
}

// ---------------- 控制客户端 ----------------

async fn run_ctl(
    address: Option<String>,
    _json: bool,
    no_human_fmt: bool,
    rest: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    if rest.is_empty() {
        eprintln!("{}", t("ctl.missing_subcommand"));
        std::process::exit(2);
    }
    let addr = address.unwrap_or_else(|| DEFAULT_CTL_SOCK.to_string());
    let (method, params) = build_request(&rest)?;
    let token = read_token_from_default_config();
    let resp = ctl_call(&addr, token.as_deref(), Some("test-platform"), &method, params).await?;

    // 双流：JSON 恒定走 stdout（机器/管道消费）；人类可读走 stderr（人眼看）。
    // 两者走不同 fd，互不干扰，可同时存在。--no-human-fmt 关闭 stderr 人类输出。
    println!("{}", serde_json::to_string_pretty(&resp)?);
    if !no_human_fmt {
        let renderer = output::Renderer::stderr();
        eprint!("{}", renderer.render_response(&resp, false));
    }
    Ok(())
}

/// 把 ctl 子命令映射为 (action, data)
fn build_request(args: &[String]) -> Result<(String, serde_json::Value), String> {
    use serde_json::json;
    let (cmd, rest) = args.split_first().ok_or("缺少子命令")?;
    let s = |v: &serde_json::Value| v.as_str().map(|x| x.to_string());
    match cmd.as_str() {
        "raw" => {
            let raw = rest.first().ok_or_else(|| t("ctl.need_json"))?;
            let v: serde_json::Value = serde_json::from_str(raw)
                .map_err(|e| t_vars("ctl.raw_parse", kv("err", e.to_string())))?;
            let method = v.get("action").or_else(|| v.get("method")).and_then(s).ok_or_else(|| t("ctl.raw_missing_action"))?;
            let data = v.get("data").or_else(|| v.get("params")).cloned().unwrap_or(json!({}));
            Ok((method, data))
        }
        "currency" => {
            let (sub, r) = rest.split_first().ok_or_else(|| t("ctl.currency_need_sub"))?;
            match sub.as_str() {
                "list" => Ok(("currency.list".into(), json!({}))),
                "get" => Ok(("currency.get".into(), json!({"id": need(r, 0, "id")?}))),
                "create" => {
                    let id = need(r, 0, "id")?;
                    let symbol = opt(r, 1);
                    let decimals = opt(r, 2).and_then(|x| x.parse::<u8>().ok());
                    Ok(("currency.create".into(), json!({"id": id, "symbol": symbol.unwrap_or_default(), "decimals": decimals.unwrap_or(0)})))
                }
                "set-main" => Ok(("currency.set_main".into(), json!({"id": need(r, 0, "id")?}))),
                "update" => {
                    let id = need(r, 0, "id")?;
                    let mut m = serde_json::Map::new();
                    m.insert("id".into(), json!(id));
                    let mut i = 1;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--symbol" => { i += 1; m.insert("symbol".into(), json!(opt(r, i).ok_or_else(|| t_vars("err.missing_arg", kv("name", "--symbol".to_string())))?)); }
                            "--decimals" => { i += 1; m.insert("decimals".into(), json!(opt(r, i).ok_or_else(|| t_vars("err.missing_arg", kv("name", "--decimals".to_string())))?.parse::<u8>().map_err(|_| t("ctl.decimals_range"))?)); }
                            other => return Err(t_vars("ctl.unknown_update_opt", kv("opt", other.to_string()))),
                        }
                        i += 1;
                    }
                    Ok(("currency.update".into(), serde_json::Value::Object(m)))
                }
                "delete" => Ok(("currency.delete".into(), json!({"id": need(r, 0, "id")?}))),
                other => Err(format!("未知 currency 子命令 {other}")),
            }
        }
        "wallet" => {
            let (sub, r) = rest.split_first().ok_or_else(|| "wallet 需要子命令 (create|list|default|remove|add|respond|holders)".to_string())?;
            match sub.as_str() {
                // wallet create [wid] [--default] [--platform <pid>]
                "create" => {
                    let mut i = 0;
                    let mut wid: Option<String> = None;
                    let mut is_default = true;
                    let mut platform: Option<String> = None;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--default" => { is_default = true; }
                            "--no-default" => { is_default = false; }
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other if other.starts_with('-') => {
                                return Err(format!("未知 wallet create 选项 {other}"));
                            }
                            other => { wid = Some(other.to_string()); }
                        }
                        i += 1;
                    }
                    let mut m = json!({});
                    if let Some(w) = wid { m["wallet_id"] = json!(w); }
                    m["is_default"] = json!(is_default);
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.create".into(), m))
                }
                // wallet list [--platform <pid>]
                "list" => {
                    let mut platform: Option<String> = None;
                    let mut i = 0;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other => return Err(format!("未知 wallet list 选项 {other}")),
                        }
                        i += 1;
                    }
                    let mut m = json!({});
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.list".into(), m))
                }
                // wallet default <wid> [--platform <pid>]
                "default" => {
                    let wid = need(r, 0, "wallet_id")?;
                    let mut platform: Option<String> = None;
                    let mut i = 1;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other => return Err(format!("未知 wallet default 选项 {other}")),
                        }
                        i += 1;
                    }
                    let mut m = json!({"wallet_id": wid});
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.default".into(), m))
                }
                // wallet remove [wid] [--platform <pid>]  (不传 wid 移除默认钱包)
                "remove" => {
                    let mut wid: Option<String> = None;
                    let mut platform: Option<String> = None;
                    let mut i = 0;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other if other.starts_with('-') => {
                                return Err(format!("未知 wallet remove 选项 {other}"));
                            }
                            other => { wid = Some(other.to_string()); }
                        }
                        i += 1;
                    }
                    let mut m = json!({});
                    if let Some(w) = wid { m["wallet_id"] = json!(w); }
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.remove".into(), m))
                }
                // wallet add <puid> [wid] [--platform <pid>]
                "add" => {
                    let puid = need(r, 0, "platform_uid")?;
                    let mut wid: Option<String> = None;
                    let mut platform: Option<String> = None;
                    let mut i = 1;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other if other.starts_with('-') => {
                                return Err(format!("未知 wallet add 选项 {other}"));
                            }
                            other => { wid = Some(other.to_string()); }
                        }
                        i += 1;
                    }
                    let mut m = json!({"platform_uid": puid});
                    if let Some(w) = wid { m["wallet_id"] = json!(w); }
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.add".into(), m))
                }
                // wallet respond <code> <puid> <wid> [--username U] [--nickname N]
                "respond" => {
                    let code = need(r, 0, "code")?;
                    let puid = need(r, 1, "platform_uid")?;
                    let wid = need(r, 2, "wallet_id")?;
                    let mut username: Option<String> = None;
                    let mut nickname: Option<String> = None;
                    let mut platform: Option<String> = None;
                    let mut i = 3;
                    while i < r.len() {
                        match r[i].as_str() {
                            "--username" => { i += 1; username = opt(r, i); }
                            "--nickname" => { i += 1; nickname = opt(r, i); }
                            "--platform" => { i += 1; platform = opt(r, i); }
                            other => return Err(format!("未知 wallet respond 选项 {other}")),
                        }
                        i += 1;
                    }
                    let mut m = json!({"code": code, "platform_uid": puid, "wallet_id": wid});
                    if let Some(u) = username { m["username"] = json!(u); }
                    if let Some(n) = nickname { m["nickname"] = json!(n); }
                    if let Some(p) = platform { m["platform_id"] = json!(p); }
                    Ok(("wallet.respond".into(), m))
                }
                // wallet holders <wid>
                "holders" => Ok(("wallet.holders".into(), json!({"wallet_id": need(r, 0, "wallet_id")?}))),
                other => Err(format!("未知 wallet 子命令 {other}")),
            }
        }
        "balance" => Ok(("wallet.balance".into(), json!({"wallet_id": need(rest, 0, "wallet_id")?, "currency": opt(rest, 1)}))),
        "mint" => Ok(("mint".into(), json!({"wallet_id": need(rest, 0, "wid")?, "amount": parse_amount(need(rest, 1, "amount")?)?, "currency": opt(rest, 2)}))),
        "burn" => Ok(("burn".into(), json!({"wallet_id": need(rest, 0, "wid")?, "amount": parse_amount(need(rest, 1, "amount")?)?, "currency": opt(rest, 2)}))),
        "transfer" => Ok(("transfer".into(), json!({"wallet_id": need(rest, 0, "wid")?, "to": need(rest, 1, "to")?, "amount": parse_amount(need(rest, 2, "amount")?)?, "currency": opt(rest, 3)}))),
        "tx" => Ok(("transaction.list".into(), json!({"wallet_id": need(rest, 0, "wallet_id")?, "currency": opt(rest, 1), "limit": opt(rest, 2).and_then(|x| x.parse::<i64>().ok())}))),
        "subscribe" => Ok(("wallet.subscribe".into(), json!({"wallet_id": need(rest, 0, "wallet_id")?, "event_types": rest.get(1..).map(|v| v.to_vec())}))),
        "unsubscribe" => Ok(("wallet.unsubscribe".into(), json!({"wallet_id": need(rest, 0, "wallet_id")?}))),
        "bind" => {
            let (sub, r) = rest.split_first().ok_or_else(|| t("ctl.bind_need_sub"))?;
            match sub.as_str() {
                other => Err(t_vars("err.unknown_subcommand", kv("cmd", format!("bind {other}")))),
            }
        }
        other => Err(t_vars("err.unknown_subcommand", kv("cmd", other.to_string()))),
    }
}

fn need(v: &[String], i: usize, name: &str) -> Result<String, String> {
    v.get(i).cloned().ok_or_else(|| t_vars("err.missing_arg", kv("name", name.to_string())))
}
fn opt(v: &[String], i: usize) -> Option<String> {
    v.get(i).filter(|s| !s.is_empty()).cloned()
}
fn parse_amount(s: String) -> Result<i64, String> {
    s.parse::<i64>()
        .map_err(|_| t_vars("ctl.amount_must_be_int", kv("val", s)))
}

/// 尝试从默认/环境变量配置里读 token, 便于 ctl 免手动传 token
fn read_token_from_default_config() -> Option<String> {
    // 候选路径要与服务端 load_or_init 实际使用的路径对齐。
    // test.sh 用 `env -C test_data` 启动，服务端读的是 test_data/config.json，
    // 而这里以前只找 config/config.json，导致「同一份配置」其实读的是两个文件，
    // token 永远对不上（表现为莫名 401）。
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(p) = std::env::var("ECONOMY_CONFIG") {
        if !p.trim().is_empty() {
            candidates.push(PathBuf::from(p));
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("config.json"));
        candidates.push(cwd.join("config").join("config.json"));
        candidates.push(cwd.join("test_data").join("config.json"));
        if let Some(parent) = cwd.parent() {
            candidates.push(parent.join("config.json"));
            candidates.push(parent.join("test_data").join("config.json"));
        }
    }
    for path in candidates {
        let Ok(text) = std::fs::read_to_string(&path) else { continue };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else { continue };
        if let Some(t) = v.get("auth").and_then(|a| a.get("token")).and_then(|t| t.as_str()) {
            if !t.trim().is_empty() {
                return Some(t.trim().to_string());
            }
            // 显式空 token => 认证关闭，返回 None，ctl 就不带 Authorization 头
            return None;
        }
    }
    None
}

/// 解析 --address:
/// - `fd:N`        -> 复用已连接的 fd N(在其上直接跑 WS)
/// - `unix:/path` / `unix:///path` -> UDS
/// - `host:port`   -> TCP
fn resolve_target(addr: &str) -> Result<server::ClientTarget, String> {
    if let Some(rest) = addr.strip_prefix("fd:") {
        let fd = rest
            .parse::<i32>()
            .map_err(|_| format!("--address fd: 后必须跟非负整数文件描述符, 如 fd:3,  got {addr:?}"))?;
        if fd < 0 {
            return Err(format!("--address fd 不能为负数: {addr}"));
        }
        return Ok(server::ClientTarget::Fd(fd));
    }
    if let Some(rest) = addr.strip_prefix("unix:") {
        let path = rest.trim_start_matches('/');
        Ok(server::ClientTarget::Unix(PathBuf::from(format!(
            "/{path}"
        ))))
    } else if addr.starts_with('/') {
        // 裸路径（无 unix: 前缀）按 Unix socket 处理，
        // 与 DEFAULT_CTL_SOCK=/run/qxeco/control.sock 及默认 UDS 监听对齐，
        // 避免被误当 TCP 造成 WS 握手 "HTTP format error"。
        Ok(server::ClientTarget::Unix(PathBuf::from(addr)))
    } else {
        Ok(server::ClientTarget::Tcp(addr.to_string()))
    }
}

async fn ctl_call(
    address: &str,
    token: Option<&str>,
    platform_id: Option<&str>,
    action: &str,
    data: serde_json::Value,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let target = resolve_target(address)?;
    let id = uuid::Uuid::new_v4().to_string();
    let req = serde_json::json!({
        "api_version": "1.0",
        "action": action,
        "data": data,
        "id": id,
    });
    let resp = server::client_request(target, token, platform_id, &req.to_string())
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;
    Ok(resp)
}
