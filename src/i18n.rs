//! 框架日志/提示的国际化。
//!
//! 设计(按项目约定):
//! - domain 固定为 `qxeco`。
//! - **只内置 C 一份**: `C_BUILTIN` 表写在代码里, 作为最终兜底(任何情况下都有英文文案,
//!   不会因为缺 `.locale` 而报错)。这也是 qx-locale 的语义——C/POSIX 不产文件、只内置。
//! - **其余语言全部走动态读取**: 运行期 `set_locale_dir("<cwd>/locale")`, 用户在安装时把
//!   编译好的 `<lang>.locale` 放进 `<cwd>/locale`。程序不手动 load, 由 qx-locale 按路径读。
//! - 源 TOML 一语言一份 `xx_XX.toml`, 放在仓库 `i18n/`(见该目录 README), 仅供翻译与
//!   编译 `.locale`; 运行期不读 `i18n/`。`.locale` 由 `build.rs` 从 `i18n/` 编译产出。
//!
//! 注意: 货币名称/描述的 i18n 不走这里, 仍沿用 DB 里的 display_names/description 存储体系。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use qx_locale::{get_system_locale, get_text, set_domain, set_locale_dir};

/// 固定 domain。
pub const DOMAIN: &str = "qxeco";

/// 系统语言是否为 C/POSIX。是则取串直接走内置 `C_BUILTIN`; 否则交给 qx-locale 的 `get_text`
/// (未 set_locale 时它经 fallback 自动采用系统语言)。由 `init_i18n` 设定。
static USE_BUILTIN: AtomicBool = AtomicBool::new(true);

/// 运行期查找目录: `<cwd>/locale`。用户自行把编译好的 `.locale` 放这里。
fn locale_dir() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")).join("locale")
}

/// 初始化全局 locale。启动早期调用一次即可。
///
/// - 设置查找目录为 `<cwd>/locale`(目录不存在也不致命)。
/// - 设置 domain 为 `qxeco`。
/// - **不手动 `set_locale`**: 交给 qx-locale 自己按系统 locale 做 fallback。
/// - 仅用 `get_system_locale` 判断系统语言是否为 C/POSIX: 是则取串走内置 `C_BUILTIN`;
///   否则交给 `get_text`(未设 locale 时经 fallback 自动采用系统语言, 命中 `<cwd>/locale/*.locale`)。
pub fn init_i18n() {
    let dir = locale_dir();
    let _ = set_locale_dir(&[dir.to_string_lossy().into_owned()]);
    let _ = set_domain(DOMAIN);

    let is_c = match get_system_locale() {
        Some(s) => {
            let s = s.trim();
            s.is_empty() || s == "C" || s == "POSIX"
        }
        None => true,
    };
    USE_BUILTIN.store(is_c, Ordering::Relaxed);
}

/// 取一条文案(无变量)。
pub fn t(key: &str) -> String {
    t_vars(key, HashMap::new())
}

/// 取一条文案, 支持 `${var:name}` 变量插值。
///
/// `vars` 收 owned `HashMap`(调用方一般用 `kv!`/`kv()` 直接构造, 免去满屏 `&`)。
///
/// - 系统语言为 C/POSIX(`USE_BUILTIN`): 直接用代码内置 `C_BUILTIN`。
/// - 否则: 走 qx-locale `get_text`(未设 locale, 经 fallback 自动采用系统语言, 命中动态
///   `.locale`); 取不到再回退 `C_BUILTIN`, 再不行返回 key 本身。永不 panic、永不空。
pub fn t_vars(key: &str, vars: HashMap<String, String>) -> String {
    if !USE_BUILTIN.load(Ordering::Relaxed) {
        if let Ok(s) = get_text(key, Some(DOMAIN), None, &vars) {
            return s;
        }
    }
    if let Some((_, v)) = C_BUILTIN.iter().find(|(k, _)| *k == key) {
        return substitute(v, &vars);
    }
    key.to_string()
}

/// 极简 `${var:name}` 插值(与 qx-locale 占位符语法的子集一致)。
fn substitute(tpl: &str, vars: &HashMap<String, String>) -> String {
    let mut out = String::with_capacity(tpl.len());
    let mut rest = tpl;
    while let Some(start) = rest.find("${var:") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 6..];
        match after.find('}') {
            Some(end) => {
                let name = &after[..end];
                if let Some(v) = vars.get(name) {
                    out.push_str(v);
                }
                rest = &after[end + 1..];
            }
            None => {
                out.push_str(&rest[start..]);
                rest = "";
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

/// 内置 C 文案表(英文)。这是程序内部唯一内置的一份; 其他语言走 <cwd>/locale 动态读取。
/// key 与 i18n/*.toml 保持一致。
const C_BUILTIN: &[(&str, &str)] = &[
    // ---- CLI 通用 ----
    ("cli.fatal", "fatal: ${var:msg}"),
    ("cli.usage_hint", "Run `${var:cmd} --help` for usage"),
    ("cli.help_hint", "Run `qxeco --help` for usage"),
    // ---- 服务端 ----
    (
        "server.started_bg",
        "qxeco: server started in background (pid: ${var:pid}, config: ${var:path})",
    ),
    // ---- 参数解析错误 ----
    ("err.need_config_path", "--config requires a path argument"),
    ("err.config_key_empty", "--config-<key>: key must not be empty"),
    ("err.config_key_format", "${var:arg} should be --config-<key>=<value>"),
    ("err.need_address", "--address requires an address argument"),
    ("err.missing_arg", "missing argument ${var:name}"),
    ("err.unknown_subcommand", "unknown subcommand ${var:cmd}"),
    // ---- ctl ----
    ("ctl.missing_subcommand", "qxeco ctl: missing subcommand, run `qxeco --help` for usage"),
    ("ctl.need_json", "raw requires a JSON argument"),
    ("ctl.raw_parse", "raw JSON parse failed: ${var:err}"),
    ("ctl.raw_missing_action", "raw missing action"),
    ("ctl.currency_need_sub", "currency requires a subcommand"),
    ("ctl.bind_need_sub", "bind requires a subcommand"),
    ("ctl.unknown_update_opt", "unknown update option ${var:opt}"),
    ("ctl.amount_must_be_int", "amount must be an integer: ${var:val}"),
    ("ctl.decimals_range", "decimals must be 0-18"),
    // ---- CLI help (--help) ----
    ("help.about", "qxeco - economy service (server + control client)"),
    ("help.usage", "Usage:"),
    ("help.server_params", "Server options (must follow --server/--start-server):"),
    ("help.client", "Client:"),
    ("help.subcommands", "Subcommands:"),
    ("help.notes", "Notes:"),
    ("help.env", "Environment:"),
    ("help.line.server", "  qxeco --server [--config <path>] [--config-<key>=<value>...]   run server in foreground"),
    ("help.line.start_server", "  qxeco --start-server [--config <path>] [--config-<key>=<value>...]"),
    ("help.line.start_server_desc", "                                                             start server as orphan process in background then exit"),
    ("help.line.ctl", "  qxeco --ctl [--address <addr>] <subcommand> [args...]       control client"),
    ("help.line.ctl_alias", "  qxeco <subcommand> [args...]                               same as --ctl"),
    ("help.opt.config", "  --config <path>            path to config.json"),
    ("help.opt.config_key", "  --config-<key>=<value>     override a config item for this run, repeatable"),
    ("help.opt.config_ex1", "      e.g. --config-server.listeners=[\"127.0.0.1:12345\"]"),
    ("help.opt.config_ex2", "         --config-server.listeners=[\"fd:3\"]   (inherit listened fd, systemd socket activation)"),
    ("help.opt.config_ex3", "         --config-auth.token=abc"),
    ("help.opt.address", "  --address <addr>          connect address, default unix:${var:sock}"),
    ("help.opt.tcp", "    TCP:  127.0.0.1:12345"),
    ("help.opt.unix", "    Unix: unix:/tmp/123456.sock  or  unix:///tmp/123456.sock"),
    ("help.opt.fd", "    Fd:   fd:3              reuse an already-connected fd (run WS directly on it)"),
    ("help.opt.json", "  --json                    (kept for compatibility) JSON is always printed to stdout"),
    ("help.opt.no_human", "  --no-human-fmt            disable human-readable output (default to stderr); useful when piping JSON"),
    ("help.opt.streams", "  Output streams: JSON -> stdout (machine/pipe), human-readable -> stderr (human); both can coexist"),
    ("help.sc.currency_list", "  currency list"),
    ("help.sc.currency_get", "  currency get <id>"),
    ("help.sc.currency_create", "  currency create <id> [symbol] [decimals]"),
    ("help.sc.currency_setmain", "  currency set-main <id>"),
    ("help.sc.currency_update", "  currency update <id> [--symbol S] [--decimals N]"),
    ("help.sc.currency_delete", "  currency delete <id>"),
    ("help.sc.balance", "  balance <uid> [currency]"),
    ("help.sc.mint", "  mint <to> <amount> [currency]"),
    ("help.sc.burn", "  burn <from> <to> <amount> [currency]"),
    ("help.sc.transfer", "  transfer <from> <to> <amount> [currency]"),
    ("help.sc.tx", "  tx <uid> [currency] [limit]"),
    ("help.sc.subscribe", "  subscribe <wallet_id> [event_types...]"),
    ("help.sc.unsubscribe", "  unsubscribe <wallet_id>"),
    ("help.sc.wallet_create", "  wallet create [wid] [--default|--no-default] [--platform <pid>]"),
    ("help.sc.wallet_list", "  wallet list [--platform <pid>]"),
    ("help.sc.wallet_default", "  wallet default <wid> [--platform <pid>]"),
    ("help.sc.wallet_remove", "  wallet remove [wid] [--platform <pid>]"),
    ("help.sc.wallet_add", "  wallet add <puid> [wid] [--platform <pid>]"),
    ("help.sc.wallet_respond", "  wallet respond <code> <puid> <wid> [--username U] [--nickname N]"),
    ("help.sc.wallet_holders", "  wallet holders <wid>"),
    ("help.sc.raw", "  raw <json>                send one raw request"),
    ("help.note.platform", "  Passing --platform <pid> acts as that platform; without it the connection's own identity is used."),
    ("help.note.wid", "      When wid/wallet-id is omitted, the puid's default wallet is used."),
    ("help.env.line", "  ECONOMY_CONFIG (default config path), RUST_LOG"),
    // ---- human-readable renderer (output.rs) ----
    ("out.error", "error"),
    ("out.code", "code"),
    ("out.unknown_error", "unknown error"),
    ("out.invite", "invite"),
    ("out.no_currencies", "(no currencies)"),
    ("out.no_wallets", "(no wallets)"),
    ("out.empty", "(empty)"),
    ("out.yes", "yes"),
    ("out.no", "no"),
    ("out.none", "(none)"),
    ("out.null", "null"),
    ("out.col.id", "ID"),
    ("out.col.sym", "SYM"),
    ("out.col.decimals", "DECIMALS"),
    ("out.col.supply", "SUPPLY"),
    ("out.col.created", "CREATED"),
    ("out.main_mark_hint", "main currency marked with *"),
    ("out.col.wallet_id", "WALLET_ID"),
    ("out.col.platform_uid", "PLATFORM_UID"),
    ("out.col.default", "DEFAULT"),
    ("out.default_mark_hint", "default marked with *"),
    ("out.field.wallet", "wallet"),
    ("out.field.platform_uid", "platform_uid"),
    ("out.field.is_default", "is_default"),
    ("out.field.created_at", "created_at"),
    ("out.field.expires_at", "expires_at"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substitute_replaces_vars() {
        let mut v = HashMap::new();
        v.insert("name".to_string(), "Alice".to_string());
        assert_eq!(substitute("hi ${var:name}!", &v), "hi Alice!");
    }

    #[test]
    fn fallback_to_c_builtin() {
        // 未 init 也能从内置 C 表拿到英文兜底
        let s = t_vars("err.missing_arg", {
            let mut m = HashMap::new();
            m.insert("name".to_string(), "uid".to_string());
            m
        });
        assert_eq!(s, "missing argument uid");
    }

    #[test]
    fn unknown_key_returns_key() {
        assert_eq!(t("no.such.key"), "no.such.key");
    }
}
