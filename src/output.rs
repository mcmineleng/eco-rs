//! ctl 输出渲染：人类友好（默认，TTY 感知 + 颜色）与原始 JSON（`--json`）。
//!
//! 颜色/格式决策（遵循 CLI 惯例）：
//! - 是否上色：TTY 才上色；但若设置了强制色环境变量
//!   （`COLOR_FORCE` / `FORCE_COLOR` / `MAKE_TERMERR` / `MAKE_TERMOUT`），
//!   无论是否 TTY 都上色。
//! - 格式一致性：**是否 TTY 不改变输出“结构”**。默认（非 --json）一律渲染
//!   人类友好格式；显式 `--json` 才输出原始 JSON（给脚本/管道消费）。
//!   也就是说：重定向到文件仍是同样的友好文本，只是没有颜色控制码。

use serde_json::Value;
use std::io::IsTerminal;

/// 强制着色的环境变量（任一存在且非 "0"/"" 即强制有色）。
const FORCE_COLOR_VARS: &[&str] = &["COLOR_FORCE", "FORCE_COLOR", "MAKE_TERMERR", "MAKE_TERMOUT"];

pub struct Renderer {
    color: bool,
}

impl Renderer {
    /// 依据 stdout 是否 TTY + 强制色环境变量决定着色。
    /// 注：人类可读输出统一走 stderr（见 `stderr`），此构造为对称预留 API，故允许暂未使用。
    #[allow(dead_code)]
    pub fn stdout() -> Self {
        Self::for_tty(std::io::stdout().is_terminal())
    }

    /// 依据 stderr 是否 TTY + 强制色环境变量决定着色。
    /// 人类可读输出走 stderr，故颜色应看 stderr 是否为终端。
    pub fn stderr() -> Self {
        Self::for_tty(std::io::stderr().is_terminal())
    }

    fn for_tty(is_tty: bool) -> Self {
        let forced = FORCE_COLOR_VARS
            .iter()
            .any(|k| matches!(std::env::var(k), Ok(v) if v != "0"));
        let color = forced || is_tty;
        Self { color }
    }

    fn paint(&self, s: &str, code: &str) -> String {
        if self.color {
            format!("\x1b[{}m{}\x1b[0m", code, s)
        } else {
            s.to_string()
        }
    }

    fn bold(&self, s: &str) -> String {
        self.paint(s, "1")
    }
    fn dim(&self, s: &str) -> String {
        self.paint(s, "2")
    }
    fn green(&self, s: &str) -> String {
        self.paint(s, "32")
    }
    fn red(&self, s: &str) -> String {
        self.paint(s, "31")
    }
    fn cyan(&self, s: &str) -> String {
        self.paint(s, "36")
    }
    fn yellow(&self, s: &str) -> String {
        self.paint(s, "33")
    }

    /// 渲染控制命令的 JSON 响应。
    /// `json_mode=true` 时原样美化打印 JSON；否则按人类友好格式渲染。
    pub fn render_response(&self, resp: &Value, json_mode: bool) -> String {
        if json_mode {
            return serde_json::to_string_pretty(resp).unwrap_or_else(|_| resp.to_string());
        }
        // 错误响应：{error:{code,message,data?}}
        if let Some(err) = resp.get("error") {
            if !err.is_null() {
                return self.render_error(err);
            }
        }
        let result = resp.get("result").unwrap_or(&Value::Null);
        self.render_result(result)
    }

    fn render_error(&self, err: &Value) -> String {
        // 错误码是 "a.b.c" 字符串(如 "1.0.0"), 不是数字; 缺失时回退为 "-"。
        let code = err
            .get("code")
            .and_then(|c| c.as_str().map(|s| s.to_string()))
            .or_else(|| err.get("code").and_then(|c| c.as_i64().map(|n| n.to_string())))
            .unwrap_or_else(|| "-".to_string());
        let fallback = crate::i18n::t("out.unknown_error");
        let msg = err.get("message").and_then(Value::as_str).unwrap_or(fallback.as_str());
        let mut out = String::new();
        out.push_str(&format!("{} {}\n", self.red(&crate::i18n::t("out.error")), self.bold(msg)));
        out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.code")), code));
        if let Some(data) = err.get("data").filter(|d| !d.is_null()) {
            out.push_str(&format!("  {}\n", self.dim(&serde_json::to_string(data).unwrap_or_default())));
        }
        out
    }

    fn render_result(&self, result: &Value) -> String {
        match result {
            Value::Object(map) => {
                // currency list: { currencies:[...], main_currency }
                if let Some(arr) = map.get("currencies").and_then(Value::as_array) {
                    let mut out = String::new();
                    out.push_str(&self.render_currency_table(arr, map.get("main_currency").and_then(Value::as_str)));
                    return out;
                }
                // wallet list: { wallets:[...], default_wallet_id }
                if let Some(arr) = map.get("wallets").and_then(Value::as_array) {
                    return self.render_wallet_table(arr, map.get("default_wallet_id").and_then(Value::as_str));
                }
                // wallet.create / wallet.add 等返回单个 membership: { wallet_id, platform_uid, is_default, ... }
                if map.contains_key("wallet_id")
                    && (map.contains_key("is_default") || map.contains_key("platform_uid"))
                {
                    return self.render_wallet_membership(map);
                }
                // wallet.add 发起方拿到的加入请求: { code, expires_at, platform_uid }
                if map.contains_key("code") && map.contains_key("expires_at") {
                    let mut out = String::new();
                    out.push_str(&format!("{} {}\n", self.green(&crate::i18n::t("out.invite")), self.bold(map.get("code").and_then(|v| v.as_str()).unwrap_or("-"))));
                    out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.field.expires_at")), map.get("expires_at").and_then(|v| v.as_i64()).unwrap_or(0)));
                    if let Some(pu) = map.get("platform_uid").and_then(|v| v.as_str()) {
                        out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.field.platform_uid")), pu));
                    }
                    return out;
                }
                // 通用对象：kv 两列
                self.render_kv(map)
            }
            Value::Array(arr) => self.render_generic_list(arr),
            other => self.render_scalar(other),
        }
    }

    fn render_currency_table(&self, arr: &[Value], main: Option<&str>) -> String {
        let mut out = String::new();
        if arr.is_empty() {
            out.push_str(&self.dim(&crate::i18n::t("out.no_currencies")));
            out.push('\n');
            return out;
        }
        // 表头
        let header = format!(
            "{:<12} {:<6} {:<8} {:>12}  {}",
            crate::i18n::t("out.col.id").as_str(), crate::i18n::t("out.col.sym").as_str(), crate::i18n::t("out.col.decimals").as_str(), crate::i18n::t("out.col.supply").as_str(), crate::i18n::t("out.col.created").as_str()
        );
        out.push_str(&self.bold(&header));
        out.push('\n');
        out.push_str(&self.dim(&"-".repeat(header.len())));
        out.push('\n');
        for c in arr {
            let id = c.get("id").and_then(Value::as_str).unwrap_or("");
            let sym = c.get("symbol").and_then(Value::as_str).unwrap_or("");
            let dec = c.get("decimals").and_then(Value::as_u64).unwrap_or(0);
            let supply = c.get("total_supply").and_then(Value::as_i64).unwrap_or(0);
            let created = c.get("created_at").and_then(Value::as_i64).unwrap_or(0);
            let is_main = main == Some(id);
            let id_cell = if is_main { self.green(&format!("{id}*")) } else { id.to_string() };
            let row = format!(
                "{:<12} {:<6} {:<8} {:>12}  {}",
                id_cell,
                self.cyan(sym),
                dec,
                supply,
                self.dim(&format_ts(created))
            );
            out.push_str(&row);
            out.push('\n');
            // description / display_names 有内容时缩进展开
            if let Some(dn) = c.get("display_names").and_then(Value::as_object).filter(|m| !m.is_empty()) {
                for (k, v) in dn {
                    if let Some(s) = v.as_str() {
                        out.push_str(&format!("    {}: {}\n", self.yellow(k), s));
                    }
                }
            }
        }
        let hint = crate::i18n::t("out.main_mark_hint");
        let none = crate::i18n::t("out.none");
        let m = main.unwrap_or_else(|| none.as_str());
        out.push_str(&self.dim(&format!("\n({}: {})", hint, m)));
        out.push('\n');
        out
    }

    fn render_wallet_table(&self, arr: &[Value], default_id: Option<&str>) -> String {
        let mut out = String::new();
        if arr.is_empty() {
            out.push_str(&self.dim(&crate::i18n::t("out.no_wallets")));
            out.push('\n');
            return out;
        }
        let header = format!("{:<26} {:<20} {:<10} {}", crate::i18n::t("out.col.wallet_id").as_str(), crate::i18n::t("out.col.platform_uid").as_str(), crate::i18n::t("out.col.default").as_str(), crate::i18n::t("out.col.created").as_str());
        out.push_str(&self.bold(&header));
        out.push('\n');
        out.push_str(&self.dim(&"-".repeat(header.len())));
        out.push('\n');
        for w in arr {
            let wid = w.get("wallet_id").and_then(Value::as_str).unwrap_or("");
            let puid = w.get("platform_uid").and_then(Value::as_str).unwrap_or("");
            let is_def = w
                .get("is_default")
                .and_then(Value::as_bool)
                .unwrap_or_else(|| default_id == Some(wid));
            let created = w.get("created_at").and_then(Value::as_i64).unwrap_or(0);
            let wid_cell = if is_def { self.green(&format!("{wid}*")) } else { wid.to_string() };
            let row = format!(
                "{:<26} {:<20} {:<10} {}",
                wid_cell,
                self.cyan(puid),
                if is_def { crate::i18n::t("out.yes") } else { String::new() },
                self.dim(&format_ts(created))
            );
            out.push_str(&row);
            out.push('\n');
        }
        let hint = crate::i18n::t("out.default_mark_hint");
        let none = crate::i18n::t("out.none");
        let d = default_id.unwrap_or_else(|| none.as_str());
        out.push_str(&self.dim(&format!("\n({}: {})", hint, d)));
        out.push('\n');
        out
    }

    fn render_wallet_membership(&self, map: &serde_json::Map<String, Value>) -> String {
        let mut out = String::new();
        let wid = map.get("wallet_id").and_then(Value::as_str).unwrap_or("-");
        let is_def = map.get("is_default").and_then(Value::as_bool).unwrap_or(false);
        out.push_str(&format!("{} {}\n", self.green(&crate::i18n::t("out.field.wallet")), self.bold(wid)));
        if let Some(pu) = map.get("platform_uid").and_then(Value::as_str) {
            out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.field.platform_uid")), pu));
        }
        out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.field.is_default")), if is_def { crate::i18n::t("out.yes") } else { crate::i18n::t("out.no") }));
        if let Some(created) = map.get("created_at").and_then(Value::as_i64) {
            out.push_str(&format!("  {} {}\n", self.dim(&crate::i18n::t("out.field.created_at")), format_ts(created)));
        }
        out
    }

    fn render_kv(&self, map: &serde_json::Map<String, Value>) -> String {
        let mut out = String::new();
        let mut rendered = 0;
        for (k, v) in map {
            match v {
                Value::Object(_) | Value::Array(_) => {
                    out.push_str(&format!("{}:\n", self.bold(k)));
                    out.push_str(&self.render_result(v));
                }
                _ => {
                    out.push_str(&format!("{:<16} {}\n", self.bold(&format!("{k}:")), self.render_scalar(v)));
                }
            }
            rendered += 1;
        }
        if rendered == 0 {
            out.push_str(&self.dim(&crate::i18n::t("out.empty")));
            out.push('\n');
        }
        out
    }

    fn render_generic_list(&self, arr: &[Value]) -> String {
        let mut out = String::new();
        if arr.is_empty() {
            out.push_str(&self.dim(&crate::i18n::t("out.empty")));
            out.push('\n');
            return out;
        }
        for (i, v) in arr.iter().enumerate() {
            out.push_str(&format!("[{}]\n", self.bold(&i.to_string())));
            out.push_str(&self.render_result(v));
            if i + 1 < arr.len() {
                out.push('\n');
            }
        }
        out
    }

    fn render_scalar(&self, v: &Value) -> String {
        match v {
            Value::String(s) => s.clone(),
            Value::Null => self.dim(&crate::i18n::t("out.null")),
            other => other.to_string(),
        }
    }
}

/// unix 秒 → 简单可读时间（UTC）。避免引入时间 crate。
fn format_ts(secs: i64) -> String {
    if secs <= 0 {
        return "-".to_string();
    }
    let days = secs / 86400;
    let rem = secs % 86400;
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // 由 days 推算日期（1970-01-01 起）
    let mut y: i64 = 1970;
    let mut d = days;
    loop {
        let len = if is_leap(y) { 366 } else { 365 };
        if d < len {
            break;
        }
        d -= len;
        y += 1;
    }
    let ml: [i64; 12] = if is_leap(y) {
        [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut mo = 0usize;
    let mut day = d;
    for (i, &x) in ml.iter().enumerate() {
        if day < x {
            mo = i;
            break;
        }
        day -= x;
    }
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}Z", y, mo + 1, day + 1, hh, mm, ss)
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}
