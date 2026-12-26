//! 框架日志/提示的国际化。
//!
//! 设计(按项目约定):
//! - domain 固定为 `qxeco`。
//! - **内置表由 build.rs 生成**: 读 i18n/ 的 [locale.C] 经 `render_builtin_rs` 产出,
//!   编译期 include! 进来; qx-locale 0.2 起 C/POSIX 不产 .locale、只走内置表。
//! - **其余语言全部走动态读取**: 运行期 `set_locale_dir("<cwd>/locale")`, 用户在安装时把
//!   编译好的 `<lang>.locale` 放进 `<cwd>/locale`。程序不手动 load, 由 qx-locale 按路径读。
//! - 源 TOML 一语言一份 `xx_XX.toml`, 放在仓库 `i18n/`(见该目录 README), 仅供翻译与
//!   编译 `.locale`; 运行期不读 `i18n/`。`.locale` 由 `build.rs` 从 `i18n/` 编译产出。
//!
//! 注意: 货币名称/描述的 i18n 不走这里, 仍沿用 DB 里的 display_names/description 存储体系。
//!
//! qx-locale 0.2.0-beta.1 适配要点:
//! - C/POSIX 不再产 .locale, 运行期库也不查翻译文件; 内置表由 build.rs 经
//!   `render_builtin_rs` 生成并 include! 进来 (见下方 `builtin_lookup`)。
//! - locale 标签保留编码后缀 (zh_CN.UTF-8); 比较/查表前须走 `locale_match_key`。
//! - 默认查找目录改为 $HOME/.local/share/qx-locale、/usr/share/qx-locale;
//!   我们仍额外挂 <cwd>/locale, 但不再覆盖 QX_LOCALE_DIR 之外的新默认语义。
//! - 自定义 fallback_order 不叠加默认层级回退, 故这里显式设 en -> 语言族兜底。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use qx_locale::{
    get_system_locale, get_text, locale_match_key, set_domain, set_fallback_order,
    set_locale_dir,
};

/// 固定 domain。
pub const DOMAIN: &str = "qxeco";

/// build.rs 经 `render_builtin_rs` 生成的内置表查询函数
/// (`pub fn qx_builtin(key:&str)->Option<&'static str>`)。
include!(concat!(env!("OUT_DIR"), "/builtin.rs"));

/// 系统语言是否为 C/POSIX。新 API 下 C/POSIX 不查翻译文件, 一律走内置表。
static USE_BUILTIN: AtomicBool = AtomicBool::new(true);

/// 规范化后的当前 locale 匹配键(小写、去编码后缀), 用于日志/诊断。
static CUR_KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// 运行期查找目录: `<cwd>/locale`(项目内优先) + qx-locale 平台默认目录。
fn locale_dirs() -> Vec<String> {
    let mut dirs = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        dirs.push(cwd.join("locale").to_string_lossy().into_owned());
    }
    dirs
}

/// 初始化全局 locale。启动早期调用一次即可。
///
/// - 查找目录: `<cwd>/locale` 优先, qx-locale 平台默认目录仍然有效。
/// - domain 固定 `qxeco`。
/// - **不手动 set_locale**: 交给 qx-locale 按系统 locale 解析(保留 .encoding)。
/// - 显式设 fallback 顺序: 当前语言族 -> en。新 API 下自定义顺序不叠加默认层级回退,
///   若不设, `en_US` 缺 key 时不会自动退到 `en`。
pub fn init_i18n() {
    let dirs = locale_dirs();
    let _ = set_locale_dir(&dirs.iter().map(|s| s.as_str()).collect::<Vec<_>>());
    let _ = set_domain(DOMAIN);

    let raw = get_system_locale();
    let key = raw
        .as_deref()
        .and_then(|s| locale_match_key(s).ok())
        .unwrap_or_default();
    let is_c = key.is_empty() || key == "c" || key == "posix";
    USE_BUILTIN.store(is_c, Ordering::Relaxed);
    let _ = CUR_KEY.set(key.clone());

    // 自定义 fallback: 语言族主段(如 zh_cn -> zh) + en 兜底。
    if !is_c {
        let mut order: Vec<String> = Vec::new();
        if key.contains('_') {
            if let Some(family) = key.split('_').next() {
                if family != key {
                    order.push(family.to_string());
                }
            }
        }
        order.push("en".to_string());
        let refs: Vec<&str> = order.iter().map(|s| s.as_str()).collect();
        let _ = set_fallback_order(&refs);
    }
}

/// 取一条文案(无变量)。
pub fn t(key: &str) -> String {
    t_vars(key, HashMap::new())
}

/// 取一条文案, 支持 `${var:name}` 变量插值。
///
/// 取值顺序:
/// 1. 系统语言为 C/POSIX → 直接查内置表(新 API 下库不查翻译文件)。
/// 2. 否则走 qx-locale `get_text`(经 fallback 链, 命中动态 .locale / 静态嵌入表)。
/// 3. 取不到回退内置表 → 再不行返回 key 本身。永不 panic、永不空。
pub fn t_vars(key: &str, vars: HashMap<String, String>) -> String {
    if !USE_BUILTIN.load(Ordering::Relaxed) {
        if let Ok(s) = get_text(key, Some(DOMAIN), None, &vars) {
            return s;
        }
    }
    if let Some(v) = builtin_lookup(key) {
        return substitute(v, &vars);
    }
    key.to_string()
}

/// 当前 locale 匹配键(诊断用)。
pub fn current_key() -> &'static str {
    CUR_KEY.get().map(|s| s.as_str()).unwrap_or("c")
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
