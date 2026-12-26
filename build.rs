//! qxeco 的 i18n 构建脚本 (改编自 qxgettext 的 build.rs)。
//!
//! 读取 [package.metadata.qxeco.i18n]:
//!   inputs / outputs                输入/输出目录 (默认 i18n / i18n_outputs)
//!   static.all                      true=全部静态打进二进制 (默认 true)
//!   static.fallback                 all=false 时, 是否把 fallback_list 静态打入
//!   static.locale.<LOCALE>          all=false 时, 单独指定某语言静态/动态
//!   fallback_list                   兜底语言列表
//!
//! 与 qxgettext 的差异 (qxeco 适配点):
//!   - config key:      qxgettext.i18n  ->  qxeco.i18n
//!   - domain:          "qxgettext"     ->  "qxeco"
//!   - 源目录:          i18n/           (一语言一份 <locale>.toml; 不再读单一 locale.toml)
//!   - 编码方式:        收集 i18n/ 下**所有** .toml 文件路径, 一次性交给
//!                      qx_locale::encode_locale_file(paths, out, domain) 编码。
//!
//! 产出 (qx-locale 只认 <语言>/<域>.locale 结构, 不建 dynamic/ 子目录, 也不拍平):
//!   - 所有语言统一 -> <outputs>/<locale>/qxeco.locale
//!       静态语言: 额外被 generated_locales.rs 用 include_bytes! 嵌入二进制
//!       动态语言: 只落盘, 不嵌入 (由 mvlocale 搬运到运行期 locale 目录)
//!   - <outputs>/generated_locales.rs                     (供 main.rs include!)
//!
//! 注意: encode 落盘目录名经 normalize_strict 转小写, 故路径统一用小写 locale 名
//!       (C->c, zh_CN->zh_cn)。

use std::collections::HashMap;
use std::env;
use std::path::{Path, PathBuf};

use cargo_metadata::MetadataCommand;
use serde::Deserialize;

const DOMAIN: &str = "qxeco";
const DEFAULT_INPUTS: &str = "i18n";
const DEFAULT_OUTPUTS: &str = "i18n_outputs";

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));

    // build.rs / Cargo.toml 变化要重跑 (config 在 Cargo.toml 里)
    println!("cargo:rerun-if-changed=build.rs");
    println!(
        "cargo:rerun-if-changed={}",
        manifest_dir.join("Cargo.toml").display()
    );
    // git 头变化要重跑, 保证 commit/dirty 信息刷新
    println!("cargo:rerun-if-changed=.git/HEAD");

    let cfg = read_config(&manifest_dir);

    let inputs_dir = manifest_dir.join(&cfg.inputs);
    let outputs_dir = manifest_dir.join(&cfg.outputs);

    // 收集 i18n/ 下所有 .toml 源 (一语言一份 <locale>.toml)
    let mut toml_files: Vec<(String, PathBuf)> = collect_toml_sources(&inputs_dir);
    // C/POSIX 伪 locale 不产 .locale: 拆出来只用于生成内置表 (render_builtin_rs)
    let builtin_files: Vec<(String, PathBuf)> =
        toml_files.iter().filter(|(n, _)| n == "C" || n == "POSIX").cloned().collect();
    toml_files.retain(|(n, _)| n != "C" && n != "POSIX");
    toml_files.sort_by(|a, b| a.0.cmp(&b.0));
    if toml_files.is_empty() {
        eprintln!("[build.rs] warn: {} 下没有找到任何 .toml 源", inputs_dir.display());
    }
    // 让 cargo 在每个源文件变化时都重跑
    for (_, p) in &toml_files {
        println!("cargo:rerun-if-changed={}", p.display());
    }
    for (_, p) in &builtin_files {
        println!("cargo:rerun-if-changed={}", p.display());
    }

    let all_locales: Vec<String> = toml_files.iter().map(|(n, _)| n.clone()).collect();
    eprintln!("[build.rs] parsed locales: {all_locales:?}");

    // 划分静态 / 动态
    let mut static_locales: Vec<String> = Vec::new();
    let mut dynamic_locales: Vec<String> = Vec::new();
    for loc in &all_locales {
        if decide_static(loc, &cfg) {
            static_locales.push(loc.clone());
        } else {
            dynamic_locales.push(loc.clone());
        }
    }
    static_locales.sort();
    dynamic_locales.sort();
    eprintln!("[build.rs] static: {static_locales:?}");
    eprintln!("[build.rs] dynamic: {dynamic_locales:?}");

    std::fs::create_dir_all(&outputs_dir)
        .unwrap_or_else(|e| panic!("创建输出目录失败 {}: {e}", outputs_dir.display()));

    // qx-locale 只认 <语言>/<域>.locale: 静态/动态统一编码到 outputs_dir 顶层,
    // 不建 dynamic/ 子目录、也不拍平。区别只在"是否 include_bytes! 嵌入二进制"
    // (由 generated_locales.rs 的 STATIC_LOCALES 决定), 落盘路径完全一致。
    let all_paths: Vec<String> = toml_files
        .iter()
        .map(|(_, p)| p.to_string_lossy().into_owned())
        .collect();

    // 静态 + 动态一起编码到同一顶层目录 (并集, 去重由 encode 侧目录名保证)
    let mut wanted_all = static_locales.clone();
    for d in &dynamic_locales {
        if !wanted_all.iter().any(|x| x.eq_ignore_ascii_case(d)) {
            wanted_all.push(d.clone());
        }
    }
    let generated = encode_selected(&all_paths, &outputs_dir, &wanted_all);
    for f in &generated {
        eprintln!("[build.rs] generated: {f}");
    }

    // 生成 generated_locales.rs (+ 构建信息段)
    let gen_rs = outputs_dir.join("generated_locales.rs");
    let mut gen_code = generate_locales_rs(&cfg, &static_locales, &dynamic_locales, &outputs_dir);
    gen_code.push_str(&generate_build_info_rs(&manifest_dir));
    std::fs::write(&gen_rs, gen_code).unwrap_or_else(|e| panic!("写入 generated_locales.rs 失败: {e}"));

    // 生成内置 C/POSIX 表: qx-locale 0.2 起 C/POSIX 不产 .locale, 改为编码期渲染 Rust 源码,
    // 由 src/i18n.rs include!(concat!(env!("OUT_DIR"), "/builtin.rs")) 引入。
    let builtin_path_refs: Vec<&str> = builtin_files.iter().map(|(_, p)| p.to_str().unwrap()).collect();
    let builtin_fn = generate_builtin_rs(&builtin_path_refs);
    let out_dir = env::var("OUT_DIR").expect("OUT_DIR");
    std::fs::write(PathBuf::from(&out_dir).join("builtin.rs"), builtin_fn)
        .unwrap_or_else(|e| panic!("写入 builtin.rs 失败: {e}"));

    println!("cargo:rustc-env=QX_I18N_OUTPUTS={}", cfg.outputs);
}

/// 用 qx_locale::encode_locale 编码 C/POSIX 源, 再经 render_builtin_rs 渲染成 Rust 源码。
/// 若没有内置源或编码失败, 退化为返回空内置表(编译仍可过, 运行期回退返回 key 名)。
fn generate_builtin_rs(paths: &[&str]) -> String {
    if paths.is_empty() {
        return "pub fn qx_builtin(_key: &str) -> Option<&'static str> { None }\n".to_string();
    }
    // encode_locale 收 TOML 源文本(非路径), 先读入
    let mut srcs: Vec<String> = Vec::new();
    for p in paths {
        match std::fs::read_to_string(p) {
            Ok(s) => srcs.push(s),
            Err(e) => {
                eprintln!("[build.rs] warn: 读内置源失败 {p}: {e}");
            }
        }
    }
    if srcs.is_empty() {
        return "pub fn qx_builtin(_key: &str) -> Option<&'static str> { None }\n".to_string();
    }
    let refs: Vec<&str> = srcs.iter().map(|s| s.as_str()).collect();
    match qx_locale::encode_locale(&refs) {
        Ok(res) => sanitize_builtin_rs(qx_locale::render_builtin_rs(&res.builtin, "qx_builtin")),
        Err(e) => {
            eprintln!("[build.rs] warn: 内置表编码失败, 退化为空表: {e}");
            "pub fn qx_builtin(_key: &str) -> Option<&'static str> { None }\n".to_string()
        }
    }
}

/// qx-locale 生成的源码带 inner attribute (`#![allow(...)]`),
/// 被 include! 进函数作用域后非法, 这里降级为 outer attribute。
fn sanitize_builtin_rs(src: String) -> String {
    src.replace("#![allow(", "#[allow(")
}

// ---------------------------------------------------------------- config

#[derive(Debug, Deserialize)]
#[serde(default)]
struct Config {
    inputs: String,
    outputs: String,
    #[serde(rename = "static")]
    static_: StaticCfg,
    fallback_list: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            inputs: DEFAULT_INPUTS.to_string(),
            outputs: DEFAULT_OUTPUTS.to_string(),
            static_: StaticCfg::default(),
            fallback_list: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default)]
struct StaticCfg {
    all: bool,
    fallback: bool,
    locale: HashMap<String, bool>,
}

impl Default for StaticCfg {
    fn default() -> Self {
        Self {
            all: true,
            fallback: false,
            locale: Default::default(),
        }
    }
}

fn read_config(manifest_dir: &Path) -> Config {
    let manifest_path = manifest_dir.join("Cargo.toml");
    let meta = MetadataCommand::new()
        .manifest_path(&manifest_path)
        .no_deps()
        .exec()
        .ok();

    meta.as_ref()
        .and_then(|m| m.root_package())
        // config key: qxeco.i18n (不再是 qxgettext.i18n)
        .and_then(|p| p.metadata.get("qxeco"))
        .and_then(|qx| qx.get("i18n"))
        .and_then(|i18n| serde_json::from_value::<Config>(i18n.clone()).ok())
        .unwrap_or_default()
}

fn decide_static(locale: &str, cfg: &Config) -> bool {
    if cfg.static_.all {
        return true;
    }
    if let Some((_, b)) = cfg
        .static_
        .locale
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(locale))
    {
        return *b;
    }
    if cfg.static_.fallback
        && cfg
            .fallback_list
            .iter()
            .any(|f| f.eq_ignore_ascii_case(locale))
    {
        return true;
    }
    false
}

// ---------------------------------------------------------------- sources

/// 收集 inputs 目录下所有 `<locale>.toml`。locale 名 = 文件名去掉 .toml。
/// 忽略子目录与非 .toml 文件。
fn collect_toml_sources(inputs_dir: &Path) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(inputs_dir) {
        Ok(rd) => rd,
        Err(e) => {
            eprintln!("[build.rs] warn: 读取输入目录 {} 失败: {e}", inputs_dir.display());
            return out;
        }
    };
    for ent in rd.flatten() {
        let p = ent.path();
        if !p.is_file() {
            continue;
        }
        if p.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        let name = match p.file_stem().and_then(|s| s.to_str()) {
            Some(n) => n.to_string(),
            None => continue,
        };
        if name.is_empty() {
            continue;
        }
        out.push((name, p));
    }
    out
}

// ---------------------------------------------------------------- encoding

/// 把**所有** toml 路径一次性交给 qx_locale::encode_locale_file 编码。
/// 真实签名: encode_locale_file(&[&str], out: &str, domain: &str) -> EncodeResult
///   - 入参是 &[&str] (不是 &[String])
///   - 返回 EncodeResult (不是 Vec<String>, 不可迭代)
/// 落盘结构由库保证为 <out>/<小写locale>/<domain>.locale (normalize_strict 目录转小写),
/// 所以产物路径我们按 wanted 自己拼即可, 无需从返回值里捞清单。
fn encode_selected(all_paths: &[String], out_dir: &Path, wanted: &[String]) -> Vec<String> {
    if wanted.is_empty() {
        return Vec::new();
    }
    let out_str = out_dir
        .to_str()
        .unwrap_or_else(|| panic!("非 UTF-8 输出目录: {}", out_dir.display()));

    // qx-locale 0.2 起只暴露 encode_locale(&[&str] TOML源文本) -> EncodeResult{blobs,...};
    // 旧 encode_locale_file 已不在 API 清单内, 故自行读源 + 编码 + 按 blobs 落盘。
    let mut srcs: Vec<String> = Vec::new();
    for p in all_paths {
        match std::fs::read_to_string(p) {
            Ok(s) => srcs.push(s),
            Err(e) => panic!("读取 locale 源失败 {p}: {e}"),
        }
    }
    let refs: Vec<&str> = srcs.iter().map(|s| s.as_str()).collect();
    let res = qx_locale::encode_locale(&refs).unwrap_or_else(|e| panic!("编码 locale 失败: {e}"));

    // blobs: Vec<LocaleBlob{ locale, mp }> -> <out>/<小写locale>/<domain>.locale
    for blob in &res.blobs {
        let dir = out_dir.join(blob.locale.to_ascii_lowercase());
        if let Err(e) = std::fs::create_dir_all(&dir) {
            panic!("创建 locale 目录失败 {}: {e}", dir.display());
        }
        let f = dir.join(format!("{DOMAIN}.locale"));
        if let Err(e) = std::fs::write(&f, &blob.mp) {
            panic!("写入 {} 失败: {e}", f.display());
        }
    }
    eprintln!(
        "[build.rs] encode ok: {} blob(s) -> {}",
        res.blobs.len(),
        out_str
    );

    // 按 wanted 自己拼产物路径: <out>/<小写locale>/<domain>.locale
    let mut kept = Vec::new();
    for loc in wanted {
        let lc = loc.to_ascii_lowercase();
        let p = out_dir.join(&lc).join(format!("{DOMAIN}.locale"));
        if p.exists() {
            kept.push(p.to_string_lossy().into_owned());
        } else {
            eprintln!(
                "[build.rs] warn: 期望产物不存在 {} (locale={})",
                p.display(),
                loc
            );
        }
    }
    kept
}

// ---------------------------------------------------------------- codegen

fn generate_locales_rs(
    cfg: &Config,
    static_locales: &[String],
    dynamic_locales: &[String],
    outputs_dir: &Path,
) -> String {
    let mut s = String::new();
    s.push_str("// @generated by build.rs — do not edit\n");
    s.push_str(&format!("pub const STATIC_ALL: bool = {};\n", cfg.static_.all));
    s.push_str(&format!(
        "pub const STATIC_FALLBACK: bool = {};\n",
        cfg.static_.fallback
    ));

    s.push_str("pub const FALLBACK_LIST: &[&str] = &[");
    for (i, l) in cfg.fallback_list.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        s.push_str(&format!("{l:?}"));
    }
    s.push_str("];\n");

    s.push_str("pub static STATIC_LOCALES: &[(&str, &str)] = &[\n");
    for loc in static_locales {
        let lc = loc.to_ascii_lowercase();
        let abs = outputs_dir.join(&lc).join(format!("{DOMAIN}.locale"));
        let abs = abs.to_str().expect("非 UTF-8 路径");
        s.push_str(&format!("    ({loc:?}, {abs:?}),\n"));
    }
    s.push_str("];\n");

    s.push_str("pub static DYNAMIC_LOCALES: &[&str] = &[");
    for (i, l) in dynamic_locales.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        s.push_str(&format!("{l:?}"));
    }
    s.push_str("];\n");

    // 每个静态 locale 生成 include_bytes! 分支 (目录名必须小写)
    s.push_str("pub fn static_bytes(name: &str) -> Option<&'static [u8]> {\n");
    s.push_str("    match name {\n");
    for loc in static_locales {
        let lc = loc.to_ascii_lowercase();
        let abs = outputs_dir.join(&lc).join(format!("{DOMAIN}.locale"));
        let abs = abs.to_str().expect("非 UTF-8 路径");
        s.push_str(&format!(
            "        {:?} => Some(include_bytes!({:?})),\n",
            lc, abs
        ));
    }
    s.push_str("        _ => None,\n");
    s.push_str("    }\n");
    s.push_str("}\n");

    s
}

// ---------------------------------------------------------------- build info

/// 生成构建信息常量段, 追加到 generated_locales.rs 末尾。
fn generate_build_info_rs(manifest_dir: &Path) -> String {
    let (rustc_version, rustc_commit, rustc_built_time) = detect_rustc_parts();
    let target = env::var("TARGET").unwrap_or_else(|_| "unknown".to_string());
    let built_time = now_iso8601();
    let (commit, dirty) = detect_git(manifest_dir);

    let mut s = String::new();
    s.push_str("\n// ---- build info (generated by build.rs) ----\n");
    s.push_str(&format!(
        "pub const BUILD_RUSTC_VERSION: &str = {:?};\n",
        rustc_version
    ));
    s.push_str(&format!(
        "pub const BUILD_RUSTC_COMMIT: &str = {:?};\n",
        rustc_commit
    ));
    s.push_str(&format!(
        "pub const BUILD_RUSTC_BUILT_TIME: &str = {:?};\n",
        rustc_built_time
    ));
    s.push_str(&format!("pub const BUILD_TARGET: &str = {:?};\n", target));
    s.push_str(&format!("pub const BUILD_TIME: &str = {:?};\n", built_time));
    s.push_str(&format!("pub const BUILD_COMMIT: &str = {:?};\n", commit));
    s.push_str(&format!("pub const BUILD_DIRTY: bool = {};\n", dirty));
    s
}

fn detect_rustc_parts() -> (String, String, String) {
    let rustc = env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    match rustc_version_output(&rustc) {
        Some(s) if !s.trim().is_empty() => parse_rustc_version(&s),
        _ => (
            "unknown".to_string(),
            "unknown".to_string(),
            "unknown".to_string(),
        ),
    }
}

fn rustc_version_output(prog: &str) -> Option<String> {
    use std::process::Command;
    Command::new(prog)
        .arg("--version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn parse_rustc_version(full: &str) -> (String, String, String) {
    let s = full.trim();
    let body = s.strip_prefix("rustc ").unwrap_or(s);
    let version = body.split(" (").next().unwrap_or(body).trim().to_string();
    let version = if version.is_empty() {
        "unknown".to_string()
    } else {
        version
    };
    let (commit, built_time) = if let Some(start) = s.find('(') {
        let inner = s[start + 1..].trim();
        let inner = inner.trim_end_matches(')').trim();
        let mut parts = inner.split_whitespace();
        let c = parts.next().unwrap_or("unknown").to_string();
        let d = parts.next().unwrap_or("unknown").to_string();
        (c, d)
    } else {
        ("unknown".to_string(), "unknown".to_string())
    };
    (
        version,
        if commit.is_empty() {
            "unknown".to_string()
        } else {
            commit
        },
        if built_time.is_empty() {
            "unknown".to_string()
        } else {
            built_time
        },
    )
}

fn detect_git(manifest_dir: &Path) -> (String, bool) {
    use std::process::Command;
    let in_repo = Command::new("git")
        .args(["rev-parse", "--is-inside-work-tree"])
        .current_dir(manifest_dir)
        .output();
    match in_repo {
        Ok(out) if out.status.success() && String::from_utf8_lossy(&out.stdout).trim() == "true" => {
        }
        _ => return ("unknown".to_string(), false),
    }
    let commit = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .current_dir(manifest_dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(manifest_dir)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| !String::from_utf8_lossy(&o.stdout).trim().is_empty())
        .unwrap_or(false);
    (commit, dirty)
}

fn now_iso8601() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => format_unix_utc(d.as_secs()),
        Err(_) => "unknown".to_string(),
    }
}

fn format_unix_utc(secs: u64) -> String {
    let days = secs / 86400;
    let rem = secs % 86400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;

    let mut y: i64 = 1970;
    let mut d = days as i64;
    loop {
        let len = if is_leap(y) { 366 } else { 365 };
        if d < len {
            break;
        }
        d -= len;
        y += 1;
    }
    let month_lens: [i64; 12] = if is_leap(y) {
        [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut mo = 0usize;
    let mut day = d;
    for (i, &ml) in month_lens.iter().enumerate() {
        if day < ml {
            mo = i;
            break;
        }
        day -= ml;
    }
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        mo + 1,
        day + 1,
        hh,
        mm,
        ss
    )
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}
