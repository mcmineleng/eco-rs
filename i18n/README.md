# qxeco 框架文案 (qx-locale, domain = `qxeco`)

## 约定

- 一个语言一份 `xx_XX.toml`，**不要**往一个大 messages.toml 里堆（格式支持但不推荐）。
- **只内置 C 一份**：C/POSIX 文案硬编码在 `src/i18n.rs` 的 `C_BUILTIN`，随二进制走，永远可用。
- **其余语言**：源在 `i18n/*.toml`，由 `build.rs` 编译成 `.locale`（见下）。运行期程序从
  `<cwd>/locale/<lang>.locale` 读（`set_locale_dir`）。
- 货币名称/描述的 i18n **不走这里**，仍用 DB 里的 `display_names` / `description`。

## 目录布局

```
i18n/                     # 源 (build.rs 的 inputs, 见 Cargo.toml [package.metadata.qxeco.i18n])
  ├── en.toml
  ├── zh_CN.toml
  └── ...                 # 一语言一份 <locale>.toml
i18n_outputs/             # build.rs 产物 (默认 outputs, 已被 .gitignore)
  ├── <locale>/qxeco.locale          # 静态语言 (供 include_bytes!)
  ├── dynamic/<locale>/qxeco.locale  # 动态语言 (给安装脚本)
  └── generated_locales.rs           # 供 main.rs include!

<cwd>/locale/             # 运行期程序读这里 (set_locale_dir)
  ├── en.locale
  ├── zh_CN.locale
  └── ...
```

## 如何编译 .locale

`build.rs` 会在 `cargo build` 时自动跑：
- 收集 `i18n/` 下**所有** `.toml` 路径，一次性交给 `qx_locale::encode_locale_file(paths, out, "qxeco")`。
- 按 `[package.metadata.qxeco.i18n]` 划分静态/动态：
  - `static.all = true`（默认）→ 全部静态，产物在 `i18n_outputs/<locale>/qxeco.locale`。
  - `static.all = false` → 用 `fallback_list` / `static.locale.<LOCALE>` 决定谁静态、谁动态；
    动态语言产物在 `i18n_outputs/dynamic/<locale>/qxeco.locale`。
- 生成 `i18n_outputs/generated_locales.rs`（含 `STATIC_LOCALES` / `DYNAMIC_LOCALES` /
  `static_bytes()` 及构建信息常量）。

> 运行期读取的是 `<cwd>/locale/<lang>.locale`（扁平命名）。把编译出的
> `i18n_outputs/.../qxeco.locale` 重命名拷贝到 `<cwd>/locale/<lang>.locale` 即可被程序加载。
> 缺少某个 `.locale` 不会崩：取串失败会回退到内置 C 英文。

## 当前语言

- `en` —— 通用英文（英美合并，技术术语无实质差异，不再区分 en_US/en_GB）
- `ru` —— 通用俄文（不区分地区子标签）
- `de` —— 通用德文
- `ja_JP` —— 日本語
- `fr_FR` —— Français
- `es_ES` —— Español
- `ar_SA` —— العربية
- `pt_MO` —— 澳門葡萄牙語（歐洲葡語基底）
- `zh_CN` —— 简体中文
- `zh_TW` —— 繁體中文（台灣用語：伺服器/設定/引數/背景/子命令）
- `zh_HK` —— 繁體中文（香港用語：伺服器/配置/參數/後台/子指令）
- `zh_MO` —— 繁體中文（澳門用語）
- `lzh` —— 文言（彩蛋，不自动启用，需手动指定）

> 说明：en / ru / de 用通用标签；系统在 `en_US`、`ru_RU` 等地区变体时，靠 qx-locale 的回退链落到通用标签。
> zh_TW / zh_HK / zh_MO 虽同为繁体，用词习惯不同，故各自独立成文件。

## 增加一种语言

1. 在 `i18n/` 下复制 `en.toml` 为 `<locale>.toml`，翻译各条值（key 保持不变）。
2. `cargo build` 触发 `build.rs` 编译出 `.locale`，把它放到 `<cwd>/locale/<locale>.locale`。
3. 需要回退别名时在 toml 里加 `[alias]`（编码期展开为实体拷贝）。

## key 命名

点分小写，`模块.语义`：如 `err.missing_arg`、`server.started_bg`、`ctl.missing_subcommand`。
新增词条时，**同步**加到 `src/i18n.rs` 的 `C_BUILTIN`（英文兜底）与各 `i18n/*.toml`。
