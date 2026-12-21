# qxeco 框架文案 (qx-locale, domain = `qxeco`)

## 约定

- 一个语言一份 `xx_XX.toml`，**不要**往一个大 messages.toml 里堆（格式支持但不推荐）。
- **只内置 C 一份**：C/POSIX 文案硬编码在 `src/i18n.rs` 的 `C_BUILTIN`，随二进制走，永远可用。
- **其余语言全部动态读取**：程序启动时 `set_locale_dir("<cwd>/locale")`，运行期从
  `<cwd>/locale/<lang>.locale` 读。**程序不手动 load**，用户安装时自己把编译好的 `.locale`
  放进 `<cwd>/locale`。
- 货币名称/描述的 i18n **不走这里**，仍用 DB 里的 `display_names` / `description`。

## 运行期目录

```
<cwd>/locale/            # 程序读这里(set_locale_dir)
  ├── en_US.locale       # 用户自行放置(编译产物)
  ├── zh_CN.locale
  └── ...
```

缺少某个 `.locale` 不会崩：取串失败会回退到内置 C 英文。

## 如何编译 .locale

本目录的 `*.toml` 是“源”。用 qx-locale 的编码 API（一次一个 domain）编译，例如写个一次性
`build.rs` / 小工具：

```rust
use qx_locale::encode_locale_file;
// 每个语言一份源; domain 统一为 qxeco
encode_locale_file(&["locale-src/en.toml"], "out", "qxeco")?;
encode_locale_file(&["locale-src/zh_CN.toml"], "out", "qxeco")?;
// 产出 out/en/qxeco.locale、out/zh_CN/qxeco.locale 等, 重命名/拷贝到 <cwd>/locale/
```

## 当前语言

- `en.toml` —— 通用英文（英美合并，技术术语无实质差异，不再区分 en_US/en_GB）
- `ru.toml` —— 通用俄文（不区分地区子标签）
- `ja_JP.toml` —— 日本語
- `fr_FR.toml` —— Français
- `es_ES.toml` —— Español
- `ar_SA.toml` —— العربية
- `zh_CN.toml` —— 简体中文
- `zh_TW.toml` —— 繁體中文（台灣用語：伺服器/設定/引數/背景/子命令）
- `zh_HK.toml` —— 繁體中文（香港用語：伺服器/配置/參數/後台/子指令）

> 说明：en / ru 用通用标签；系统在 `en_US`、`en_GB`、`ru_RU` 等地区变体时，靠 qx-locale 的回退链落到通用 `en` / `ru`。
> zh_TW 与 zh_HK 虽同为繁体，用词习惯不同，故各自独立成文件。

或按你 qx-locale 0.2 的实际 CLI/编码流程产出 `.locale`，再放进 `<cwd>/locale/`。

## 增加一种语言

1. 复制 `en.toml` 为 `xx_XX.toml`（或通用 `xx.toml`），翻译各条值（key 保持不变）。
2. 编译成 `.locale`，放到 `<cwd>/locale/xx_XX.locale`。
3. 需要回退别名时在 toml 里加 `[alias]`（编码期展开为实体拷贝）。

## key 命名

点分小写，`模块.语义`：如 `err.missing_arg`、`server.started_bg`、`ctl.missing_subcommand`。
新增词条时，**同步**加到 `src/i18n.rs` 的 `C_BUILTIN`（英文兜底）与各 `xx_XX.toml`。
