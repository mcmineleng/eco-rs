# eco-rs Makefile
# 约定: 默认 release 构建; 所有命令关闭回显 (@ 前缀)。
# 语言产物结构 (qx-locale 规范, 不可拍平):
#   <root>/<语言>/<域>.locale      例: i18n_outputs/zh_CN/qxeco.locale
# 静态/动态不区分目录, 统一 <语言>/<域>.locale; 静态=编译进二进制, 动态=不嵌入。
#
# 可用变量:
#   CARGO_ARG  追加在 cargo 子命令之后的额外参数
#              例: make build CARGO_ARG="--features foo --target x86_64-unknown-linux-gnu"
#                  make cargo CARGO_ARG="build --release"
#   LOCALE_SRC i18n 产物根目录 (默认 i18n_outputs, 对应 Cargo.toml metadata.outputs)
#   LOCALE_DST 搬运目标目录   (默认 test_data/locale, 结构同为 <语言>/<域>.locale)

CARGO      ?= cargo
PROFILE_FLAG := --release
LOCALE_SRC   ?= i18n_outputs
LOCALE_DST   ?= test_data/locale
DOMAIN       ?= qxeco

.PHONY: build debug cargo run debug-run test clean fmt clippy check doc \
        mvlocale mvlocale-clean build-locale help

## 默认目标: release 构建
build:
	@$(CARGO) build $(PROFILE_FLAG) $(CARGO_ARG)

## debug 构建 (不带 --release)
debug:
	@$(CARGO) build $(CARGO_ARG)

## 直通 cargo: make cargo CARGO_ARG="build --release"
cargo:
	@$(CARGO) $(CARGO_ARG)

## 运行 (release)
run:
	@$(CARGO) run $(PROFILE_FLAG) $(CARGO_ARG)

## 运行 (debug, 不带 --release, 编译快/带调试符号)
debug-run:
	@$(CARGO) run $(CARGO_ARG)

## 测试
test:
	@$(CARGO) test $(PROFILE_FLAG) $(CARGO_ARG)

## 仅检查 (cargo check), release
check:
	@$(CARGO) check $(PROFILE_FLAG) $(CARGO_ARG)

## 格式化
fmt:
	@$(CARGO) fmt

## clippy 静态检查
clippy:
	@$(CARGO) clippy $(PROFILE_FLAG) $(CARGO_ARG)

## 生成文档
doc:
	@$(CARGO) doc $(PROFILE_FLAG) $(CARGO_ARG)

## 只跑 build.rs 的 i18n 编码 (触发一次编译即可生成 i18n_outputs/)
build-locale:
	@$(CARGO) build $(PROFILE_FLAG) $(CARGO_ARG)

## 搬运: 递归把 LOCALE_SRC 下所有 <语言>/<域>.locale 原结构拷到 LOCALE_DST
## ★不拍平★: 保持 qx-locale 规范的 <语言>/<域>.locale 目录结构
##   i18n_outputs/zh_CN/qxeco.locale -> test_data/locale/zh_CN/qxeco.locale
## 只搬 *.locale 文件, 忽略 generated_locales.rs 等非产物; 目录层级原样保留。
mvlocale:
	@echo "==> 搬运 locale 产物(保留结构): $(LOCALE_SRC) -> $(LOCALE_DST)"
	@mkdir -p $(LOCALE_DST)
	@if [ ! -d "$(LOCALE_SRC)" ] ; then \
		echo "    ! $(LOCALE_SRC) 不存在, 先 make build 生成" ; \
		exit 1 ; \
	fi
	@# 用 find 递归找 *.locale, --parents 保留相对目录结构拷过去
	@cnt=0 ; \
	while IFS= read -r f ; do \
		rel=$${f#$(LOCALE_SRC)/} ; \
		mkdir -p "$(LOCALE_DST)/$$(dirname "$$rel")" ; \
		cp -f "$$f" "$(LOCALE_DST)/$$rel" ; \
		echo "    $$rel" ; \
		cnt=$$((cnt+1)) ; \
	done < <(find $(LOCALE_SRC) -type f -name '*.locale' | sort) ; \
	echo "==> 完成, 共 $$cnt 个 .locale"
	@echo "==> $(LOCALE_DST) 结构:"
	@find $(LOCALE_DST) -type f -name '*.locale' | sort | sed 's/^/    /' || true

## 清空搬运目标目录
mvlocale-clean:
	@echo "==> 清理 $(LOCALE_DST)"
	@rm -rf $(LOCALE_DST)

## 清理 cargo 产物 + i18n 产物 + 搬运目录
clean:
	@$(CARGO) clean
	@rm -rf $(LOCALE_SRC)
	@rm -rf $(LOCALE_DST)
	@echo "==> cleaned (target / $(LOCALE_SRC) / $(LOCALE_DST))"

## 帮助
help:
	@echo "eco-rs Makefile"
	@echo "  make build [CARGO_ARG=...]   默认 release 构建"
	@echo "  make debug [CARGO_ARG=...]   debug 构建"
	@echo "  make cargo CARGO_ARG=\"...\"  直通 cargo (如 CARGO_ARG=\"build --release\")"
	@echo "  make run          release 运行"
	@echo "  make debug-run    debug 运行 (不带 --release)"
	@echo "  make test/check/fmt/clippy/doc"
	@echo "  make build-locale            触发 build.rs 生成 i18n_outputs/"
	@echo "  make mvlocale                递归搬运 *.locale -> test_data/locale, 保留 <语言>/<域>.locale 结构(不拍平)"
	@echo "  make mvlocale-clean          仅清 test_data/locale"
	@echo "  make clean                   cargo clean + 清 i18n_outputs + test_data/locale"
	@echo "  make help                    本帮助"
	@echo "变量: LOCALE_SRC=$(LOCALE_SRC) LOCALE_DST=$(LOCALE_DST) DOMAIN=$(DOMAIN) CARGO=$(CARGO)"
