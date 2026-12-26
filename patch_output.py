import re, io

p = "src/output.rs"
s = open(p, encoding="utf-8").read()

reps = [
    # render_error
    ('self.red("error")', 'self.red(&crate::i18n::t("out.error"))'),
    ('self.dim("code")', 'self.dim(&crate::i18n::t("out.code"))'),
    ('unwrap_or("unknown error")', 'unwrap_or(&crate::i18n::t("out.unknown_error"))'),
    # invite
    ('self.green("invite")', 'self.green(&crate::i18n::t("out.invite"))'),
    ('self.dim("expires_at")', 'self.dim(&crate::i18n::t("out.field.expires_at"))'),
    ('self.dim("platform_uid")', 'self.dim(&crate::i18n::t("out.field.platform_uid"))'),
    # currency table
    ('self.dim("(no currencies)")', 'self.dim(&crate::i18n::t("out.no_currencies"))'),
    ('"ID", "SYM", "DECIMALS", "SUPPLY", "CREATED"',
     'crate::i18n::t("out.col.id"), crate::i18n::t("out.col.sym"), crate::i18n::t("out.col.decimals"), crate::i18n::t("out.col.supply"), crate::i18n::t("out.col.created")'),
    ('"(main currency marked with *: {})"', 'format!("{}{}", crate::i18n::t("out.main_mark_hint"), ": {}")'),
    ('main.unwrap_or("(none)")', 'main.unwrap_or(&crate::i18n::t("out.none"))'),
    # wallet table
    ('self.dim("(no wallets)")', 'self.dim(&crate::i18n::t("out.no_wallets"))'),
    ('"WALLET_ID", "PLATFORM_UID", "DEFAULT", "CREATED"',
     'crate::i18n::t("out.col.wallet_id"), crate::i18n::t("out.col.platform_uid"), crate::i18n::t("out.col.default"), crate::i18n::t("out.col.created")'),
    ('if is_def { "yes" } else { "" }', 'if is_def { crate::i18n::t("out.yes") } else { String::new() }'),
    ('"(default marked with *: {})"', 'format!("{}{}", crate::i18n::t("out.default_mark_hint"), ": {}")'),
    ('default_id.unwrap_or("(none)")', 'default_id.unwrap_or(&crate::i18n::t("out.none"))'),
    # membership
    ('self.green("wallet")', 'self.green(&crate::i18n::t("out.field.wallet"))'),
    ('self.dim("is_default")', 'self.dim(&crate::i18n::t("out.field.is_default"))'),
    ('self.dim("created_at")', 'self.dim(&crate::i18n::t("out.field.created_at"))'),
    ('if is_def { "yes" } else { "no" }', 'if is_def { crate::i18n::t("out.yes") } else { crate::i18n::t("out.no") }'),
    # empty
    ('self.dim("(empty)")', 'self.dim(&crate::i18n::t("out.empty"))'),
    # null
    ('self.dim("null")', 'self.dim(&crate::i18n::t("out.null"))'),
]

for a, b in reps:
    if a not in s:
        print("!! 未找到:", a)
    s = s.count(a) and s.replace(a, b)

open(p, "w", encoding="utf-8").write(s)
print("done")
# 复核残留的引号字面量（排除 format 串、颜色码、JSON 字段名）
left = [m for m in re.findall(r'"[^"\n]*"', s)
        if not m.startswith('"\\x1b') and m not in ('"error"','"result"','"code"','"data"','"message"')]
print("剩余字面量样例:", left[:40])
