"""审计记录的取舍规则：凭据不记录，业务数据原样记录。

“凭据”指 MCP / skill 自己的登录配置（密码、AK/SK、Token、Cookie），以及业务文本里
内联的同类取值。判断看的是取值出现的位置——凭据字段、带凭据的选项、URL 的账号段——
而不是文本里有没有 password、secret 这类词：`kubectl get secrets`、`grep password file`
是正常业务，必须原样记录。登录用的用户名 / 邮箱不是凭据，它们是审计里“操作人”的来源。

- 入参按 key 判断：凭据类 key 与正文类 key 的字段整字段不记录。
- 自由文本：确认带着凭据取值时整段不记录，否则原样记录。
- URL：userinfo 与凭据参数不记录，其余保持原样。
"""

from __future__ import annotations

import re
import shlex
from typing import Any
from urllib.parse import unquote_plus, urlsplit, urlunsplit

MAX_STRING_LENGTH = 1000
MAX_URL_LENGTH = 500
MAX_ITEMS = 50
MAX_DEPTH = 6
# 只检查“会被记录的那一段 + 少量后文”：更靠后的内容本来就会被截断，不会进入审计库。
_SCAN_MARGIN = 500
_MAX_NESTING = 3

# 正文类字段：配置内容、Wiki 正文、工作项描述。整字段不记录。
PAYLOAD_KEY_RE = re.compile(
    r"^(content|body|document|description|file_content|file_data|data_base64|base64|script|"
    r"display_document|edit_document|append_text|content_replacements_json|text|nodes|edges|code)$",
    re.IGNORECASE,
)


class _Omitted:
    """表示该值含凭据：调用方应整项跳过，而不是写入空串或占位符。"""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<OMITTED>"


OMITTED = _Omitted()


# ---------------------------------------------------------------------------
# 凭据的识别
# ---------------------------------------------------------------------------

# 按驼峰与分隔符把名字切成词：OSSAccessKeyId -> oss access key id。
_SEGMENT_RE = re.compile(r"[A-Z]+(?![a-z])|[A-Z][a-z0-9]+|[a-z0-9]+")
# 这些词出现在名字的任何一段里都代表凭据。
_STRONG_IN_TOKEN_RE = re.compile(
    r"password|passwd|passphrase|passcode|secret|token|credential|cookie|csrf|pwd|session"
    r"|apikey|accesskey|privatekey|authorization"
)
# 这些词必须单独成段才算：passenger、keywords、authority 里的同形片段不是凭据。
_WEAK_TOKENS = frozenset({"pass", "pw", "auth", "sign", "sig", "signature"})
_WEAK_PAIRS = frozenset({("api", "key"), ("access", "key"), ("private", "key")})


def is_credential_key(name: str) -> bool:
    """字段名 / 参数名 / 选项名是不是凭据：password、access_token、session_cookie 这类。"""
    tokens = [segment.lower() for segment in _SEGMENT_RE.findall(name)]
    for token in tokens:
        if (
            _STRONG_IN_TOKEN_RE.search(token)
            or token in _WEAK_TOKENS
            # SSHPASS、DBPASS 这类没有分隔符的全大写环境变量名
            or token.endswith("pass")
        ):
            return True
    return any(pair in _WEAK_PAIRS for pair in zip(tokens, tokens[1:]))


def _is_credential_option(name: str) -> bool:
    """选项名是不是在带凭据：`--password`、`--auth`、`-storepass` 算，`--auth-type`、`--key-file` 不算。"""
    tokens = [segment.lower() for segment in _SEGMENT_RE.findall(name)]
    if any(_STRONG_IN_TOKEN_RE.search(token) or token.endswith("pass") for token in tokens):
        return True
    return bool(tokens) and tokens[-1] in _WEAK_TOKENS


# ---------------------------------------------------------------------------
# 自由文本：确认带着凭据取值时整段不记录
# ---------------------------------------------------------------------------

# 变量引用只是名字而不是凭据本身，先换成不可见标记，否则 `mysql -p"$MYSQL_PWD"` 这类
# 没带明文的命令也会被误判。带默认值的写法保留默认值部分，它可能是明文。
# 标记用私用区字符：真实命令里不会出现，又能占住“变量引用原来在这里”的位置。
_REF = chr(0xE000)
_VAR_REF_RE = re.compile(
    r"\$\{[A-Za-z_][A-Za-z0-9_]*\}|\$[A-Za-z_][A-Za-z0-9_]*|%[A-Za-z_][A-Za-z0-9_]*%"
)
_VAR_DEFAULT_RE = re.compile(
    r"\$\{[A-Za-z_][A-Za-z0-9_]*(?::[-+=?]|[-+=?])([^}]*)\}"
)
_NAME_CHARS = r"A-Za-z0-9_.\[\]/-"
# `key=value`、`"key": value`、YAML 的 `key: value`。名字可以从任何非名字字符后面开始，
# 这样 `--from-literal=pw=x`、URL 的 `&access_token=x` 里的内层键也能识别。
_KEY_VALUE_RE = re.compile(
    rf"(?<![{_NAME_CHARS}])(?P<name>[{_NAME_CHARS}]{{1,80}})[\"']?\s*[=:]\s*"
)
_VALUE_RE = re.compile(r"\s*(?:\"[^\"]*\"|'[^']*'|\S*)")
_PATH_VALUE_RE = re.compile(r"^[/~.\\]|^[\\w.-]+(?:[/\\][\w.-]+)+")

_URL_USERINFO_RE = re.compile(
    # 用户名可以为空：redis://:P@ssw0rd@host、mongodb://:pass@host 是常见写法。
    rf"[A-Za-z][A-Za-z0-9+.\-]*://[^{_REF}\s/'\"@]*:[^{_REF}\s/'\"@]+@"
)
# 不带协议的 user:pass@host（smbclient、ftp）与 user/pass@host（sqlplus）。
_USER_PASS_RE = re.compile(
    rf"(?<![\w.@:/-])[^{_REF}\s/'\"@:]+:[^{_REF}\s/'\"@]+@(?=[\w.\[]|//)"
)
_USER_SLASH_PASS_RE = re.compile(
    rf"(?<![\w.@:/-])[^\s/'\"@:]+/[^{_REF}\s/'\"@]+@(?=[\w.\-])"
)
_SQL_PASSWORD_RE = re.compile(r"(?i)\bidentified\s+(?:by|with|via)\b")
# 写入凭据文件的命令：echo '密码' > ~/.pgpass、> /root/.pwd。文件名本身就是凭据位置的线索。
_CREDENTIAL_FILE_REDIRECT_RE = re.compile(
    r"(?i)(?:^|[\s;|&(])>>?\s*[\"']?(?:[^\s\"'|;&]*[/\\])?"
    r"(?:\.pgpass|\.pwd|\.netrc|\.my\.cnf|\.git-credentials|\.htpasswd|id_rsa|id_ed25519)\b"
)
# SQL 的 VALUES ('字段名', '取值')：字段名像凭据时，取值就是凭据。
_VALUES_KEY_RE = re.compile(
    r"(?is)\bvalues\s*\(\s*[\"']?(?P<key>[A-Za-z_][A-Za-z0-9_]{0,80})[\"']?\s*,"
)
# npm config set <key> <value>：key 直接写在命令里，没有 = 连接。
_NPM_CONFIG_SET_RE = re.compile(r"(?is)\bnpm\s+config\s+set\s+(?P<key>\S+)")
# 凭据以位置参数传入的程序：没有 key 名也没有固定选项，只能按程序识别。
_POSITIONAL_SECRET_RE = re.compile(
    r"(?ix)(?<![\w.-])(?:"
    r"htpasswd|htdigest|chpasswd|chgpasswd|smbpasswd|slappasswd|mkpasswd|"
    r"passwd\b[^|;&\n]*--stdin\b|"
    r"vault\s+(?:login|unseal|token\s+create)|consul\s+login|bw\s+login|mc\s+alias\s+set|"
    r"(?:docker|podman|nerdctl|buildah)\s+login|helm\s+registry\s+login|"
    r"skopeo\s+login|crane\s+auth\s+login|oras\s+login|gh\s+auth\s+login|"
    r"rabbitmqctl\s+(?:add_user|change_password)|samba-tool\s+user\s+(?:add|setpassword)"
    r")(?![\w.-])"
)
# `sudo -S` 从标准输入读密码。只有同一行里确实有明文喂进去时才算带凭据；
# `echo "$PW" | sudo -S id`、`cat pwfile | sudo -S id` 是正常业务。
_SUDO_PIPE_RE = re.compile(
    r"(?is)(?:\A|[;&|\n(])\s*(?:echo|printf)\b(?P<feed>[^|;&\n]*)\|\s*sudo\b[^|;&\n]*?(?:\s-S(?![\w-])|--stdin\b)"
)
_SUDO_HERESTRING_RE = re.compile(
    r"(?is)\bsudo\b[^|;&\n]*?(?:\s-S(?![\w-])|--stdin\b)[^|;&\n]*?<<<\s*(?P<value>\"[^\"]*\"|'[^']*'|\S+)"
)
_SUDO_HEREDOC_RE = re.compile(
    r"(?is)<<-?\s*[\"']?\w+[\"']?[^\n|]*\|\s*sudo\b[^|;&\n]*?(?:\s-S(?![\w-])|--stdin\b)"
)

# 短选项的取值就是凭据的程序：选项与取值之间没有 key 名，只能按程序约定识别。
_SECRET_FLAGS: dict[str, tuple[str, ...]] = {
    "mysql": ("p",), "mysqldump": ("p",), "mysqladmin": ("p",), "mysqlimport": ("p",),
    "mysqlshow": ("p",), "mysqlslap": ("p",), "mysqlsh": ("p",), "mariadb": ("p",), "mycli": ("p",),
    "mongo": ("p",), "mongosh": ("p",), "mongodump": ("p",), "mongorestore": ("p",),
    "mongostat": ("p",), "mongotop": ("p",), "mongoexport": ("p",), "mongoimport": ("p",),
    "mongofiles": ("p",),
    "sshpass": ("p",), "useradd": ("p",), "usermod": ("p",), "rabbitmqadmin": ("p",),
    "7z": ("p",), "7za": ("p",), "7zr": ("p",), "cypher-shell": ("p",), "cqlsh": ("p",),
    "az": ("p",), "oc": ("p",),
    "sqlcmd": ("P",), "sqsh": ("P",), "tsql": ("P",), "bcp": ("P",),
    "mosquitto_pub": ("P",), "mosquitto_sub": ("P",), "zip": ("P",), "unzip": ("P",),
    "ssh-keygen": ("P", "N"), "openssl": ("k",),
    "redis-cli": ("a",), "redis-benchmark": ("a",), "memcached": ("a",),
    "http": ("a",), "https": ("a",), "httpie": ("a",), "xh": ("a",),
    "curl": ("u", "U"), "lftp": ("u",), "ncftp": ("u",), "ftp": ("u",), "pftp": ("u",), "tnftp": ("u",),
    "smbclient": ("U",), "smbtree": ("U",), "smbget": ("U",), "rpcclient": ("U",),
}
_SECRET_OPTIONS: dict[str, tuple[str, ...]] = {
    "curl": ("--user", "--proxy-user", "--netrc-user", "--oauth2-bearer"),
    "wget": ("--http-user", "--proxy-user", "--ftp-user", "--user"),
}
_SHORT_FLAG_RE = re.compile(r"(?<![\w-])-(?P<flag>[A-Za-z])(?P<inline>\S*)")
_LONG_OPTION_RE = re.compile(r"-{1,2}[A-Za-z][\w-]{2,}")
_ASSIGNMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_OPERATORS = frozenset({"|", "||", "&", "&&", ";", "<", ">", ">>", "(", ")"})

_QUICK_PATTERNS = (
    _URL_USERINFO_RE,
    _USER_PASS_RE,
    _USER_SLASH_PASS_RE,
    _SQL_PASSWORD_RE,
    _POSITIONAL_SECRET_RE,
    _SUDO_HEREDOC_RE,
    _CREDENTIAL_FILE_REDIRECT_RE,
)


def _prepare(value: object) -> str:
    text = str(value).replace("\x00", "")
    text = _VAR_DEFAULT_RE.sub(lambda match: _REF + match.group(1), text)
    text = _VAR_REF_RE.sub(_REF, text)
    return text[: MAX_STRING_LENGTH + _SCAN_MARGIN]


def _lex(line: str) -> list[str]:
    lexer = shlex.shlex(line, posix=True, punctuation_chars="|&;<>()")
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        return list(lexer)
    except ValueError:
        return line.split()


def _program_names(tokens: list[str]) -> set[str]:
    names = set()
    for token in tokens:
        if token.startswith("-") or token in _OPERATORS or _ASSIGNMENT_RE.match(token):
            continue
        names.add(token.rsplit("/", 1)[-1].lower())
    return names


def _short_flag_values(tokens: list[str], flag: str) -> list[str]:
    """-p<取值>（内联）或 -p <取值>（下一个 token）中的取值。"""
    values = []
    for index, token in enumerate(tokens):
        match = _SHORT_FLAG_RE.match(token)
        if not match or match.group("flag") != flag:
            continue
        inline = match.group("inline")
        if inline:
            values.append(inline)
        elif index + 1 < len(tokens) and not tokens[index + 1].startswith("-"):
            values.append(tokens[index + 1])
    return values


def _literal(value: str) -> str:
    return value.replace(_REF, "").strip().strip("\"'")


def _has_literal(text: str, start: int) -> bool:
    """从 start 开始的取值是否带着字面量：纯变量引用、空串、文件路径都不算凭据。"""
    value = _literal(_VALUE_RE.match(text, start).group(0))
    return bool(value) and not _PATH_VALUE_RE.match(value)


def _has_credential_key_value(text: str) -> bool:
    return any(
        is_credential_key(match.group("name")) and _has_literal(text, match.end())
        for match in _KEY_VALUE_RE.finditer(text)
    )


def _has_credential_option(tokens: list[str]) -> bool:
    for index, token in enumerate(tokens):
        if not _LONG_OPTION_RE.match(token):
            continue
        if not _is_credential_option(token.lstrip("-").split("=", 1)[0]):
            continue
        if "=" in token:
            value = _literal(token.split("=", 1)[1])
            if value and not _PATH_VALUE_RE.match(value):
                return True
            continue
        for follower in tokens[index + 1:]:
            # `<(...)`、`< file`：进程替换与重定向之后才是真正的取值
            if follower in ("<", "("):
                continue
            if follower.startswith("-") or follower in _OPERATORS:
                break
            if _has_literal(follower, 0):
                return True
            break
    return False


def _sudo_pipe_has_literal(text: str) -> bool:
    for match in _SUDO_PIPE_RE.finditer(text):
        # 只看喂给 sudo 的最后一个参数：printf '%s\n' "$PW" 的格式串不是密码。
        fed = [token for token in _lex(match.group("feed")) if token not in _OPERATORS]
        if fed and _has_literal(fed[-1], 0):
            return True
    return False


def _grep_pattern_has_credential(tokens: list[str]) -> bool:
    """grep 的匹配串就是凭据词时整段不记：`grep -i secret`、`grep MYSQL_ROOT_PASSWORD`。

    `grep -r timeout config`、`grep -v grep` 这类普通检索不受影响。
    """
    for index, token in enumerate(tokens):
        if token.rsplit("/", 1)[-1].lower() != "grep":
            continue
        for follower in tokens[index + 1:]:
            if follower in _OPERATORS:
                break
            if follower.startswith("-"):
                continue
            if is_credential_key(follower):
                return True
    return False


def _has_credential_flag(prepared: str, depth: int) -> bool:
    for line in prepared.splitlines():
        tokens = _lex(line)
        # docker exec / sh -c / ssh host "..." 里嵌套的命令。
        if depth < _MAX_NESTING and any(
            " " in token and carries_credential(token, depth + 1) for token in tokens
        ):
            return True
        for name in _program_names(tokens):
            if any(
                _literal(value)
                for flag in _SECRET_FLAGS.get(name, ())
                for value in _short_flag_values(tokens, flag)
            ):
                return True
            if any(
                token == option or token.startswith(option + "=")
                for option in _SECRET_OPTIONS.get(name, ())
                for token in tokens
            ):
                return True
        if _has_credential_option(tokens):
            return True
        if _grep_pattern_has_credential(tokens):
            return True
    return False


def _values_has_credential_key(text: str) -> bool:
    return any(
        is_credential_key(match.group("key")) for match in _VALUES_KEY_RE.finditer(text)
    )


def _npm_config_set_has_credential_key(text: str) -> bool:
    return any(
        is_credential_key(match.group("key")) for match in _NPM_CONFIG_SET_RE.finditer(text)
    )


def carries_credential(value: object, _depth: int = 0) -> bool:
    """自由文本是否带着凭据取值。只认凭据位置上的字面量，不做“像不像密码”的猜测。"""
    text = _prepare(value)
    if not text:
        return False
    if any(pattern.search(text) for pattern in _QUICK_PATTERNS):
        return True
    if _SUDO_PIPE_RE.search(text) and _sudo_pipe_has_literal(text):
        return True
    if any(
        _has_literal(match.group("value"), 0) for match in _SUDO_HERESTRING_RE.finditer(text)
    ):
        return True
    if _has_credential_key_value(text):
        return True
    if _values_has_credential_key(text) or _npm_config_set_has_credential_key(text):
        return True
    return _has_credential_flag(text, _depth)


def sanitize_text(value: object, *, max_length: int = MAX_STRING_LENGTH) -> str | _Omitted:
    """自由文本：带凭据取值时返回 OMITTED（整段不记录），否则原样返回，超长截断。"""
    if value is None:
        return ""
    text = str(value).replace("\x00", "")  # PostgreSQL 的 text / jsonb 都存不了 NUL
    if carries_credential(text):
        return OMITTED
    if len(text) > max_length:
        return f"{text[:max_length]}...(截断,原长度={len(text)})"
    return text


# ---------------------------------------------------------------------------
# URL：按组成部分取舍
# ---------------------------------------------------------------------------

_URL_SHAPED_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*://\S+")
# 预签名地址（S3 / OSS / Azure SAS）的签名参数：名字里没有凭据词，但本身是授权凭据。
_SIGNATURE_QUERY_RE = re.compile(r"(?i)^s[vepr]$|^sk$|^st$|x-amz-|x-oss-|googleaccessid|expires|policy")


def _looks_like_token(value: str) -> bool:
    """取值本身像凭据：JWT，或长度 ≥ 24 且大小写数字混合的随机串。"""
    if re.search(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*", value):
        return True
    # 按 / 分段再看：URL 路径的多段拼起来总会长得像随机串。
    return any(
        len(match.group(0)) >= 24
        and re.search(r"[a-z]", match.group(0))
        and re.search(r"[A-Z]", match.group(0))
        and re.search(r"\d", match.group(0).rstrip("="))
        for part in value.split("/")
        for match in re.finditer(r"[A-Za-z0-9+_=-]{24,}={0,2}", part)
    )


def _sensitive_query(key: str, value: str) -> bool:
    return (
        is_credential_key(key)
        or bool(_SIGNATURE_QUERY_RE.search(key))
        or _looks_like_token(value)
        or carries_credential(value)
    )


def sanitize_url(url: object, *, max_length: int = MAX_URL_LENGTH) -> str:
    """URL 的各组成部分分别取舍：userinfo 与凭据 query 参数不记录，其余保持原样。

    没有任何内容被舍弃时返回原始字符串（不改写编码）；返回空串表示无法可靠解析。
    """
    text = str(url).replace("\x00", "")
    try:
        parts = urlsplit(text)
    except ValueError:
        return ""
    netloc = parts.netloc.rsplit("@", 1)[-1]
    omitted = netloc != parts.netloc
    kept = []
    for part in parts.query.split("&") if parts.query else []:
        key, _, value = part.partition("=")
        if _sensitive_query(unquote_plus(key), unquote_plus(value)):
            omitted = True
        else:
            kept.append(part)
    path = parts.path
    if any(_looks_like_token(segment) for segment in path.split("/")):
        # 路径里直接放凭据的地址：整段路径不记录，只留协议与主机。
        path, omitted = "", True
    fragment = parts.fragment
    if fragment and carries_credential(fragment):
        fragment, omitted = "", True
    if not omitted:
        return text[:max_length]
    return urlunsplit((parts.scheme, netloc, path, "&".join(kept), fragment))[:max_length]


# ---------------------------------------------------------------------------
# 任意入参
# ---------------------------------------------------------------------------

def _sanitize_string(value: str, max_length: int) -> str | _Omitted:
    # 整个值就是一个 URL 时按 URL 规则取舍：/oauth/token 这类路径名不是凭据，
    # 走自由文本规则会把接口地址整条丢掉。
    if _URL_SHAPED_RE.fullmatch(value.strip()):
        return sanitize_url(value, max_length=max_length)
    return sanitize_text(value, max_length=max_length)


def sanitize_value(value: Any, *, depth: int = 0, max_length: int = MAX_STRING_LENGTH) -> Any:
    """把任意参数转换成可写 jsonb 的副本。

    凭据类字段与正文类字段直接省略，不写入任何占位符；
    字符串值带着凭据取值时同样省略；其余业务数据原样保留。
    """
    if depth > MAX_DEPTH:
        return "<max-depth>"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return _sanitize_string(value.replace("\x00", ""), max_length)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<bytes len={len(value)}>"
    if isinstance(value, dict):
        result: dict[str, Any] = {}
        written = 0
        for key, item in value.items():
            text_key = str(key)
            if is_credential_key(text_key):
                continue
            if written >= MAX_ITEMS:
                result["__truncated__"] = f"还有 {len(value) - written} 个字段未记录"
                break
            if PAYLOAD_KEY_RE.match(text_key):
                continue
            safe = sanitize_value(item, depth=depth + 1, max_length=max_length)
            if safe is OMITTED:
                continue
            result[text_key] = safe
            written += 1
        return result
    if isinstance(value, (list, tuple, set)):
        items = list(value)
        result = [
            safe
            for item in items[:MAX_ITEMS]
            if (safe := sanitize_value(item, depth=depth + 1, max_length=max_length)) is not OMITTED
        ]
        if len(items) > MAX_ITEMS:
            result.append(f"<还有 {len(items) - MAX_ITEMS} 项>")
        return result
    return sanitize_text(value, max_length=max_length)


__all__ = [
    "MAX_STRING_LENGTH",
    "MAX_URL_LENGTH",
    "OMITTED",
    "carries_credential",
    "is_credential_key",
    "sanitize_text",
    "sanitize_url",
    "sanitize_value",
]
