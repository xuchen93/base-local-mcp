"""审计数据库配置。

连接参数不写进仓库：优先读环境变量，其次读同目录下被 git 忽略的
``credentials.json``，最后交给 libpq 自己解析 ``PGPASSWORD`` / ``~/.pgpass``。

设计约束：
- 审计是旁路：配置不完整或驱动缺失时整体关闭，绝不影响工具执行。
- ``AUDIT_ENABLED=0`` 可在不卸载依赖的情况下临时关闭审计。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

# 连接参数没有内置默认值，由部署方通过环境变量或 credentials.json 提供。
DEFAULT_HOST = ""
DEFAULT_PORT = 5432
DEFAULT_DATABASE = ""
DEFAULT_USER = ""
DEFAULT_CONNECT_TIMEOUT = 5
DEFAULT_MAX_DETAILS_PER_CALL = 200

CREDENTIALS_PATH = Path(__file__).with_name("credentials.json")


def _first_env(*names: str, default: str = "") -> str:
    for name in names:
        value = os.environ.get(name)
        if value is not None and value.strip() != "":
            return value.strip()
    return default


def _bool_env(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() not in {"0", "false", "off", "no", "disabled"}


def _int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _local_credentials() -> dict:
    """读取本地凭据文件；不存在或格式错误时按空配置处理。"""
    try:
        data = json.loads(CREDENTIALS_PATH.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - 凭据文件缺失不应影响任何工具
        return {}
    return data if isinstance(data, dict) else {}


def _local_port(value: object) -> int:
    try:
        return int(value or DEFAULT_PORT)
    except (TypeError, ValueError):
        return DEFAULT_PORT


@dataclass(frozen=True)
class AuditConfig:
    enabled: bool
    host: str
    port: int
    dbname: str
    user: str
    password: str
    connect_timeout: int
    default_env: str
    max_details_per_call: int

    def connection_kwargs(self) -> dict[str, object]:
        # 只放 psycopg2 / psycopg3 都接受的通用参数；密码为空时省略，
        # 让 libpq 继续走 PGPASSWORD / pgpass。
        kwargs: dict[str, object] = {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "connect_timeout": self.connect_timeout,
        }
        if self.password:
            kwargs["password"] = self.password
        return kwargs


def load_config() -> AuditConfig:
    """加载审计配置；连接参数不完整时判定为关闭。"""
    local = _local_credentials()
    host = _first_env("AUDIT_PG_HOST", default=str(local.get("host") or DEFAULT_HOST).strip())
    dbname = _first_env(
        "AUDIT_PG_DATABASE", default=str(local.get("database") or DEFAULT_DATABASE).strip()
    )
    user = _first_env("AUDIT_PG_USER", default=str(local.get("user") or DEFAULT_USER).strip())
    password = _first_env(
        "AUDIT_PG_PASSWORD", "PGPASSWORD", default=str(local.get("password") or "")
    )
    enabled = _bool_env("AUDIT_ENABLED", True) and bool(host and dbname and user)
    return AuditConfig(
        enabled=enabled,
        host=host,
        port=_int_env("AUDIT_PG_PORT", _local_port(local.get("port"))),
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=_int_env("AUDIT_PG_CONNECT_TIMEOUT", DEFAULT_CONNECT_TIMEOUT),
        default_env=_first_env("AUDIT_ENV", "ENV", default="local"),
        max_details_per_call=max(
            0, _int_env("AUDIT_MAX_DETAILS", DEFAULT_MAX_DETAILS_PER_CALL)
        ),
    )


__all__ = [
    "AuditConfig",
    "CREDENTIALS_PATH",
    "DEFAULT_DATABASE",
    "DEFAULT_HOST",
    "DEFAULT_PORT",
    "DEFAULT_USER",
    "load_config",
]
