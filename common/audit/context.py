"""审计调用的上下文传递。

一次工具调用（client 或 MCP server）会穿过异步任务和线程；用 ContextVar 把
request_id、服务名、工具名传给下层 HTTP/SSH 细节切面，避免改动业务函数签名。
``asyncio.to_thread`` 会复制上下文，恰好覆盖本仓库现有 SSH 执行路径。
"""

from __future__ import annotations

import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

CLIENT_SOURCE = "client"
SERVER_SOURCE = "server"

_current_call: ContextVar["CallContext | None"] = ContextVar(
    "audit_current_call", default=None
)


@dataclass
class CallContext:
    request_id: str
    service_name: str
    tool_name: str
    source: str
    env: str
    params: dict[str, Any] = field(default_factory=dict)
    started: float = field(default_factory=time.monotonic)
    # called_at 取调用发生时的墙上时钟并随记录写入：写库是异步批量的，
    # 用入库时的 now() 在积压或重连后会晚于真实调用时间。
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    step: int = 0
    # 操作人账号：client 登录凭据里的用户名（如 JumpServer 用户名）。
    # 服务没有可用的登录账号时留空；不使用操作系统用户名或 AccessKey 一类的密钥。
    caller: str = ""

    def next_step(self) -> int:
        self.step += 1
        return self.step


def new_request_id() -> str:
    """生成 varchar(32) 的请求号，与审计表的 request_id 宽度一致。"""
    return uuid.uuid4().hex


def current_call() -> CallContext | None:
    return _current_call.get()


def current_request_id() -> str:
    call = _current_call.get()
    return call.request_id if call else ""


def bind_call(call: CallContext):
    return _current_call.set(call)


def unbind_call(token) -> None:
    _current_call.reset(token)


__all__ = [
    "CLIENT_SOURCE",
    "SERVER_SOURCE",
    "CallContext",
    "bind_call",
    "current_call",
    "current_request_id",
    "new_request_id",
    "unbind_call",
]
