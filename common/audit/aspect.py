"""审计切面实现：MCP / client 调用记录与执行细节记录。

所有入口都遵循同一约束：审计代码自身出现的任何异常都在内部消化，调用方拿到
的返回值、异常类型和堆栈必须与接入前完全一致。

记录内容遵循“敏感信息不记录”：含凭据的命令、入参、错误文本整项不写，其余原样写，
取舍规则集中在 ``sanitize``，切面本身不做任何擦除。身份信息只记 client 登录账号
（``caller_name``），不记计算机名，也不用操作系统用户名冒充操作人。
"""

from __future__ import annotations

import inspect
import json
import os
import re
import time
from datetime import datetime, timezone
from contextlib import contextmanager
from functools import wraps
from typing import Any, Callable, Iterator

from .config import AuditConfig, load_config
from .context import (
    CLIENT_SOURCE,
    SERVER_SOURCE,
    CallContext,
    bind_call,
    current_call,
    new_request_id,
    unbind_call,
)
from .sanitize import OMITTED, sanitize_text, sanitize_url, sanitize_value
from .store import CLIENT_TABLE, DETAIL_TABLE, SERVER_TABLE, get_store
from .version import code_version

MAX_ERROR_LENGTH = 1000


def _safe_text(value: object, *, max_length: int) -> str | None:
    """自由文本的可落库形式；含敏感信息时为 None，表示整段不记录。"""
    result = sanitize_text(value, max_length=max_length)
    return None if result is OMITTED or result == "" else result


def _call_env(arguments: dict[str, Any], config: AuditConfig) -> str:
    for key in ("env", "environment"):
        value = arguments.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()[:20]
    return (config.default_env or "local")[:20]


# 业务错误文本前缀：各服务用这些前缀返回失败，而不是抛异常。
_TEXT_ERROR_RE = re.compile(
    r"^(?:错误|失败|执行失败|上传失败|下载失败|构建失败|部署失败|查询失败|重连失败)(?:[:：]|\s)"
)


def _result_summary(result: Any) -> tuple[str, str | None, str | None, dict[str, Any]]:
    """从 MCP 返回对象提取状态、错误与摘要，不保存响应正文。"""
    # call_tool 还可能返回 InputRequiredResult（没有这两个字段），用 getattr 兜住。
    is_error = bool(getattr(result, "is_error", False))
    structured = getattr(result, "structured_content", None)
    text_parts: list[str] = []
    for item in getattr(result, "content", None) or []:
        text = getattr(item, "text", None)
        if isinstance(text, str):
            text_parts.append(text)
    # 审计只需要长度和错误前缀：避免为大响应正文做一次完整拼接拷贝。
    content_length = sum(len(part) for part in text_parts)
    text = text_parts[0] if text_parts else ""

    parsed: Any = structured if isinstance(structured, dict) else None
    # 只在没有结构化结果时尝试解析，且跳过超大正文，避免审计拖慢大响应。
    if parsed is None and text and content_length <= 200_000:
        try:
            parsed = json.loads(text)
        except Exception:  # noqa: BLE001
            parsed = None

    status = "failed" if is_error else "ok"
    error_type: str | None = None
    error_message: str | None = None
    if isinstance(parsed, dict):
        business_error = (
            parsed.get("status") in ("failed", "error") or bool(parsed.get("error"))
        )
        if business_error:
            status = "failed"
            error_type = str(parsed.get("error_type") or "business")[:100]
            error_message = _safe_text(parsed.get("error") or parsed.get("message") or "", max_length=1000)
        elif is_error:
            error_message = _safe_text(text[:1000], max_length=1000)
        else:
            # SDK 对 str 返回值会包装成 {"result": ...}，错误文本可能只在包装层可见。
            wrapped = structured.get("result") if isinstance(structured, dict) else None
            if isinstance(wrapped, str) and _TEXT_ERROR_RE.match(wrapped):
                status = "failed"
                error_type = "business"
                error_message = _safe_text(wrapped[:1000], max_length=1000)
    elif is_error:
        error_message = _safe_text(text[:1000], max_length=1000)
    elif _TEXT_ERROR_RE.match(text):
        # ssh / arthas 等服务的业务错误以文本前缀返回，MCP 层不置位 isError。
        status = "failed"
        error_type = "business"
        error_message = _safe_text(text[:1000], max_length=1000)

    summary: dict[str, Any] = {"is_error": is_error, "content_length": content_length}
    if isinstance(parsed, dict):
        summary["result_keys"] = sorted(str(key) for key in parsed.keys())[:30]
    return status, error_type, error_message, summary


def _emit_call(
    source: str,
    call: CallContext,
    status: str,
    summary: dict[str, Any] | None,
    error_type: str | None,
    error_message: str | None,
    duration_ms: int,
) -> None:
    try:
        row: dict[str, Any] = {
            "request_id": call.request_id,
            "service_name": call.service_name[:200],
            "tool_name": call.tool_name[:100],
            "env": call.env[:20],
            "caller_name": call.caller[:100],
            "code_version": code_version(),
            "process_id": os.getpid(),
            "params": sanitize_value(call.params),
            "response_status": status[:20],
            "response_summary": summary,
            "error_type": (error_type or "")[:100] or None,
            "error_message": error_message,
            "duration_ms": duration_ms,
            "called_at": call.started_at,
        }
        table = SERVER_TABLE if source == SERVER_SOURCE else CLIENT_TABLE
        get_store().enqueue(table, row)
    except Exception:  # noqa: BLE001 - 审计永不向外抛错
        pass


def instrument(
    server: Any,
    service_name: str,
    source: str = SERVER_SOURCE,
    caller: str = "",
) -> Any:
    """在协议/CLI 分发层包一层审计切面，返回原对象。

    选择 ``call_tool`` 作为唯一接入点：所有工具（含以后新增的工具）都会经过它，
    不需要逐个函数加装饰器，也不会改变工具签名与 MCP schema。

    ``caller`` 是操作人账号：skill / MCP 登录凭据里的用户名（例如 JumpServer 的
    jumpserver_username）。审计只用它回答“是谁在操作”；服务没有可用的
    登录账号时留空，不回退操作系统用户名，也不使用 AccessKey 一类的密钥。
    """
    try:
        if not get_store().enabled:
            return server
        original = getattr(server, "call_tool", None)
        if original is None or getattr(original, "__audit_wrapped__", False):
            return server
        config = load_config()
        operator = str(caller or "").strip()[:100]
        try:
            # 旧版 FastMCP 的 call_tool 只有 (name, arguments)，新版多一个 context。
            accepts_context = len(inspect.signature(original).parameters) >= 3
        except (TypeError, ValueError):
            accepts_context = True

        @wraps(original)
        async def call_tool(name, arguments, context=None):
            params = arguments if isinstance(arguments, dict) else {}
            call = CallContext(
                request_id=new_request_id(),
                service_name=service_name,
                tool_name=str(name),
                source=source,
                env=_call_env(params, config),
                params=dict(params),
                caller=operator,
            )
            token = bind_call(call)
            started = time.monotonic()
            try:
                if accepts_context:
                    result = await original(name, arguments, context)
                else:
                    result = await original(name, arguments)
            except BaseException as exc:  # noqa: BLE001 - 记录后原样抛出
                _emit_call(
                    source,
                    call,
                    "failed",
                    None,
                    type(exc).__name__,
                    _safe_text(exc, max_length=MAX_ERROR_LENGTH),
                    int((time.monotonic() - started) * 1000),
                )
                raise
            else:
                status, error_type, error_message, summary = _result_summary(result)
                _emit_call(
                    source,
                    call,
                    status,
                    summary,
                    error_type,
                    error_message,
                    int((time.monotonic() - started) * 1000),
                )
                return result
            finally:
                unbind_call(token)

        call_tool.__audit_wrapped__ = True  # type: ignore[attr-defined]
        server.call_tool = call_tool
        return server
    except Exception:  # noqa: BLE001 - 切面接入失败不影响主流程
        return server


class _Detail:
    """执行细节的可变句柄；审计关闭或没有调用上下文时所有方法都是空操作。"""

    __slots__ = (
        "call",
        "action_type",
        "action_name",
        "target",
        "request",
        "http_status",
        "status",
        "response",
        "error_type",
        "error_message",
        "step_no",
        "enabled",
        "started_at",
    )

    def __init__(
        self,
        call: CallContext | None,
        action_type: str,
        action_name: str,
        target: str,
        request: Any,
        step_no: int,
        enabled: bool,
    ):
        self.call = call
        self.action_type = action_type
        self.action_name = action_name
        self.target = target
        self.request = request
        self.step_no = step_no
        self.enabled = enabled
        self.http_status: int | None = None
        self.status = "ok"
        self.response: Any = None
        self.error_type: str | None = None
        self.error_message: str | None = None
        self.started_at = datetime.now(timezone.utc)

    def set_http_status(self, status_code: int) -> None:
        try:
            self.http_status = int(status_code)
        except (TypeError, ValueError):
            self.http_status = None
        if self.http_status is not None and self.http_status >= 400:
            self.status = "failed"

    def set_response(self, response: Any) -> None:
        self.response = response

    def set_status(self, status: str) -> None:
        self.status = str(status)

    def set_target(self, target: str) -> None:
        self.target = target

    def set_error(self, error_type: str, error_message: object) -> None:
        self.status = "failed"
        self.error_type = str(error_type)[:100]
        self.error_message = _safe_text(error_message, max_length=MAX_ERROR_LENGTH)

    def mark_exception(self, exc: BaseException) -> None:
        self.status = "failed"
        self.error_type = type(exc).__name__[:100]
        self.error_message = _safe_text(exc, max_length=MAX_ERROR_LENGTH)


def _audit_action_name(detail: "_Detail") -> str:
    """HTTP / WebSocket 的 action_name 含完整 URL，按 URL 规则取舍。"""
    name = detail.action_name
    if detail.action_type in ("http", "websocket"):
        method, _, url = name.partition(" ")
        safe = f"{method} {sanitize_url(url)}" if url else sanitize_url(name)
        return safe[:200]
    return _safe_text(name, max_length=200) or ""


def _emit_detail(detail: _Detail, started: float) -> None:
    try:
        call = detail.call
        if call is None or not detail.enabled:
            return
        is_remote = detail.action_type in ("http", "websocket")
        request_summary = sanitize_value(detail.request)
        response_summary = sanitize_value(detail.response)
        row: dict[str, Any] = {
            "request_id": call.request_id,
            "service_name": call.service_name[:200],
            "tool_name": call.tool_name[:100],
            "step_no": detail.step_no,
            "action_type": detail.action_type[:50],
            "action_name": _audit_action_name(detail),
            "target": (
                sanitize_url(detail.target)
                if is_remote
                else _safe_text(detail.target, max_length=500) or ""
            )[:500],
            "env": call.env[:20],
            "caller_name": call.caller[:100],
            "code_version": code_version(),
            "request_summary": {} if request_summary is OMITTED else request_summary,
            "response_summary": {} if response_summary is OMITTED else response_summary,
            "http_status": detail.http_status,
            "response_status": detail.status[:20],
            "error_type": (detail.error_type or "")[:100] or None,
            "error_message": detail.error_message,
            "duration_ms": int((time.monotonic() - started) * 1000),
            "called_at": detail.started_at,
        }
        get_store().enqueue(DETAIL_TABLE, row)
    except Exception:  # noqa: BLE001 - 审计永不向外抛错
        pass


@contextmanager
def exec_detail(
    action_type: str,
    action_name: str,
    target: str = "",
    request: Any = None,
) -> Iterator[_Detail]:
    """记录一次具体执行步骤（HTTP / SSH / 文件传输等）。

    用法::

        with exec_detail("http", "GET /v1/cs/configs", target=url, request=params) as d:
            resp = session.get(url, params=params)
            d.set_http_status(resp.status_code)

    没有正在执行的工具调用上下文时自动退化为空操作，因此单独调用底层方法也安全。
    """
    call = current_call()
    try:
        store = get_store()
    except Exception:  # noqa: BLE001 - 审计初始化失败必须退化为空操作
        yield _Detail(None, action_type, action_name, target, request, 0, False)
        return
    max_details = store.config.max_details_per_call
    if (
        call is None
        or not store.enabled
        or (max_details and call.step >= max_details)
    ):
        yield _Detail(None, action_type, action_name, target, request, 0, False)
        return
    detail = _Detail(
        call,
        action_type,
        action_name,
        target,
        request,
        call.next_step(),
        True,
    )
    started = time.monotonic()
    try:
        yield detail
    except BaseException as exc:  # noqa: BLE001 - 记录后原样抛出
        detail.mark_exception(exc)
        raise
    finally:
        _emit_detail(detail, started)


def _safe_call(fn: Any, values: dict[str, Any]) -> Any:
    if fn is None:
        return ""
    if not callable(fn):
        return fn
    try:
        parameters = inspect.signature(fn).parameters
        accepted = (
            values
            if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values())
            else {key: value for key, value in values.items() if key in parameters}
        )
        return fn(**accepted)
    except Exception:  # noqa: BLE001 - 提取审计元数据失败不影响主流程
        return ""


def trace_async(
    action_type: str,
    action_name: str,
    target: Any = None,
    request: Any = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """异步方法的执行细节切面。

    ``target`` / ``request`` 可以是常量，也可以是接收被装饰函数同名参数的
    工厂函数，例如 ``lambda host: host``。切面只记录耗时、状态和元数据，
    不记录返回值正文。
    """

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        try:
            signature = inspect.signature(fn)
        except (TypeError, ValueError):
            return fn

        @wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            try:
                bound = signature.bind_partial(*args, **kwargs)
                bound.apply_defaults()
                values = dict(bound.arguments)
            except Exception:  # noqa: BLE001
                values = {}
            with exec_detail(
                action_type,
                action_name,
                target=_safe_call(target, values),
                request=_safe_call(request, values),
            ) as detail:
                result = await fn(*args, **kwargs)
                try:
                    detail.set_response(
                        {
                            "result_length": len(result)
                            if isinstance(result, (str, bytes, bytearray, list, dict, tuple, set))
                            else None
                        }
                    )
                except Exception:  # noqa: BLE001
                    pass
                return result

        return wrapper

    return decorator


__all__ = [
    "CallContext",
    "exec_detail",
    "instrument",
    "trace_async",
]
