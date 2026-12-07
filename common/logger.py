"""MCP 公共日志模块 — 提供统一的日志配置。

支持两种独立日志：
  - 详情日志：调试诊断用，包含级别/函数/行号，输出到 {mcp_name}.log
  - MCP 调用日志：服务与 LLM 的协议边界日志，通过切面装饰器 @mcp_call_trace
    自动记录，输出到 {mcp_name}-call.log

两种日志通过 loguru 的 bind + filter 机制路由到不同文件，互不干扰。
"""

import inspect
import json
import os
import re
import sys
import threading
import time
import uuid
from datetime import datetime, date
from functools import wraps

from loguru import logger


def elapsed_ms(start: float) -> int:
    """返回从 start 到现在的毫秒数。"""
    return int((time.monotonic() - start) * 1000)


def clean_ansi(text: str) -> str:
    """清理 ANSI 颜色码和终端控制序列。"""
    # CSI 按 ECMA-48 语法匹配：参数字节、中间字节（如 `ESC[0 q` 的空格）、终止字节。
    # 只识别参数字母的旧写法会漏掉带中间字节的序列（Koko 会发 `ESC[0 SP q`）。
    text = re.sub(r'\x1b\[[0-9;?]*[ -/]*[@-~]', '', text)
    text = re.sub(r'\x1b\]0;.*?\x07', '', text)
    text = re.sub(r'\x1b\]2;.*?\x07', '', text)
    return text


def truncate_for_log(value: object, limit: int = 200) -> str:
    """截断长文本用于日志，避免日志过长或泄露大段内容。"""
    text = str(value)
    if len(text) <= limit:
        return text
    return f"{text[:limit]}... (已截断, 原长度={len(text)})"


def setup_logging(mcp_name: str, log_dir: str = "") -> str:
    """配置详情日志输出到指定目录下的日志文件。

    详情日志包含完整的级别、函数名、行号等调试信息，供开发诊断使用。

    Args:
        mcp_name: MCP 名称，如 "ssh-mcp"，用于生成日志文件路径
        log_dir: 日志输出根目录，默认用户根目录 ~
                 日志文件路径 = {log_dir}/.base-local-mcp/{mcp_name}/logs/{mcp_name}.log

    Returns:
        实际日志文件路径。
    """
    log_base = os.path.expanduser(log_dir) if log_dir else os.path.expanduser("~")
    log_path = os.path.join(log_base, ".base-local-mcp", mcp_name, "logs")
    os.makedirs(log_path, exist_ok=True)
    log_file = os.path.join(log_path, f"{mcp_name}.log")

    # 补切跨天日志：防止午夜到进程重启之间无写入导致轮转被跳过
    _rotate_stale_log(log_file)

    logger.remove()
    # diagnose/backtrace 默认开启时会把异常栈的局部变量一并打印，MCP 服务入口的
    # 局部变量包含启动参数 password，会造成凭据落盘和输出到 stderr。这里统一关闭，
    # 只保留异常类型与消息。
    logger.add(
        _DailyFileSink(log_file, retention_days=7),
        format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <5} | {name}:{function}:{line} | {message}",
        filter=lambda r: not r["extra"].get("mcp_call", False),
        diagnose=False,
        backtrace=False,
    )
    # WARNING 及以上级别同时输出到 stderr，确保 MCP 客户端能看到启动错误
    logger.add(
        sys.stderr,
        level="WARNING",
        format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <5} | {name}:{function}:{line} | {message}",
        filter=lambda r: not r["extra"].get("mcp_call", False),
        diagnose=False,
        backtrace=False,
    )
    return log_file


def setup_mcp_call_logging(mcp_name: str, log_dir: str = "") -> str:
    """配置 MCP 调用日志（协议边界日志）输出到独立文件。

    MCP 调用日志记录每次工具调用的请求入参和响应内容，是服务与 LLM 之间的
    协议边界日志。通过 @mcp_call_trace 装饰器自动记录，无需在工具函数中手动调用。

    日志格式:
        请求: 时间|requestId|mcp函数|入参json
        响应: 时间|requestId|mcp函数|响应内容|耗时ms

    Args:
        mcp_name: MCP 名称，如 "jumpserver-mcp"
        log_dir: 日志输出根目录，默认用户根目录 ~
                 日志文件路径 = {log_dir}/.base-local-mcp/{mcp_name}/logs/{mcp_name}-call.log

    Returns:
        MCP 调用日志文件路径。
    """
    log_base = os.path.expanduser(log_dir) if log_dir else os.path.expanduser("~")
    log_path = os.path.join(log_base, ".base-local-mcp", mcp_name, "logs")
    os.makedirs(log_path, exist_ok=True)
    log_file = os.path.join(log_path, f"{mcp_name}-call.log")

    # 补切跨天日志：如果文件第一行日期早于今天，先手动切割再创建新 handler。
    # 这是必须的防御措施 — loguru 的 rotation 只在消息写入时触发，但
    # mcp-call 消息频次低，若午夜到进程重启之间无 mcp-call 写入，
    # logger.remove() 会销毁旧 handler，导致旋转被永久跳过。
    _rotate_stale_log(log_file)

    # 通过 loguru filter 路由：仅 mcp_call=True 的消息写入此文件
    logger.add(
        _DailyFileSink(log_file, retention_days=30),
        format="{time:YYYY-MM-DD HH:mm:ss.SSS}|{message}",
        filter=lambda r: r["extra"].get("mcp_call", False),
        level="INFO",
        diagnose=False,
        backtrace=False,
    )
    return log_file


class _DailyFileSink:
    """按日志记录日期写入固定文件，并用 {log_file}.YYYY-MM-DD 归档。"""

    def __init__(self, log_file: str, retention_days: int):
        self._log_file = log_file
        self._retention_days = retention_days
        self._lock = threading.Lock()
        self._file = open(log_file, "a", encoding="utf-8", buffering=1)

    def write(self, message) -> None:
        record_date = message.record["time"].date()
        with self._lock:
            if os.path.exists(self._log_file):
                current_date = date.fromtimestamp(os.path.getmtime(self._log_file))
                if record_date > current_date:
                    # 多个 MCP 会话进程可能同时持有同一个日志文件。Windows 下
                    # 只要别的进程没关闭句柄，os.rename 就会抛 WinError 32；若直接
                    # 上抛，本进程之后每条日志都会因轮转失败被丢弃（mtime 也不再
                    # 更新，永远停在旧日期）。因此轮转失败时放弃归档、继续追加。
                    try:
                        self._file.close()
                        _rotate_log_to_date(self._log_file, current_date)
                        self._file = open(self._log_file, "a", encoding="utf-8", buffering=1)
                        self._cleanup_old_logs()
                    except OSError:
                        if self._file.closed:
                            self._file = open(self._log_file, "a", encoding="utf-8", buffering=1)
            self._file.write(str(message))

    def stop(self) -> None:
        with self._lock:
            if not self._file.closed:
                self._file.close()

    def _cleanup_old_logs(self) -> None:
        cutoff = time.time() - self._retention_days * 24 * 60 * 60
        log_dir = os.path.dirname(self._log_file)
        prefix = os.path.basename(self._log_file) + "."
        for name in os.listdir(log_dir):
            path = os.path.join(log_dir, name)
            if name.startswith(prefix) and os.path.isfile(path) and os.path.getmtime(path) <= cutoff:
                try:
                    os.remove(path)
                except OSError:
                    pass


def _rotate_log_to_date(log_file: str, log_date: date) -> None:
    """将日志文件重命名为固定日期后缀，避免 loguru 默认时间戳归档名。"""
    suffix = log_date.strftime("%Y-%m-%d")
    rotated = f"{log_file}.{suffix}"
    counter = 0
    while os.path.exists(rotated):
        counter += 1
        rotated = f"{log_file}.{suffix}_{counter}"
    os.rename(log_file, rotated)


def _rotate_stale_log(log_file: str) -> None:
    """如果日志文件存在且第一条日志的日期早于今天，重命名归档。

    读取文件首行前 10 个字符作为日期（YYYY-MM-DD），与今天比较。
    仅在日期严格早于今天时执行重命名，避免误切当天刚创建的文件。
    """
    if not os.path.exists(log_file):
        return
    try:
        with open(log_file, "r", encoding="utf-8") as f:
            first_line = f.readline()
        if not first_line or len(first_line) < 10:
            return
        first_date = datetime.strptime(first_line[:10], "%Y-%m-%d").date()
        today = date.today()
        if first_date >= today:
            return
        # 生成归档文件名，避免覆盖已存在的归档文件
        _rotate_log_to_date(log_file, first_date)
    except (OSError, ValueError, IndexError):
        # 文件不可读或格式异常，跳过手动切割，由 loguru 处理
        pass


def _log_mcp_call(message: str) -> None:
    """写入 MCP 调用日志。通过 bind(mcp_call=True) 使消息仅路由到 -call.log。"""
    logger.bind(mcp_call=True).info(message)


def mcp_call_trace(tool_name: str):
    """MCP 调用切面装饰器 — 自动记录协议边界的请求入参和响应内容。

    放在 @mcp.tool() 之内（即更靠近函数定义），确保 MCPServer 能正确获取函数签名:

        @mcp.tool()
        @mcp_call_trace("js_execute")
        async def js_execute(command: str, timeout: int = 30) -> str:
            ...

    日志格式（每次调用产生两行）:
        请求: 时间|requestId|mcp函数|入参json
        响应: 时间|requestId|mcp函数|响应内容|耗时ms

    requestId 为 12 位 hex，用于关联同一调用的请求和响应。
    入参 JSON 超过 500 字符时自动截断，防止大段 base64 等参数污染日志。
    异常时响应字段以 "ERROR:ExceptionName:message" 开头。
    """
    def decorator(func):
        sig = inspect.signature(func)

        @wraps(func)
        async def wrapper(*args, **kwargs):
            request_id = uuid.uuid4().hex[:12]
            call_start = time.monotonic()

            # 构建入参 JSON（超过 500 字符截断）
            try:
                bound = sig.bind(*args, **kwargs)
                bound.apply_defaults()
                params = dict(bound.arguments)
            except (TypeError, ValueError):
                params = {"args": str(args), "kwargs": str(kwargs)}
            # default=str：mcp v2 会把 Context 等非 JSON 对象注入工具入参
            params_json = json.dumps(params, ensure_ascii=False, separators=(",", ":"), default=str)
            if len(params_json) > 1000:
                params_json = params_json[:1000] + f"...(截断,原长度={len(params_json)})"

            # 记录请求
            _log_mcp_call(f"{request_id}|{tool_name}|{params_json}")

            try:
                result = await func(*args, **kwargs)
                # 记录响应（截断过长内容，避免日志膨胀）
                if isinstance(result, str):
                    resp_text = result
                else:
                    resp_text = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
                if len(resp_text) > 2000:
                    resp_text = resp_text[:2000] + f"...(截断,原长度={len(resp_text)})"
                _log_mcp_call(
                    f"{request_id}|{tool_name}|{resp_text}|{elapsed_ms(call_start)}ms"
                )
                return result
            except Exception as e:
                _log_mcp_call(
                    f"{request_id}|{tool_name}|"
                    f"ERROR:{type(e).__name__}:{e}|{elapsed_ms(call_start)}ms"
                )
                raise

        return wrapper
    return decorator
