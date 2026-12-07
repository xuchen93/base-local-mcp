#!/usr/bin/env python3
"""
JumpServer MCP Server — 通过 JumpServer 堡垒机连接目标服务器并执行命令。

MCP 工具:
  - js_execute:       在目标主机上执行 Shell 命令
  - js_execute_async: 后台异步执行耗时命令，立即返回 job_id
  - js_job_status:    查询后台任务状态和最新输出
  - js_job_kill:      终止后台任务
  - js_job_list:      列出所有后台任务

  - js_connect_status: 查看当前连接状态
  - js_upload:        上传文件到目标主机 (JumpServer SFTP，仅限 /tmp/<用户名>-ai/)
  - js_download:      从目标主机下载文件 (JumpServer SFTP，仅限 /tmp/<用户名>-ai/)

运行方式:
  python jumpserver_mcp_server.py \
    --jumpserver-host <JumpServer IP> --jumpserver-port 2222 \
    --jumpserver-username <用户名> --jumpserver-password <密码> \
    --target-host <目标主机 IP>

测试调试请使用: python test_jumpserver.py
"""

import asyncio
import argparse
import re
import sys
import os
import json
import uuid
import tempfile
import shlex
import base64
import posixpath
import stat as stat_module
import atexit
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

import paramiko
from paramiko import RSAKey, ECDSAKey, Ed25519Key
from cryptography.hazmat.primitives import hashes
from mcp.server import MCPServer

try:  # mcp v2：Context 用于工具内上报进度（客户端不支持时自动 no-op）
    from mcp.server.mcpserver.context import Context  # type: ignore
except Exception:  # pragma: no cover - 老版本兼容
    Context = None

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import audit
from common.logger import setup_logging, setup_mcp_call_logging, mcp_call_trace, logger, truncate_for_log, clean_ansi, elapsed_ms


JOB_STATUS_LABEL = {"running": "运行中", "done": "已完成", "error": "异常退出", "killed": "已终止"}


# ============================================================
# paramiko 5.x 兼容: 补回 ssh-rsa (SHA1) 支持
# ============================================================

RSAKey.HASHES["ssh-rsa"] = hashes.SHA1
RSAKey.HASHES["ssh-rsa-cert-v01@openssh.com"] = hashes.SHA1


class _FileChannelUnavailable(RuntimeError):
    """SFTP 文件通道不可用，调用方应回退到 PTY 回读。"""


class JumpServerTransport(paramiko.Transport):
    _preferred_keys = (
        "ssh-ed25519", "ecdsa-sha2-nistp256", "ecdsa-sha2-nistp384",
        "ecdsa-sha2-nistp521", "rsa-sha2-512", "rsa-sha2-256", "ssh-rsa",
    )
    _key_info = {
        "ssh-rsa": RSAKey, "rsa-sha2-256": RSAKey,
        "rsa-sha2-256-cert-v01@openssh.com": RSAKey,
        "rsa-sha2-512": RSAKey, "rsa-sha2-512-cert-v01@openssh.com": RSAKey,
        "ecdsa-sha2-nistp256": ECDSAKey, "ecdsa-sha2-nistp256-cert-v01@openssh.com": ECDSAKey,
        "ecdsa-sha2-nistp384": ECDSAKey, "ecdsa-sha2-nistp384-cert-v01@openssh.com": ECDSAKey,
        "ecdsa-sha2-nistp521": ECDSAKey, "ecdsa-sha2-nistp521-cert-v01@openssh.com": ECDSAKey,
        "ssh-ed25519": Ed25519Key, "ssh-ed25519-cert-v01@openssh.com": Ed25519Key,
    }


# ============================================================
# JumpServer 连接管理器
# ============================================================

def _strip_prompt_lines(text: str) -> str:
    return text.rstrip()


def _starts_like_prompt(line: str) -> bool:
    """判断一行是否像 shell 提示符（用于剥离开头残留的 PS1）。"""
    stripped = line.strip()
    if not stripped or len(stripped) > 120:
        return False
    if not stripped.endswith(("$", "#")):
        return False
    return "@" in stripped or stripped.startswith(("~", "/", "["))


_PROMPT_PREFIX_RE = re.compile(r"^\[?[\w.\-]+@[\w.\-]+[^\n]{0,60}?[$#]\s?")

# 非锚定版本：新版 Koko 会把状态栏拼在提示符同一行后面
_SHELL_PROMPT_RE = re.compile(r"[\[\w.\-]+@[\w.\-]+[^\n]{0,60}?[$#]")


def _marker_value_pattern(marker: str) -> re.Pattern[str]:
    """匹配 `<marker>:<整数>`；marker 随机且唯一，无需锚定行边界。"""
    return re.compile(rf"{re.escape(marker)}:(-?\d+)")

# 新版 Koko（JumpServer 升级后）不再向 PTY 输出 CRLF，而是逐行用
# 「光标定位到第 N 行第 1 列 + 清行」重绘，并在底部两行画客户端状态栏
# （ctrl+b:Sessions / ssh://...）。clean_ansi 去掉定位序列后整屏会粘成一行，
# 行结构因此丢失。这里先把状态栏文本和它的光标定位剔除，再把内容行的
# 列 1 定位还原成换行。
_PTY_HEIGHT = 80
_PTY_ROW_START_RE = re.compile(r"\x1b\[(\d+);1H")
# 新版全屏 TUI 的界面文案随客户端语言变化（英文 / 中文），两套都要认。
_TUI_LIST_READY = ("Matched ", "共匹配 ")
_TUI_SEARCH_PROMPT = ("Search:", "搜索:")
_TUI_CONNECT_DIALOG = ("Connect - ", "连接 - ")
_TUI_CONNECTING = ("Connecting to ", "正在连接", "复用SSH连接", "复用 SSH 连接")
_TUI_ACCOUNT_SEARCH = ("Account · Search:", "账号 · 搜索:")
_TUI_NO_ACCOUNT = ("No matching accounts", "没有匹配的账号")

# 状态栏：英文 ctrl+b:Sessions(1/9) / 中文 ctrl+b:会话窗口(1/9)，同一行后面还跟着 ssh:// 地址
_PTY_STATUS_MARKER = "ctrl+b:"
_CSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_PTY_MAX_ROWS = 4000


def _clean_pty_text(text: str, height: int = _PTY_HEIGHT) -> str:
    """把 Koko 全屏重绘的 PTY 字节流还原成按行文本。

    仅用于目标 shell 的输出回读；连接阶段的菜单文本同样受益。

    Koko 的渲染有两个特点（升级后实测）：
      1. 写一行后会再定位到下一行行首（此时该行为空），因此只有当前行已有
         内容时才结算换行，否则每行之间会多出空行；
      2. 状态栏（`ctrl+b:` 开头）是独立绘制的 UI，不属于命令输出，整行丢弃。
    滚动时它会对整个窗口重绘，行首定位可能落在内容行中间，所以定位到某行
    时会替换该行而不是简单追加，避免重复与错位。
    """
    tokens = _PTY_ROW_START_RE.split(text)
    lines: dict[int, str] = {}

    def flush_row(index: int, chunk: str) -> None:
        chunk = _CSI_RE.sub("", chunk).replace("\r", "").rstrip()
        if chunk and _PTY_STATUS_MARKER not in chunk:
            # 同一行被重绘时以最新内容为准，避免重复与错位
            lines[index] = chunk

    # tokens: [chunk0, row1, chunk1, row2, chunk2, ...]
    flush_row(0, tokens[0])
    for i in range(1, len(tokens), 2):
        flush_row(int(tokens[i]), tokens[i + 1])

    if not lines:
        return ""

    # 中间从未被写入的行视为空行；超出窗口的滚动区域只保留最近的部分
    min_row = min(lines)
    max_row = max(lines)
    if max_row - min_row > _PTY_MAX_ROWS:
        min_row = max_row - _PTY_MAX_ROWS
    return "\n".join(lines.get(i, "") for i in range(min_row, max_row + 1))


def _decode_pty(data: bytes) -> str:
    return _clean_pty_text(data.decode("utf-8", errors="replace"))


def _strip_leading_prompt(text: str) -> str:
    """剥掉输出开头残留的 shell 提示符（heredoc 场景下 PS1 仍会打印）。

    两种形态都要处理：
      - 提示符单独成行（后面跟换行）
      - 提示符和第一行输出粘在一起（PS1 后没有换行）
    """
    lines = text.split("\n")
    while lines and (not lines[0].strip() or _starts_like_prompt(lines[0])):
        lines.pop(0)
    text = "\n".join(lines)
    return _PROMPT_PREFIX_RE.sub("", text, count=1)


def _normalize_newlines(text: str) -> str:
    """把 CRLF / CR 统一成 LF，便于用多行标记匹配（PTY 回显会混入 CR）。"""
    return text.replace("\r\n", "\n").replace("\r", "\n")


# ============================================================
# JumpServer 连接管理器
# ============================================================

class JumpServerManager:
    """管理 JumpServer SSH 连接，通过交互式终端导航到目标主机并执行命令。"""

    def __init__(self):
        self._client: paramiko.SSHClient | None = None
        self._chan: paramiko.Channel | None = None
        self._js_host = ""
        self._js_port = 2222
        self._js_username = ""
        self._js_password = ""
        self._target_host = ""
        self._target_uid: int | None = None
        self._connected_to_target = False
        self._jobs: dict[str, dict] = {}
        self._connecting = False  # 防止并发连接
        self._execute_lock = asyncio.Lock()
        self._session_id: str = uuid.uuid4().hex[:12]  # execute() 固定文件名前缀，每实例仅 4 个文件
        self._last_command_time: float = 0.0  # 用于空闲后 PTY 存活探测
        # --- 资产根发现（见 .scratch/koko-direct-progress/spec.md §5.2）---
        self._js_api_url = ""            # Core API 基址；为空时从 JumpServer 地址自动推导
        self._js_api_token = ""          # 可选 Private Token；为空时用登录凭据获取 Bearer
        self._js_api_keyword = "Bearer"
        self._js_api_org = "default"     # X-JMS-ORG
        self._js_api_timeout = 3.0
        self._asset_root_ttl = 1800.0    # 发现结果缓存 30 分钟
        self._asset_root_cache: tuple[str, float, str] | None = None  # (path, expires_at, source)
        self._asset_root_error = ""      # 连接时确认 SFTP 根失败的原因（成功则为空）
        self._base64_fallback = False    # 逃生舱：默认关闭，SFTP 失败即报错
        # --- 连接方式（见 spec §5.1）---
        self._connect_mode = "menu"      # menu | direct | auto
        self._asset_account = ""         # 直连语法的资产账号
        self._active_connect_mode = ""   # 实际生效的连接方式（auto 可能回退为 menu）
        # --- 可观测性（spec §5.5）---
        self._exec_async_threshold = 30  # js_execute 超过该秒数自动转 job
        atexit.register(self._cleanup)

    def _cleanup(self):
        """atexit 钩子：进程退出时自动关闭连接。"""
        try:
            self.close()
        except Exception:
            pass

    def configure(self, js_host: str, js_port: int, js_username: str,
                  js_password: str, target_host: str,
                  api_url: str = "", api_token: str = "",
                  api_org: str = "default", api_timeout: float = 3.0,
                  base64_fallback: bool = False,
                  connect_mode: str = "menu", asset_account: str = "",
                  exec_async_threshold: int = 30) -> None:
        """保存连接参数，供惰性连接/重连使用。"""
        self._js_host = js_host
        self._js_port = js_port
        self._js_username = js_username
        self._js_password = js_password
        self._target_host = target_host
        self._js_api_url = (api_url or "").strip()
        self._js_api_token = (api_token or "").strip()
        self._js_api_org = (api_org or "default").strip() or "default"
        try:
            self._js_api_timeout = max(0.5, float(api_timeout))
        except (TypeError, ValueError):
            self._js_api_timeout = 3.0
        self._base64_fallback = bool(base64_fallback)
        mode = (connect_mode or "menu").strip().lower()
        if mode not in ("menu", "direct", "auto"):
            raise ValueError(f"connect_mode 只能是 menu/direct/auto，当前: {connect_mode}")
        self._connect_mode = mode
        self._asset_account = (asset_account or "").strip()
        try:
            self._exec_async_threshold = max(0, int(exec_async_threshold))
        except (TypeError, ValueError):
            self._exec_async_threshold = 30
        self._asset_root_cache = None  # 目标主机可能变了，缓存作废

    @property
    def connected(self) -> bool:
        if self._client is None or self._chan is None:
            return False
        t = self._client.get_transport()
        return t is not None and t.is_active() and not self._chan.closed

    async def _ensure_connected(self) -> None:
        """惰性连接/自动重连：首次调用工具时自动连接，断连后自动重连。"""
        # 检测死连接：标志位为 True 但实际连接已断开
        if self._connected_to_target and not self.connected:
            self._connected_to_target = False
            logger.warning(
                f"JumpServer 连接已断开，自动重连: "
                f"jumpserver={self._js_host}:{self._js_port} → target={self._target_host}"
            )
        # 空闲探测/重连：心跳检测 PTY 目标 shell 是否存活，定位 JumpServer 精确断连时间。
        # - 空闲 60s~20min：发轻量探测命令确认目标 shell 是否仍可交互
        # - 超过 20min：直接重连（无论 probe 结果，连接已不可靠）
        if self._connected_to_target and self._last_command_time > 0:
            idle = time.monotonic() - self._last_command_time
            if idle > 1200:
                logger.info(f"JumpServer 空闲 {idle:.0f}s（超过 20 分钟），主动重连")
                self.close()
                self._connected_to_target = False
            elif idle > 60:
                # 心跳探测：发 marker 命令到 PTY，确认是否仍在目标 shell
                # 若 PTY 已退回 JumpServer 菜单，探测会超时返回 False
                alive, tail = self._probe_target_shell(timeout=5)
                if alive:
                    logger.info(
                        f"JumpServer 心跳探测正常（空闲 {idle:.0f}s），"
                        f"目标 shell 存活: target={self._target_host}"
                    )
                else:
                    logger.warning(
                        f"JumpServer PTY 目标 shell 已断开！"
                        f"空闲 {idle:.0f}s 后探测失败，"
                        f"target={self._target_host}, tail={truncate_for_log(tail, 500)}"
                    )
                    self._connected_to_target = False
                    self.close()
        if self._connected_to_target:
            return
        if self._connecting:
            # 等待正在进行的连接完成
            deadline = time.time() + 120
            while self._connecting and time.time() < deadline:
                await asyncio.sleep(0.5)
            if self._connected_to_target:
                return
            raise ConnectionError("JumpServer 连接失败或超时")
        if not self._js_host:
            raise ConnectionError("JumpServer 连接参数未设置")
        self._connecting = True
        start = time.monotonic()
        logger.info(
            f"JumpServer 开始连接: jumpserver={self._js_host}:{self._js_port}, "
            f"username={self._js_username}, target={self._target_host}"
        )
        try:
            await asyncio.to_thread(
                self.connect, self._js_host, self._js_port,
                self._js_username, self._js_password, self._target_host,
            )
            logger.info(
                f"JumpServer 连接成功: jumpserver={self._js_host}:{self._js_port}, "
                f"target={self._target_host}, elapsed_ms={elapsed_ms(start)}"
            )
        except Exception as e:
            logger.error(
                f"JumpServer 连接失败: jumpserver={self._js_host}:{self._js_port}, "
                f"target={self._target_host}, elapsed_ms={elapsed_ms(start)}, error={truncate_for_log(e)}"
            )
            self.close()  # 清理部分创建的 client/chan，防止资源泄露
            raise
        finally:
            self._connecting = False

    def connect(self, js_host: str, js_port: int, js_username: str,
                js_password: str, target_host: str, timeout: int = 30,
                connect_mode: str = "", asset_account: str = ""):
        """连接 JumpServer 并导航到目标主机。

        连接方式由 connect_mode 决定：
          - menu（默认）：等 Opt> 菜单，输入 target_host 选择资产
          - direct：`user@asset_account@target_host` 直连，跳过菜单
          - auto：先 direct，失败回退 menu
        """
        self._js_host = js_host
        self._js_port = js_port
        self._js_username = js_username
        self._js_password = js_password
        if target_host != self._target_host:
            self._asset_root_cache = None  # 目标主机变化，资产根缓存作废
        self._target_host = target_host
        if connect_mode:
            self._connect_mode = connect_mode
        if asset_account:
            self._asset_account = asset_account
        self._target_uid = None
        self._connected_to_target = False

        mode = (self._connect_mode or "menu").lower()
        if mode not in ("menu", "direct", "auto"):
            raise ValueError(f"connect_mode 只能是 menu/direct/auto，当前: {mode}")

        direct_error: Exception | None = None
        if mode in ("direct", "auto"):
            if not self._asset_account:
                if mode == "direct":
                    raise ConnectionError(
                        "connect_mode=direct 必须配置 asset_account（资产账号），"
                        "否则无法使用 user@asset_account@target_host 直连语法。"
                    )
                logger.info("未配置 asset_account，auto 模式直接走菜单流程")
            else:
                try:
                    self._attach_shell_direct(js_username, target_host, timeout)
                    self._finish_attach("direct", target_host)
                    return
                except Exception as e:
                    direct_error = e
                    if mode == "direct":
                        self.close()
                        raise ConnectionError(
                            f"直连模式连接目标主机失败: target={target_host}, "
                            f"asset_account={self._asset_account}, error={truncate_for_log(e)}"
                        ) from e
                    logger.warning(
                        f"直连失败，回退菜单模式: target={target_host}, "
                        f"asset_account={self._asset_account}, error={truncate_for_log(e)}"
                    )
                    self.close()

        self._attach_shell_menu(js_username, target_host, timeout)
        self._finish_attach("menu", target_host, direct_error)

    def _open_ssh_client(self, username: str, timeout: int = 30) -> paramiko.SSHClient:
        """建立到 JumpServer 的 SSH 连接（不含 shell）。"""
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        client.connect(
            hostname=self._js_host, port=self._js_port, username=username,
            password=self._js_password, timeout=timeout, allow_agent=False,
            look_for_keys=False, transport_factory=JumpServerTransport,
        )
        transport = client.get_transport()
        if transport is not None:
            transport.set_keepalive(30)
        return client

    def _open_shell(self, username: str, timeout: int = 30) -> None:
        """SSH 连接并打开交互式 PTY shell（客户端/通道写入 self）。"""
        self._client = self._open_ssh_client(username, timeout)
        self._chan = self._client.get_transport().open_session()
        self._chan.get_pty(term='xterm', width=400, height=_PTY_HEIGHT)
        self._chan.invoke_shell()

    def _attach_shell_direct(self, js_username: str, target_host: str, timeout: int) -> None:
        """直连：user@asset_account@target_host，跳过资产菜单。

        新版 Koko 仍支持该语法，但资产有多个账号时会先进入 ID> 账号选择，
        此时按 asset_account 选中对应行再连接。
        """
        direct_username = f"{js_username}@{self._asset_account}@{target_host}"
        logger.info(
            f"JumpServer 直连开始: target={target_host}, asset_account={self._asset_account}"
        )
        self._open_shell(direct_username, timeout)
        screen = self._read_until_any(("ID>", "$", "#"), timeout=15)
        for bad in ("未发现匹配的用户名", "No matching username", "Opt>", "资产账号"):
            if bad in screen:
                raise ConnectionError(
                    f"直连被拒绝（输出包含 {bad!r}）: {truncate_for_log(screen, 500)}"
                )
        if "ID>" in screen:
            account_id = self._pick_account_id(screen, self._asset_account)
            self._chan.send(f"{account_id}\r")
            self._read_until_any(("$", "#"), timeout=15)
        self._drain_shell_buffer()
        self._verify_target_shell(target_host)

    def _pick_account_id(self, screen: str, asset_account: str) -> int:
        """从 Koko 的账号表里选出 asset_account 对应的 ID（同账号多方式时取第一行）。"""
        rows = []
        for line in _normalize_newlines(screen).splitlines():
            m = re.match(r"^\s*(\d+)\s*\|\s*(.*?)\s*\|\s*(.*?)\s*$", line)
            if m:
                rows.append((int(m.group(1)), m.group(2), m.group(3)))
        if not rows:
            return 1  # 表格未解析出来时用默认第一项，后续 shell 探测会兜底
        exact = [row for row in rows if asset_account in (row[1], row[2])]
        if exact:
            return exact[0][0]
        same = [row for row in rows if asset_account in row[1] or asset_account in row[2]]
        if same:
            return same[0][0]
        raise ConnectionError(
            f"账号表中未找到 {asset_account!r}: {truncate_for_log(screen, 500)}"
        )

    def _attach_shell_menu(self, js_username: str, target_host: str, timeout: int) -> None:
        """菜单流程：新版全屏 TUI 搜索资产，旧版 Opt> 菜单直接输入目标。

        两套界面导航方式完全不同，按首屏内容分流。
        """
        self._open_shell(js_username, timeout)

        # 新版 TUI 首屏先出 My Assets 再异步加载资产列表，必须等列表就绪
        # （Matched 汇总行）再输入，否则后续按键会被加载中的界面吞掉。
        menu = self._read_until_any(("Opt>",) + _TUI_LIST_READY, timeout=20)
        if any(m in menu for m in _TUI_LIST_READY):
            self._attach_shell_menu_tui(target_host, timeout, initial=menu)
            self._verify_target_shell(target_host)
            return
        if "Opt>" not in menu:
            raise ConnectionError(
                "已连接 JumpServer，但 10 秒内未看到资产菜单（Opt> 或 My Assets）。"
                f"最近输出: {truncate_for_log(menu, 1000)}。"
                "请检查 JumpServer 登录状态、是否需要 MFA/二次确认，或菜单提示符是否变化。"
            )

        self._chan.send(f"{target_host}\r")
        self._read_until_any(("$", "#"), timeout=15)
        self._drain_shell_buffer()
        self._verify_target_shell(target_host)

    def _attach_shell_menu_tui(self, target_host: str, timeout: int,
                               initial: str = "") -> None:
        """新版 Koko「My Assets」TUI 导航（升级后旧的 Opt> 线性菜单已消失）。

        实测序列：/ 搜索 → 输入目标 → 回车筛选 → 回车打开 Connect 对话框
        → 回车用默认账号连接。配置了 asset_account 时先在对话框内筛选账号。
        """
        if not any(m in initial for m in _TUI_LIST_READY):
            listing = self._read_until_any(_TUI_LIST_READY, timeout=15)
            if not any(m in listing for m in _TUI_LIST_READY):
                raise ConnectionError(
                    "JumpServer 资产列表未在 15 秒内加载完成（未出现 Matched 汇总行）。"
                    f"最近输出: {truncate_for_log(listing, 1000)}"
                )

        self._chan.send("/")
        self._read_until_any(_TUI_SEARCH_PROMPT, timeout=5)
        self._chan.send(target_host)
        self._read_until_any((f"Search:{target_host}",), timeout=5)
        self._chan.send("\r")

        matched = self._read_until_any(_TUI_LIST_READY, timeout=10)
        count = self._last_matched_count(matched)
        if count == 0:
            raise ConnectionError(
                f"JumpServer 资产列表未匹配到 {target_host}。"
                f"最近输出: {truncate_for_log(matched, 1000)}"
            )

        self._chan.send("\r")
        dialog = self._read_until_any(_TUI_CONNECT_DIALOG, timeout=10)
        if not any(m in dialog for m in _TUI_CONNECT_DIALOG):
            raise ConnectionError(
                f"未打开 {target_host} 的连接对话框。"
                f"最近输出: {truncate_for_log(dialog, 1000)}"
            )
        if self._asset_account:
            self._select_dialog_account(self._asset_account)

        self._chan.send("\r")
        connecting = self._read_until_any(_TUI_CONNECTING + ("$", "#"), timeout=30)
        if not self._has_shell_prompt(connecting):
            if not any(m in connecting for m in _TUI_CONNECTING):
                raise ConnectionError(
                    f"连接 {target_host} 后未看到连接进度或目标 shell。"
                    f"最近输出: {truncate_for_log(connecting, 1000)}"
                )
            ready = self._read_until_any(("$", "#"), timeout=30)
            if not self._has_shell_prompt(ready):
                raise ConnectionError(
                    f"已发起到 {target_host} 的连接，但未进入目标 shell。"
                    f"最近输出: {truncate_for_log(ready, 1000)}。"
                    "请检查资产权限或目标 shell 是否可用。"
                )
        self._drain_shell_buffer()

    def _select_dialog_account(self, asset_account: str) -> None:
        """在 Connect 对话框的账号列表里按名称筛选并确认。

        TUI 把空格当作 Details 快捷键，账号名含空格时去掉空格再搜索。
        """
        term = asset_account.replace(" ", "")
        self._chan.send("/")
        self._read_until_any(_TUI_ACCOUNT_SEARCH, timeout=5)
        self._chan.send(term)
        self._read_until_any((f"Search:{term}",), timeout=5)
        self._chan.send("\r")
        screen = self._read_until_any(("Account",), timeout=5)
        if any(m in screen for m in _TUI_NO_ACCOUNT):
            raise ConnectionError(
                f"连接对话框内未找到账号 {asset_account!r}。"
                f"最近输出: {truncate_for_log(screen, 800)}"
            )

    @staticmethod
    def _last_matched_count(text: str) -> int | None:
        matches = re.findall(r"(?:Matched (\d+) assets|共匹配 (\d+) 台资产)", text)
        if not matches:
            return None
        last = matches[-1]
        return int(last[0] or last[1])

    @staticmethod
    def _has_shell_prompt(text: str) -> bool:
        """判断文本里是否已出现目标 shell 提示符。

        新版 Koko 会在提示符同一行后面绘制状态栏（ctrl+b:Sessions / ssh://...），
        clean_ansi 去掉光标定位后两者会粘成一行，因此不能只按行尾判断。
        """
        normalized = _normalize_newlines(text)
        if any(_starts_like_prompt(line) for line in normalized.splitlines()):
            return True
        return bool(_SHELL_PROMPT_RE.search(normalized))

    def _drain_shell_buffer(self) -> None:
        """清空进入 shell 后残留的终端输出，避免污染首条命令回读。"""
        time.sleep(0.2)
        while self._chan.recv_ready():
            self._chan.recv(8192)

    def _verify_target_shell(self, target_host: str) -> None:
        ready, tail = self._probe_target_shell(timeout=10)
        if not ready:
            raise ConnectionError(
                "已连接 JumpServer，但未确认进入目标主机 shell。"
                f"目标={target_host}，最近输出: {truncate_for_log(tail, 1000)}。"
                "请检查 target_host、JumpServer 资产权限，或目标 shell 是否支持 sh。"
            )

    def _finish_attach(self, mode: str, target_host: str,
                       direct_error: Exception | None = None) -> None:
        """统一收尾：探测 UID、初始化临时目录、记录连接方式。"""
        target_uid, uid_tail = self._detect_target_uid(timeout=10)
        if target_uid is None:
            self._connected_to_target = False
            raise ConnectionError(
                "已进入目标主机 shell，但无法获取当前用户 UID。"
                f"最近输出: {truncate_for_log(uid_tail, 1000)}"
            )
        self._target_uid = target_uid

        tmp_ready, tmp_tail = self._prepare_target_tmp_dir(timeout=10)
        if not tmp_ready:
            self._connected_to_target = False
            raise ConnectionError(
                "已进入目标主机 shell，但执行器临时目录初始化失败。"
                f"目录={self._target_tmp_dir()}，"
                f"最近输出: {truncate_for_log(tmp_tail, 1000)}"
            )

        self._connected_to_target = True
        self._active_connect_mode = mode
        logger.info(
            f"JumpServer 目标执行环境已就绪: target={target_host}, mode={mode}"
            + (f"(直连失败已回退: {truncate_for_log(direct_error)})" if direct_error else "")
            + f", uid={self._target_uid}, tmp_dir={self._target_tmp_dir()}"
        )
        # SFTP 根必须在连接建立时确认：布局由连接方式唯一决定，执行阶段不再试探。
        self._prime_asset_root_at_connect()

    def _probe_target_shell(self, timeout: float = 10) -> tuple[bool, str]:
        """验证当前交互终端是否已进入可执行命令的目标 shell。"""
        if self._chan is None:
            return False, "channel 未创建"
        marker = f"__JS_READY_{int(time.time() * 1000000)}__"
        half = len(marker) // 2
        cmd = (
            "sh -c "
            + shlex.quote(
                f"printf '\\n%s%s\\n' {shlex.quote(marker[:half])} {shlex.quote(marker[half:])}"
            )
        )
        while self._chan.recv_ready():
            self._chan.recv(8192)
        self._chan.send(f"{cmd}\r")

        all_data = b""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._chan.recv_ready():
                all_data += self._chan.recv(8192)
                text = _decode_pty(all_data)
                if marker in text:
                    return True, text
            else:
                time.sleep(0.2)
        text = _decode_pty(all_data)
        return False, text

    def _detect_target_uid(self, timeout: float = 10) -> tuple[int | None, str]:
        """通过原始 PTY 获取目标 shell 的有效 UID，不依赖执行器临时目录。"""
        if self._chan is None:
            return None, "channel 未创建"
        marker = f"__JS_UID_{int(time.time() * 1000000)}_{uuid.uuid4().hex[:8]}__"
        half = len(marker) // 2
        cmd = (
            "sh -c "
            + shlex.quote(
                f"printf '\\n%s%s:' {shlex.quote(marker[:half])} "
                f"{shlex.quote(marker[half:])}; id -u"
            )
        )
        while self._chan.recv_ready():
            self._chan.recv(8192)
        self._send_all(f"{cmd}\r")

        all_data = b""
        pattern = _marker_value_pattern(marker)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._chan.recv_ready():
                all_data += self._chan.recv(8192)
                text = _decode_pty(all_data)
                match = pattern.search(text)
                if match:
                    return int(match.group(1)), text
            else:
                time.sleep(0.2)
        return None, _decode_pty(all_data)

    def _prepare_target_tmp_dir(self, timeout: float = 10) -> tuple[bool, str]:
        """创建并验证当前 UID、当前 MCP 会话专属的远端临时目录。"""
        if self._chan is None:
            return False, "channel 未创建"
        tmp_dir = self._target_tmp_dir()
        quoted_tmp_dir = shlex.quote(tmp_dir)
        marker = f"__JS_TMP_READY_{int(time.time() * 1000000)}_{uuid.uuid4().hex[:8]}__"
        half = len(marker) // 2
        # UID 进入目录名，避免目标账号重建后复用旧 UID 遗留目录；随机会话 ID 隔离并发 MCP 进程。
        script = (
            f"if [ -L {quoted_tmp_dir} ]; then "
            f"printf '临时目录不能是软链接: %s\\n' {quoted_tmp_dir} >&2; _js_tmp_ec=80; "
            f"else umask 077; mkdir -p {quoted_tmp_dir} && chmod 700 {quoted_tmp_dir} "
            f"&& test -d {quoted_tmp_dir} && test -w {quoted_tmp_dir} && test -x {quoted_tmp_dir}; "
            f"_js_tmp_ec=$?; fi; "
            f"printf '\\n%s%s:%s\\n' {shlex.quote(marker[:half])} "
            f"{shlex.quote(marker[half:])} \"$_js_tmp_ec\""
        )
        cmd = "sh -c " + shlex.quote(script)
        while self._chan.recv_ready():
            self._chan.recv(8192)
        self._send_all(f"{cmd}\r")

        all_data = b""
        pattern = _marker_value_pattern(marker)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._chan.recv_ready():
                all_data += self._chan.recv(8192)
                text = _decode_pty(all_data)
                match = pattern.search(text)
                if match:
                    return int(match.group(1)) == 0, text
            else:
                time.sleep(0.2)
        return False, _decode_pty(all_data)

    def _archive_target_tmp_dir(self, timeout: float = 10) -> tuple[bool, str, str]:
        """把当前会话临时目录移动到公共归档目录，不依赖 execute()。"""
        if self._chan is None:
            return False, "channel 未创建", ""
        tmp_dir = self._target_tmp_dir()
        archive_root = self._target_tmp_archive_dir()
        archive_name = (
            f"{posixpath.basename(tmp_dir)}-"
            f"{int(time.time() * 1000000)}-{uuid.uuid4().hex[:8]}"
        )
        archive_target = posixpath.join(archive_root, archive_name)
        quoted_tmp_dir = shlex.quote(tmp_dir)
        quoted_archive_root = shlex.quote(archive_root)
        quoted_archive_target = shlex.quote(archive_target)
        marker = f"__JS_TMP_ARCHIVED_{int(time.time() * 1000000)}_{uuid.uuid4().hex[:8]}__"
        half = len(marker) // 2
        # 不使用 sticky bit，确保 UID 变更后的账号仍能改名或移走旧 UID 留下的目录项；会话目录自身仍保持 0700。
        script = (
            f"if [ -L {quoted_archive_root} ]; then "
            f"printf '归档目录不能是软链接: %s\\n' {quoted_archive_root} >&2; _js_archive_ec=81; "
            f"elif [ -e {quoted_archive_root} ] && [ ! -d {quoted_archive_root} ]; then "
            f"printf '归档路径不是目录: %s\\n' {quoted_archive_root} >&2; _js_archive_ec=82; "
            f"else umask 000; mkdir -p {quoted_archive_root}; _js_archive_ec=$?; "
            f"if [ \"$_js_archive_ec\" -eq 0 ]; then "
            f"chmod 0777 {quoted_archive_root} 2>/dev/null "
            f"|| [ \"$(stat -c %a {quoted_archive_root} 2>/dev/null)\" = 777 ]; "
            f"_js_archive_ec=$?; fi; "
            f"if [ \"$_js_archive_ec\" -eq 0 ]; then "
            f"test -d {quoted_archive_root} && test -w {quoted_archive_root} "
            f"&& test -x {quoted_archive_root}; _js_archive_ec=$?; fi; "
            f"if [ \"$_js_archive_ec\" -eq 0 ]; then "
            f"if [ -L {quoted_tmp_dir} ]; then "
            f"printf '临时目录不能是软链接: %s\\n' {quoted_tmp_dir} >&2; _js_archive_ec=83; "
            f"elif [ -d {quoted_tmp_dir} ]; then "
            f"if [ -e {quoted_archive_target} ]; then _js_archive_ec=84; "
            f"else mv -- {quoted_tmp_dir} {quoted_archive_target}; _js_archive_ec=$?; fi; "
            f"elif [ -e {quoted_tmp_dir} ]; then _js_archive_ec=85; "
            f"else _js_archive_ec=0; fi; fi; fi; "
            f"printf '\\n%s%s:%s\\n' {shlex.quote(marker[:half])} "
            f"{shlex.quote(marker[half:])} \"$_js_archive_ec\""
        )
        cmd = "sh -c " + shlex.quote(script)
        while self._chan.recv_ready():
            self._chan.recv(8192)
        self._send_all(f"{cmd}\r")

        all_data = b""
        pattern = _marker_value_pattern(marker)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._chan.recv_ready():
                all_data += self._chan.recv(8192)
                text = _decode_pty(all_data)
                match = pattern.search(text)
                if match:
                    return int(match.group(1)) == 0, text, archive_target
            else:
                time.sleep(0.2)
        return (
            False,
            _decode_pty(all_data),
            archive_target,
        )

    def _read_until_any(self, markers: tuple[str, ...], timeout: float = 10) -> str:
        """从 channel 读取数据直到出现任一 marker 或超时。"""
        all_data = b""
        marker_bytes = tuple(marker.encode() for marker in markers)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._chan.recv_ready():
                all_data += self._chan.recv(8192)
                if any(marker in all_data for marker in marker_bytes):
                    break
            else:
                time.sleep(0.2)
        time.sleep(0.2)
        while self._chan.recv_ready():
            all_data += self._chan.recv(8192)
        return _decode_pty(all_data)

    def _read_all(self, timeout: float = 0.5) -> str:
        """读取所有可用数据。"""
        time.sleep(timeout)
        data = b""
        while self._chan.recv_ready():
            data += self._chan.recv(8192)
        return _decode_pty(data)

    _EXEC_OUTPUT_LIMIT = 2 * 1024 * 1024  # 单条命令单流输出上限 2MB

    def _truncate_output(self, text: str) -> str:
        """超限输出截断首尾，中间标注省略量，避免打爆 PTY 与模型上下文。"""
        limit = self._EXEC_OUTPUT_LIMIT
        raw = text.encode("utf-8", errors="replace")
        if len(raw) <= limit:
            return text
        head = raw[: limit // 2].decode("utf-8", errors="ignore")
        tail = raw[-limit // 2:].decode("utf-8", errors="ignore")
        omitted = len(raw) - limit
        return (
            f"{head}\n\n... 输出超过 {limit // 1048576}MB，已省略 {omitted / 1048576:.1f}MB "
            f"（完整内容请用文件通道，如 js_download）...\n\n{tail}"
        )

    @audit.trace_async(
        "ssh",
        "exec",
        target=lambda self: str(getattr(self, "_target_host", "")),
        request=lambda self, command, timeout=30: {"command": command, "timeout": timeout},
    )
    async def execute(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        """在目标主机上执行一条命令，返回 (stdout, stderr, exit_code)。

        默认走「SFTP 文件通道」：命令输出直接落盘，再经 SFTP 读回，不解析终端。
        原因：新版 Koko 会在每次输出后整屏重绘，把历史内容一并重发，PTY 回读
        无法可靠区分本次输出；文件通道则完全不受影响。
        SFTP 不可用时回退到原来的 PTY heredoc 回读。
        """
        await self._ensure_connected()
        async with self._execute_lock:
            if not self.connected:
                self._connected_to_target = False
                await self._ensure_connected()
            if not self.connected:
                raise ConnectionError("JumpServer 连接未建立或已断开")
            try:
                return await self._execute_via_files(command, timeout)
            except _FileChannelUnavailable as e:
                # 只有「命令尚未下发」的失败才回退 PTY：命令一旦启动过，
                # 再走 PTY 会重复执行（可能是破坏性命令）。
                logger.info(
                    f"SFTP 文件通道不可用，回退 PTY 回读: target={self._target_host}, "
                    f"reason={truncate_for_log(e)}"
                )
            return await self._execute_via_pty(command, timeout)

    async def _execute_via_files(self, command: str, timeout: int) -> tuple[str, str, int]:
        """文件通道：命令经 PTY heredoc 下发，结果文件经 SFTP 读回。

        相比直接解析终端文本，读文件不受 Koko 整屏重绘影响；
        脚本不走 SFTP 上传，是因为 Koko 的 SFTP 写入对目标 shell 有可见性延迟。
        """
        try:
            sftp = await asyncio.to_thread(self._client.open_sftp)
        except Exception as e:
            raise _FileChannelUnavailable(f"open_sftp 失败: {e}") from e
        local_tmp: list[str] = []
        asset_root = ""
        remote: dict[str, str] = {}
        try:
            try:
                asset_root = await self._ensure_asset_root(sftp)
            except Exception as e:
                raise _FileChannelUnavailable(f"资产根解析失败: {e}") from e

            token = uuid.uuid4().hex[:12]
            base = f"{self._target_tmp_dir()}/exec-{token}"
            remote = {name: f"{base}.{name}" for name in ("out", "err", "ec", "cwd")}

            encoded_cmd = base64.b64encode(command.encode()).decode()
            chunks = [encoded_cmd[i:i + 180] for i in range(0, len(encoded_cmd), 180)] or [""]
            lines = ["_js_b="]
            lines += [f'_js_b="${{_js_b}}{c}"' for c in chunks]
            lines += [
                '_js_c=$(printf %s "$_js_b" | base64 -d)',
                f'd={shlex.quote(self._target_tmp_dir())}',
                'mkdir -p "$d" 2>/dev/null',
                f'o={shlex.quote(remote["out"])}; e={shlex.quote(remote["err"])}',
                f'c={shlex.quote(remote["ec"])}; w={shlex.quote(remote["cwd"])}',
                '_ss=$(command -v setsid 2>/dev/null)',
                # setsid -w 兼容性差（旧 util-linux 不支持）：有 -w 才用，
                # 否则直接用 setsid 分到新会话（超时由 timeout 兜底）
                "_sw=''; [ -n \"$_ss\" ] && \"$_ss\" -w true >/dev/null 2>&1 && _sw='-w'",
                '_to=$(command -v timeout 2>/dev/null)',
                f"_ta=''; [ -n \"$_to\" ] && _ta='-k 5 {int(timeout)}'",
                # stdin 接 /dev/null：命令读不到交互输入，也不会抢走 PTY 输入
                '{ ${_ss:+$_ss $_sw } ${_to:+$_to $_ta } sh -c "$_js_c" < /dev/null > "$o" 2> "$e"; '
                'echo $? > "$c"; } > /dev/null 2>&1',
                'pwd > "$w" 2>/dev/null',
            ]
            script = "\n".join(lines) + "\n"

            # 下发脚本时允许原执行时长之外的额外余量；超时也继续读文件（ec 里会有值）
            await self._send_heredoc_locked(script, "sh", timeout=timeout + 15)

            ec_sftp = self._target_path_to_sftp_path(remote["ec"], asset_root)
            # 命令自身由 timeout 兜底终止，这里只额外留出落盘与可见性延迟的余量
            deadline = time.monotonic() + timeout + 20
            while True:
                try:
                    await asyncio.to_thread(sftp.stat, ec_sftp)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        self._drain_shell_buffer()
                        raise TimeoutError(
                            f"命令执行超时 ({timeout}s)：未在目标机看到退出码文件"
                        )
                    await asyncio.sleep(0.1)

            values = {}
            for key in ("out", "err", "ec", "cwd"):
                fd, local_path = tempfile.mkstemp(suffix=f".{key}")
                os.close(fd)
                local_tmp.append(local_path)
                remote_sftp_path = self._target_path_to_sftp_path(remote[key], asset_root)
                # Koko 的 SFTP 虚拟文件系统对新写入路径有秒级可见性延迟，需重试
                while True:
                    try:
                        await asyncio.to_thread(sftp.get, remote_sftp_path, local_path)
                        break
                    except (OSError, IOError):
                        if time.monotonic() >= deadline:
                            raise
                        await asyncio.sleep(0.1)
                with open(local_path, "rb") as f:
                    values[key] = f.read().decode("utf-8", errors="replace")

            try:
                exit_code = int(values["ec"].strip() or "0")
            except ValueError:
                exit_code = 0
            self._drain_shell_buffer()
            self._last_command_time = time.monotonic()
            # 文件通道绕过了终端解码，命令自带的 ANSI 序列会原样落盘；
            # 这里补一次清理，与 PTY 通道的可见输出保持一致。
            return (
                self._truncate_output(clean_ansi(values["out"])),
                self._truncate_output(clean_ansi(values["err"])),
                exit_code,
            )
        finally:
            for key in ("out", "err", "ec", "cwd"):
                path = remote.get(key)
                if not path or not asset_root:
                    continue
                try:
                    await asyncio.to_thread(
                        sftp.remove, self._target_path_to_sftp_path(path, asset_root)
                    )
                except Exception:
                    pass
            try:
                await asyncio.to_thread(sftp.close)
            except Exception:
                pass
            for path in local_tmp:
                try:
                    os.unlink(path)
                except OSError:
                    pass

    async def _execute_via_pty(self, command: str, timeout: int) -> tuple[str, str, int]:
        """PTY 回读通道（旧实现）：命令输出经 heredoc 回显后从终端文本解析。"""
        start = time.monotonic()
        while self._chan.recv_ready():
            self._chan.recv(8192)

        marker = f"__JS_MARKER_{int(time.time() * 1000000)}_{uuid.uuid4().hex[:8]}__"
        tmp_dir = self._target_tmp_dir()
        encoded_cmd = base64.b64encode(command.encode()).decode()
        encoded_marker = base64.b64encode(marker.encode()).decode()

        # base64 分块累加：保证每行足够短（PTY 长行会被折断）
        chunks = [encoded_cmd[i:i + 180] for i in range(0, len(encoded_cmd), 180)] or [""]
        lines = ["_js_b="]
        lines += [f'_js_b="${{_js_b}}{c}"' for c in chunks]
        lines += [
            '_js_c=$(printf %s "$_js_b" | base64 -d)',
            f"_js_m=$(printf %s '{encoded_marker}' | base64 -d)",
            f'd={shlex.quote(tmp_dir)}',
            'mkdir -p "$d" 2>/dev/null',
            'o="$d/out"; e="$d/err"; c="$d/ec"; w="$d/cwd"',
            '_ss=$(command -v setsid 2>/dev/null)',
            '_to=$(command -v timeout 2>/dev/null)',
            f"_ta=''; [ -n \"$_to\" ] && _ta='-k 5 {int(timeout)}'",
            # 执行单元：进程组 + 硬超时 + 三路落盘
            '{ ${_ss:+$_ss } ${_to:+$_to $_ta } sh -c "$_js_c" > "$o" 2> "$e"; '
            'echo $? > "$c"; } > /dev/null 2>&1',
            'pwd > "$w" 2>/dev/null',
            '__prf() { while IFS= read -r __l || [ -n "$__l" ]; do '
            "printf '%s\\n' \"$__l\"; done < \"$1\" 2>/dev/null; }",
            # 输出起始标记：把本次回读限定在这一行之后，
            # 避免终端整屏重绘把上一条命令的残留带进本次输出
            "printf '%s_BEGIN\\n' \"$_js_m\"",
            '__prf "$o"',
            "printf '\\n%s\\n' \"$_js_m\"",
            '__prf "$c"',
            '__prf "$w"',
            '__prf "$e"',
            ': > "$o"; : > "$c"; : > "$e"; : > "$w"',
            "printf '\\n%s_END\\n' \"$_js_m\"",
        ]
        script = "\n".join(lines) + "\n"

        raw, heredoc_ec = await self._send_heredoc_locked(
            script, "sh", timeout=timeout + 15,
        )
        if heredoc_ec < 0:
            text_tail = _clean_pty_text(raw)[-2000:].strip()
            detail = (
                f"命令执行超时 ({timeout}s): heredoc 执行单元未返回。"
                "远端命令已发送 Ctrl+C 终止，连接保持。"
                "如是长任务请使用 js_execute_async。"
            )
            if text_tail:
                detail += f"\n最近终端输出:\n{text_tail}"
            logger.warning(
                f"JumpServer 命令执行超时: target={self._target_host}, timeout={timeout}, "
                f"elapsed_ms={elapsed_ms(start)}, command={truncate_for_log(command)}, "
                f"tail={truncate_for_log(text_tail, 1000)}"
            )
            return "", detail, -1

        text = _clean_pty_text(raw)
        # heredoc 通道自带的收尾标记之后的内容不属于命令输出
        heredoc_end = text.find("__JS_UPLOAD_")
        if heredoc_end > 0:
            text = text[:heredoc_end]

        # 回读里可能同时出现本次输入回显和「上一条命令」的残留（终端整屏重绘），
        # 只有同时含本次 BEGIN 与本次 END 的那个区间才是本次结果；
        # 只到 BEGIN 说明 END 还没回来，需继续读。
        marker_seq = f"{marker}\n"
        begin_seq = f"{marker}_BEGIN\n"
        end_seq = f"{marker}_END"
        begin_pos = text.rfind(begin_seq)
        end_pos = text.rfind(end_seq, begin_pos) if begin_pos >= 0 else -1

        exit_code = 0
        stderr = ""
        if begin_pos >= 0 and end_pos >= 0:
            after = text[end_pos + len(end_seq):].strip()
            # END 之前、BEGIN 之后：输出 → 空行 → exit code → pwd → stderr
            body_start = begin_pos + len(begin_seq)
            marker_pos = text.rfind(marker_seq, body_start, end_pos)
            output = text[body_start:marker_pos] if marker_pos >= 0 else ""
            if marker_pos >= 0:
                tail_lines = text[marker_pos + len(marker_seq):end_pos].strip().splitlines()
                ec_line = tail_lines[0].strip() if tail_lines else ""
                try:
                    exit_code = int(ec_line)
                except ValueError:
                    m = re.search(r"(\d+)", ec_line)
                    if m:
                        exit_code = int(m.group(1))
                stderr = "\n".join(tail_lines[2:]).rstrip()
        else:
            logger.warning(
                f"JumpServer 命令输出缺少完成标记: target={self._target_host}, "
                f"elapsed_ms={elapsed_ms(start)}, command={truncate_for_log(command)}"
            )
            output = text

        # 回显/重绘残留：chunks 累加行、marker 生成行、临时文件回读行
        for lead in ("_js_b=", "_js_m=", "__prf()", "_js_ec="):
            pos = output.rfind(lead)
            if pos >= 0:
                line_end = output.find("\n", pos)
                output = output[line_end + 1:] if line_end >= 0 else ""

        # stty -echo 生效前的回显残留：截到该命令行结束
        for lead in ("stty -echo 2>/dev/null",):
            pos = output.rfind(lead)
            if pos >= 0:
                line_end = output.find("\n", pos)
                output = output[line_end + 1:] if line_end >= 0 else ""
                break

        result = _strip_leading_prompt(_strip_prompt_lines(output.rstrip()))
        result = self._truncate_output(result)
        stderr = self._truncate_output(_strip_leading_prompt(_strip_prompt_lines(stderr)))

        self._last_command_time = time.monotonic()
        return result, stderr, exit_code

    async def _send_heredoc(self, text: str, shell_cmd: str, timeout: int = 30) -> tuple[str, int]:
        """通过 heredoc 向远程 shell 发送文本并通过管道传给 shell_cmd。

        分两步执行: (1) stty -echo 关闭 PTY 回显，(2) 发送 heredoc。
        bash 在步骤 1 执行后、步骤 2 解析前 echo 已关闭，heredoc 数据不回显。
        适用于将任意文本写入远程命令的 stdin，如 "cat >> /tmp/file" 或 "base64 -d > /target"。

        使用 \r (CR) 发送命令，与 execute()/connect() 保持一致。
        stty 不可用时优雅跳过 echo 抑制（数据仍通过 heredoc 写入，仅额外产生回显噪音）。
        """
        await self._ensure_connected()
        async with self._execute_lock:
            return await self._send_heredoc_locked(text, shell_cmd, timeout)

    async def _send_heredoc_locked(self, text: str, shell_cmd: str,
                                   timeout: int = 30) -> tuple[str, int]:
        """_send_heredoc 的无锁版本，供已持有 _execute_lock 的调用方使用。"""
        if not self.connected:
            self._connected_to_target = False
            await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")

        if True:
            marker = f"__JS_UPLOAD_{int(time.time() * 1000000)}_{uuid.uuid4().hex[:8]}__"
            eof = f"JS_MCP_EOF_{uuid.uuid4().hex}"

            # Phase 1: 关闭 PTY 回显。先清理残存数据，发送 stty -echo，
            # 等待命令执行完毕，再排空回显内容。stty 不可用时跳过，不阻塞传输。
            stty_ok = True
            while self._chan.recv_ready():
                self._chan.recv(8192)
            self._chan.send("stty -echo 2>/dev/null; PS2=''\r")
            await asyncio.sleep(0.15)
            while self._chan.recv_ready():
                data = self._chan.recv(8192)
                text_chunk = _decode_pty(data)
                if "not found" in text_chunk.lower() or "no such" in text_chunk.lower():
                    stty_ok = False
                    logger.info(
                        f"stty 不可用（最小容器/Alpine），PTY 回显将保持开启。"
                        f"heredoc 数据写入不受影响，仅产生额外回显噪音。"
                    )
                    break
            if stty_ok:
                # 排空 stty -echo 的回显（命令自身 + 提示符）
                await asyncio.sleep(0.05)
                while self._chan.recv_ready():
                    self._chan.recv(8192)

            # Phase 2: 发送 heredoc。使用 \r (CR) 与 execute/connect 保持一致。
            # 若 stty echo 未关闭（容器环境），数据会回显但不影响写入正确性。
            payload = (
                f"{shell_cmd} <<'{eof}'\r"
                f"{text}\r"
                f"{eof}\r"
                f"_js_ec=$?; stty echo 2>/dev/null; printf '\\r\\n%s:%s\\r\\n' {shlex.quote(marker)} \"$_js_ec\"\r"
            )

            self._chan.sendall(payload)

            all_data = b""
            deadline = time.time() + timeout
            while time.time() < deadline:
                if self._chan.recv_ready():
                    all_data += self._chan.recv(8192)
                    text_so_far = _decode_pty(all_data)
                    match = re.search(rf"{re.escape(marker)}:(-?\d+)", text_so_far)
                    if match:
                        return text_so_far, int(match.group(1))
                else:
                    await asyncio.sleep(0.1)

            # 超时: 发送 Ctrl+C 终止远端，记录诊断信息
            try:
                self._send_all("\x03\r")
                await asyncio.sleep(0.5)
                while self._chan.recv_ready():
                    all_data += self._chan.recv(8192)
            except Exception:
                pass
            tail = _decode_pty(all_data)[-2000:].strip()
            total_bytes_recv = len(all_data)
            logger.warning(
                f"JumpServer heredoc 写入超时: target={self._target_host}, "
                f"timeout={timeout}s, received={total_bytes_recv} bytes, "
                f"stty_ok={stty_ok}, payload_size={len(payload)}"
            )
            return (
                f"heredoc 写入超时 ({timeout}s, 已接收 {total_bytes_recv} bytes, stty_echo={'关闭' if stty_ok else '开启'})。"
                f"最近终端输出:\n{tail}"
            ), -1

    def _target_workspace_dir(self) -> str:
        """目标主机上允许 MCP 上传/下载的专属工作目录。"""
        return f"/tmp/{self._js_username}-ai"

    def _target_tmp_dir(self) -> str:
        """返回当前远端 UID、当前 MCP 会话隔离的临时文件目录。"""
        if self._target_uid is None:
            raise RuntimeError("目标用户 UID 尚未初始化")
        return f"/tmp/js-mcp-{self._target_uid}-{self._session_id}"

    def _target_tmp_archive_dir(self) -> str:
        """返回所有远端用户均可写入的 MCP 临时目录归档根路径。"""
        return "/tmp/for_ai_r_m"

    # ========================================================
    # 资产根发现（三级：配置覆盖 → Core API → listdir 兜底）
    # 设计依据：.scratch/koko-direct-progress/spec.md §5.2
    # ========================================================

    _SPECIAL_SFTP_NODES = ("收藏夹", "_Search", "未分组")

    # 节点树端点：新版（4.x）在前，旧版（3.x）在后
    _API_TREE_PATHS = (
        "/api/v1/perms/users/self/nodes/children-with-assets/tree/",
        "/api/v1/perms/users/nodes/children-with-assets/tree/",
    )

    def invalidate_asset_root(self) -> None:
        """作废资产根缓存，下一次访问触发重新发现。"""
        self._asset_root_cache = None

    def _cached_asset_root(self) -> str | None:
        """未过期的缓存资产根，过期或不存在返回 None。"""
        if not self._asset_root_cache:
            return None
        path, expires_at, _source = self._asset_root_cache
        if time.monotonic() >= expires_at:
            self._asset_root_cache = None
            return None
        return path

    def _remember_asset_root(self, path: str, source: str) -> str:
        self._asset_root_cache = (path, time.monotonic() + self._asset_root_ttl, source)
        self._asset_root_error = ""
        return path

    def _api_bases(self) -> list[str]:
        """返回 API 地址候选；JumpServer SSH 地址通常同时提供 HTTP Core API。"""
        configured = self._js_api_url.rstrip("/")
        bases = [configured] if configured else []
        if self._js_host:
            # 先试 HTTP：现网 Koko/Core 常由同一地址的 80 端口提供 API。
            for base in (f"http://{self._js_host}", f"https://{self._js_host}"):
                if base not in bases:
                    bases.append(base)
        return bases

    def _api_request_json(self, base: str, path: str, *, params: dict | None = None,
                          method: str = "GET", body: dict | None = None) -> object:
        query = urllib.parse.urlencode(params or {})
        url = f"{base.rstrip('/')}{path}" + (f"?{query}" if query else "")
        headers = {"Accept": "application/json", "X-JMS-ORG": self._js_api_org}
        if self._js_api_token:
            headers["Authorization"] = f"{self._js_api_keyword} {self._js_api_token}"
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        with urllib.request.urlopen(request, timeout=self._js_api_timeout) as response:
            return json.loads(response.read().decode("utf-8", errors="replace") or "{}")

    def _ensure_api_token(self, base: str) -> bool:
        """用已有 JumpServer 登录凭据换取 Bearer，避免额外配置 token。"""
        if self._js_api_token:
            return True
        try:
            payload = self._api_request_json(
                base, "/api/v1/authentication/auth/", method="POST",
                body={"username": self._js_username, "password": self._js_password},
            )
            token = payload.get("token") if isinstance(payload, dict) else None
            if not token:
                return False
            self._js_api_token = token
            self._js_api_keyword = payload.get("keyword") or "Bearer"
            return True
        except Exception as e:
            logger.warning(f"JumpServer API 登录失败: base={base}, error={truncate_for_log(e)}")
            return False

    def _asset_root_candidates_from_api(self) -> list[str]:
        """按 IP 查询授权资产，再从节点树还原 SFTP 资产根。

        不依赖资产名称包含 IP：JumpServer 的资产名可以是 example-host，
        真实地址在授权资产 API 的 address 字段中。
        """
        if not self._target_host:
            return []
        for base in self._api_bases():
            if not self._ensure_api_token(base):
                continue
            # 新版 Core API（JumpServer 4.x）：资产自带 address 与所属节点，
            # 节点名 + 资产名正好对应 SFTP 虚拟文件系统的 /Default/<节点>/<资产>。
            try:
                candidates = self._asset_roots_from_self_assets_api(base)
                if candidates:
                    logger.info(
                        f"资产根来自 JumpServer API(self/assets): target={self._target_host}, "
                        f"candidates={candidates}"
                    )
                    return candidates
            except Exception as e:
                logger.warning(
                    f"新版 Core API 资产查询失败，尝试旧版接口: target={self._target_host}, "
                    f"base={base}, error={truncate_for_log(e)}"
                )
            # 旧版 Core API（JumpServer 3.x）
            try:
                candidates = self._asset_roots_from_legacy_api(base)
                if candidates:
                    logger.info(
                        f"资产根来自 JumpServer API(legacy): target={self._target_host}, "
                        f"candidates={candidates}"
                    )
                    return candidates
            except Exception as e:
                logger.warning(
                    f"Core API 资产/节点查询失败，继续尝试其他方式: target={self._target_host}, "
                    f"base={base}, error={truncate_for_log(e)}"
                )
        return []

    def _asset_roots_from_self_assets_api(self, base: str) -> list[str]:
        """新版 /perms/users/self/assets/：直接返回资产 address 与所属节点。"""
        payload = self._api_request_json(base, "/api/v1/perms/users/self/assets/")
        assets = payload if isinstance(payload, list) else (
            payload.get("results", []) if isinstance(payload, dict) else []
        )
        roots: list[str] = []
        for asset in assets:
            if not isinstance(asset, dict):
                continue
            address = asset.get("address") or asset.get("ip")
            if address != self._target_host:
                continue
            name = asset.get("name") or asset.get("hostname")
            if not name:
                continue
            for node in asset.get("nodes") or []:
                node_name = node.get("name") if isinstance(node, dict) else str(node)
                if not node_name:
                    continue
                root = f"/Default/{node_name}/{name}"
                if root not in roots:
                    roots.append(root)
        return roots

    def _asset_roots_from_legacy_api(self, base: str) -> list[str]:
        """旧版 /perms/users/assets/ + nodes/children-with-assets/tree/ 还原。"""
        payload = self._api_request_json(
            base, "/api/v1/perms/users/assets/",
            params={"ip": self._target_host, "limit": 100},
        )
        assets = payload.get("results", []) if isinstance(payload, dict) else []
        assets = [a for a in assets if a.get("ip") == self._target_host]
        if not assets:
            return []
        asset_ids = {a.get("id") for a in assets if a.get("id")}
        tree = self._load_api_asset_tree(base)
        return self._sftp_paths_from_tree(tree, asset_ids)

    def _load_api_asset_tree(self, base: str) -> list:
        """递归读取节点树；不同版本按 ``key`` 分层返回子节点。

        旧版端点 /perms/users/nodes/children-with-assets/tree/，
        新版（4.x）为 /perms/users/self/nodes/children-with-assets/tree/。
        """
        for path in self._API_TREE_PATHS:
            try:
                root = self._api_request_json(base, path)
            except Exception:
                continue
            if isinstance(root, list):
                return self._collect_tree(base, path, list(root))
        return []

    def _collect_tree(self, base: str, path: str, result: list) -> list:
        queue = []
        for item in result:
            data = ((item.get("meta") or {}).get("data") or {}) if isinstance(item, dict) else {}
            if (item.get("meta") or {}).get("type") == "node" and data.get("key"):
                queue.append(str(data["key"]))
        seen = set()
        while queue:
            key = queue.pop(0)
            if key in seen:
                continue
            seen.add(key)
            children = self._api_request_json(base, path, params={"key": key})
            if not isinstance(children, list):
                continue
            result.extend(children)
            for item in children:
                data = ((item.get("meta") or {}).get("data") or {}) if isinstance(item, dict) else {}
                if (item.get("meta") or {}).get("type") == "node" and data.get("key"):
                    queue.append(str(data["key"]))
        return result

    @staticmethod
    def _sftp_paths_from_tree(tree: object, asset_ids: set[str]) -> list[str]:
        """把 JumpServer 平铺节点树的 pId 链还原成 /Default/<node>/<asset>。"""
        if not isinstance(tree, list):
            tree = tree.get("results", []) if isinstance(tree, dict) else []
        nodes: dict[str, tuple[str, str]] = {}
        assets: list[tuple[str, str, str]] = []
        for item in tree:
            if not isinstance(item, dict):
                continue
            meta = item.get("meta") or {}
            data = meta.get("data") or {}
            item_id = str(item.get("id") or data.get("id") or "")
            parent = str(item.get("pId") or "")
            if meta.get("type") == "asset" or item_id in asset_ids:
                if item_id in asset_ids:
                    assets.append((item_id, str(data.get("hostname") or item.get("name") or ""), parent))
            elif item_id:
                value = str(data.get("value") or item.get("name") or "")
                value = value.split(" (", 1)[0]
                nodes[item_id] = (value, parent)

        paths = []
        for _asset_id, name, parent in assets:
            parts = [name]
            seen = set()
            while parent and parent not in seen:
                seen.add(parent)
                node = nodes.get(parent)
                if not node:
                    break
                value, parent = node
                if value and value not in ("收藏夹", "_Search", "未分组"):
                    parts.append(value)
            if parts and parts[-1] == "Default":
                path = "/" + "/".join(reversed(parts))
                if path not in paths:
                    paths.append(path)
        return paths

    def _asset_root_candidates_from_listdir(self, sftp: paramiko.SFTPClient) -> list[str]:
        """三级：遍历 /Default/<节点>/<资产名> 兜底。

        资产目录名形式为 `<资产名>-<IP>`，只认可后缀 `-<IP>` 精确匹配，
        不做"包含 IP 即匹配"的模糊匹配（避免把 .12 与 .120 混淆）。
        """
        target = self._target_host
        if not target:
            return []
        try:
            nodes = sftp.listdir("/Default")
        except OSError as e:
            raise RuntimeError(
                f"JumpServer SFTP 虚拟文件系统不可访问（菜单布局 /Default）。"
                f"请确认 target_host 与 JumpServer 资产名一致，且当前账号有 SFTP 授权。"
                f"底层错误: {e}"
            ) from e

        candidates: list[str] = []
        for node in nodes:
            if node in self._SPECIAL_SFTP_NODES or node.startswith("_"):
                continue
            node_dir = f"/Default/{node}"
            try:
                entries = sftp.listdir(node_dir)
            except OSError:
                continue
            for entry in entries:
                if entry == target or entry.endswith(f"-{target}"):
                    candidates.append(f"{node_dir}/{entry}")
        # 去重并保持顺序
        seen: set[str] = set()
        unique = [c for c in candidates if not (c in seen or seen.add(c))]
        return unique

    def _verify_asset_root(self, sftp: paramiko.SFTPClient, path: str) -> bool:
        """用 listdir 裁决候选资产根是否真实可用。"""
        try:
            sftp.listdir(path)
            return True
        except OSError:
            return False

    def _asset_root_candidates_from_direct_root(
        self, sftp: paramiko.SFTPClient, asset_names: set[str],
    ) -> list[str]:
        """直连模式：Koko 的 SFTP 根直接是 /<资产名>，没有 /Default/<节点> 前缀。

        直连会话本身已绑定唯一资产，根目录只列出该资产（或该用户的授权资产）。
        API 可用时用资产名精确匹配；API 不可用时只在根目录恰好一个候选时采用，
        避免把菜单布局的 /Default 误当成资产层。
        """
        try:
            entries = sftp.listdir("/")
        except OSError:
            return []
        dirs: list[str] = []
        for name in entries:
            if name == "Default" or name in self._SPECIAL_SFTP_NODES or name.startswith(("_", ".")):
                continue
            path = f"/{name}"
            try:
                info = sftp.stat(path)
            except OSError:
                continue
            mode = getattr(info, "st_mode", None)
            if mode is not None and not stat_module.S_ISDIR(mode):
                continue
            dirs.append(name)
        matched = [name for name in dirs if name in asset_names]
        if matched:
            return [f"/{name}" for name in matched]
        if len(dirs) == 1:
            return [f"/{dirs[0]}"]
        return []

    # 旧版资产层直接映射目标机根，这些目录名可据此区分「根」与「账号层」
    _TARGET_ROOT_DIRS = frozenset(
        ("bin", "boot", "dev", "etc", "home", "lib", "lib64", "media", "mnt",
         "opt", "proc", "root", "run", "sbin", "srv", "sys", "tmp", "usr", "var")
    )

    def _resolve_sftp_account_layer(self, sftp: paramiko.SFTPClient, asset_path: str) -> str:
        """把资产层解析到账号层。

        新版 Koko 在资产层下按账号分目录（如 appuser / appuser(ssh key)），
        账号层才映射到目标机 /tmp；旧版资产层直接映射目标机根，没有账号层。
        两者都用 listdir 判定：出现系统根目录即旧版，否则按账号名选择。
        """
        try:
            entries = sftp.listdir_attr(asset_path)
        except AttributeError:
            # 极简 SFTP 实现没有 listdir_attr：退回无属性的 listdir，按名字判定
            try:
                names = sftp.listdir(asset_path)
            except OSError:
                return asset_path
            return asset_path if self._TARGET_ROOT_DIRS & set(names) else (
                self._pick_account_dir(asset_path, names)
            )
        except OSError:
            return asset_path
        dirs = [item.filename for item in entries if stat_module.S_ISDIR(item.st_mode)]
        if not dirs:
            return asset_path
        if self._TARGET_ROOT_DIRS & set(dirs):
            return asset_path  # 旧版：资产层就是目标机根
        return self._pick_account_dir(asset_path, dirs)

    def _pick_account_dir(self, asset_path: str, dirs: list[str]) -> str:
        """在账号层里选出账号目录；没有条目时保持资产层不动。"""
        if not dirs:
            return asset_path
        if self._asset_account:
            for name in dirs:
                if name == self._asset_account or name.startswith(f"{self._asset_account} "):
                    return posixpath.join(asset_path, name)
        # 账号可能有密码/密钥两种方式，优先非密钥（与交互式登录默认一致）
        for name in dirs:
            if "ssh key" not in name.lower():
                return posixpath.join(asset_path, name)
        return posixpath.join(asset_path, sorted(dirs)[0])

    def _resolve_asset_root(self, sftp: paramiko.SFTPClient, force: bool = False,
                            mode: str = "") -> str:
        """同步解析资产根：按实际连接方式只解析对应的一种布局。

        menu 会话的根是 /Default/<节点>/<资产>/<账号>；
        direct 会话的根是 /<资产名>/<账号>。连接方式在连接建立时已确定，
        执行阶段不再在两种布局之间试探。
        """
        if not force:
            cached = self._cached_asset_root()
            if cached:
                return cached

        layout = (mode or self._active_connect_mode or self._connect_mode or "menu").lower()
        if layout == "direct":
            return self._resolve_direct_asset_root(sftp)
        return self._resolve_menu_asset_root(sftp)

    def _resolve_menu_asset_root(self, sftp: paramiko.SFTPClient) -> str:
        """菜单布局：Core API 候选 → /Default 下按资产名兜底。"""
        for candidate in self._asset_root_candidates_from_api():
            if self._verify_asset_root(sftp, candidate):
                account_root = self._resolve_sftp_account_layer(sftp, candidate)
                logger.info(f"资产根来自 Core API: {account_root}")
                return self._remember_asset_root(account_root, "api")
            logger.warning(f"Core API 候选资产根不可用，继续尝试: {candidate}")

        candidates = self._asset_root_candidates_from_listdir(sftp)
        if len(candidates) == 1:
            account_root = self._resolve_sftp_account_layer(sftp, candidates[0])
            logger.info(f"资产根来自 listdir 发现: {account_root}")
            return self._remember_asset_root(account_root, "listdir")
        if not candidates:
            raise RuntimeError(
                f"未找到目标主机 {self._target_host} 的资产根。"
                f"已扫描 /Default 下的所有节点。请确认该资产在 JumpServer 中存在且当前账号有权限，"
                f"请确认 JumpServer API 账号有权限查询该资产，且 SFTP 账号能访问该资产。"
            )
        raise RuntimeError(
            f"目标主机 {self._target_host} 命中多个资产根，无法唯一确定：\n  "
            + "\n  ".join(candidates)
            + "\n请检查 JumpServer 资产授权和节点归属。"
        )

    def _resolve_direct_asset_root(self, sftp: paramiko.SFTPClient) -> str:
        """直连布局：根目录直接列出资产名，用 Core API 的资产名精确匹配。"""
        api_candidates = self._asset_root_candidates_from_api()
        asset_names = {posixpath.basename(c.rstrip("/")) for c in api_candidates if c}
        candidates = self._asset_root_candidates_from_direct_root(sftp, asset_names)
        if len(candidates) == 1:
            account_root = self._resolve_sftp_account_layer(sftp, candidates[0])
            logger.info(f"资产根来自直连 SFTP 根: {account_root}")
            return self._remember_asset_root(account_root, "direct-root")
        if not candidates:
            raise RuntimeError(
                f"直连模式未找到目标主机 {self._target_host} 的 SFTP 资产根。"
                f"直连会话的根目录应为 /<资产名>；请确认资产已授权、账号有 SFTP 权限，"
                f"且 Core API 能返回该资产名。API 候选: {api_candidates or '(无)'}。"
            )
        raise RuntimeError(
            f"直连模式命中多个 SFTP 资产根，无法唯一确定：\n  "
            + "\n  ".join(candidates)
            + "\n请检查 JumpServer 资产授权，或显式配置 asset_account。"
        )

    def _prime_asset_root_at_connect(self) -> None:
        """连接建立时确认 SFTP 根，避免执行阶段才发现文件通道不可用。

        布局由实际连接方式唯一决定（menu/direct），这里只做一次确认并缓存。
        确认失败不阻断连接（命令仍可回退 PTY），但会记录原因并在状态查询里暴露。
        """
        self._asset_root_error = ""
        mode = (self._active_connect_mode or "menu").lower()
        sftp = None
        try:
            sftp = self._client.open_sftp()
            root = self._resolve_asset_root(sftp, force=True, mode=mode)
            logger.info(f"连接时已确认 SFTP 根: mode={mode}, root={root}")
        except Exception as e:
            self._asset_root_error = f"{type(e).__name__}: {e}"
            logger.warning(
                f"连接时未能确认 SFTP 根（{mode} 模式），文件工具将不可用: "
                f"target={self._target_host}, error={truncate_for_log(e)}"
            )
        finally:
            if sftp is not None:
                try:
                    sftp.close()
                except Exception:  # noqa: BLE001 - 关闭失败不影响主流程
                    pass

    async def _ensure_asset_root(self, sftp: paramiko.SFTPClient, force: bool = False) -> str:
        """异步包装：把阻塞的发现流程放到线程池执行。"""
        return await asyncio.to_thread(self._resolve_asset_root, sftp, force)

    def _asset_sftp_root(self) -> str:
        """当前已知的资产根（未发现时返回空串，调用方应使用 _ensure_asset_root）。"""
        cached = self._cached_asset_root()
        return cached or ""

    def _normalize_workspace_path(self, remote_path: str) -> str:
        """规范化用户传入路径，并限制在 /tmp/<jumpserver-username>-ai/ 内。"""
        raw = (remote_path or "").replace("\\", "/").strip()
        if not raw:
            raise ValueError("remote_path 不能为空")
        if raw.startswith(("/Default", "/收藏夹")):
            raise ValueError("不允许直接传 JumpServer SFTP 虚拟路径，请使用工作目录内的文件名或相对路径")

        workspace = self._target_workspace_dir()
        if raw.startswith("/"):
            target_path = posixpath.normpath(raw)
        else:
            rel_path = posixpath.normpath(raw)
            if rel_path in ("", ".") or rel_path == ".." or rel_path.startswith("../"):
                raise ValueError("remote_path 不能使用空路径、当前目录或上级目录")
            target_path = posixpath.join(workspace, rel_path)

        if target_path == workspace:
            raise ValueError(f"remote_path 必须包含文件名，不能直接指向工作目录 {workspace}")
        if not target_path.startswith(workspace + "/"):
            raise ValueError(f"remote_path 只能位于目标主机工作目录 {workspace}/ 下")
        return target_path

    def _target_path_to_sftp_path(self, target_path: str, asset_root: str = "") -> str:
        """把目标主机 /tmp 下的工作目录路径映射为 JumpServer SFTP 虚拟路径。"""
        workspace_prefix = "/tmp/"
        if not target_path.startswith(workspace_prefix):
            raise ValueError(f"仅支持目标主机 /tmp 下路径: {target_path}")
        root = asset_root or self._asset_sftp_root()
        if not root:
            raise RuntimeError("资产根尚未解析，无法映射 SFTP 路径")
        return posixpath.join(root, target_path[len(workspace_prefix):])

    def _ensure_sftp_parent_dir(self, sftp: paramiko.SFTPClient, sftp_path: str,
                                asset_root: str = "") -> None:
        """确保 SFTP 目标文件的父目录存在，仅创建目标资产目录下的子目录。"""
        parent = posixpath.dirname(sftp_path)
        root = asset_root or self._asset_sftp_root()
        if not root:
            raise RuntimeError("资产根尚未解析，无法创建 SFTP 目录")
        if parent in ("", "/", root):
            return
        if not parent.startswith(root + "/"):
            return

        # 先通过 listdir 验证资产 root 可访问（触发 JumpServer Koko 资产加载）
        try:
            sftp.listdir(root)
        except OSError as e:
            raise RuntimeError(
                f"JumpServer SFTP 资产目录不可访问: {root}。"
                f"请确认 target_host 与 JumpServer 资产名/IP 一致。"
                f"底层错误: {e}"
            )

        current = root
        rel_parts = parent[len(root):].strip("/").split("/")
        for part in rel_parts:
            if not part:
                continue
            current = posixpath.join(current, part)
            try:
                sftp.stat(current)
            except OSError:
                sftp.mkdir(current)

    async def _upload_via_sftp(self, local_path: str, target_path: str,
                               size: int, start: float) -> str:
        """通过 JumpServer SFTP 上传文件到目标主机（内部方法）。

        Raises:
            任何 SFTP 异常均向上抛出，由调用方决定降级策略。
        """
        asset_root = ""
        logger.info(
            f"JumpServer SFTP 上传开始: target={self._target_host}, local={local_path}, "
            f"remote={target_path}, size={size / 1048576:.2f}MB"
        )

        sftp = await asyncio.to_thread(self._client.open_sftp)
        try:
            # 解析资产根（三级发现，结果缓存）；随后显式 chdir 进入该资产
            # （SFTP channel 独立于交互式 PTY shell，需单独选择资产）
            asset_root = await self._ensure_asset_root(sftp)
            sftp_path = self._target_path_to_sftp_path(target_path, asset_root)
            await asyncio.to_thread(sftp.chdir, asset_root)
            await asyncio.to_thread(self._ensure_sftp_parent_dir, sftp, sftp_path, asset_root)
            await asyncio.to_thread(sftp.put, local_path, sftp_path)
            stat = await asyncio.to_thread(sftp.stat, sftp_path)
            if stat.st_size != size:
                raise RuntimeError(
                    f"SFTP 上传大小校验失败: remote={stat.st_size}, expected={size}"
                )
        finally:
            await asyncio.to_thread(sftp.close)

        logger.info(
            f"JumpServer SFTP 上传完成: target={self._target_host}, remote={target_path}, "
            f"size={size / 1048576:.2f}MB, elapsed_ms={elapsed_ms(start)}"
        )
        return f"上传成功: {local_path} → {self._target_host}:{target_path}  ({self._fmt_size(size)})"

    @audit.trace_async(
        "sftp",
        "upload",
        target=lambda self: str(getattr(self, "_target_host", "")),
        request=lambda self, local_path, remote_path: {
            "local_path": local_path,
            "remote_path": remote_path,
        },
    )
    async def upload(self, local_path: str, remote_path: str) -> str:
        """上传本地文件到目标主机。优先 JumpServer SFTP；失败时按配置决定是否降级 base64。

        文件只能写入目标机 /tmp/<jumpserver-username>-ai/ 目录下。

        Args:
            local_path: 本地文件完整路径
            remote_path: 文件名/相对路径，或 /tmp/<jumpserver-username>-ai/ 下的绝对路径
        """
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")
        if self._client is None:
            raise ConnectionError("JumpServer SSH 客户端未创建")
        if not os.path.isfile(local_path):
            raise FileNotFoundError(f"本地文件不存在: {local_path}")

        size = os.path.getsize(local_path)
        target_path = self._normalize_workspace_path(remote_path)

        # 优先 SFTP（快速、二进制传输）
        sftp_error = None
        try:
            return await self._upload_via_sftp(
                local_path, target_path, size, time.monotonic(),
            )
        except Exception as e:
            sftp_error = e
            if not self._base64_fallback:
                # 默认不再静默降级：静默降级会掩盖资产根/etc 配置错误
                raise RuntimeError(
                    f"SFTP 上传失败，且未启用 base64 逃生舱（base64_fallback=false）。\n"
                    f"  目标主机: {self._target_host}\n"
                    f"  目标路径: {target_path}\n"
                    f"  资产根: {self._asset_sftp_root() or '未解析'}\n"
                    f"  错误: {truncate_for_log(e)}\n"
                    f"排查建议: 确认 JumpServer API 资产查询和 SFTP 资产授权；"
                    f"确需降级可显式开启 base64_fallback。"
                ) from e
            logger.warning(
                f"SFTP 上传失败，降级到 base64 传输: target={self._target_host}, "
                f"error={truncate_for_log(e)}"
            )

        # 降级到 base64 + heredoc（通过 PTY shell，无需 SFTP 通道）
        try:
            return await self._upload_via_base64(local_path, target_path)
        except Exception as base64_error:
            raise RuntimeError(
                f"文件上传失败: SFTP 和 base64 两种方式均不可用。\n"
                f"  SFTP 错误: {truncate_for_log(sftp_error)}\n"
                f"  base64 错误: {truncate_for_log(base64_error)}\n"
                f"  目标主机: {self._target_host}\n"
                f"  目标路径: {target_path}"
            ) from base64_error

    async def _upload_via_base64(self, local_path: str, remote_path: str) -> str:
        """通过 base64 + heredoc 分段传输文件到目标主机。

        SFTP 不可用时的降级方案。将文件分块（512KB/chunk）base64 编码后
        通过 PTY heredoc 写入远程临时文件，最后解码到目标路径。

        仅作为 upload() 内部的降级路径，不建议外部直接调用。
        """
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")
        if not os.path.isfile(local_path):
            raise FileNotFoundError(f"本地文件不存在: {local_path}")
        size = os.path.getsize(local_path)

        # 512KB raw per chunk — 平衡 PTY 缓冲区压力与往返次数。
        # 1MB 在 K8s 高负载环境下 PTY heredoc 可能超时（60s），减半降低风险。
        raw_chunk_size = 512 * 1024
        line_width = 2048                # wide lines → fewer PS2 prompts, safe below 4096 PTY buffer
        chunk_count = (size + raw_chunk_size - 1) // raw_chunk_size
        upload_id = uuid.uuid4().hex[:12]
        stage_b64 = f"{self._target_tmp_dir()}/js-mcp-upload-{upload_id}.b64"
        start = time.monotonic()
        logger.info(
            f"JumpServer 上传开始: target={self._target_host}, local={local_path}, "
            f"remote={remote_path}, size={size / 1048576:.2f}MB, chunks={chunk_count}"
        )

        cleanup_needed = False
        try:
            # 创建空临时文件
            _, stderr, ec = await self.execute(f"> {shlex.quote(stage_b64)}", timeout=10)
            if ec != 0:
                raise RuntimeError(f"无法创建上传临时文件 {stage_b64}: {stderr}")
            cleanup_needed = True

            # 分块编码写入
            with open(local_path, "rb") as f:
                for chunk_index, raw_chunk in enumerate(
                    iter(lambda: f.read(raw_chunk_size), b""), start=1
                ):
                    chunk_elapsed = elapsed_ms(start)
                    pct = chunk_index / chunk_count * 100
                    # 估算剩余时间（基于已完成 chunk 的平均耗时）
                    avg_per_chunk = chunk_elapsed / chunk_index
                    eta_ms = avg_per_chunk * (chunk_count - chunk_index)
                    logger.info(
                        f"JumpServer base64 上传进度: target={self._target_host}, "
                        f"chunk {chunk_index}/{chunk_count} ({pct:.0f}%), "
                        f"已耗时 {chunk_elapsed / 1000:.1f}s, "
                        f"预计剩余 {eta_ms / 1000:.1f}s, "
                        f"remote={remote_path}"
                    )
                    encoded = base64.b64encode(raw_chunk).decode("ascii")
                    encoded = "\n".join(
                        encoded[i:i + line_width]
                        for i in range(0, len(encoded), line_width)
                    )
                    stdout, ec = await self._send_heredoc(
                        encoded,
                        f"cat >> {shlex.quote(stage_b64)}",
                        timeout=120,  # 512KB chunk 在慢链路/高负载 K8s 下需要更长超时
                    )
                    if ec != 0:
                        raise RuntimeError(
                            f"写入第 {chunk_index}/{chunk_count} 块失败 (退出码 {ec})。"
                            f"stderr: {stdout}"
                        )

            # 解码到目标路径
            _, stderr, ec = await self.execute(
                f"base64 -d {shlex.quote(stage_b64)} > {shlex.quote(remote_path)}"
            )
            if ec != 0:
                raise RuntimeError(f"base64 解码写入目标文件失败。stderr: {stderr}")
        finally:
            if cleanup_needed:
                try:
                    _, cleanup_stderr, cleanup_ec = await self.execute(
                        f": > {shlex.quote(stage_b64)} 2>/dev/null", timeout=10
                    )
                    if cleanup_ec != 0:
                        logger.warning(
                            f"JumpServer 上传临时文件清理失败: target={self._target_host}, "
                            f"stage_b64={stage_b64}, stderr={truncate_for_log(cleanup_stderr)}"
                        )
                except Exception as e:
                    logger.warning(
                        f"JumpServer 上传临时文件清理异常: target={self._target_host}, "
                        f"stage_b64={stage_b64}, error={truncate_for_log(e)}"
                    )

        elapsed = elapsed_ms(start)
        logger.info(
            f"JumpServer 上传完成: target={self._target_host}, remote={remote_path}, "
            f"size={size / 1048576:.2f}MB, chunks={chunk_count}, elapsed_ms={elapsed}"
        )
        return f"上传成功: {local_path} → {self._target_host}:{remote_path}  ({self._fmt_size(size)}) [base64]"

    async def _download_via_base64(self, target_path: str, local_path: str,
                                   sftp_error: Exception | None = None) -> str:
        """SFTP 不可用时的降级方案：通过 base64 命令传输文件内容。

        通过 PTY execute() 在目标主机上执行 base64 编码命令，
        将 stdout 中的 base64 数据解码后写入本地文件。
        分块传输大文件，含进度日志和大小校验。
        """
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")

        start = time.monotonic()

        # 1. 获取远程文件大小
        size_stdout, size_stderr, size_ec = await self.execute(
            f"wc -c < {shlex.quote(target_path)} 2>/dev/null || "
            f"stat -c%s {shlex.quote(target_path)} 2>/dev/null || echo -1",
            timeout=10,
        )
        try:
            # execute() stdout 可能包含 shell 提示符残留，取最后一段数字
            tokens = size_stdout.strip().split()
            size = int(tokens[-1]) if tokens else -1
        except (ValueError, IndexError):
            size = -1
        if size < 0:
            raise RuntimeError(
                f"无法获取远程文件大小: {target_path} (stat/wc 均失败)"
            )

        # 2. 空文件直接创建
        if size == 0:
            open(local_path, "wb").close()
            logger.info(
                f"JumpServer base64 下载完成 (空文件): target={self._target_host}, "
                f"remote={target_path}, local={local_path}"
            )
            return (
                f"下载成功: {self._target_host}:{target_path} → {local_path}  "
                f"(0 B) [base64]"
            )

        # 3. 分块读取（与 _upload_via_base64 一致的 chunk 大小）
        RAW_CHUNK_SIZE = 1024 * 1024  # 1MB raw per chunk
        chunk_count = max(1, (size + RAW_CHUNK_SIZE - 1) // RAW_CHUNK_SIZE)
        logger.info(
            f"JumpServer base64 下载开始: target={self._target_host}, "
            f"remote={target_path}, local={local_path}, "
            f"size={size / 1048576:.2f}MB, chunks={chunk_count}"
        )

        chunk_timeout = max(60, chunk_count * 15)
        try:
            with open(local_path, "wb") as f:
                for chunk_idx in range(chunk_count):
                    chunk_elapsed = elapsed_ms(start)
                    pct = (chunk_idx + 1) / chunk_count * 100
                    avg_per_chunk = chunk_elapsed / (chunk_idx + 1)
                    eta_ms = avg_per_chunk * (chunk_count - chunk_idx - 1)
                    logger.info(
                        f"JumpServer base64 下载进度: target={self._target_host}, "
                        f"chunk {chunk_idx + 1}/{chunk_count} ({pct:.0f}%), "
                        f"已耗时 {chunk_elapsed / 1000:.1f}s, "
                        f"预计剩余 {eta_ms / 1000:.1f}s, "
                        f"remote={target_path}"
                    )

                    if chunk_count == 1:
                        # 单块：直接 base64 整个文件
                        cmd = f"base64 -w 0 {shlex.quote(target_path)}"
                    else:
                        cmd = (
                            f"dd if={shlex.quote(target_path)} bs=1M "
                            f"skip={chunk_idx} count=1 2>/dev/null | base64 -w 0"
                        )

                    b64_stdout, b64_stderr, b64_ec = await self.execute(
                        cmd, timeout=chunk_timeout,
                    )
                    if b64_ec != 0:
                        # base64 -w 0 不可用时回退（Python b64decode 忽略空白）
                        if ("invalid option" in b64_stderr.lower()
                                or "illegal option" in b64_stderr.lower()):
                            cmd_no_w = cmd.replace(" -w 0", "")
                            b64_stdout, b64_stderr, b64_ec = await self.execute(
                                cmd_no_w, timeout=chunk_timeout,
                            )
                    if b64_ec != 0:
                        raise RuntimeError(
                            f"读取远程文件第 {chunk_idx + 1}/{chunk_count} 块失败 "
                            f"(退出码 {b64_ec}): {b64_stderr}"
                        )

                    try:
                        raw = base64.b64decode(b64_stdout)
                    except Exception as decode_err:
                        raise RuntimeError(
                            f"base64 解码第 {chunk_idx + 1}/{chunk_count} 块失败: "
                            f"{decode_err}"
                        ) from decode_err

                    f.write(raw)

        except Exception:
            # 部分下载的文件清理
            try:
                os.remove(local_path)
            except OSError:
                pass
            raise

        # 4. 校验大小
        local_size = os.path.getsize(local_path)
        if local_size != size:
            os.remove(local_path)
            raise RuntimeError(
                f"base64 下载大小校验失败: remote={size}, local={local_size}, "
                f"path={target_path}"
            )

        elapsed = elapsed_ms(start)
        logger.info(
            f"JumpServer base64 下载完成: target={self._target_host}, "
            f"remote={target_path}, local={local_path}, "
            f"size={size / 1048576:.2f}MB, chunks={chunk_count}, elapsed_ms={elapsed}"
        )
        return (
            f"下载成功: {self._target_host}:{target_path} → {local_path}  "
            f"({self._fmt_size(size)}) [base64]"
        )

    @audit.trace_async(
        "sftp",
        "download",
        target=lambda self: str(getattr(self, "_target_host", "")),
        request=lambda self, remote_path, local_path: {
            "remote_path": remote_path,
            "local_path": local_path,
        },
    )
    async def download(self, remote_path: str, local_path: str) -> str:
        """通过 JumpServer 从目标主机下载工作目录内的文件。优先 SFTP，失败时降级 base64。"""
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")
        if self._client is None:
            raise ConnectionError("JumpServer SSH 客户端未创建")

        target_path = self._normalize_workspace_path(remote_path)
        local_dir = os.path.dirname(os.path.abspath(local_path))
        os.makedirs(local_dir, exist_ok=True)

        # --- Phase 1: 优先 SFTP ---
        sftp_error = None
        remote_stat = None
        start = time.monotonic()
        sftp = await asyncio.to_thread(self._client.open_sftp)
        try:
            # 解析资产根（三级发现，结果缓存）并进入该资产
            asset_root = await self._ensure_asset_root(sftp)
            sftp_path = self._target_path_to_sftp_path(target_path, asset_root)
            logger.info(
                f"JumpServer SFTP 下载开始: target={self._target_host}, remote={target_path}, "
                f"sftp_path={sftp_path}, local={local_path}"
            )
            await asyncio.to_thread(sftp.chdir, asset_root)
            try:
                remote_stat = await asyncio.to_thread(sftp.stat, sftp_path)
            except OSError as e:
                sftp_error = e
            if sftp_error is None and stat_module.S_ISDIR(remote_stat.st_mode):
                sftp_error = IsADirectoryError(f"远程路径是目录 ({target_path})")
            if sftp_error is None:
                await asyncio.to_thread(sftp.get, sftp_path, local_path)
        finally:
            await asyncio.to_thread(sftp.close)

        if sftp_error is None:
            local_size = os.path.getsize(local_path)
            if local_size != remote_stat.st_size:
                err_msg = (
                    f"下载失败: 文件大小校验失败 ({target_path})，"
                    f"remote={remote_stat.st_size}, local={local_size}"
                )
                logger.warning(
                    f"JumpServer SFTP 下载大小校验失败: target={self._target_host}, "
                    f"remote={target_path}, expected={remote_stat.st_size}, got={local_size}"
                )
                # 大小校验失败不触发降级 — 文件已落地但内容不完整
                return err_msg

            logger.info(
                f"JumpServer SFTP 下载完成: target={self._target_host}, remote={target_path}, "
                f"local={local_path}, size={local_size / 1048576:.2f}MB, elapsed_ms={elapsed_ms(start)}"
            )
            return f"下载成功: {self._target_host}:{target_path} → {local_path}  ({self._fmt_size(local_size)})"

        # --- Phase 2: 降级到 base64 ---
        # 「文件不存在 / 是目录」是业务结果而非通道故障：直接说清楚，
        # 避免误报成「SFTP 不可用」让人去排查堡垒机。
        if isinstance(sftp_error, FileNotFoundError):
            return f"下载失败: 远程文件不存在 ({target_path})"
        if isinstance(sftp_error, IsADirectoryError):
            return f"下载失败: 远程路径是目录 ({target_path})"
        if not self._base64_fallback:
            return (
                f"文件下载失败: SFTP 不可用，且未启用 base64 逃生舱（base64_fallback=false）。\n"
                f"  目标主机: {self._target_host}\n"
                f"  目标路径: {target_path}\n"
                f"  资产根: {self._asset_sftp_root() or '未解析'}\n"
                f"  错误: {truncate_for_log(sftp_error)}"
            )
        logger.warning(
            f"SFTP 下载失败，降级到 base64 传输: target={self._target_host}, "
            f"remote={target_path}, error={truncate_for_log(sftp_error)}"
        )

        try:
            return await self._download_via_base64(
                target_path, local_path, sftp_error=sftp_error,
            )
        except FileNotFoundError:
            return f"下载失败: 远程文件不存在 ({target_path})"
        except IsADirectoryError:
            return f"下载失败: 远程路径是目录 ({target_path})"
        except Exception as base64_error:
            return (
                f"文件下载失败: SFTP 和 base64 两种方式均不可用。\n"
                f"  SFTP 错误: {truncate_for_log(sftp_error)}\n"
                f"  base64 错误: {truncate_for_log(base64_error)}\n"
                f"  目标主机: {self._target_host}\n"
                f"  目标路径: {target_path}"
            )

    def _send_all(self, data: str) -> None:
        """确保数据完整发送到 PTY channel（paramiko send() 可能部分发送）。

        对于交互式 PTY channel，send() 在缓冲区满时可能只发送部分数据。
        此方法循环调用 send() 直到全部发送完毕或 channel 关闭。
        """
        encoded = data.encode("utf-8")
        total = len(encoded)
        sent_total = 0
        while encoded:
            sent = self._chan.send(encoded)
            if sent == 0:
                raise ConnectionError(
                    f"PTY channel send 返回 0 (channel 可能已关闭): "
                    f"已发送 {sent_total}/{total} bytes"
                )
            sent_total += sent
            encoded = encoded[sent:]

    def close(self):
        """关闭连接。"""
        if self._connected_to_target and self.connected and self._target_uid is not None:
            try:
                alive, probe_tail = self._probe_target_shell(timeout=2)
                if alive:
                    archived, archive_tail, archive_target = self._archive_target_tmp_dir(timeout=5)
                    if archived:
                        logger.info(
                            f"JumpServer 会话临时目录已归档: target={self._target_host}, "
                            f"uid={self._target_uid}, archive={archive_target}"
                        )
                    else:
                        logger.warning(
                            f"JumpServer 会话临时目录归档失败: target={self._target_host}, "
                            f"uid={self._target_uid}, archive={archive_target}, "
                            f"tail={truncate_for_log(archive_tail, 1000)}"
                        )
                else:
                    logger.warning(
                        f"JumpServer 关闭连接时目标 shell 不可用，跳过临时目录归档: "
                        f"target={self._target_host}, tail={truncate_for_log(probe_tail, 500)}"
                    )
            except Exception as e:
                logger.warning(
                    f"JumpServer 会话临时目录归档异常: target={self._target_host}, "
                    f"uid={self._target_uid}, error={truncate_for_log(e)}"
                )
        if self._chan:
            self._chan.close()
        if self._client:
            self._client.close()
        self._connected_to_target = False
        self._connecting = False
        self._target_uid = None
        self._last_command_time = 0.0

    def reconnect(self, timeout: int = 30) -> str:
        """使用上次连接参数重新建立 JumpServer 连接并导航到目标主机。"""
        if not self._js_host or not self._js_username:
            return "重连失败: 没有已保存的连接参数"
        try:
            self.close()
        except Exception:
            pass
        try:
            self.connect(self._js_host, self._js_port, self._js_username,
                         self._js_password, self._target_host, timeout=timeout)
            return f"重连成功: JumpServer {self._js_host}:{self._js_port} → {self._target_host}"
        except Exception as e:
            return f"重连失败: {e}"

    # ============================================================
    # 异步任务管理 (后台执行 + 轮询)
    # ============================================================

    def _gen_job_id(self) -> str:
        return uuid.uuid4().hex[:8]

    @audit.trace_async(
        "ssh",
        "exec_async",
        target=lambda self: str(getattr(self, "_target_host", "")),
        request=lambda self, command: {"command": command},
    )
    async def execute_async(self, command: str) -> dict:
        """后台启动命令，立即返回 job 信息。命令输出写入远程临时文件，通过 job_id 轮询。"""
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("JumpServer 连接未建立或已断开")

        job_id = self._gen_job_id()
        tmp = self._target_tmp_dir()
        out_f = f"{tmp}/js-mcp-{job_id}.stdout"
        err_f = f"{tmp}/js-mcp-{job_id}.stderr"
        exit_f = f"{tmp}/js-mcp-{job_id}.exit"
        pid_f = f"{tmp}/js-mcp-{job_id}.pid"

        # 空命令在下面的 `( ... )` 里会变成空子 shell，sh 直接报语法错误
        # （退出文件也不写，状态查询只能得到 -1）；用 `:` 表示无操作，
        # 与同步通道对空命令返回空输出的行为保持一致。
        raw_command = command
        if not command.strip():
            command = ":"

        # PID 由被启动的 shell 自己写入：setsid 会 fork，外层 $! 的进程可能立即退出，
        # 用它判活会误判为"已结束"，因此以脚本内的 $$ 为准。
        # 命令放进子 shell：命令里的 exit N 只结束命令本身，不会吞掉收尾逻辑。
        script = (
            f"echo $$ > {shlex.quote(pid_f)}\n"
            f"(\n{command}\n)\n"
            f"rc=$?\n"
            f"echo \"$rc\" > {shlex.quote(exit_f)}\n"
            f"exit \"$rc\""
        )
        shell_cmd = f"sh -c {shlex.quote(script)}"
        nohup_cmd = (
            f"mkdir -p {shlex.quote(tmp)} 2>/dev/null; "
            f"(if command -v setsid >/dev/null 2>&1; then "
            f"setsid nohup {shell_cmd} > {shlex.quote(out_f)} 2> {shlex.quote(err_f)} & "
            f"else nohup {shell_cmd} > {shlex.quote(out_f)} 2> {shlex.quote(err_f)} & fi); "
            f"i=0; while [ $i -lt 20 ] && [ ! -s {shlex.quote(pid_f)} ]; do "
            f"sleep 0.1; i=$((i+1)); done; "
            f"printf '\\nPID:%s\\n' \"$(cat {shlex.quote(pid_f)} 2>/dev/null)\""
        )

        stdout, stderr, ec = await self.execute(nohup_cmd, timeout=30)
        if ec != 0:
            raise RuntimeError(f"启动后台命令失败 (exit {ec}): {stderr}")

        # PID 带标记回读：新版 Koko 的终端重绘可能把相邻行粘连，
        # 按独立成行的纯数字解析不可靠。
        pid_match = re.search(r"PID:(\d+)", stdout)
        if not pid_match:
            raise RuntimeError(f"无法解析 PID，输出: {stdout}")
        pid_str = pid_match.group(1)

        job = {
            "job_id": job_id,
            "pid": int(pid_str),
            "command": raw_command,
            "out_f": out_f,
            "err_f": err_f,
            "exit_f": exit_f,
            "pid_f": pid_f,
            "status": "running",
            "exit_code": None,
            "start_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        self._jobs[job_id] = job
        return dict(job)

    async def get_job_status(self, job_id: str, tail_lines: int = 50,
                             cursor: int | None = None) -> dict:
        """查询 job 状态与输出。

        cursor=None 时保持旧行为（返回最近 tail_lines 行）；
        传入 cursor 时返回**自该字节偏移以来的新增内容**，并在结果里给出 next_cursor，
        调用方下次带回来即可拿到增量（不重复、不遗漏）。
        """
        job = self._jobs.get(job_id)
        if not job:
            raise ValueError(f"Job 不存在: {job_id}")

        if job.get("status") == "killed":
            result = dict(job)
            result["stdout"] = "(无输出)"
            result["stderr"] = "(无 stderr)"
            return result


        next_cursor = cursor
        size_out = ""
        stdout_part = ""
        stderr_part = ""
        tail_n = max(1, min(tail_lines, 500))
        start = 0 if cursor is None else max(0, int(cursor))
        reader = f"tail -n {tail_n}" if cursor is None else f"tail -c +{start + 1}"
        # 一次远程调用同时取回：状态、out/err 的增量片段、以及新字节偏移。
        # 拆成多次调用会有竞态（读 size 与读 tail 之间文件在增长），导致重复/漏行；
        # 而且每次 heredoc 调用 0.5-1s，3 次就把轮询压到 ~2s，增量粒度变粗。
        combined = (
            f"if test -f {shlex.quote(job['exit_f'])}; then "
            f"echo \"S:done:$(cat {shlex.quote(job['exit_f'])} 2>/dev/null || echo -1)\"; "
            f"elif kill -0 {job['pid']} 2>/dev/null; then echo 'S:alive'; "
            f"else echo 'S:dead:-1'; fi; "
            f"echo \"SIZE:$(wc -c < {shlex.quote(job['out_f'])} 2>/dev/null)\"; "
            f"echo '@@OUT@@'; "
            f"{reader} {shlex.quote(job['out_f'])} 2>/dev/null; "
            f"echo '@@ERR@@'; "
            f"{reader} {shlex.quote(job['err_f'])} 2>/dev/null; "
            f"echo '@@END@@'"
        )
        combined_out, check_err, check_ec = await self.execute(combined, timeout=15)
        status_out = ""
        if "@@OUT@@" not in combined_out:
            # 合并输出的分隔标记没回来（链路抖动/输出被截断）：单独补一次状态查询，
            # 绝不能在没读到状态时当成"任务已结束"。
            logger.warning(
                f"job 状态查询缺少分隔标记，降级为单独查询: job={job_id}, "
                f"tail={truncate_for_log(combined_out, 300)}"
            )
            fallback_out, _, _ = await self.execute(
                f"if test -f {shlex.quote(job['exit_f'])}; then "
                f"echo \"done:$(cat {shlex.quote(job['exit_f'])} 2>/dev/null || echo -1)\"; "
                f"elif kill -0 {job['pid']} 2>/dev/null; then echo alive; "
                f"else echo unknown; fi",
                timeout=10,
            )
            status_out = fallback_out.strip().splitlines()[-1].strip() if fallback_out.strip() else "unknown"
        else:
            head, _, rest = combined_out.partition("@@OUT@@")
            body, _, _ = rest.partition("@@END@@")
            stdout_part, _, stderr_part = body.partition("@@ERR@@")
            # "@@OUT@@"/"@@ERR@@" 是 echo 出来的，其后的换行不属于命令输出；
            # 不去掉会让空 stderr 变成 "\n"，从而在工具层渲染出空的 [STDERR] 段。
            if stdout_part.startswith("\n"):
                stdout_part = stdout_part[1:]
            if stderr_part.startswith("\n"):
                stderr_part = stderr_part[1:]
            for line in head.splitlines():
                if line.startswith("S:"):
                    status_out = line[2:].strip()
                elif line.startswith("SIZE:"):
                    size_out = line[5:].strip()
            if cursor is not None:
                try:
                    next_cursor = int(size_out.split()[0])
                except (ValueError, IndexError):
                    next_cursor = start
        if check_ec != 0:
            result = dict(job)
            result["stdout"] = stdout_part.strip() or "(状态查询失败，未读取输出)"
            result["stderr"] = (
                f"状态查询失败: 无法确认远程 job 状态（退出码 {check_ec}）。"
                "请检查连接状态后重试 js_job_status。"
                + (f"\n{check_err}" if check_err else "")
            )
            return result

        state_line = status_out or "unknown"

        if state_line in ("alive", "unknown"):
            # unknown = PID 已不在但没有 exit 文件（进程被外部杀掉等），
            # 保持 running 让调用方按超时收口，避免误报"已结束"。
            job["status"] = "running"
        else:
            ec = -1
            if state_line.startswith("done:") or state_line.startswith("dead:"):
                try:
                    ec = int(state_line.split(":", 1)[1].strip())
                except ValueError:
                    ec = -1
            job["exit_code"] = ec
            job["status"] = "done" if ec == 0 else "error"
            if "end_time" not in job:
                job["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        result = dict(job)
        if cursor is None:
            result["stdout"] = stdout_part.strip() or "(无输出)"
            result["stderr"] = stderr_part.strip() or "(无 stderr)"
        else:
            result["stdout"] = stdout_part
            result["stderr"] = stderr_part
            result["next_cursor"] = next_cursor
            result["has_new_output"] = bool(stdout_part.strip() or stderr_part.strip())
        return result

    async def wait_job(self, job_id: str, timeout: float = 30.0,
                       cursor: int | None = None) -> dict:
        """阻塞等待 job：有新输出或任务结束时立刻返回，否则最多等 timeout 秒。

        这是 opencode / Codex 这类不渲染进度通知的客户端上"实时看到进展"的主力方式：
        把"轮询 N 次"压缩成一次调用。
        """
        deadline = time.monotonic() + max(0.5, float(timeout))
        start_cursor = cursor
        last = None
        while True:
            last = await self.get_job_status(job_id, cursor=start_cursor)
            if last.get("status") != "running":
                return last
            if start_cursor is not None and last.get("has_new_output"):
                return last
            if time.monotonic() >= deadline:
                last["waited_out"] = True
                return last
            await asyncio.sleep(0.5)

    async def kill_job(self, job_id: str) -> dict:
        """终止后台任务。"""
        job = self._jobs.get(job_id)
        if not job:
            raise ValueError(f"Job 不存在: {job_id}")
        if job["status"] != "running":
            raise ValueError(f"Job 不在运行状态: {job['status']}")

        _, stderr, ec = await self.execute(
            f"kill -- -{job['pid']} 2>/dev/null; kill {job['pid']} 2>/dev/null; sleep 0.5; "
            f"kill -9 -- -{job['pid']} 2>/dev/null; kill -9 {job['pid']} 2>/dev/null; true",
            timeout=10,
        )
        alive_out, _, _ = await self.execute(
            f"kill -0 {job['pid']} 2>/dev/null && echo alive || echo dead",
            timeout=5,
        )
        if "alive" in alive_out.splitlines():
            job["status"] = "error"
            job["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            raise RuntimeError(
                f"已尝试终止 job {job_id} 的进程组和父进程，但 pid={job['pid']} 仍存在。"
                "可能有子进程残留，请在目标主机用 ps 检查。"
            )
        if ec != 0:
            logger.warning(
                f"JumpServer 终止后台任务命令异常: target={self._target_host}, "
                f"job_id={job_id}, pid={job['pid']}, exit_code={ec}, stderr={stderr}"
            )
        job["status"] = "killed"
        job["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return dict(job)

    async def list_jobs(self) -> list[dict]:
        """列出所有后台任务，自动清理超过 1 小时的终态任务。"""
        now = datetime.now()
        expired = []
        for job_id, job in self._jobs.items():
            if job.get("status") in ("done", "error", "killed"):
                end_time = job.get("end_time")
                if end_time:
                    try:
                        et = datetime.strptime(end_time, "%Y-%m-%d %H:%M:%S")
                        if (now - et).total_seconds() > 3600:
                            expired.append(job_id)
                    except ValueError:
                        pass
        for job_id in expired:
            del self._jobs[job_id]
        if expired:
            logger.info(f"清理 {len(expired)} 个过期后台任务记录")
        return [dict(j) for j in self._jobs.values()]

    @staticmethod
    def _fmt_size(size: int) -> str:
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if size < 1024:
                return f"{size:.1f} {unit}"
            size /= 1024
        return f"{size:.1f} PB"


# ============================================================
# 全局实例
# ============================================================

# mcp 必须在模块级初始化以支持 @mcp.tool() 装饰器（导入时执行）
# js 在 run_mcp_mode() 中惰性初始化，避免导入时产生副作用
mcp = MCPServer("jumpserver-mcp-server")
js = None  # 类型: JumpServerManager, 在 run_mcp_mode() 中初始化



# ============================================================
# MCP 工具
# ============================================================

@mcp.tool()
@mcp_call_trace("js_execute")
async def js_execute(command: str, timeout: int = 30, ctx: Context = None) -> str:
    """在目标主机上执行 Shell 命令并返回输出。

    通过 JumpServer 堡垒机连接到目标主机后执行命令，支持管道、重定向等
    标准 Shell 语法。注意: 不要执行 reboot、shutdown 等会导致连接中断的命令。

    命令在一次性执行单元中运行：返回真实退出码，stdout 与 stderr 分离；
    超时后终止整个进程组。**不保留 shell 状态**（cd / export 不跨调用生效），
    需要时请写成一条命令，如 "cd /var/log && ls"。

    当 timeout 超过 exec_async_threshold（默认 30s）时，命令会自动以后台 job 运行：
    若在阈值内结束就正常返回输出，否则返回 job_id 并用 js_job_status / js_job_wait 跟进。

    Args:
        command: Shell 命令，如 "ls -la /var/log" 或 "df -h"
        timeout: 超时秒数，默认 30，最大 300
    """
    try:
        effective_timeout = min(timeout, 300)
        threshold = js._exec_async_threshold
        if threshold and effective_timeout > threshold:
            job = await js.execute_async(command)
            status = await js.wait_job(job["job_id"], timeout=threshold, cursor=0)
            if isinstance(ctx, object) and hasattr(ctx, "report_progress"):
                try:
                    await ctx.report_progress(1, total=1, message="命令已转入后台，可用 job 跟进")
                except Exception:
                    pass
            if status.get("status") == "running":
                return (
                    f"命令超过 {threshold}s 仍在运行，已转后台执行。\n"
                    f"job_id: {job['job_id']}  (pid {job['pid']})\n"
                    f"继续跟进: js_job_status(job_id) 或 js_job_wait(job_id, timeout)\n"
                    f"停止: js_job_kill(job_id)"
                )
            stdout = status.get("stdout") or ""
            stderr = status.get("stderr") or ""
            exit_code = status.get("exit_code") or 0
        else:
            stdout, stderr, exit_code = await js.execute(command, effective_timeout)
        parts = []
        if stdout:
            parts.append(stdout.rstrip())
        if stderr:
            parts.append(f"[STDERR]\n{stderr.rstrip()}")
        if exit_code != 0:
            parts.append(f"[退出码: {exit_code}]")
        response = "\n".join(parts) if parts else ""
        return response if response else "(无输出)"
    except Exception as e:
        return f"执行失败: {e}"


@mcp.tool()
@mcp_call_trace("js_connect_status")
async def js_connect_status() -> str:
    """查看当前 JumpServer 连接状态和目标主机信息。"""
    if js.connected and js._connected_to_target:
        mode = js._active_connect_mode or js._connect_mode or "menu"
        root = js._asset_sftp_root()
        if root:
            sftp_state = f"SFTP 根: {root}"
        elif js._asset_root_error:
            sftp_state = f"SFTP 根: 未确认（{js._asset_root_error}）"
        else:
            sftp_state = "SFTP 根: 未解析"
        response = (
            f"已连接: JumpServer {js._js_host}:{js._js_port} → 目标主机 {js._target_host}\n"
            f"连接方式: {mode}\n{sftp_state}"
        )
    elif js._connecting:
        response = (f"正在连接中... JumpServer {js._js_host}:{js._js_port}"
                    f" → 目标主机 {js._target_host}")
    elif js.connected:
        response = f"JumpServer 已连接 ({js._js_host}:{js._js_port})，目标主机未导航"
    elif js._js_host:
        response = (f"未连接（首次调用工具时自动连接）: "
                    f"JumpServer {js._js_host}:{js._js_port} → 目标主机 {js._target_host}")
    else:
        response = "未配置连接参数"
    return response


@mcp.tool()
@mcp_call_trace("js_upload")
async def js_upload(local_path: str, remote_path: str) -> str:
    """上传本地文件到目标主机 (通过 JumpServer SFTP 传输)。

    文件只能写入目标机 /tmp/<jumpserver-username>-ai/ 目录下。

    Args:
        local_path: 本地文件完整路径
        remote_path: 文件名/相对路径，或 /tmp/<jumpserver-username>-ai/ 下的绝对路径
    """
    try:
        return await js.upload(local_path, remote_path)
    except FileNotFoundError as e:
        return f"上传失败: {e}"
    except Exception as e:
        return f"上传失败: {e}"


@mcp.tool()
@mcp_call_trace("js_download")
async def js_download(remote_path: str, local_path: str) -> str:
    """从目标主机下载文件到本地 (通过 JumpServer SFTP 传输)。

    仅支持下载目标机 /tmp/<jumpserver-username>-ai/ 目录下的文件。

    Args:
        remote_path: 文件名/相对路径，或 /tmp/<jumpserver-username>-ai/ 下的绝对路径
        local_path: 本地保存路径，如 "C:/downloads/file.txt"
    """
    try:
        return await js.download(remote_path, local_path)
    except Exception as e:
        return f"下载失败: {e}"


@mcp.tool()
@mcp_call_trace("js_execute_async")
async def js_execute_async(command: str) -> str:
    """后台异步执行 Shell 命令，立即返回 job_id，适用于长时间运行的命令。

    命令在远程后台运行，输出写入临时文件。使用返回的 job_id 配合以下工具：
      - js_job_status: 查询任务状态和最新输出
      - js_job_kill:   终止任务
      - js_job_list:   列出所有后台任务

    示例流程:
      1. js_execute_async("sleep 120 && echo done")  → 返回 job_id
      2. js_job_status(job_id)                         → 查看进度
      3. js_job_status(job_id)                         → 重复查询直到完成

    Args:
        command: Shell 命令，如 "sleep 60 && echo done" 或 "find / -name '*.log'"
    """
    try:
        job = await js.execute_async(command)
        return (
            f"任务已启动\n"
            f"  job_id: {job['job_id']}\n"
            f"  pid:    {job['pid']}\n"
            f"  命令:   {job['command']}\n"
            f"  时间:   {job['start_time']}\n"
            f"\n使用 js_job_status('{job['job_id']}') 查询进度"
        )
    except Exception as e:
        return f"启动失败: {e}"


@mcp.tool()
@mcp_call_trace("js_job_status")
async def js_job_status(job_id: str, tail_lines: int = 50, cursor: int | None = None) -> str:
    """查询后台任务的运行状态和输出。

    cursor 不传时返回最近 tail_lines 行（旧行为）；传 cursor 时返回自该字节偏移以来
    的新增内容，并给出 next_cursor，下次带上即可只读增量、不重复。

    Args:
        job_id: 由 js_execute_async / js_execute 返回的任务 ID
        tail_lines: 返回 stdout/stderr 的最后 N 行 (默认 50，最大 500)
        cursor: 上次返回的 next_cursor；首次调用可传 0
    """
    try:
        job = await js.get_job_status(job_id, tail_lines=tail_lines, cursor=cursor)
        label = JOB_STATUS_LABEL.get(job["status"], job["status"])
        ec = f" (退出码: {job['exit_code']})" if job["exit_code"] is not None else ""

        lines = [
            f"job_id: {job['job_id']}  |  pid: {job['pid']}  |  状态: {label}{ec}",
            f"命令: {job['command']}",
            f"启动: {job['start_time']}",
        ]

        if cursor is not None:
            lines.append(f"next_cursor: {job.get('next_cursor', cursor)}")
            out, err = job.get("stdout", ""), job.get("stderr", "")
            if out:
                lines.append(f"\n--- 新增 STDOUT ---\n{out.rstrip()}")
            if err:
                lines.append(f"\n--- 新增 STDERR ---\n{err.rstrip()}")
            if not out and not err:
                lines.append("（暂无新增输出）")
        else:
            out = job.get("stdout", "")
            if out and out != "(无输出)":
                lines.append(f"\n--- STDOUT (最后 {tail_lines} 行) ---\n{out.rstrip()}")
            err = job.get("stderr", "")
            if err and err != "(无 stderr)":
                lines.append(f"\n--- STDERR (最后 {tail_lines} 行) ---\n{err.rstrip()}")

        return "\n".join(lines)
    except Exception as e:
        return f"查询失败: {e}"


@mcp.tool()
@mcp_call_trace("js_job_wait")
async def js_job_wait(job_id: str, timeout: int = 30, cursor: int | None = None,
                      ctx: Context = None) -> str:
    """阻塞等待后台任务：有新输出或任务结束时立刻返回，否则最多等 timeout 秒。

    这是不渲染进度通知的客户端（opencode / Codex）上"实时看到进展"的主力方式：
    把反复调用 js_job_status 压缩成一次调用。

    Args:
        job_id: 任务 ID
        timeout: 最长阻塞秒数（默认 30，最大 300）
        cursor: 上次拿到的 next_cursor；传 0 表示从头开始读增量
    """
    try:
        job = await js.wait_job(job_id, timeout=min(timeout, 300), cursor=cursor)
        label = JOB_STATUS_LABEL.get(job["status"], job["status"])
        ec = f" (退出码: {job['exit_code']})" if job.get("exit_code") is not None else ""
        head = f"job_id: {job['job_id']}  |  状态: {label}{ec}"
        if job.get("waited_out"):
            head += f"  |  已等待 {timeout}s，任务仍在运行"
        out = job.get("stdout") or ""
        err = job.get("stderr") or ""
        parts = [head]
        if cursor is not None:
            parts.append(f"next_cursor: {job.get('next_cursor', cursor)}")
            if out:
                parts.append(f"--- 新增 STDOUT ---\n{out.rstrip()}")
            if err:
                parts.append(f"--- 新增 STDERR ---\n{err.rstrip()}")
        else:
            if out and out != "(无输出)":
                parts.append(f"--- STDOUT ---\n{out.rstrip()}")
            if err and err != "(无 stderr)":
                parts.append(f"--- STDERR ---\n{err.rstrip()}")
        if isinstance(ctx, object) and hasattr(ctx, "report_progress"):
            try:
                await ctx.report_progress(1, total=1, message=label)
            except Exception:
                pass
        return "\n".join(parts)
    except Exception as e:
        return f"等待失败: {e}"


@mcp.tool()
@mcp_call_trace("js_job_kill")
async def js_job_kill(job_id: str) -> str:
    """终止指定的后台任务（先 SIGTERM，后 SIGKILL）。

    Args:
        job_id: 要终止的任务 ID
    """
    try:
        job = await js.kill_job(job_id)
        return f"已终止 job {job['job_id']} (pid: {job['pid']}, 命令: {job['command']})"
    except Exception as e:
        return f"终止失败: {e}"


@mcp.tool()
@mcp_call_trace("js_job_list")
async def js_job_list() -> str:
    """列出所有后台任务及其状态。仅显示当前会话中启动的任务。"""
    jobs = await js.list_jobs()
    if not jobs:
        return "(无后台任务)"

    lines = [f"共 {len(jobs)} 个任务:\n"]
    for j in jobs:
        label = JOB_STATUS_LABEL.get(j["status"], j["status"])
        ec = f" (退出码: {j['exit_code']})" if j.get("exit_code") is not None else ""
        lines.append(
            f"  [{j['job_id']}] {label}{ec}  |  pid={j['pid']}  |  {truncate_for_log(j['command'], 60)}"
        )
    return "\n".join(lines)


# ============================================================
# MCP 模式入口
# ============================================================

def run_mcp_mode(js_host: str, js_port: int, js_username: str,
                 js_password: str, target_host: str,
                 api_url: str = "", api_token: str = "",
                 api_org: str = "default", api_timeout: float = 3.0,
                 base64_fallback: bool = False,
                 connect_mode: str = "menu", asset_account: str = "",
                 exec_async_threshold: int = 30):
    """MCP stdio 模式 — 供 Claude Code 等 MCP 客户端调用。

    连接参数存储后立即启动 MCP 服务，连接在首次工具调用时惰性建立。
    避免同步连接耗时过长导致 MCP 客户端握手超时。
    """
    global js
    js = JumpServerManager()

    log_file = setup_logging("jumpserver-mcp", "")
    mcp_call_log_file = setup_mcp_call_logging("jumpserver-mcp", "")

    js.configure(js_host, js_port, js_username, js_password, target_host,
                 api_url=api_url, api_token=api_token,
                 api_org=api_org, api_timeout=api_timeout,
                 base64_fallback=base64_fallback,
                 connect_mode=connect_mode, asset_account=asset_account,
                 exec_async_threshold=exec_async_threshold)
    logger.info(
        f"JumpServer 参数已就绪: jumpserver={js_host}:{js_port}, username={js_username}, "
        f"target={target_host}, connect_mode={connect_mode}, "
        f"asset_account={asset_account or '(未配置)'}, asset_root=(按 IP 自动发现), "
        f"exec_async_threshold={exec_async_threshold}s, "
        f"api={'configured' if api_url else 'auto'}, "
        f"base64_fallback={base64_fallback}, "
        f"log_file={log_file}, mcp_call_log_file={mcp_call_log_file}"
        f"（首次工具调用时自动连接）"
    )

    # 审计切面放在协议分发层：所有工具都经过 call_tool，无需逐个改函数。
    # 操作人取 jumpserver_username，不用操作系统用户名。
    audit.instrument(mcp, "jumpserver-mcp", source="server", caller=js_username)

    try:
        mcp.run(transport="stdio")
    finally:
        js.close()
        logger.info("连接已关闭")


def main():
    parser = argparse.ArgumentParser(
        description="JumpServer MCP Server - 通过堡垒机执行远程命令"
    )
    parser.add_argument("--jumpserver-host", required=True, help="JumpServer 堡垒机地址")
    parser.add_argument("--jumpserver-port", type=int, default=2222, help="JumpServer SSH 端口 (默认 2222)")
    parser.add_argument("--jumpserver-username", required=True, help="JumpServer 用户名")
    parser.add_argument("--jumpserver-password", required=True, help="JumpServer 密码")
    parser.add_argument("--target-host", required=True, help="目标主机 IP 或主机名")
    parser.add_argument("--jumpserver-api-url", default="",
                        help="JumpServer Core API 基址（如 https://jms.example.com），留空则跳过 API 级发现")
    parser.add_argument("--jumpserver-api-token", default="",
                        help="JumpServer Private Token（Authorization: Token <key>）")
    parser.add_argument("--jumpserver-api-org", default="default", help="X-JMS-ORG，默认 default")
    parser.add_argument("--jumpserver-api-timeout", type=float, default=3.0,
                        help="Core API 超时秒数，默认 3")
    parser.add_argument("--base64-fallback", action="store_true",
                        help="启用 base64 逃生舱（SFTP 失败时降级；默认关闭）")
    parser.add_argument("--connect-mode", default="menu", choices=("menu", "direct", "auto"),
                        help="连接方式：menu(默认，走资产菜单) / direct(直连) / auto(先直连后回退)")
    parser.add_argument("--asset-account", default="",
                        help="直连模式下的资产账号（user@asset_account@target_host）")
    parser.add_argument("--exec-async-threshold", type=int, default=30,
                        help="js_execute 超过该秒数自动转后台 job，默认 30")
    args = parser.parse_args()

    run_mcp_mode(args.jumpserver_host, args.jumpserver_port,
                 args.jumpserver_username, args.jumpserver_password,
                 args.target_host,
                 api_url=args.jumpserver_api_url,
                 api_token=args.jumpserver_api_token,
                 api_org=args.jumpserver_api_org,
                 api_timeout=args.jumpserver_api_timeout,
                 base64_fallback=args.base64_fallback,
                 connect_mode=args.connect_mode,
                 asset_account=args.asset_account,
                 exec_async_threshold=args.exec_async_threshold)


if __name__ == "__main__":
    main()
