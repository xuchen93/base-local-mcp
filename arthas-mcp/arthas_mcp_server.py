#!/usr/bin/env python3
"""
Arthas MCP Server — 通过 JumpServer 在远程服务器上部署 Arthas agent 并执行诊断命令。

MCP 工具:
  - arthas_attach:   上传 jar、查找进程、后台绑定 Arthas agent
  - arthas_execute:  下发诊断命令并返回结果
  - arthas_stop:     停止 agent 并清理会话
  - arthas_status:   查看当前连接和 agent 状态

运行方式:
  python arthas_mcp_server.py \
    --jumpserver-host <JumpServer IP> --jumpserver-port 2222 \
    --jumpserver-username <用户名> --jumpserver-password <密码> \
    --target-host <目标主机> --service-name <Java服务名>
"""

import argparse
import asyncio
import json
import os
import re
import sys
import time
import uuid

from pydantic import BaseModel
from mcp.server import MCPServer

# 确保能 import 到同仓库的 common 和 arthas_environment
_ARTHAS_DIR = os.path.dirname(os.path.abspath(__file__))
_PARENT_DIR = os.path.dirname(_ARTHAS_DIR)
sys.path.insert(0, _ARTHAS_DIR)
sys.path.insert(0, _PARENT_DIR)
from common import audit
from common.logger import setup_logging, setup_mcp_call_logging, mcp_call_trace, logger, truncate_for_log, elapsed_ms, clean_ansi
from common.module_loader import import_module_from_file

# 模块级编译正则，避免每次调用时重复编译（热路径优化）
_RE_ARTHAS_PROMPT_CMD = re.compile(r'\[arthas@\d+\]\$\s*\S')
_RE_ARTHAS_PROMPT_BARE = re.compile(r'\s*\[arthas@\d+\]\$\s*$')
_RE_CRLF = re.compile(r'\r+')
_RE_SS_PID = re.compile(r'pid=(\d+)')

# 从 environment 子包导入 ArthasTarget（内置环境自动检测）
from environment import ArthasTarget
from environment.base import ContainerRestartedError

# jumpserver-mcp 目录名含连字符，无法作为 Python 包名导入，用 common 工具加载
_js_server_path = os.path.join(_PARENT_DIR, "jumpserver-mcp", "jumpserver_mcp_server.py")
_jumpserver_module = import_module_from_file("jumpserver_mcp_server", _js_server_path)
JumpServerManager = _jumpserver_module.JumpServerManager


class ArthasSession(BaseModel):
    """Arthas agent 会话状态，存储在 ArthasManager 实例中。"""
    attached: bool = False
    pid: int | None = None
    port: int | None = None
    service_name: str = ""
    pod_name: str | None = None
    target_host: str = ""
    last_activity: float = 0.0


def _clean_sync_output(raw: str) -> str:
    """清理 arthas-client.jar 同步输出中的横幅和提示符，仅保留诊断结果。

    同步输出包含完整 Arthas 交互过程：ASCII 横幅 → [arthas@PID]$ 命令回显 →
    命令输出 → [arthas@PID]$ 结束提示符。此函数通过 prompt 边界检测
    精确提取命令输出部分。
    """
    text = clean_ansi(raw)
    lines = text.split("\n")

    result_lines = []
    in_output = False
    for line in lines:
        # 命令回显行（[arthas@PID]$ command...）→ 开始收集后续输出
        if _RE_ARTHAS_PROMPT_CMD.search(line):
            in_output = True
            continue
        # 裸提示符（命令输出在下一行，或末尾结束标记）→ 也标记开始收集
        if _RE_ARTHAS_PROMPT_BARE.search(line):
            in_output = True
            continue
        if in_output:
            result_lines.append(line)

    output = "\n".join(result_lines).strip()

    # 兜底：未识别到任何 Arthas 提示符时，返回原始输出尾部供诊断
    if not in_output and text.strip():
        tail_lines = [l for l in lines if l.strip()][-20:]
        output = (
            "(Arthas 输出格式异常，未识别到标准提示符，以下为原始输出尾部)\n"
            + "\n".join(tail_lines)
        )

    return output


def _clean_async_output(raw: str) -> str:
    """清理 arthas-client.jar 异步输出（tail 截取片段）中的横幅和提示符。

    异步输出为 tail 截取片段，可能不含开头 prompt。不使用 prompt 边界检测，
    直接切除已知的横幅前导行和尾部孤立 prompt 行，保留之间所有内容。
    """
    text = clean_ansi(raw)
    lines = text.split("\n")

    # 切除开头的横幅（ASCII 艺术行含 ,---. / O \\ 等特征）
    start = 0
    for i, line in enumerate(lines):
        stripped = line.strip()
        if not stripped:
            continue
        # 跳过 Arthas banner 特征行和 info 行
        if any(stripped.startswith(prefix) for prefix in
               (",---.", "/ O \\", "| .-.", "| | |",
                '`-"""-', "`--' `--", "wiki ", "tutorials ",
                "version ", "main_class ", "pid ", "start_time ",
                "current_time ")):
            start = i + 1
            continue
        # 遇到真实输出行，停止切除
        break

    # 切除尾部孤立 prompt（没有后续内容的 [arthas@PID]$）
    end = len(lines)
    for i in range(len(lines) - 1, -1, -1):
        stripped = lines[i].strip()
        if not stripped:
            continue
        if _RE_ARTHAS_PROMPT_BARE.search(stripped):
            end = i
            continue
        break

    lines = lines[start:end]
    result = "\n".join(lines).strip()
    # 将 \r\r\n 序列统一为正常换行
    result = _RE_CRLF.sub('', result)
    return result


class ArthasManager:
    """管理 Arthas agent 生命周期，通过 ArthasTarget 接口操作目标环境。"""

    def __init__(self, target: ArthasTarget, service_name: str,
                 pod_name: str | None = None):
        self._target = target
        self._service_name = service_name
        self._pod_name = pod_name
        self._session = ArthasSession(
            service_name=service_name,
            pod_name=pod_name,
            target_host=target.identity(),
        )
        # 异步任务注册表: {job_id: {"command": str, "start_time": float}}
        self._jobs: dict[str, dict] = {}

    async def _check_target_alive(self) -> None:
        """检查目标容器/Pod 是否存活。容器重启时抛出 ContainerRestartedError。"""
        await self._target.check_container_alive()

    async def _list_java_procs(self) -> list[tuple[int, str]]:
        """查找所有 Java 进程，返回 [(pid, main_class), ...]。

        依次尝试: jps -l → sudo jps -l → ps aux | grep java。
        每个方法都返回完整的进程列表，不在此层做服务名过滤。
        """
        procs: list[tuple[int, str]] = []

        # 方法 1: jps -l（仅显示当前用户进程）
        stdout, _, ec = await self._target.exec_shell(
            "jps -l 2>/dev/null || "
            "$(find /usr/local /usr -name jps -type f 2>/dev/null | head -1) -l 2>/dev/null || "
            "echo JPS_BIN_NOT_FOUND",
            timeout=15,
        )

        if ec == 0 and "JPS_BIN_NOT_FOUND" not in stdout:
            procs.extend(self._parse_jps_output(stdout))

        # 方法 2: sudo jps -l（jps 无结果时尝试查看所有用户进程）
        if not procs:
            logger.info(
                f"jps 未发现当前用户的 Java 进程，尝试 sudo jps: "
                f"target={self._session.target_host}"
            )
            stdout, _, ec = await self._target.exec_shell(
                "sudo jps -l 2>/dev/null || echo SUDO_JPS_FAILED",
                timeout=15,
            )
            if ec == 0 and "SUDO_JPS_FAILED" not in stdout:
                procs.extend(self._parse_jps_output(stdout))

        # 方法 3: ps aux | grep java（最后的兜底手段）
        if not procs:
            logger.info(
                f"sudo jps 也未发现 Java 进程，尝试 ps: "
                f"target={self._session.target_host}"
            )
            stdout, _, _ = await self._target.exec_shell(
                "ps -eo pid,args --no-headers 2>/dev/null | grep -E 'java|jar' | grep -v grep || echo PS_NO_JAVA",
                timeout=10,
            )
            if "PS_NO_JAVA" not in stdout:
                procs.extend(self._parse_ps_output(stdout))

        # 过滤 Arthas 自身的进程（arthas-client.jar、arthas-boot.jar 等），
        # 防止孤儿进程污染目标 Java 进程发现（stop 后残留的 agent/client 进程）
        procs = [(pid, mc) for pid, mc in procs if "arthas" not in mc.lower()]

        return procs

    @staticmethod
    def _parse_jps_output(stdout: str) -> list[tuple[int, str]]:
        """解析 jps -l 输出: PID MainClass。过滤 jps/Jps 自身。"""
        procs: list[tuple[int, str]] = []
        for line in stdout.strip().split("\n"):
            line = line.strip()
            if not line:
                continue
            parts = line.split(None, 1)
            if len(parts) < 2:
                continue
            pid_str, main_class = parts[0], parts[1]
            if not pid_str.isdigit():
                continue
            if "jps" in main_class.lower() or "arthas" in main_class.lower():
                continue
            procs.append((int(pid_str), main_class))
        return procs

    @staticmethod
    def _parse_ps_output(stdout: str) -> list[tuple[int, str]]:
        """解析 ps 输出: PID args...。从命令行提取标识。"""
        procs: list[tuple[int, str]] = []
        for line in stdout.strip().split("\n"):
            line = line.strip()
            if not line:
                continue
            parts = line.split(None, 1)
            if len(parts) < 2:
                continue
            pid_str = parts[0]
            if not pid_str.isdigit():
                continue
            procs.append((int(pid_str), parts[1][:200]))
        return procs

    async def find_java_process(self) -> dict:
        """查找目标 Java 进程。返回 {pid, main_class}。"""
        procs = await self._list_java_procs()

        if not procs:
            raise RuntimeError(
                f"目标服务器上未找到任何 Java 进程（已尝试 jps、sudo jps、ps）。\n"
                f"修复建议: (1) 确认目标 Java 服务 '{self._service_name}' 正在运行；"
                f"(2) 确认 JumpServer 用户有 sudo 权限"
            )

        # 按服务名匹配
        candidates = [
            (pid, mc) for pid, mc in procs
            if self._service_name.lower() in mc.lower()
        ]

        if not candidates:
            if len(procs) == 1:
                # K8s Pod 内通常只有一个 Java 进程，直接使用
                pid, main_class = procs[0]
                logger.warning(
                    f"服务名 '{self._service_name}' 未匹配到进程命令行，"
                    f"但目标环境仅有 1 个 Java 进程，回退使用: pid={pid}, main_class={main_class}"
                )
                return {"pid": pid, "main_class": main_class}
            proc_list = "\n".join(
                f"  PID {pid}: {mc[:120]}" for pid, mc in procs
            )
            raise RuntimeError(
                f"未找到匹配服务名 '{self._service_name}' 的 Java 进程。\n"
                f"当前服务器上所有 Java 进程（共 {len(procs)} 个）:\n"
                f"{proc_list}\n"
                f"修复建议: 检查 --service-name 参数是否正确；"
                f"或使用 arthas_attach 前先通过 arthas_status 确认进程列表"
            )

        # 选第一个匹配（pod_name 过滤已在 probe 阶段完成）
        pid, main_class = candidates[0]
        logger.info(
            f"找到目标进程: target={self._session.target_host}, "
            f"service_name={self._service_name}, pid={pid}, main_class={main_class}"
        )
        return {"pid": pid, "main_class": main_class}

    async def find_free_port(self, start: int = 3658, target_pid: int | None = None) -> tuple[int, bool]:
        """在目标环境上查找第一个空闲端口。

        Args:
            start: 起始端口号
            target_pid: 目标 Java 进程 PID。若端口被同一 PID 占用，
                        视为旧 agent 残留，直接返回该端口复用。

        Returns:
            (port, reused): port 是端口号，reused=True 表示端口被同一 PID
            的旧 agent 占用，调用方应尝试直接连接而非重新 attach。
        """
        # K8s/容器环境无端口冲突，固定端口
        if not self._target.needs_port_scan():
            # 即使不需端口扫描，也检测是否被同一 PID 的旧 agent 占用
            if target_pid is not None:
                stdout, _, ec = await self._target.exec_shell(
                    f"sudo ss -tlnp 2>/dev/null | grep ':3658 ' || echo FREE",
                    timeout=10,
                )
                if ec == 0 and "FREE" not in stdout:
                    m = _RE_SS_PID.search(stdout)
                    if m and int(m.group(1)) == target_pid:
                        logger.info(
                            f"端口 3658 被目标 PID {target_pid} 占用，复用旧 agent: "
                            f"target={self._session.target_host}"
                        )
                        return 3658, True
            return 3658, False

        port = start
        max_port = start + 100
        while port <= max_port:
            stdout, _, ec = await self._target.exec_shell(
                f"sudo ss -tlnp 2>/dev/null | grep ':{port} ' || echo FREE",
                timeout=10,
            )
            if ec == 0 and "FREE" in stdout:
                logger.info(
                    f"找到空闲端口: target={self._session.target_host}, port={port}"
                )
                return port, False

            # 端口被占用：检查占用者是否是目标 PID（旧 agent 残留）
            if target_pid is not None:
                m = _RE_SS_PID.search(stdout)
                if m and int(m.group(1)) == target_pid:
                    logger.info(
                        f"端口 {port} 被目标 PID {target_pid} 占用，复用旧 agent: "
                        f"target={self._session.target_host}"
                    )
                    return port, True

            port += 1
        raise RuntimeError(
            f"端口范围 {start}-{max_port} 全部被占用，无法分配 Arthas 端口"
        )

    @audit.trace_async(
        "arthas",
        "attach",
        target=lambda self: str(getattr(self._session, "target_host", "")),
    )
    async def attach(self) -> dict:
        """查找进程并后台绑定 Arthas agent。幂等：已 attach 时跳过。"""
        start = time.monotonic()

        # 容器存活检查：容器重启后 ID 变化，需 MCP 重启
        await self._check_target_alive()

        # 幂等检查：用 _quick_probe() 验证 agent 是否响应（金标准）
        if self._session.attached and self._session.pid and self._session.port:
            if await self._quick_probe():
                logger.info(
                    f"Arthas agent 已在运行（幂等跳过）: target={self._session.target_host}, "
                    f"pid={self._session.pid}, port={self._session.port}"
                )
                self._session.last_activity = time.monotonic()
                return {
                    "success": True,
                    "pid": self._session.pid,
                    "port": self._session.port,
                    "service_name": self._session.service_name,
                    "pod_name": self._session.pod_name,
                    "msg": f"Agent 已在运行 (PID {self._session.pid}, port {self._session.port})，跳过重复 attach",
                }
            # agent 不响应 → 重置 session，重新 attach
            logger.warning(
                f"Arthas agent 已丢失（不响应 session 命令），重置 session: "
                f"target={self._session.target_host}, "
                f"pid={self._session.pid}, port={self._session.port}"
            )
            self._session = ArthasSession(
                service_name=self._service_name,
                pod_name=self._pod_name,
                target_host=self._target.identity(),
            )

        # 1. 上传 jar
        await self._target.deploy_arthas()

        # 2. 查找进程
        proc = await self.find_java_process()
        pid = proc["pid"]

        # 3. 分配端口
        port, port_reused = await self.find_free_port(target_pid=pid)

        # 4. 解析 Java 二进制路径（K8s 容器中 java 可能不在 PATH）
        await self._target.resolve_java_bin(pid)

        # 5. attach
        stdout, stderr, ec = await self._target.start_agent(pid, port, timeout=30)
        logger.info(
            f"start_agent 返回: exit={ec}, stdout_tail={stdout[-300:] if stdout else '(empty)'}, "
            f"stderr_tail={stderr[-300:] if stderr else '(empty)'}"
        )

        # 端口复用检测：旧 agent 已在目标 PID 上运行，跳过 start_agent 失败
        if port_reused and ec != 0:
            # start_agent 对已存在 agent 会报错（如 "Process already using port"），
            # 这不是真正的错误——旧 agent 本来就在运行。直接尝试连接。
            logger.info(
                f"端口 {port} 复用于旧 agent，start_agent 返回非零属预期行为，"
                f"直接尝试连接: target={self._session.target_host}, pid={pid}"
            )

        if not port_reused and ec != 0:
            raise RuntimeError(
                f"Arthas attach 失败 (exit {ec}): "
                f"pid={pid}, port={port}, stderr={stderr}, stdout={stdout[-500:]}\n"
                f"修复建议: "
                f"(1) 确认 PID {pid} 的进程仍在运行；"
                f"(2) 确认当前用户有 sudo 权限；"
                f"(3) 检查 {self._target._remote_arthas_dir}/arthas-boot.jar 文件完整性"
            )

        # 6. 验证 agent 可用：用 arthas-client 连接测试
        # 10 次 × (2s 间隔 + 最多10s 命令) 最长约 120s
        agent_ready = False
        agent_probe_output = ""
        try:
            for attempt in range(10):
                await asyncio.sleep(2)
                stdout, stderr, ec = await self._target.execute_command(port, "session", timeout=10)
                agent_probe_output = stdout
                if ec == 0 and stdout.strip() and "fail" not in stdout.lower():
                    agent_ready = True
                    break
                logger.info(
                    f"等待 Arthas agent 就绪: attempt={attempt + 1}/10, port={port}, "
                    f"stdout={stdout[:120] if stdout else '(empty)'}"
                )

            if not agent_ready:
                diag, _, _ = await self._target.exec_shell(
                    f"echo '--- PID {pid} alive ---'; "
                    f"sudo kill -0 {pid} 2>/dev/null && echo YES || echo NO; "
                    f"echo '--- port {port} listeners ---'; "
                    f"sudo ss -tlnp 2>/dev/null | grep -F ':{port} ' || echo NOT_LISTENING; "
                    f"echo '--- arthas processes ---'; "
                    f"ps aux 2>/dev/null | grep -i arthas | grep -v grep || echo NO_ARTHAS_PROC; "
                    f"echo '--- java version ---'; "
                    f"{self._target._java_bin} -version 2>&1 | head -5 || echo NO_JAVA_VERSION",
                    timeout=10,
                )
                raise RuntimeError(
                    f"Arthas agent 在最长 120 秒内未就绪 (port={port})。\n"
                    f"arthas-boot stdout: {stdout[:300]}\n"
                    f"arthas-boot stderr: {stderr[:300]}\n"
                    f"最后 probe 输出: {agent_probe_output[:200]}\n"
                    f"诊断:\n{diag[:500]}\n"
                    f"修复建议: 如有残留 agent，先调用 arthas_stop 清理；"
                    f"也可尝试 arthas_attach 时更换 --arthas-port"
                )
        except Exception:
            # 就绪检测异常：清理已启动但未就绪的 agent，防止孤儿进程占用端口
            logger.warning(
                f"agent 就绪检测异常，清理未就绪 agent: "
                f"pid={pid}, port={port}"
            )
            try:
                await self._target.stop_agent(port)
            except Exception as cleanup_err:
                logger.warning(f"清理未就绪 agent 失败: {cleanup_err}")
            raise

        # 5. 保存 session
        self._session.attached = True
        self._session.pid = pid
        self._session.port = port
        self._session.last_activity = time.monotonic()

        logger.info(
            f"Arthas attach 成功: target={self._session.target_host}, "
            f"pid={pid}, port={port}, elapsed_ms={elapsed_ms(start)}"
        )
        return {
            "success": True,
            "pid": pid,
            "port": port,
            "service_name": self._session.service_name,
            "pod_name": self._session.pod_name,
            "msg": f"Agent attached to PID {pid} on port {port}",
        }

    @audit.trace_async(
        "arthas",
        "exec",
        target=lambda self: str(getattr(self._session, "target_host", "")),
        request=lambda self, command, timeout=30: {"command": command, "timeout": timeout},
    )
    async def execute(self, command: str, timeout: int = 30) -> str:
        """向 Arthas agent 下发诊断命令并返回纯文本输出。

        Args:
            command: Arthas 命令，多条以 ; 分隔（如 "thread -n 3; jvm"）
            timeout: 命令执行超时（秒），默认 30，最大 120
        """
        if not self._session.attached or not self._session.port:
            raise RuntimeError(
                "尚未绑定 Arthas agent。请先调用 arthas_attach。"
            )


        start = time.monotonic()
        effective_timeout = max(5, min(timeout, 120))

        stdout, stderr, ec = await self._target.execute_command(
            self._session.port, command, effective_timeout,
        )

        self._session.last_activity = time.monotonic()

        if ec != 0:
            error_msg = stderr or stdout or "(无错误输出)"
            # 检测是否是连接错误 — 主动探测当前状态告知调用方
            if any(keyword in error_msg.lower() for keyword in
                   ["connect", "refused", "timeout", "reset", "closed"]):
                # 快速探测当前实际状态
                probe = await self._probe_agent()
                detail_parts = [
                    f"错误: 无法连接到 Arthas agent (port {self._session.port})。",
                    f"agent 可能已丢失或超时退出。",
                ]
                if probe["port_in_use"]:
                    detail_parts.append(
                        f"端口 {self._session.port} 仍被占用 (PID={probe.get('actual_pid')})，"
                        f"但 agent 未响应。可能是 arthas agent 处于异常状态。"
                    )
                else:
                    detail_parts.append(
                        f"端口 {self._session.port} 未被监听，agent 已退出。"
                    )
                detail_parts.append("请重新调用 arthas_attach 重新绑定。")
                detail_parts.append(f"详情: {error_msg[:500]}")
                return "\n".join(detail_parts)
            return f"错误: 命令执行失败 (exit {ec})\n{error_msg[:1000]}"

        # 清理 ANSI 颜色码、ASCII 横幅和提示符
        output = _clean_sync_output(stdout)

        logger.info(
            f"Arthas 命令执行完成: target={self._session.target_host}, "
            f"pid={self._session.pid}, port={self._session.port}, "
            f"command={truncate_for_log(command)}, elapsed_ms={elapsed_ms(start)}"
        )
        return output if output else "(无输出)"

    @audit.trace_async(
        "arthas",
        "exec_async",
        target=lambda self: str(getattr(self._session, "target_host", "")),
        request=lambda self, command, timeout=120: {"command": command, "timeout": timeout},
    )
    async def execute_async(self, command: str, timeout: int = 120) -> dict:
        """后台启动 Arthas 命令，立即返回 job_id。

        适用于 trace/watch/monitor 等需要等待匹配触发的长时间诊断命令。
        通过 arthas_job_status 轮询结果，通过 arthas_job_kill 提前终止。

        Args:
            command: Arthas 诊断命令（建议带 -n 限制匹配次数）
            timeout: 后台命令总超时（秒），默认 120，最大 300
        """
        if not self._session.attached or not self._session.port:
            raise RuntimeError("尚未绑定 Arthas agent。请先调用 arthas_attach。")

        job_id = uuid.uuid4().hex[:12]
        effective_timeout = max(10, min(timeout, 300))

        await self._target.execute_command_async(
            self._session.port, command, job_id, effective_timeout,
        )

        self._jobs[job_id] = {
            "command": command,
            "port": self._session.port,
            "start_time": time.monotonic(),
        }

        logger.info(
            f"异步 Arthas 命令已启动: job_id={job_id}, port={self._session.port}, "
            f"command={truncate_for_log(command)}"
        )
        return {
            "job_id": job_id,
            "command": command,
            "port": self._session.port,
            "msg": f"后台命令已启动 (job_id={job_id})。"
                   f"通过 arthas_job_status 查询结果。",
        }

    async def get_command_result(self, job_id: str, tail_lines: int = 100) -> dict:
        """查询异步命令的状态和输出。"""
        if job_id not in self._jobs:
            raise ValueError(f"任务不存在: {job_id}")

        result = await self._target.get_command_result(job_id, tail_lines)
        result["job_id"] = job_id

        if result["status"] == "done":
            # 清理 ANSI + 横幅
            result["stdout"] = _clean_async_output(result["stdout"])

        return result

    async def kill_command(self, job_id: str) -> dict:
        """终止后台异步命令。"""
        if job_id not in self._jobs:
            raise ValueError(f"任务不存在: {job_id}")

        result = await self._target.kill_command(job_id)
        self._jobs.pop(job_id, None)
        return result

    @audit.trace_async(
        "arthas",
        "stop",
        target=lambda self: str(getattr(self._session, "target_host", "")),
    )
    async def stop(self) -> str:
        """停止 Arthas agent 并清理会话状态。幂等。"""
        if not self._session.attached:
            return "Arthas agent 未在运行（无需停止）"

        port = self._session.port
        pid = self._session.pid

        # 先清理所有运行中的异步任务，防止 stop 后残留孤儿 arthas-client 进程
        if self._jobs:
            job_ids = list(self._jobs.keys())
            logger.info(
                f"stop 前清理 {len(job_ids)} 个异步任务: "
                f"target={self._session.target_host}"
            )
            for jid in job_ids:
                try:
                    await self._target.kill_command(jid)
                    self._jobs.pop(jid, None)
                    logger.info(f"异步任务已清理: job_id={jid}")
                except Exception as e:
                    logger.warning(
                        f"清理异步任务失败（可能已结束）: job_id={jid}, error={e}"
                    )
                    self._jobs.pop(jid, None)

        try:
            stdout, stderr, ec = await self._target.stop_agent(port)
            if ec != 0:
                logger.warning(
                    f"Arthas stop 命令返回非零: target={self._session.target_host}, "
                    f"pid={pid}, port={port}, ec={ec}, stderr={stderr[:200]}"
                )
                return (
                    f"Arthas stop 命令执行失败 (exit {ec})，agent 可能仍在运行 "
                    f"(PID {pid}, port {port})。请稍后重试。"
                )
            logger.info(
                f"Arthas stop 已发送: target={self._session.target_host}, "
                f"pid={pid}, port={port}"
            )
        except Exception as e:
            logger.warning(
                f"Arthas stop 命令异常，agent 可能仍在运行: "
                f"target={self._session.target_host}, pid={pid}, port={port}, error={e}"
            )
            return (
                f"Arthas stop 失败: {e}。agent 可能仍在运行 "
                f"(PID {pid}, port {port})。"
            )
        finally:
            # 无论 stop 成功与否，都重置 session 状态，
            # 避免 session 残留导致后续 execute 使用失效的 agent 连接
            self._session = ArthasSession(
                service_name=self._service_name,
                pod_name=self._pod_name,
                target_host=self._target.identity(),
            )
        return f"Arthas agent 已停止 (PID {pid}, port {port})"

    async def _quick_probe(self, timeout: int = 10) -> bool:
        """轻量探测：仅检查 agent 是否响应 arthas-client session 命令。

        用于 attach() 幂等检查快速路径，避免三层完整探测的额外远程调用。
        """
        if not self._session.port:
            return False
        try:
            stdout, _, ec = await self._target.execute_command(
                self._session.port, "session", timeout=timeout,
            )
            return ec == 0 and "AGENT_UNREACHABLE" not in stdout
        except Exception:
            return False

    async def _probe_agent(self, total_timeout: int = 25) -> dict:
        """探测远端实际 Arthas agent 状态（不依赖内存 session）。

        agent_responding 是金标准——agent 能响应命令则一切正常。
        pid_alive/port_in_use 为补充诊断信息，单独失败不影响整体判断。

        总超时 total_timeout 秒，防止三次串行远程调用累计耗时过长。
        单个调用各自有 timeout 参数，此为兜底保护。
        """
        try:
            return await asyncio.wait_for(
                self._do_probe_agent(), timeout=total_timeout,
            )
        except asyncio.TimeoutError:
            logger.warning(
                f"_probe_agent 总超时 ({total_timeout}s): "
                f"target={self._session.target_host}, port={self._session.port}"
            )
            return {
                "pid_alive": False,
                "port_in_use": False,
                "agent_responding": False,
                "actual_pid": None,
                "probe_error": f"总超时 ({total_timeout}s)",
            }

    async def _do_probe_agent(self) -> dict:
        """_probe_agent 的核心探测逻辑（由 _probe_agent 加总超时包装）。"""
        result = {
            "pid_alive": False,
            "port_in_use": False,
            "agent_responding": False,
            "actual_pid": None,
        }

        port = self._session.port

        # 1. 检查端口是否被监听，以及谁在监听（sudo 才能看到其他用户的进程 PID）
        if port:
            stdout, _, ec = await self._target.exec_shell(
                f"sudo ss -tlnp 2>/dev/null | grep ':{port} ' || echo PORT_FREE",
                timeout=10,
            )
            if ec == 0 and "PORT_FREE" not in stdout:
                result["port_in_use"] = True
                # 提取 PID: LISTEN 0 1 0.0.0.0:3658 0.0.0.0:* users:(("java",pid=178916,fd=5))
                m = _RE_SS_PID.search(stdout)
                if m:
                    result["actual_pid"] = int(m.group(1))

        # 2. 检查 PID 是否存活（sudo kill -0，因为 Java 进程可能非当前用户）
        expected_pid = self._session.pid or result["actual_pid"]
        if expected_pid:
            stdout, _, _ = await self._target.exec_shell(
                f"sudo kill -0 {expected_pid} 2>/dev/null && echo ALIVE || echo DEAD",
                timeout=10,
            )
            result["pid_alive"] = "ALIVE" in stdout

        # 3. 快速测试 agent 是否响应（发送轻量命令）—— 金标准
        # 注意：不要求 port_in_use 为 True，因为容器/K8s 环境中 ss -tlnp
        # 可能因权限或网络命名空间原因检测不到端口，但 agent 实际可达。
        if port:
            stdout, _, ec = await self._target.execute_command(
                port, "session", timeout=15,
            )
            if ec == 0 and "AGENT_UNREACHABLE" not in stdout:
                result["agent_responding"] = True

        return result

    async def get_status(self) -> dict:
        """返回当前会话状态，包含内存记录和远端实际探测结果。"""
        base = self._session.model_dump()
        base["actual"] = await self._probe_agent()
        return base


# ============================================================
# 全局实例
# ============================================================

_arthas: ArthasManager | None = None
_js: JumpServerManager | None = None
_params: dict[str, str | None] = {}
_init_lock = asyncio.Lock()
mcp = MCPServer("arthas-mcp-server")


async def _ensure_initialized() -> None:
    """惰性初始化：首次工具调用时才连接 JumpServer 并检测环境类型。

    设计动机：MCP 协议有初始化握手超时（~30s）。如果在 mcp.run() 之前
    建立 SSH 连接 + kubectl 查询，可能超时导致 Claude Code 认为服务端崩溃。
    改为惰性初始化后，mcp.run() 立即返回，环境检测在首次工具调用时执行。

    使用 asyncio.Lock + 双重检查模式管理并发：多工具同时首次调用时，
    仅第一个执行初始化，其余等待锁释放后看到 _arthas 已设置即返回。
    """
    global _arthas

    if _arthas is not None:
        return

    if not _js or not _params:
        raise RuntimeError("ArthasManager 连接参数未设置")

    async with _init_lock:
        # 双重检查：持有锁后再次确认（其他协程可能已完成初始化）
        if _arthas is not None:
            return

        start = time.monotonic()
        try:
            target = await ArthasTarget.detect(
                _js, _params["service_name"], _params["pod_name"],
            )
            _arthas = ArthasManager(
                target, _params["service_name"], _params.get("pod_name"),
            )
            logger.info(
                f"ArthasManager 惰性初始化完成: jumpserver={_params['js_host']}:{_params['js_port']}, "
                f"target={_params['target_host']}, target_id={target.identity()}, "
                f"service_name={_params['service_name']}, "
                f"pod_name={_params.get('pod_name')}, elapsed_ms={elapsed_ms(start)}"
            )
        except Exception:
            logger.error(
                f"ArthasManager 惰性初始化失败: jumpserver={_params.get('js_host', '?')}:{_params.get('js_port', '?')}, "
                f"target={_params.get('target_host', '?')}, "
                f"service_name={_params.get('service_name', '?')}, "
                f"elapsed_ms={elapsed_ms(start)}",
                exc_info=True,
            )
            raise
        # 锁释放后其他等待的协程会看到 _arthas 已设置，无需 Event 通知


# ============================================================
# MCP 工具
# ============================================================

def _mcp_success(**kwargs) -> str:
    """统一成功返回格式: {"success": true, ...}"""
    return json.dumps({"success": True, **kwargs}, ensure_ascii=False, indent=2)


def _mcp_error(e: Exception) -> str:
    """统一异常返回格式: {"success": false, "error": ..., "error_type": ...}"""
    return json.dumps(
        {"success": False, "error": str(e), "error_type": type(e).__name__},
        ensure_ascii=False,
    )


@mcp.tool()
@mcp_call_trace("arthas_attach")
async def arthas_attach() -> str:
    """上传 Arthas、查找目标 Java 进程、后台绑定 agent。

    首次调用自动完成: 上传 arthas-bin.tar.gz → 解压 → jps 查找进程 → 分配端口 → attach。
    已 attach 时幂等跳过。agent 丢失（进程退出/超时）时需重新调用。

    service_name 和 pod_name 由 MCP 启动参数指定。
    """
    try:
        await _ensure_initialized()
        result = await _arthas.attach()
        return _mcp_success(**result)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_execute")
async def arthas_execute(command: str, timeout: int = 30) -> str:
    """向已绑定的 Arthas agent 下发诊断命令并返回纯文本输出。

    前置条件: 已调用 arthas_attach。

    Args:
        command: Arthas 命令，多条以 ; 分隔。示例: "thread -n 5", "jvm", "dashboard -i 1 -n 1"
        timeout: 超时秒数，默认 30，最大 120
    """
    try:
        await _ensure_initialized()
        output = await _arthas.execute(command, timeout)
        return _mcp_success(output=output)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_stop")
async def arthas_stop() -> str:
    """停止 Arthas agent 并清理会话状态。幂等。"""
    try:
        await _ensure_initialized()
        msg = await _arthas.stop()
        return _mcp_success(msg=msg)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_status")
async def arthas_status() -> str:
    """查看当前连接和 Arthas agent 状态。

    返回内存记录的会话状态 + 远端实际探测结果（PID 存活、端口监听、agent 响应）。
    """
    try:
        await _ensure_initialized()
        status = await _arthas.get_status()
        return _mcp_success(**status)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_execute_async")
async def arthas_execute_async(command: str, timeout: int = 120) -> str:
    """后台异步执行 Arthas 诊断命令，立即返回 job_id。

    适用于 trace/watch/monitor/stack 等需要等待匹配触发的长时间命令。
    短命令（jvm/thread/sc/sm 等）请继续使用 arthas_execute。

    前置条件: 已调用 arthas_attach。

    Args:
        command: Arthas 诊断命令。强烈建议带 -n 限制匹配次数以防永久挂起。
                 示例: "trace com.x.MyService myMethod -n 3"
        timeout: 后台命令总超时（秒），默认 120，最大 300
    Returns:
        {"success": true, "job_id": "...", "command": "...", "msg": "..."}
    """
    try:
        await _ensure_initialized()
        result = await _arthas.execute_async(command, timeout)
        return _mcp_success(**result)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_job_status")
async def arthas_job_status(job_id: str, tail_lines: int = 50) -> str:
    """查询异步命令的状态和输出。

    Args:
        job_id: 由 arthas_execute_async 返回的任务 ID
        tail_lines: 返回输出的最后 N 行（默认 50，最大 500）
    Returns:
        {"success": true, "status": "running"|"done"|"not_found",
         "job_id": "...", "stdout": "...", "exit_code": int|None}
    """
    try:
        await _ensure_initialized()
        tail_lines = max(1, min(tail_lines, 500))
        result = await _arthas.get_command_result(job_id, tail_lines)
        return _mcp_success(**result)
    except Exception as e:
        return _mcp_error(e)


@mcp.tool()
@mcp_call_trace("arthas_job_kill")
async def arthas_job_kill(job_id: str) -> str:
    """终止后台异步命令。

    Args:
        job_id: 由 arthas_execute_async 返回的任务 ID
    Returns:
        {"success": true, "killed": bool, "msg": "..."}
    """
    try:
        await _ensure_initialized()
        result = await _arthas.kill_command(job_id)
        return _mcp_success(**result)
    except Exception as e:
        return _mcp_error(e)


# ============================================================
# MCP 模式入口
# ============================================================

def run_mcp_mode(js_host: str, js_port: int, js_username: str,
                 js_password: str, target_host: str,
                 service_name: str, pod_name: str | None = None):
    """MCP stdio 模式 — 供 Claude Code 等 MCP 客户端调用。

    连接参数保存后立即启动 MCP 服务（惰性连接），避免同步耗时过长
    导致 MCP 客户端握手超时。环境检测和 JumpServer 连接在首次工具调用时建立。

    注意: 此函数必须是普通同步函数，不能是 async。
    MCPServer.run() 内部自行管理 asyncio 事件循环，外层不能再套 asyncio.run()。
    """
    global _arthas, _js, _params

    log_file = setup_logging("arthas-mcp", "")
    mcp_call_log_file = setup_mcp_call_logging("arthas-mcp", "")

    # 创建 JumpServerManager 实例并配置（不建立连接）
    _js = JumpServerManager()
    _js.configure(js_host, js_port, js_username, js_password, target_host)

    # 保存参数供惰性初始化使用
    _params = {
        "js_host": js_host,
        "js_port": js_port,
        "js_username": js_username,
        "target_host": target_host,
        "service_name": service_name,
        "pod_name": pod_name,
    }

    logger.info(
        f"Arthas MCP 参数已就绪: jumpserver={js_host}:{js_port}, "
        f"target={target_host}, service_name={service_name}, "
        f"pod_name={pod_name}, "
        f"log_file={log_file}, mcp_call_log_file={mcp_call_log_file} "
        f"（首次工具调用时自动初始化环境）"
    )

    # 审计切面放在协议分发层：所有工具都经过 call_tool，无需逐个改函数。
    # 操作人取 jumpserver_username（与 jumpserver-mcp 同一套登录凭据）。
    audit.instrument(mcp, "arthas-mcp", source="server", caller=js_username)

    try:
        mcp.run(transport="stdio")
    finally:
        _js.close()
        logger.info("连接已关闭")


def main():
    parser = argparse.ArgumentParser(
        description="Arthas MCP Server - 通过 JumpServer 在远程服务器上执行 Arthas 诊断命令"
    )
    parser.add_argument("--jumpserver-host", required=True, help="JumpServer 堡垒机地址")
    parser.add_argument("--jumpserver-port", type=int, default=2222, help="JumpServer SSH 端口 (默认 2222)")
    parser.add_argument("--jumpserver-username", required=True, help="JumpServer 用户名")
    parser.add_argument("--jumpserver-password", required=True, help="JumpServer 密码")
    parser.add_argument("--target-host", required=True, help="目标主机 IP 或主机名")
    parser.add_argument("--service-name", required=True, help="Java 服务名，用于 jps -l匹配（K8s 下用于 Pod 匹配）")
    parser.add_argument("--pod-name", default=None, help="Pod 名称（多 Pod 服务时指定目标 Pod，可选）")
    args = parser.parse_args()

    run_mcp_mode(
        args.jumpserver_host, args.jumpserver_port,
        args.jumpserver_username, args.jumpserver_password,
        args.target_host, args.service_name, args.pod_name,
    )


if __name__ == "__main__":
    main()
