#!/usr/bin/env python3
"""
SSH MCP Server — 通过 MCP 协议暴露 SSH 远程命令执行和文件传输能力。

MCP 工具:
  - ssh_execute:       在远程服务器上执行 Shell 命令 (类似 Xshell 终端)
  - ssh_execute_async: 后台异步执行耗时命令，立即返回 job_id
  - ssh_job_status:    查询后台任务状态和最新输出
  - ssh_job_kill:      终止后台任务
  - ssh_job_list:      列出所有后台任务
  - ssh_upload:        上传本地文件到远程服务器 (类似 rz)
  - ssh_download:      从远程服务器下载文件到本地 (类似 sz)
  - ssh_connect_status: 查看当前 SSH 连接状态
  - ssh_reconnect:     手动重新建立 SSH 连接

运行方式:
  python ssh_mcp_server.py --host 192.0.2.10 --username root --password xxx

测试调试请使用: python test_ssh.py
"""

import asyncio
import argparse
import shlex
import sys
import os
import uuid
import base64
from datetime import datetime

import time

import paramiko
from mcp.server import MCPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.logger import setup_logging, setup_mcp_call_logging, mcp_call_trace, logger, truncate_for_log, elapsed_ms


# ============================================================
# SSH 连接管理器
# ============================================================

class SSHManager:
    """管理与远程服务器的 SSH/SFTP 连接，提供命令执行和文件传输能力。"""

    def __init__(self):
        self._client: paramiko.SSHClient | None = None
        self._sftp: paramiko.SFTPClient | None = None
        self._host = ""
        self._port = 22
        self._username = ""
        self._password = ""
        self._cwd = ""
        self._jobs: dict[str, dict] = {}
        self._connecting = False  # 防止并发连接
        self._execute_lock = asyncio.Lock()

    @property
    def connected(self) -> bool:
        if self._client is None:
            return False
        t = self._client.get_transport()
        return t is not None and t.is_active()

    async def _ensure_connected(self) -> None:
        """惰性连接：首次调用工具时自动建立 SSH 连接。"""
        if self.connected:
            return
        if self._connecting:
            deadline = time.time() + 120
            while self._connecting and time.time() < deadline:
                await asyncio.sleep(0.5)
            if self.connected:
                return
            raise ConnectionError("SSH 连接失败或超时")
        if not self._host:
            raise ConnectionError("SSH 连接参数未设置")
        self._connecting = True
        try:
            await asyncio.to_thread(self._do_connect)
        except Exception:
            self.close()
            raise
        finally:
            self._connecting = False

    def get_pwd(self) -> str:
        return self._cwd

    def _fetch_pwd(self) -> str:
        """同步获取远程当前工作目录。"""
        transport = self._client.get_transport()
        if transport is None:
            return ""
        chan = transport.open_session()
        chan.exec_command("pwd")
        out = b""
        while not chan.exit_status_ready():
            if chan.recv_ready():
                out += chan.recv(8192)
        while chan.recv_ready():
            out += chan.recv(8192)
        chan.close()
        return out.decode("utf-8", errors="replace").strip().split("\n")[-1].strip()

    def _do_connect(self, timeout: int = 15):
        """实际执行 SSH + SFTP 连接（同步）。"""
        self._client = paramiko.SSHClient()
        self._client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        self._client.connect(
            hostname=self._host, port=self._port, username=self._username,
            password=self._password, timeout=timeout, allow_agent=False,
            look_for_keys=False,
        )
        self._sftp = self._client.open_sftp()
        transport = self._client.get_transport()
        if transport is not None:
            transport.set_keepalive(30)
        self._cwd = self._fetch_pwd()

    def connect(self, host: str, port: int, username: str, password: str, timeout: int = 15):
        """建立 SSH 和 SFTP 连接（供测试直接调用，同步阻塞）。"""
        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._do_connect(timeout)

    def reconnect(self, timeout: int = 15) -> str:
        """使用上次连接参数重新建立 SSH 和 SFTP 连接。"""
        if not self._host or not self._username:
            return "重连失败: 没有已保存的连接参数"
        try:
            self.close()
            self._do_connect(timeout)
            return f"重连成功: {self._host}:{self._port}"
        except Exception as e:
            return f"重连失败: {e}"

    async def execute(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        """执行命令，返回 (stdout, stderr, exit_code)。

        timeout 参数为整个命令的总执行时间上限（秒），超时后远程进程被终止。
        sudo 命令自动注入连接密码通过 sudo -S 执行，绕过 "no tty present" 限制。
        """
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("SSH 连接未建立或已断开")

        if command.strip().startswith("sudo "):
            rest = command.strip()[5:]
            safe_pw = self._password.replace("'", "'\\''")
            command = f"echo '{safe_pw}' | sudo -S {rest}"

        sentinel = "__CWD__"
        cmd_body = f"cd {shlex.quote(self._cwd)} 2>/dev/null || true; {command}" if self._cwd else command
        tracker = f"_ec=$?; printf '%s%s%s\\n' '{sentinel}' \"$(pwd)\" '{sentinel}'; exit $_ec"

        chan_ref: list = [None]

        def _exec():
            prefix = "source ~/.bashrc 2>/dev/null; shopt -s expand_aliases 2>/dev/null; "
            wrapped = f"bash -l -c {shlex.quote(prefix + cmd_body + '; ' + tracker)}"

            transport = self._client.get_transport()
            if transport is None or not transport.is_active():
                raise ConnectionError("SSH 传输层已断开")

            chan = transport.open_session()
            chan_ref[0] = chan
            chan.exec_command(wrapped)

            out_buf = b""
            err_buf = b""
            while not chan.exit_status_ready():
                if chan.recv_ready():
                    out_buf += chan.recv(8192)
                if chan.recv_stderr_ready():
                    err_buf += chan.recv_stderr(8192)

            while chan.recv_ready():
                out_buf += chan.recv(8192)
            while chan.recv_stderr_ready():
                err_buf += chan.recv_stderr(8192)

            exit_code = chan.recv_exit_status()
            chan.close()
            return out_buf.decode("utf-8", errors="replace"), \
                err_buf.decode("utf-8", errors="replace"), exit_code

        try:
            stdout, stderr, exit_code = await asyncio.wait_for(
                asyncio.to_thread(_exec), timeout=timeout
            )
        except asyncio.TimeoutError:
            if chan_ref[0] is not None:
                chan_ref[0].close()
            raise TimeoutError(f"命令执行超时 ({timeout}s)") from None

        lines = stdout.split("\n")
        for i, line in enumerate(lines):
            stripped = line.strip()
            if stripped.startswith(sentinel) and stripped.endswith(sentinel):
                self._cwd = stripped[len(sentinel):-len(sentinel)]
                del lines[i]
                break
        stdout = "\n".join(lines).rstrip("\n")

        return stdout, stderr, exit_code

    async def upload(self, local_path: str, remote_path: str, sudo: bool = False) -> str:
        """上传文件到远程服务器，权限不足时自动通过 sudo 提权落地。"""
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("SSH 连接未建立或已断开")
        if not os.path.isfile(local_path):
            raise FileNotFoundError(f"本地文件不存在: {local_path}")

        fname = os.path.basename(local_path)
        size = os.path.getsize(local_path)

        async def _sudo_upload():
            tmp_path = f"/tmp/{fname}"
            logger.info(
                f"sudo 上传准备: host={self._host}:{self._port}, tmp={tmp_path}, "
                f"remote={remote_path}, size={size / 1048576:.2f}MB"
            )
            await asyncio.to_thread(self._sftp.put, local_path, tmp_path)
            _stdout, _stderr, ec = await self.execute(
                f"sudo mv {shlex.quote(tmp_path)} {shlex.quote(remote_path)}", timeout=15
            )
            if ec != 0:
                raise RuntimeError(f"sudo mv 失败 (退出码 {ec}): {_stderr}")
            logger.info(
                f"sudo 上传落地成功: host={self._host}:{self._port}, "
                f"tmp={tmp_path}, remote={remote_path}"
            )

        if sudo:
            await _sudo_upload()
            return f"上传成功: {local_path} → {self._host}:{remote_path}  ({self._fmt_size(size)}) [sudo]"

        try:
            def _put():
                self._sftp.put(local_path, remote_path)
            await asyncio.to_thread(_put)
        except (PermissionError, OSError) as e:
            # 直传权限不足，自动降级为 sudo 方式上传
            logger.warning(
                f"直传权限不足，降级 sudo 上传: host={self._host}:{self._port}, "
                f"local={local_path}, remote={remote_path}, error={truncate_for_log(e)}"
            )
            await _sudo_upload()

        return f"上传成功: {local_path} → {self._host}:{remote_path}  ({self._fmt_size(size)})"

    async def _download_via_base64(self, remote_path: str, local_path: str,
                                   sftp_error: Exception | None = None,
                                   use_sudo: bool = False) -> str:
        """SFTP 不可用时的降级方案：通过 base64 命令传输文件内容。

        将远程文件分块 base64 编码后通过 execute() 读取 stdout，
        本地解码写入目标文件。支持自动 sudo 提权读取受保护文件。
        """
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("SSH 连接未建立或已断开")

        prefix = "sudo " if use_sudo else ""
        start = time.monotonic()

        # 1. 确认远程文件存在并获取大小
        stdout, stderr, ec = await self.execute(
            f"{prefix}test -f {shlex.quote(remote_path)} && echo IS_FILE || echo NOT_FILE",
            timeout=10,
        )
        if ec != 0 or "NOT_FILE" in stdout:
            raise FileNotFoundError(f"远程文件不存在: {remote_path}")

        # 获取文件大小
        size_stdout, size_stderr, size_ec = await self.execute(
            f"{prefix}stat -c%s {shlex.quote(remote_path)} 2>/dev/null || "
            f"{prefix}wc -c < {shlex.quote(remote_path)} 2>/dev/null || echo -1",
            timeout=10,
        )
        try:
            size = int(size_stdout.strip().split("\n")[-1])
        except (ValueError, IndexError):
            size = -1

        # 自动升级 sudo：非 sudo 模式下 size 获取失败，尝试 sudo 重试
        if not use_sudo and size < 0:
            logger.info(
                f"SSH base64 下载: 无法获取文件大小，尝试 sudo 提权: "
                f"host={self._host}:{self._port}, remote={remote_path}"
            )
            return await self._download_via_base64(
                remote_path, local_path, sftp_error=sftp_error, use_sudo=True,
            )

        if size < 0:
            raise RuntimeError(f"无法获取远程文件大小: {remote_path} (stat/wc 均失败)")

        # 2. 空文件直接创建
        if size == 0:
            open(local_path, "wb").close()
            logger.info(
                f"SSH base64 下载完成 (空文件): host={self._host}:{self._port}, "
                f"remote={remote_path}, local={local_path}"
            )
            return f"下载成功: {self._host}:{remote_path} → {local_path}  (0 B) [base64]"

        # 3. 分块读取
        RAW_CHUNK_SIZE = 1024 * 1024  # 1MB raw per chunk
        chunk_count = max(1, (size + RAW_CHUNK_SIZE - 1) // RAW_CHUNK_SIZE)
        logger.info(
            f"SSH base64 下载开始: host={self._host}:{self._port}, remote={remote_path}, "
            f"local={local_path}, size={size / 1048576:.2f}MB, chunks={chunk_count}"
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
                        f"SSH base64 下载进度: host={self._host}:{self._port}, "
                        f"chunk {chunk_idx + 1}/{chunk_count} ({pct:.0f}%), "
                        f"已耗时 {chunk_elapsed / 1000:.1f}s, "
                        f"预计剩余 {eta_ms / 1000:.1f}s, "
                        f"remote={remote_path}"
                    )

                    if chunk_count == 1:
                        cmd = f"{prefix}base64 -w 0 {shlex.quote(remote_path)}"
                    else:
                        cmd = (
                            f"{prefix}dd if={shlex.quote(remote_path)} bs=1M "
                            f"skip={chunk_idx} count=1 2>/dev/null | base64 -w 0"
                        )

                    b64_stdout, b64_stderr, b64_ec = await self.execute(
                        cmd, timeout=chunk_timeout,
                    )
                    # base64 -w 0 不可用时回退（Python b64decode 忽略空白）
                    if b64_ec != 0 and ("invalid option" in b64_stderr.lower()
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
                f"path={remote_path}"
            )

        elapsed = elapsed_ms(start)
        logger.info(
            f"SSH base64 下载完成: host={self._host}:{self._port}, remote={remote_path}, "
            f"local={local_path}, size={size / 1048576:.2f}MB, chunks={chunk_count}, "
            f"elapsed_ms={elapsed}"
        )
        return (
            f"下载成功: {self._host}:{remote_path} → {local_path}  "
            f"({self._fmt_size(size)}) [base64]"
        )

    async def download(self, remote_path: str, local_path: str) -> str:
        """从远程服务器下载文件。优先 SFTP，失败时降级 base64 命令传输。"""
        await self._ensure_connected()

        local_dir = os.path.dirname(os.path.abspath(local_path))
        os.makedirs(local_dir, exist_ok=True)

        # --- Phase 1: 优先 SFTP ---
        sftp_error = None
        try:
            def _get():
                self._sftp.get(remote_path, local_path)
            await asyncio.to_thread(_get)
        except FileNotFoundError:
            sftp_error = FileNotFoundError(f"远程文件不存在 ({remote_path})")
        except PermissionError:
            sftp_error = PermissionError(f"无权限读取远程文件 ({remote_path})")
        except OSError as e:
            sftp_error = e

        if sftp_error is None:
            size = os.path.getsize(local_path)
            logger.info(
                f"下载文件落地: host={self._host}:{self._port}, remote={remote_path}, "
                f"local={local_path}, size={size / 1048576:.2f}MB"
            )
            return f"下载成功: {self._host}:{remote_path} → {local_path}  ({self._fmt_size(size)})"

        # --- Phase 2: 降级到 base64 ---
        logger.warning(
            f"SFTP 下载失败，降级到 base64 命令传输: host={self._host}:{self._port}, "
            f"remote={remote_path}, error={truncate_for_log(sftp_error)}"
        )

        try:
            use_sudo = isinstance(sftp_error, PermissionError)
            return await self._download_via_base64(
                remote_path, local_path, sftp_error=sftp_error, use_sudo=use_sudo,
            )
        except FileNotFoundError:
            return f"下载失败: 远程文件不存在 ({remote_path})"
        except PermissionError:
            return f"下载失败: 无权限读取远程文件 ({remote_path})，即使使用 sudo 也无法读取"
        except Exception as base64_error:
            return (
                f"下载失败: SFTP 和 base64 两种方式均不可用。\n"
                f"  SFTP 错误: {truncate_for_log(sftp_error)}\n"
                f"  base64 错误: {truncate_for_log(base64_error)}\n"
                f"  远程主机: {self._host}:{self._port}\n"
                f"  远程路径: {remote_path}"
            )

    # ============================================================
    # 异步任务管理 (后台执行 + 轮询)
    # ============================================================

    def _gen_job_id(self) -> str:
        return uuid.uuid4().hex[:8]

    async def execute_async(self, command: str) -> dict:
        """后台启动命令，立即返回 job 信息。命令输出写入远程临时文件，通过 job_id 轮询。"""
        await self._ensure_connected()
        if not self.connected:
            raise ConnectionError("SSH 连接未建立或已断开")

        job_id = self._gen_job_id()
        tmp = "/tmp"
        out_f = f"{tmp}/ssh-mcp-{job_id}.stdout"
        err_f = f"{tmp}/ssh-mcp-{job_id}.stderr"
        exit_f = f"{tmp}/ssh-mcp-{job_id}.exit"

        original = command
        if command.strip().startswith("sudo "):
            rest = command.strip()[5:]
            safe_pw = self._password.replace("'", "'\\''")
            command = f"echo '{safe_pw}' | sudo -S {rest}"

        escaped = command.replace("'", "'\\''")
        inner = f"cd {shlex.quote(self._cwd)} 2>/dev/null || true; {escaped}"
        nohup_cmd = (
            f"nohup bash -c '{inner}; echo $? > {shlex.quote(exit_f)}'"
            f" > {shlex.quote(out_f)} 2> {shlex.quote(err_f)} & echo $!"
        )

        stdout, stderr, ec = await self.execute(nohup_cmd, timeout=15)
        if ec != 0:
            raise RuntimeError(f"启动后台命令失败 (exit {ec}): {stderr}")

        pid_str = stdout.strip().split("\n")[0]
        if not pid_str.isdigit():
            raise RuntimeError(f"无法解析 PID，输出: {stdout}")

        job = {
            "job_id": job_id,
            "pid": int(pid_str),
            "command": original,
            "out_f": out_f,
            "err_f": err_f,
            "exit_f": exit_f,
            "status": "running",
            "exit_code": None,
            "start_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        self._jobs[job_id] = job
        return dict(job)

    async def get_job_status(self, job_id: str, tail_lines: int = 50) -> dict:
        """查询 job 状态和最新输出。"""
        job = self._jobs.get(job_id)
        if not job:
            raise ValueError(f"Job 不存在: {job_id}")

        if job.get("status") == "killed":
            result = dict(job)
            result["stdout"] = "(无输出)"
            result["stderr"] = "(无 stderr)"
            return result

        # 检查进程是否存活
        alive_out, _, _ = await self.execute(
            f"kill -0 {job['pid']} 2>/dev/null && echo alive || echo dead", timeout=10
        )
        is_alive = "alive" in alive_out

        tail_n = min(tail_lines, 500)
        read_stdout, _, _ = await self.execute(
            f"tail -n {tail_n} {shlex.quote(job['out_f'])} 2>/dev/null", timeout=10
        )
        read_stderr, _, _ = await self.execute(
            f"tail -n {tail_n} {shlex.quote(job['err_f'])} 2>/dev/null", timeout=10
        )

        if is_alive:
            job["status"] = "running"
        else:
            exit_raw, _, _ = await self.execute(
                f"cat {shlex.quote(job['exit_f'])} 2>/dev/null", timeout=10
            )
            try:
                ec = int(exit_raw.strip())
            except ValueError:
                ec = -1
            job["exit_code"] = ec
            job["status"] = "done" if ec == 0 else "error"
            if "end_time" not in job:
                job["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        result = dict(job)
        result["stdout"] = read_stdout or "(无输出)"
        result["stderr"] = read_stderr or "(无 stderr)"
        return result

    async def kill_job(self, job_id: str) -> dict:
        """终止后台任务。"""
        job = self._jobs.get(job_id)
        if not job:
            raise ValueError(f"Job 不存在: {job_id}")
        if job["status"] != "running":
            raise ValueError(f"Job 不在运行状态: {job['status']}")

        _, stderr, ec = await self.execute(
            f"kill {job['pid']} 2>/dev/null; sleep 0.5; "
            f"kill -9 {job['pid']} 2>/dev/null; true",
            timeout=10,
        )
        if ec != 0:
            logger.warning(
                f"终止后台任务命令异常: host={self._host}:{self._port}, "
                f"job_id={job_id}, pid={job['pid']}, exit_code={ec}, stderr={stderr}"
            )
        job["status"] = "killed"
        job["end_time"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return dict(job)

    async def list_jobs(self) -> list[dict]:
        """列出所有后台任务，惰性清理超过 1 小时的终态任务。"""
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
            job = self._jobs.pop(job_id, None)
            if job:
                try:
                    logger.info(
                        f"清理过期后台任务临时文件: host={self._host}:{self._port}, "
                        f"job_id={job_id}, status={job.get('status')}, "
                        f"files={job['out_f']},{job['err_f']},{job['exit_f']}"
                    )
                    await self.execute(
                        f": > {shlex.quote(job['out_f'])} 2>/dev/null; : > {shlex.quote(job['err_f'])} 2>/dev/null; : > {shlex.quote(job['exit_f'])} 2>/dev/null",
                        timeout=5,
                    )
                    logger.info(f"清理过期后台任务完成: host={self._host}:{self._port}, job_id={job_id}")
                except Exception as e:
                    logger.warning(
                        f"清理过期后台任务失败: host={self._host}:{self._port}, "
                        f"job_id={job_id}, error={truncate_for_log(e)}"
                    )

        return [dict(j) for j in self._jobs.values()]

    def close(self):
        """关闭连接。"""
        if self._sftp:
            self._sftp.close()
        if self._client:
            self._client.close()
        self._connecting = False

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

ssh = SSHManager()
mcp = MCPServer("ssh-mcp-server")


# ============================================================
# MCP 工具
# ============================================================

@mcp.tool()
@mcp_call_trace("ssh_execute")
async def ssh_execute(command: str, timeout: int = 30) -> str:
    """在远程 SSH 服务器上执行 Shell 命令并返回完整输出。

    像 Xshell 终端一样输入命令并获取 stdout/stderr 结果。支持管道、重定向等
    所有标准 Shell 语法。

    sudo 命令会自动注入连接密码通过 sudo -S 执行，无需 TTY。

    **不支持交互式确认** — 非交互式执行无法响应 [y/N]、password 等提示。
    请主动使用非交互式参数规避：
      - yum/dnf: 加 -y，如 `sudo yum remove -y redis`
      - apt/apt-get: 加 -y，如 `sudo apt install -y nginx`
      - 通用: 用管道传入，如 `echo "y" | sudo -S cmd`
      - 删除/卸载: 加 -f 或 --force

    Args:
        command: Shell 命令，如 "ls -la /var/log" 或 "sudo yum remove -y redis"
        timeout: 超时秒数，默认 30，最大 300
    """
    try:
        stdout, stderr, exit_code = await ssh.execute(
            command, min(timeout, 300)
        )
        parts = []
        if stdout:
            parts.append(stdout.rstrip())
        if stderr:
            parts.append(f"[STDERR]\n{stderr.rstrip()}")
        if exit_code != 0:
            parts.append(f"[退出码: {exit_code}]")
        return "\n".join(parts) if parts else "(无输出)"
    except Exception as e:
        return f"执行失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_upload")
async def ssh_upload(local_path: str, remote_path: str, sudo: bool = False) -> str:
    """上传本地文件到远程服务器 (SFTP，功能等同于 rz)。

    将本地文件通过 SFTP 协议传输到远程服务器的指定路径。
    默认先尝试直接 SFTP 写入，如遇权限不足 (PermissionError) 则自动降级为 sudo 方式：
    先上传到 /tmp 再通过 sudo mv 移动到目标位置。
    若已知目标路径需要 root 权限，可设置 sudo=True 跳过直传尝试，直接走 sudo 路径。

    Args:
        local_path: 本地文件完整路径
        remote_path: 远程目标路径，如 "/etc/nginx/nginx.conf"
        sudo: 是否跳过直传，直接使用 sudo 提权落地文件 (默认 False)
    """
    try:
        size_bytes = os.path.getsize(local_path)
        size_mb = size_bytes / 1048576.0
        if size_mb > 10:
            logger.info(
                f"上传大文件: host={ssh._host}:{ssh._port}, local={local_path}, "
                f"remote={remote_path}, size={size_mb:.1f}MB, sudo={sudo}"
            )
        result = await ssh.upload(local_path, remote_path, sudo=sudo)
        tip = f"\n[提示] 文件较大 ({size_mb:.1f} MB)，上传可能需要一些时间。" if size_mb > 10 else ""
        return result + tip
    except FileNotFoundError as e:
        return f"上传失败: {e}"
    except Exception as e:
        return f"上传失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_download")
async def ssh_download(remote_path: str, local_path: str) -> str:
    """从远程服务器下载文件到本地 (SFTP，功能等同于 sz)。

    将远程文件通过 SFTP 协议下载到本地指定路径，会自动创建目标目录。

    Args:
        remote_path: 远程文件路径，如 "/etc/nginx/nginx.conf"
        local_path: 本地保存路径，如 "C:/downloads/nginx.conf"
    """
    try:
        result = await ssh.download(remote_path, local_path)
        return result
    except Exception as e:
        return f"下载失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_connect_status")
async def ssh_connect_status() -> str:
    """查看当前 SSH 连接状态。返回服务器地址和连接是否正常。"""
    if ssh.connected:
        # 轻量级连通性探测
        try:
            probe, _, ec = await ssh.execute("echo '__SSH_PROBE__'", timeout=5)
            alive = "__SSH_PROBE__" in probe and ec == 0
        except Exception:
            alive = False
        response = f"已连接: {ssh._host}:{ssh._port}  (用户: {ssh._username}, 工作目录: {ssh._cwd})"
        if not alive:
            response += "（连通性探测失败: 连接可能已断开，下次命令执行时会自动重连）"
    elif ssh._connecting:
        response = f"正在连接中... {ssh._host}:{ssh._port}"
    elif ssh._host:
        response = (f"未连接（首次调用工具时自动连接）: "
                    f"{ssh._host}:{ssh._port}  用户: {ssh._username}")
    else:
        response = "未配置连接参数"
    return response


@mcp.tool()
@mcp_call_trace("ssh_reconnect")
async def ssh_reconnect() -> str:
    """手动重新建立 SSH 连接。"""
    try:
        if ssh._connecting:
            return "重连失败: SSH 正在建立初始连接，请稍后重试"
        async with ssh._execute_lock:
            response = await asyncio.to_thread(ssh.reconnect)
        return response
    except Exception as e:
        return f"重连失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_execute_async")
async def ssh_execute_async(command: str) -> str:
    """后台异步执行 Shell 命令，立即返回 job_id，适用于耗时命令。

    命令在远程后台运行，输出写入临时文件。使用返回的 job_id 配合以下工具：
      - ssh_job_status: 查询任务状态和最新输出
      - ssh_job_kill:   终止任务
      - ssh_job_list:   列出所有后台任务

    示例流程:
      1. ssh_execute_async("docker pull nginx:latest")  → 返回 job_id
      2. ssh_job_status(job_id)                          → 查看进度
      3. ssh_job_status(job_id)                          → 重复查询直到完成

    Args:
        command: Shell 命令，如 "docker pull nginx:latest" 或 "sudo yum install -y docker"
    """
    try:
        job = await ssh.execute_async(command)
        return (
            f"任务已启动\n"
            f"  job_id: {job['job_id']}\n"
            f"  pid:    {job['pid']}\n"
            f"  命令:   {job['command']}\n"
            f"  时间:   {job['start_time']}\n"
            f"\n使用 ssh_job_status('{job['job_id']}') 查询进度"
        )
    except Exception as e:
        return f"启动失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_job_status")
async def ssh_job_status(job_id: str, tail_lines: int = 50) -> str:
    """查询后台任务的运行状态和最新输出。

    Args:
        job_id: 由 ssh_execute_async 返回的任务 ID
        tail_lines: 返回 stdout/stderr 的最后 N 行 (默认 50，最大 500)
    """
    try:
        job = await ssh.get_job_status(job_id, tail_lines=tail_lines)
        status_label = {"running": "运行中", "done": "已完成", "error": "异常退出", "killed": "已终止"}
        label = status_label.get(job["status"], job["status"])
        ec = f" (退出码: {job['exit_code']})" if job["exit_code"] is not None else ""

        lines = [
            f"job_id: {job['job_id']}  |  pid: {job['pid']}  |  状态: {label}{ec}",
            f"命令: {job['command']}",
            f"启动: {job['start_time']}",
        ]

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
@mcp_call_trace("ssh_job_kill")
async def ssh_job_kill(job_id: str) -> str:
    """终止指定的后台任务（先 SIGTERM，后 SIGKILL）。

    Args:
        job_id: 要终止的任务 ID
    """
    try:
        job = await ssh.kill_job(job_id)
        return f"已终止 job {job['job_id']} (pid: {job['pid']}, 命令: {job['command']})"
    except Exception as e:
        return f"终止失败: {e}"


@mcp.tool()
@mcp_call_trace("ssh_job_list")
async def ssh_job_list() -> str:
    """列出所有后台任务及其状态。仅显示当前会话中启动的任务。"""
    jobs = await ssh.list_jobs()
    if not jobs:
        return "(无后台任务)"

    status_label = {"running": "运行中", "done": "已完成", "error": "异常退出", "killed": "已终止"}
    lines = [f"共 {len(jobs)} 个任务:\n"]
    for j in jobs:
        label = status_label.get(j["status"], j["status"])
        ec = f" (退出码: {j['exit_code']})" if j.get("exit_code") is not None else ""
        lines.append(
            f"  [{j['job_id']}] {label}{ec}  |  pid={j['pid']}  |  {truncate_for_log(j['command'], 60)}"
        )
    return "\n".join(lines)


# ============================================================
# MCP 模式入口
# ============================================================

def run_mcp_mode(host: str, port: int, username: str, password: str, log_dir: str = ""):
    """MCP stdio 模式 — 供 Claude Code 等 MCP 客户端调用。

    连接参数存储后立即启动 MCP 服务，连接在首次工具调用时惰性建立。
    避免同步连接耗时过长导致 MCP 客户端握手超时。
    """
    setup_logging("ssh-mcp", log_dir)
    mcp_call_log_file = setup_mcp_call_logging("ssh-mcp", log_dir)

    # 仅存储连接参数，不立即连接（惰性连接）
    ssh._host = host
    ssh._port = port
    ssh._username = username
    ssh._password = password
    logger.info(f"SSH 参数已就绪: {host}:{port}, mcp_call_log_file={mcp_call_log_file}（首次工具调用时自动连接）")

    try:
        mcp.run(transport="stdio")
    finally:
        ssh.close()
        logger.info("连接已关闭")


def main():
    parser = argparse.ArgumentParser(description="SSH MCP Server - 远程命令执行与文件传输")
    parser.add_argument("--host", required=True, help="SSH 服务器地址")
    parser.add_argument("--port", type=int, default=22, help="SSH 端口 (默认 22)")
    parser.add_argument("--username", required=True, help="SSH 用户名")
    parser.add_argument("--password", required=True, help="SSH 密码")
    parser.add_argument("--log-dir", default="", help="日志输出根目录 (默认: 用户根目录)")
    args = parser.parse_args()

    run_mcp_mode(args.host, args.port, args.username, args.password, args.log_dir)


if __name__ == "__main__":
    main()
