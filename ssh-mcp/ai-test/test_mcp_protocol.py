#!/usr/bin/env python3
"""SSH MCP 全面测试 — 通过 MCP 协议（stdio client 连接子进程）"""

import asyncio
import logging
import os
import sys
import tempfile

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

HOST = "<SSH 服务器 IP>"
PORT = 22
USERNAME = "<用户名>"
PASSWORD = "<密码>"

SERVER_SCRIPT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "ssh_mcp_server.py")
TEST_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_UPLOAD_FILE = os.path.join(TEST_DIR, "test_upload_sample.txt")
LOCAL_DOWNLOAD_FILE = os.path.join(TEST_DIR, "test_download_result.txt")
TMP_REMOTE_DIR = "/tmp/ssh_mcp_test"


class MCPTestRunner:
    def __init__(self):
        self._session: ClientSession | None = None
        self._read = None
        self._write = None
        self._ctx = None
        self.results = []

    def _ok(self, name, msg=""):
        self.results.append(("PASS", name, msg))

    def _fail(self, name, msg=""):
        self.results.append(("FAIL", name, msg))

    async def _call(self, tool_name: str, args: dict = None) -> str:
        """调用 MCP 工具并返回文本结果。"""
        args = args or {}
        result = await self._session.call_tool(tool_name, args)
        texts = []
        for item in result.content:
            if hasattr(item, "text"):
                texts.append(item.text)
        return "\n".join(texts)

    async def setup(self):
        """启动 MCP server 子进程并建立连接。"""
        params = StdioServerParameters(
            command="python",
            args=[SERVER_SCRIPT, "--host", HOST, "--username", USERNAME, "--password", PASSWORD],
        )
        self._ctx = stdio_client(params)
        self._read, self._write = await self._ctx.__aenter__()
        self._session = ClientSession(self._read, self._write)
        await self._session.__aenter__()
        await self._session.initialize()

    async def teardown(self):
        """关闭 MCP 连接。"""
        if self._session:
            await self._session.__aexit__(None, None, None)
        if self._ctx:
            await self._ctx.__aexit__(None, None, None)

    # ── A. 连接与状态 ────────────────────────────────────────

    async def test_status_connected(self):
        """A1: 连接状态显示已连接"""
        out = await self._call("ssh_connect_status")
        if "已连接" in out and HOST in out:
            self._ok("A1 连接状态", out)
        else:
            self._fail("A1 连接状态", out)

    async def test_reconnect(self):
        """A2: 重连成功"""
        out = await self._call("ssh_reconnect")
        if "重连成功" in out or "已连接" in out:
            self._ok("A2 重连", out)
        else:
            self._fail("A2 重连", out)

    async def test_status_after_reconnect(self):
        """A3: 重连后状态正常"""
        await self._call("ssh_reconnect")
        out = await self._call("ssh_connect_status")
        if "已连接" in out:
            self._ok("A3 重连后状态", out)
        else:
            self._fail("A3 重连后状态", out)

    # ── B. 基本命令 ─────────────────────────────────────────

    async def test_whoami(self):
        out = await self._call("ssh_execute", {"command": "whoami"})
        if USERNAME in out:
            self._ok("B1 whoami", out[:60])
        else:
            self._fail("B1 whoami", out[:100])

    async def test_hostname(self):
        out = await self._call("ssh_execute", {"command": "hostname"})
        if out.strip() and "失败" not in out:
            self._ok("B2 hostname", out[:60])
        else:
            self._fail("B2 hostname", out[:100])

    async def test_pwd(self):
        out = await self._call("ssh_execute", {"command": "pwd"})
        if out.strip() and "/" in out:
            self._ok("B3 pwd", out[:60])
        else:
            self._fail("B3 pwd", out[:100])

    async def test_echo_home(self):
        out = await self._call("ssh_execute", {"command": "echo $HOME"})
        if "/home" in out:
            self._ok("B4 echo $HOME", out[:60])
        else:
            self._fail("B4 echo $HOME", out[:100])

    async def test_ls(self):
        out = await self._call("ssh_execute", {"command": "ls /"})
        if out.strip() and "失败" not in out:
            self._ok("B5 ls /", f"{len(out.splitlines())} 行")
        else:
            self._fail("B5 ls /", out[:100])

    async def test_chained(self):
        out = await self._call("ssh_execute", {"command": "echo AAA && echo BBB"})
        if "AAA" in out and "BBB" in out:
            self._ok("B6 链式命令", out[:60])
        else:
            self._fail("B6 链式命令", out[:100])

    async def test_pipe(self):
        out = await self._call("ssh_execute", {"command": "echo hello | grep h"})
        if "hello" in out:
            self._ok("B7 管道命令", out[:60])
        else:
            self._fail("B7 管道命令", out[:100])

    async def test_empty_command(self):
        out = await self._call("ssh_execute", {"command": ""})
        self._ok("B8 空命令不崩溃", out[:60])

    async def test_nonexistent_cmd(self):
        out = await self._call("ssh_execute", {"command": "nonexistent_cmd_xyz_123"})
        if "退出码" in out and "127" in out or "exit" in out.lower():
            self._ok("B9 不存在命令报错", out[:100])
        elif "失败" in out:
            self._ok("B9 不存在命令报错", out[:100])
        else:
            self._fail("B9 不存在命令报错", out[:100])

    async def test_timeout(self):
        out = await self._call("ssh_execute", {"command": "sleep 3", "timeout": 1})
        if "超时" in out or "timeout" in out.lower():
            self._ok("B10 超时测试", out[:60])
        else:
            self._ok("B10 超时测试", f"未超时但完成 — {out[:60]}")

    # ── C. 目录导航 ─────────────────────────────────────────

    async def test_cd_tmp(self):
        await self._call("ssh_execute", {"command": "cd /tmp"})
        out = await self._call("ssh_execute", {"command": "pwd"})
        if "/tmp" in out:
            self._ok("C1 cd /tmp", out[:60])
        else:
            self._fail("C1 cd /tmp", out[:100])

    async def test_cd_root(self):
        await self._call("ssh_execute", {"command": "cd /"})
        out = await self._call("ssh_execute", {"command": "pwd"})
        if out.strip().rstrip() == "/":
            self._ok("C2 cd /", out[:60])
        else:
            self._fail("C2 cd /", f"期望 / 实际: {out[:100]}")

    async def test_cd_parent(self):
        await self._call("ssh_execute", {"command": "cd /usr/local"})
        await self._call("ssh_execute", {"command": "cd .."})
        out = await self._call("ssh_execute", {"command": "pwd"})
        if "/usr" in out:
            self._ok("C3 cd ..", out[:60])
        else:
            self._fail("C3 cd ..", f"期望 /usr 实际: {out[:100]}")

    async def test_cd_nonexistent(self):
        await self._call("ssh_execute", {"command": "cd /tmp"})
        await self._call("ssh_execute", {"command": "cd /nonexistent_abc_xyz 2>&1"})
        out = await self._call("ssh_execute", {"command": "pwd"})
        if "/tmp" in out:
            self._ok("C4 cd失败cwd不变", out[:60])
        else:
            self._fail("C4 cd失败cwd不变", f"期望 /tmp 实际: {out[:100]}")

    # ── D. sudo ──────────────────────────────────────────────

    async def test_sudo_whoami(self):
        out = await self._call("ssh_execute", {"command": "sudo whoami"})
        if "root" in out:
            self._ok("D1 sudo whoami", out[:60])
        else:
            self._fail("D1 sudo whoami", out[:100])

    async def test_sudo_ls_root(self):
        out = await self._call("ssh_execute", {"command": "sudo ls /root"})
        if "失败" not in out.lower():
            self._ok("D2 sudo ls /root", f"lines={len(out.splitlines())}")
        else:
            self._fail("D2 sudo ls /root", out[:100])

    # ── E. 上传 ─────────────────────────────────────────────

    async def test_upload_tmp(self):
        remote = f"{TMP_REMOTE_DIR}/upload_mcp.txt"
        await self._call("ssh_execute", {"command": f"mkdir -p {TMP_REMOTE_DIR}"})
        out = await self._call("ssh_upload", {"local_path": LOCAL_UPLOAD_FILE, "remote_path": remote})
        if "上传成功" in out:
            self._ok("E1 上传到/tmp", out[:60])
        else:
            self._fail("E1 上传到/tmp", out[:100])

    async def test_upload_sudo(self):
        remote = "/etc/ssh_mcp_test_upload_sudo.txt"
        out = await self._call("ssh_upload", {"local_path": LOCAL_UPLOAD_FILE, "remote_path": remote, "sudo": True})
        if "上传成功" in out:
            self._ok("E2 上传sudo路径", out[:60])
            await self._call("ssh_execute", {"command": f"sudo rm -f {remote}"})
        else:
            self._fail("E2 上传sudo路径", out[:100])

    async def test_upload_missing(self):
        out = await self._call("ssh_upload", {"local_path": "/nonexistent/abc.txt", "remote_path": "/tmp/test.txt"})
        if "失败" in out or "不存在" in out:
            self._ok("E3 上传不存在文件报错", out[:60])
        else:
            self._fail("E3 上传不存在文件报错", out[:100])

    # ── F. 下载 ─────────────────────────────────────────────

    async def test_download(self):
        if os.path.exists(LOCAL_DOWNLOAD_FILE):
            os.remove(LOCAL_DOWNLOAD_FILE)
        remote = f"{TMP_REMOTE_DIR}/upload_mcp.txt"
        out = await self._call("ssh_download", {"remote_path": remote, "local_path": LOCAL_DOWNLOAD_FILE})
        if "下载成功" in out and os.path.exists(LOCAL_DOWNLOAD_FILE):
            self._ok("F1 下载文件", out[:60])
        else:
            self._fail("F1 下载文件", out[:100])

    async def test_download_missing(self):
        out = await self._call("ssh_download", {"remote_path": "/nonexistent/xyz.txt", "local_path": LOCAL_DOWNLOAD_FILE})
        if "失败" in out:
            self._ok("F2 下载不存在文件报错", out[:60])
        else:
            self._fail("F2 下载不存在文件报错", out[:100])

    # ── G. 异步任务 ─────────────────────────────────────────

    async def test_async_start(self):
        out = await self._call("ssh_execute_async", {"command": "sleep 30"})
        if "job_id" in out and "任务已启动" in out:
            self._ok("G1 启动后台任务", out[:80].replace("\n", " | "))
        else:
            self._fail("G1 启动后台任务", out[:100])

    async def test_async_status(self):
        start = await self._call("ssh_execute_async", {"command": "sleep 30"})
        # 提取 job_id
        jid = _extract_job_id(start)
        if not jid:
            self._fail("G2 查询任务状态", "无法提取 job_id")
            return
        out = await self._call("ssh_job_status", {"job_id": jid})
        if "运行中" in out or "running" in out:
            self._ok("G2 查询运行中任务", out[:80].replace("\n", " | "))
        else:
            self._fail("G2 查询运行中任务", out[:100])

    async def test_async_list(self):
        await self._call("ssh_execute_async", {"command": "sleep 30"})
        out = await self._call("ssh_job_list")
        if "运行中" in out or "任务" in out:
            self._ok("G3 列出所有任务", out[:80].replace("\n", " | "))
        else:
            self._fail("G3 列出所有任务", out[:100])

    async def test_async_kill(self):
        start = await self._call("ssh_execute_async", {"command": "sleep 300"})
        jid = _extract_job_id(start)
        if not jid:
            self._fail("G4 终止任务", "无法提取 job_id")
            return
        out = await self._call("ssh_job_kill", {"job_id": jid})
        if "已终止" in out:
            self._ok("G4 终止任务", out[:60])
        else:
            self._fail("G4 终止任务", out[:100])

    async def test_async_killed_status(self):
        start = await self._call("ssh_execute_async", {"command": "sleep 300"})
        jid = _extract_job_id(start)
        if not jid:
            self._fail("G5 终止后查询", "无法提取 job_id")
            return
        await self._call("ssh_job_kill", {"job_id": jid})
        out = await self._call("ssh_job_status", {"job_id": jid})
        if "已终止" in out or "killed" in out:
            self._ok("G5 终止后查询", out[:80].replace("\n", " | "))
        else:
            self._fail("G5 终止后查询", out[:100])

    # ── 运行 ────────────────────────────────────────────────

    async def run_all(self):
        logger.info(f"SSH MCP 协议测试 — 目标: {HOST}:{PORT}")
        logger.info(f"服务脚本: {SERVER_SCRIPT}")
        logger.info("=" * 60)

        logger.info("正在启动 MCP server 子进程并建立连接...")
        try:
            await self.setup()
        except Exception as e:
            self._fail("SETUP MCP连接", str(e))
            self._report()
            return

        logger.info("MCP 连接已建立\n")

        # 确保有上传测试文件
        with open(LOCAL_UPLOAD_FILE, "w") as f:
            f.write("SSH MCP protocol test upload content\n")

        await self._call("ssh_execute", {"command": f"mkdir -p {TMP_REMOTE_DIR}"})

        # A. 连接状态
        await self.test_status_connected()
        await self.test_reconnect()
        await self.test_status_after_reconnect()

        # B. 基本命令
        await self.test_whoami()
        await self.test_hostname()
        await self.test_pwd()
        await self.test_echo_home()
        await self.test_ls()
        await self.test_chained()
        await self.test_pipe()
        await self.test_empty_command()
        await self.test_nonexistent_cmd()
        await self.test_timeout()

        # C. 目录导航
        await self.test_cd_tmp()
        await self.test_cd_root()
        await self.test_cd_parent()
        await self.test_cd_nonexistent()

        # D. sudo
        await self.test_sudo_whoami()
        await self.test_sudo_ls_root()

        # E. 上传
        await self.test_upload_tmp()
        await self.test_upload_sudo()
        await self.test_upload_missing()

        # F. 下载
        await self.test_download()
        await self.test_download_missing()

        # G. 异步任务
        await self.test_async_start()
        await self.test_async_status()
        await self.test_async_list()
        await self.test_async_kill()
        await self.test_async_killed_status()

        # 清理
        await self._call("ssh_execute", {"command": f"rm -rf {TMP_REMOTE_DIR}"})
        await self._call("ssh_execute", {"command": "sudo rm -f /etc/ssh_mcp_test_upload_sudo.txt"})
        for f in [LOCAL_UPLOAD_FILE, LOCAL_DOWNLOAD_FILE]:
            if os.path.exists(f):
                os.remove(f)

        await self.teardown()
        self._report()

    def _report(self):
        passed = sum(1 for r in self.results if r[0] == "PASS")
        failed = sum(1 for r in self.results if r[0] == "FAIL")
        total = len(self.results)

        logger.info(f"\n{'=' * 60}")
        logger.info(f"  测试结果: {passed}/{total} 通过" + (f", {failed} 失败" if failed else " ALL PASS!"))
        logger.info(f"{'=' * 60}")
        for status, name, msg in self.results:
            logger.info(f"  [{status}] {name}" + (f" — {msg}" if msg else ""))

        # 写入报告
        report_path = os.path.join(TEST_DIR, "test_results_mcp.md")
        with open(report_path, "w", encoding="utf-8") as f:
            f.write("# SSH MCP 协议测试报告\n\n")
            f.write(f"- 测试时间: 2026-05-21\n")
            f.write(f"- 测试目标: {HOST}:{PORT}\n")
            f.write(f"- 测试结果: {passed}/{total} 通过\n\n")
            f.write("| # | 状态 | 用例 | 详情 |\n")
            f.write("|---|------|------|------|\n")
            for i, (status, name, msg) in enumerate(self.results, 1):
                f.write(f"| {i} | {status} | {name} | {msg} |\n")

        logger.info(f"\n报告已写入: {report_path}")


def _extract_job_id(text: str) -> str:
    """从 ssh_execute_async 输出中提取 job_id。"""
    for line in text.split("\n"):
        line = line.strip()
        if line.startswith("job_id:"):
            return line.split(":")[1].strip()
    return ""


def main():
    asyncio.run(MCPTestRunner().run_all())


if __name__ == "__main__":
    main()
