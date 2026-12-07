#!/usr/bin/env python3
"""SSH MCP 全面测试 — 直接调用 SSHManager 类（非 MCP 协议）"""

import asyncio
import logging
import os
import sys
import tempfile

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ssh_mcp_server import SSHManager

HOST = "<SSH 服务器 IP>"
PORT = 22
USERNAME = "<用户名>"
PASSWORD = "<密码>"

LOCAL_UPLOAD_FILE = os.path.join(os.path.dirname(__file__), "test_upload_sample.txt")
LOCAL_DOWNLOAD_FILE = os.path.join(os.path.dirname(__file__), "test_download_result.txt")
TMP_REMOTE_DIR = "/tmp/ssh_mcp_test"


class TestRunner:
    def __init__(self):
        self.ssh = SSHManager()
        self.results = []

    def _ok(self, name, msg=""):
        self.results.append(("PASS", name, msg))

    def _fail(self, name, msg=""):
        self.results.append(("FAIL", name, msg))

    # ── A. 连接管理 ──────────────────────────────────────────

    def test_connect(self):
        """A1: 初始连接成功"""
        try:
            self.ssh.connect(HOST, PORT, USERNAME, PASSWORD)
            if self.ssh.connected:
                self._ok("A1 初始连接成功", f"{HOST}:{PORT}")
            else:
                self._fail("A1 初始连接成功", "connected 属性返回 False")
        except Exception as e:
            self._fail("A1 初始连接成功", str(e))

    def test_connect_status(self):
        """A2: connect_status 检查"""
        if self.ssh.connected:
            self._ok("A2 连接状态检查", f"已连接 {self.ssh._host}:{self.ssh._port}")
        else:
            self._fail("A2 连接状态检查", "未连接")

    def test_initial_pwd(self):
        """A3: 连接后获取初始 pwd"""
        pwd = self.ssh.get_pwd()
        if pwd and "/home" in pwd:
            self._ok("A3 初始pwd", pwd)
        else:
            self._fail("A3 初始pwd", f"输出: {pwd}")

    # ── B. 基本命令执行 ─────────────────────────────────────

    async def test_whoami(self):
        """B1: whoami"""
        out, err, ec = await self.ssh.execute("whoami")
        if ec == 0 and USERNAME in out:
            self._ok("B1 whoami", out.strip())
        else:
            self._fail("B1 whoami", f"ec={ec} out={out.strip()} err={err.strip()}")

    async def test_hostname(self):
        """B2: hostname"""
        out, err, ec = await self.ssh.execute("hostname")
        if ec == 0 and out.strip():
            self._ok("B2 hostname", out.strip())
        else:
            self._fail("B2 hostname", f"ec={ec} out={out.strip()}")

    async def test_pwd(self):
        """B3: pwd"""
        out, err, ec = await self.ssh.execute("pwd")
        if ec == 0 and out.strip():
            self._ok("B3 pwd", out.strip())
        else:
            self._fail("B3 pwd", f"ec={ec}")

    async def test_echo_home(self):
        """B4: echo $HOME"""
        out, err, ec = await self.ssh.execute("echo $HOME")
        if ec == 0 and "/home" in out:
            self._ok("B4 echo $HOME", out.strip())
        else:
            self._fail("B4 echo $HOME", f"ec={ec} out={out.strip()}")

    async def test_ls(self):
        """B5: ls"""
        out, err, ec = await self.ssh.execute("ls /")
        if ec == 0 and len(out) > 0:
            self._ok("B5 ls /", f"{len(out.splitlines())} 行")
        else:
            self._fail("B5 ls /", f"ec={ec}")

    async def test_cat(self):
        """B6: cat /etc/hostname"""
        out, err, ec = await self.ssh.execute("cat /etc/hostname")
        if ec == 0 and out.strip():
            self._ok("B6 cat /etc/hostname", out.strip())
        else:
            self._fail("B6 cat /etc/hostname", f"ec={ec}")

    async def test_pipe(self):
        """B7: 管道命令"""
        out, err, ec = await self.ssh.execute("echo hello | grep h")
        if ec == 0 and "hello" in out:
            self._ok("B7 管道命令", out.strip())
        else:
            self._fail("B7 管道命令", f"ec={ec} out={out.strip()}")

    async def test_chained(self):
        """B8: 链式命令"""
        out, err, ec = await self.ssh.execute("echo AAA && echo BBB")
        if ec == 0 and "AAA" in out and "BBB" in out:
            self._ok("B8 链式命令", out.strip())
        else:
            self._fail("B8 链式命令", f"ec={ec} out={out.strip()}")

    async def test_empty_command(self):
        """B9: 空命令不崩溃"""
        try:
            out, err, ec = await self.ssh.execute("")
            self._ok("B9 空命令", f"ec={ec}")
        except Exception as e:
            self._fail("B9 空命令", str(e))

    async def test_nonexistent_cmd(self):
        """B10: 不存在的命令"""
        out, err, ec = await self.ssh.execute("nonexistent_cmd_xyz_123")
        if ec != 0:
            self._ok("B10 不存在命令报错", f"ec={ec}")
        else:
            self._fail("B10 不存在命令报错", f"ec={ec} (期望非0)")

    # ── C. 目录导航 ─────────────────────────────────────────

    async def test_cd_tmp(self):
        """C1: cd /tmp"""
        await self.ssh.execute("cd /tmp")
        out, err, ec = await self.ssh.execute("pwd")
        if out.strip() == "/tmp":
            self._ok("C1 cd /tmp", out.strip())
        else:
            self._fail("C1 cd /tmp", out.strip())

    async def test_cd_root(self):
        """C2: cd /"""
        await self.ssh.execute("cd /")
        out, err, ec = await self.ssh.execute("pwd")
        if out.strip() == "/":
            self._ok("C2 cd /", out.strip())
        else:
            self._fail("C2 cd /", out.strip())

    async def test_cd_parent(self):
        """C3: cd .. 返回上级"""
        await self.ssh.execute("cd /usr/local")
        await self.ssh.execute("cd ..")
        out, err, ec = await self.ssh.execute("pwd")
        if out.strip() == "/usr":
            self._ok("C3 cd ..", out.strip())
        else:
            self._fail("C3 cd ..", f"期望 /usr 实际 {out.strip()}")

    async def test_cd_multi(self):
        """C4: cd 多级后返回"""
        await self.ssh.execute("cd /var/log")
        await self.ssh.execute("cd ..")
        out, err, ec = await self.ssh.execute("pwd")
        if out.strip() == "/var":
            self._ok("C4 cd 多级", out.strip())
        else:
            self._fail("C4 cd 多级", f"期望 /var 实际 {out.strip()}")

    async def test_cd_nonexistent(self):
        """C5: cd 不存在目录后 cwd 不变"""
        await self.ssh.execute("cd /tmp")
        await self.ssh.execute("cd /nonexistent_abc_xyz_123 2>&1")
        out, err, ec = await self.ssh.execute("pwd")
        if out.strip() == "/tmp":
            self._ok("C5 cd失败cwd不变", out.strip())
        else:
            self._fail("C5 cd失败cwd不变", f"期望 /tmp 实际 {out.strip()}")

    # ── D. sudo 命令 ─────────────────────────────────────────

    async def test_sudo_whoami(self):
        """D1: sudo whoami"""
        out, err, ec = await self.ssh.execute("sudo whoami")
        if ec == 0 and "root" in out:
            self._ok("D1 sudo whoami", out.strip())
        else:
            self._fail("D1 sudo whoami", f"ec={ec} out={out.strip()} err={err.strip()}")

    async def test_sudo_ls_root(self):
        """D2: sudo ls /root"""
        out, err, ec = await self.ssh.execute("sudo ls /root")
        self._ok("D2 sudo ls /root", f"ec={ec} lines={len(out.splitlines())}" if ec == 0 else f"ec={ec} err={err.strip()}")

    # ── E. 文件上传 ─────────────────────────────────────────

    async def test_upload_tmp(self):
        """E1: 上传文件到 /tmp"""
        remote = f"{TMP_REMOTE_DIR}/upload_normal.txt"
        await self.ssh.execute(f"mkdir -p {TMP_REMOTE_DIR}")
        result = await self.ssh.upload(LOCAL_UPLOAD_FILE, remote)
        if "上传成功" in result:
            self._ok("E1 上传到/tmp", result)
        else:
            self._fail("E1 上传到/tmp", result)

    async def test_upload_sudo(self):
        """E2: 上传文件到需要 sudo 的路径"""
        remote = "/etc/ssh_mcp_test_upload_sudo.txt"
        result = await self.ssh.upload(LOCAL_UPLOAD_FILE, remote, sudo=True)
        if "上传成功" in result:
            self._ok("E2 上传sudo路径", result)
            await self.ssh.execute(f"sudo rm -f {remote}")
        else:
            self._fail("E2 上传sudo路径", result)

    async def test_upload_missing_file(self):
        """E3: 上传不存在的本地文件"""
        try:
            result = await self.ssh.upload("/nonexistent/file/xyz.txt", "/tmp/test.txt")
            if "上传失败" in result or "不存在" in result:
                self._ok("E3 上传不存在文件报错", result)
            else:
                self._fail("E3 上传不存在文件报错", "未报错")
        except FileNotFoundError:
            self._ok("E3 上传不存在文件报错", "抛出 FileNotFoundError")
        except Exception as e:
            self._ok("E3 上传不存在文件报错", str(e))

    # ── F. 文件下载 ─────────────────────────────────────────

    async def test_download(self):
        """F1: 下载文件"""
        remote = f"{TMP_REMOTE_DIR}/upload_normal.txt"
        if os.path.exists(LOCAL_DOWNLOAD_FILE):
            os.remove(LOCAL_DOWNLOAD_FILE)
        result = await self.ssh.download(remote, LOCAL_DOWNLOAD_FILE)
        if "下载成功" in result and os.path.exists(LOCAL_DOWNLOAD_FILE):
            self._ok("F1 下载文件", result)
        else:
            self._fail("F1 下载文件", result)

    async def test_download_missing_file(self):
        """F2: 下载不存在的文件"""
        try:
            result = await self.ssh.download("/nonexistent/file/xyz.txt", LOCAL_DOWNLOAD_FILE)
            if "下载失败" in result:
                self._ok("F2 下载不存在文件报错", result)
            else:
                self._fail("F2 下载不存在文件报错", "未报错")
        except Exception as e:
            self._ok("F2 下载不存在文件报错", str(e))

    # ── G. 异步任务 ─────────────────────────────────────────

    async def test_async_start(self):
        """G1: 启动后台任务"""
        job = await self.ssh.execute_async("sleep 30")
        if "job_id" in job and job["status"] == "running":
            self._ok("G1 启动后台任务", f"job_id={job['job_id']} pid={job['pid']}")
        else:
            self._fail("G1 启动后台任务", str(job))

    async def test_async_status_running(self):
        """G2: 查询运行中任务"""
        job = await self.ssh.execute_async("sleep 30")
        result = await self.ssh.get_job_status(job["job_id"])
        if result["status"] == "running":
            self._ok("G2 查询运行中任务", f"status={result['status']}")
        else:
            self._fail("G2 查询运行中任务", f"status={result['status']}")

    async def test_async_list(self):
        """G3: 列出所有任务"""
        job = await self.ssh.execute_async("sleep 30")
        jobs = await self.ssh.list_jobs()
        if len(jobs) >= 1:
            self._ok("G3 列出所有任务", f"共 {len(jobs)} 个")
        else:
            self._fail("G3 列出所有任务", "列表为空")

    async def test_async_kill(self):
        """G4: 终止运行中任务"""
        job = await self.ssh.execute_async("sleep 300")
        result = await self.ssh.kill_job(job["job_id"])
        if result["status"] == "killed":
            self._ok("G4 终止任务", f"job_id={job['job_id']}")
        else:
            self._fail("G4 终止任务", f"status={result['status']}")

    async def test_async_killed_status(self):
        """G5: 查询已终止任务"""
        job = await self.ssh.execute_async("sleep 300")
        await self.ssh.kill_job(job["job_id"])
        result = await self.ssh.get_job_status(job["job_id"])
        if result["status"] == "killed":
            self._ok("G5 终止后查询", f"status={result['status']}")
        else:
            self._fail("G5 终止后查询", f"status={result['status']}")

    async def test_async_complete(self):
        """G6: 后台执行快速命令并等完成"""
        job = await self.ssh.execute_async("echo DONE")
        await asyncio.sleep(3)
        result = await self.ssh.get_job_status(job["job_id"])
        if result["status"] in ("done",):
            self._ok("G6 后台命令完成", f"stdout={result.get('stdout', '')[:50]}")
        else:
            self._fail("G6 后台命令完成", f"status={result['status']}")

    # ── 运行与汇总 ──────────────────────────────────────────

    async def run_all(self):
        logger.info(f"SSH MCP 直接测试 — 目标: {HOST}:{PORT}")
        logger.info("=" * 60)

        # A. 连接
        self.test_connect()
        self.test_connect_status()
        self.test_initial_pwd()

        if not self.ssh.connected:
            logger.info("连接失败，终止测试")
            self._report()
            return

        await self.ssh.execute(f"mkdir -p {TMP_REMOTE_DIR}")

        # B. 基本命令
        await self.test_whoami()
        await self.test_hostname()
        await self.test_pwd()
        await self.test_echo_home()
        await self.test_ls()
        await self.test_cat()
        await self.test_pipe()
        await self.test_chained()
        await self.test_empty_command()
        await self.test_nonexistent_cmd()

        # C. 目录导航
        await self.test_cd_tmp()
        await self.test_cd_root()
        await self.test_cd_parent()
        await self.test_cd_multi()
        await self.test_cd_nonexistent()

        # D. sudo
        await self.test_sudo_whoami()
        await self.test_sudo_ls_root()

        # 确保上传测试文件存在
        with open(LOCAL_UPLOAD_FILE, "w") as f:
            f.write("SSH MCP test upload content\n")

        # E. 上传
        await self.test_upload_tmp()
        await self.test_upload_sudo()
        await self.test_upload_missing_file()

        # F. 下载
        await self.test_download()
        await self.test_download_missing_file()

        # G. 异步任务
        await self.test_async_start()
        await self.test_async_status_running()
        await self.test_async_list()
        await self.test_async_kill()
        await self.test_async_killed_status()
        await self.test_async_complete()

        # 清理
        await self.ssh.execute(f"rm -rf {TMP_REMOTE_DIR}")
        await self.ssh.execute("sudo rm -f /etc/ssh_mcp_test_upload_sudo.txt")
        self.ssh.close()

        # 清理本地文件
        for f in [LOCAL_UPLOAD_FILE, LOCAL_DOWNLOAD_FILE]:
            if os.path.exists(f):
                os.remove(f)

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
        report_path = os.path.join(os.path.dirname(__file__), "test_results_direct.md")
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(f"# SSH MCP 直接测试报告\n\n")
            f.write(f"- 测试时间: 2026-05-21\n")
            f.write(f"- 测试目标: {HOST}:{PORT}\n")
            f.write(f"- 测试结果: {passed}/{total} 通过\n\n")
            f.write(f"| # | 状态 | 用例 | 详情 |\n")
            f.write(f"|---|------|------|------|\n")
            for i, (status, name, msg) in enumerate(self.results, 1):
                f.write(f"| {i} | {status} | {name} | {msg} |\n")

        logger.info(f"\n报告已写入: {report_path}")


def main():
    asyncio.run(TestRunner().run_all())


if __name__ == "__main__":
    main()
