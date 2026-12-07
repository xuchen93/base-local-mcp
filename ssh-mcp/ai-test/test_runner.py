#!/usr/bin/env python3
"""SSH MCP 自动化测试脚本 — 验证 cd 目录追踪和常见 SSH 交互命令。"""

import asyncio
import logging
import os
import sys

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ssh_mcp_server import SSHManager

HOST = "<SSH 服务器 IP>"
PORT = 22
USERNAME = "<用户名>"
PASSWORD = "<密码>"

TEST_DIR = "/tmp/ssh_mcp_test_workspace"


class TestResult:
    def __init__(self, name: str):
        self.name = name
        self.passed = False
        self.message = ""

    def __str__(self):
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.name}: {self.message}"


class SSHTester:
    def __init__(self):
        self.ssh = SSHManager()
        self.results: list[TestResult] = []

    async def setup(self):
        self.ssh.connect(HOST, PORT, USERNAME, PASSWORD)
        await self.ssh.execute(f"mkdir -p {TEST_DIR}")

    async def teardown(self):
        await self.ssh.execute(f"rm -rf {TEST_DIR}")
        self.ssh.close()

    async def run_cmd(self, cmd: str, timeout: int = 10) -> tuple[str, str, int]:
        return await self.ssh.execute(cmd, timeout)

    def check(self, name: str, condition: bool, msg: str):
        r = TestResult(name)
        r.passed = condition
        r.message = msg
        self.results.append(r)

    async def test_pwd_initial(self):
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("初始pwd返回home目录", "/home" in stdout, f"输出: {stdout.strip()}")

    async def test_cd_home(self):
        await self.run_cmd("cd /home")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("cd /home 后 pwd=/home", stdout.strip() == "/home", f"输出: {stdout.strip()}")

    async def test_cd_parent(self):
        await self.run_cmd("cd /home")
        await self.run_cmd("cd ..")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("cd .. 返回上级目录", stdout.strip() == "/", f"输出: {stdout.strip()}")

    async def test_cd_tmp(self):
        await self.run_cmd("cd /tmp")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("cd /tmp 后 pwd=/tmp", stdout.strip() == "/tmp", f"输出: {stdout.strip()}")

    async def test_cd_root(self):
        await self.run_cmd("cd /")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("cd / 后 pwd=/", stdout.strip() == "/", f"输出: {stdout.strip()}")

    async def test_cd_multi_level(self):
        await self.run_cmd("cd /usr/local")
        await self.run_cmd("cd ..")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("cd /usr/local -> cd .. -> /usr", stdout.strip() == "/usr", f"输出: {stdout.strip()}")

    async def test_chained_cd_pwd(self):
        stdout, stderr, ec = await self.run_cmd("cd /tmp && pwd && ls")
        self.check("cd /tmp && pwd && ls 链式命令", ec == 0 and "/tmp" in stdout, f"输出: {stdout.strip()[:100]}")

    async def test_echo_chain(self):
        stdout, stderr, ec = await self.run_cmd("echo hello && echo world")
        self.check("echo链式命令", "hello" in stdout and "world" in stdout, f"输出: {stdout.strip()}")

    async def test_ls_root(self):
        stdout, stderr, ec = await self.run_cmd("cd / && ls")
        self.check("ls / 列出根目录", ec == 0 and len(stdout) > 0, f"退出码: {ec}, 行数: {len(stdout.splitlines())}")

    async def test_echo_home(self):
        stdout, stderr, ec = await self.run_cmd("echo $HOME")
        self.check("echo $HOME", "/home" in stdout, f"输出: {stdout.strip()}")

    async def test_whoami(self):
        stdout, stderr, ec = await self.run_cmd("whoami")
        self.check("whoami 返回当前用户", stdout.strip() == USERNAME, f"输出: {stdout.strip()}")

    async def test_hostname(self):
        stdout, stderr, ec = await self.run_cmd("hostname")
        self.check("hostname 返回非空", ec == 0 and len(stdout.strip()) > 0, f"输出: {stdout.strip()}")

    async def test_cat_hostname(self):
        stdout, stderr, ec = await self.run_cmd("cat /etc/hostname")
        self.check("cat /etc/hostname", ec == 0 and len(stdout.strip()) > 0, f"输出: {stdout.strip()}")

    async def test_file_create_read(self):
        test_file = f"{TEST_DIR}/hello.txt"
        await self.run_cmd(f"echo 'hello_ssh_test' > {test_file}")
        stdout, stderr, ec = await self.run_cmd(f"cat {test_file}")
        self.check("创建并读取/tmp测试文件", "hello_ssh_test" in stdout, f"内容: {stdout.strip()}")

    async def test_file_delete(self):
        test_file = f"{TEST_DIR}/hello.txt"
        await self.run_cmd(f"rm -f {test_file}")
        stdout, stderr, ec = await self.run_cmd(f"test -f {test_file} && echo exists || echo gone")
        self.check("删除/tmp测试文件", "gone" in stdout, f"输出: {stdout.strip()}")

    async def test_mkdir_and_cd(self):
        subdir = f"{TEST_DIR}/subdir_test"
        await self.run_cmd(f"rm -rf {subdir}")
        await self.run_cmd(f"mkdir -p {subdir}")
        await self.run_cmd(f"cd {subdir}")
        stdout, stderr, ec = await self.run_cmd("pwd")
        self.check("mkdir+cd 到测试子目录", stdout.strip() == subdir, f"期望: {subdir}, 实际: {stdout.strip()}")

    async def test_empty_command(self):
        try:
            stdout, stderr, ec = await self.run_cmd("")
            self.check("空命令不崩溃", True, "无异常")
        except Exception as e:
            self.check("空命令不崩溃", False, f"异常: {e}")

    async def test_nonexistent_dir(self):
        stdout, stderr, ec = await self.run_cmd("cd /nonexistent_abc_xyz_123 2>&1")
        has_error = ec != 0 or len(stderr) > 0
        self.check("cd不存在的目录应报错", has_error, f"退出码: {ec}, stderr: {stderr.strip()[:80]}")

    async def test_nonexistent_cmd(self):
        stdout, stderr, ec = await self.run_cmd("nonexistent_command_xyz 2>&1")
        self.check("不存在的命令应报错", ec != 0, f"退出码: {ec}")

    async def test_cwd_persists_after_error(self):
        await self.run_cmd("cd /tmp")
        stdout, stderr, ec = await self.run_cmd("cd /nonexistent_dir_xyz 2>&1")
        stdout2, stderr2, ec2 = await self.run_cmd("pwd")
        self.check("cd失败后目录不变", stdout2.strip() == "/tmp", f"pwd: {stdout2.strip()}")

    async def run_all(self):
        await self.setup()

        tests = [
            self.test_pwd_initial,
            self.test_cd_home,
            self.test_cd_parent,
            self.test_cd_tmp,
            self.test_cd_root,
            self.test_cd_multi_level,
            self.test_chained_cd_pwd,
            self.test_echo_chain,
            self.test_ls_root,
            self.test_echo_home,
            self.test_whoami,
            self.test_hostname,
            self.test_cat_hostname,
            self.test_file_create_read,
            self.test_file_delete,
            self.test_mkdir_and_cd,
            self.test_empty_command,
            self.test_nonexistent_dir,
            self.test_nonexistent_cmd,
            self.test_cwd_persists_after_error,
        ]

        for test_fn in tests:
            try:
                await test_fn()
            except Exception as e:
                r = TestResult(test_fn.__name__)
                r.message = f"异常: {e}"
                self.results.append(r)

        await self.teardown()

        passed = sum(1 for r in self.results if r.passed)
        total = len(self.results)
        logger.info(f"\n{'=' * 60}")
        logger.info(f"  测试结果: {passed}/{total} 通过")
        logger.info(f"{'=' * 60}")
        for r in self.results:
            logger.info(r)

        return passed == total


def main():
    success = asyncio.run(SSHTester().run_all())
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
