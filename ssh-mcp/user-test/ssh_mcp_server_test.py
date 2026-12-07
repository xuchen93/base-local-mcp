#!/usr/bin/env python3
"""
SSH MCP Server 测试工具 — 交互式命令行调试。

直接运行此文件即可连接到写死的服务器进行功能验证。
  python user-test/ssh_mcp_server_test.py

所有测试入参在 main() 函数中写死，修改后直接生效。
"""

import asyncio
import json
import logging
import os
import sys

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ssh_mcp_server import SSHManager

_config_path = os.path.join(os.path.dirname(__file__), "..", "..", "mcp_config.json")
with open(_config_path, "r", encoding="utf-8") as _f:
    _CFG = json.load(_f)["ssh-mcp"]


# ============================================================
# 测试目标服务器配置 — 写死在 main() 函数中
# ============================================================


async def run_debug(host: str, port: int, username: str, password: str):
    """交互式调试入口。"""
    ssh = SSHManager()

    logger.info(f"""
╔══════════════════════════════════════════════╗
║       SSH MCP Server - 测试工具               ║
╚══════════════════════════════════════════════╝
目标: {host}:{port}  用户: {username}
""")
    try:
        ssh.connect(host, port, username, password)
        logger.info("SSH 连接成功!\n")
    except Exception as e:
        logger.info(f"连接失败: {e}")
        return

    logger.info("可用命令:")
    logger.info("  exec <命令>              执行远程命令")
    logger.info("  up <本地> <远程>         上传文件 (rz)")
    logger.info("  down <远程> <本地>       下载文件 (sz)")
    logger.info("  status                   连接状态")
    logger.info("  quit / exit              退出")
    logger.info("  直接输入 <命令>           等同于 exec <命令>\n")

    try:
        while True:
            try:
                line = input(">>> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not line:
                continue

            parts = line.split(maxsplit=2)
            cmd = parts[0].lower()

            if cmd in ("quit", "exit"):
                break
            elif cmd == "exec":
                if len(parts) < 2:
                    logger.info("用法: exec <命令>")
                    continue
                await _do_exec(ssh, parts[1])
            elif cmd == "up":
                if len(parts) < 3:
                    logger.info("用法: up <本地路径> <远程路径>")
                    continue
                await _do_upload(ssh, parts[1], parts[2])
            elif cmd == "down":
                if len(parts) < 3:
                    logger.info("用法: down <远程路径> <本地路径>")
                    continue
                await _do_download(ssh, parts[1], parts[2])
            elif cmd == "status":
                _do_status(ssh)
            else:
                await _do_exec(ssh, line)
    finally:
        ssh.close()
        logger.info("\nSSH 连接已关闭.")


async def _do_exec(ssh: SSHManager, command: str, timeout: int = 30):
    try:
        stdout, stderr, exit_code = await ssh.execute(
            command, timeout
        )
        if stdout:
            logger.info(stdout.rstrip())
        if stderr:
            logger.info(f"[STDERR]\n{stderr.rstrip()}")
        if exit_code != 0:
            logger.info(f"[退出码: {exit_code}]")
        if not stdout and not stderr:
            logger.info("(无输出)")
    except Exception as e:
        logger.info(f"执行失败: {e}")


async def _do_upload(ssh: SSHManager, local_path: str, remote_path: str):
    try:
        result = await ssh.upload(local_path, remote_path)
        logger.info(result)
    except FileNotFoundError as e:
        logger.info(f"上传失败: {e}")
    except Exception as e:
        logger.info(f"上传失败: {e}")


async def _do_download(ssh: SSHManager, remote_path: str, local_path: str):
    try:
        result = await ssh.download(remote_path, local_path)
        logger.info(result)
    except Exception as e:
        logger.info(f"下载失败: {e}")


def _do_status(ssh: SSHManager):
    if ssh.connected:
        logger.info(f"已连接: {ssh._host}:{ssh._port}")
    else:
        logger.info("未连接")


async def run_upload_test(host: str, port: int, username: str, password: str):
    """上传 requirements.txt 到服务器并重命名为 requirements.txtbackup"""
    ssh = SSHManager()
    ssh.connect(host, port, username, password)
    logger.info("SSH 连接成功")

    local_file = os.path.join(os.path.dirname(__file__), "requirements.txt")

    # 先上传到 /tmp
    tmp_path = "/tmp/requirements.txtbackup"
    result = await ssh.upload(local_file, tmp_path)
    logger.info(result)

    target = "/home/<用户名>/requirements.txtbackup"
    stdout, stderr, ec = await ssh.execute(
        f"sudo mv {tmp_path} {target}"
    )
    if ec == 0:
        logger.info(f"移动成功: {target}")
    else:
        logger.info(f"失败: {stderr.strip()} (exit={ec})")
        ssh.close()
        return

    # 验证文件
    stdout, stderr, ec = await ssh.execute(f"ls -l {target}")
    logger.info(f"[验证] {stdout.strip()}")
    ssh.close()


async def run_download_test(host: str, port: int, username: str, password: str):
    """从服务器下载 requirements.txtbackup 到本地当前目录"""
    ssh = SSHManager()
    ssh.connect(host, port, username, password)
    logger.info("SSH 连接成功")

    remote_path = "/home/<用户名>/requirements.txtbackup"
    local_path = os.path.join(os.path.dirname(__file__), "requirements.txtbackup")
    result = await ssh.download(remote_path, local_path)
    logger.info(result)
    ssh.close()


def main():
    # 测试入参统一在 ../../mcp_config.json 中维护
    HOST = _CFG["host"]
    PORT = _CFG["port"]
    USERNAME = _CFG["username"]
    PASSWORD = _CFG["password"]

    asyncio.run(run_debug(HOST, PORT, USERNAME, PASSWORD))

    # 上传测试
    # asyncio.run(run_upload_test(HOST, PORT, USERNAME, PASSWORD))

    # 下载测试
    # asyncio.run(run_download_test(HOST, PORT, USERNAME, PASSWORD))


if __name__ == "__main__":
    main()
