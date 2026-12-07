#!/usr/bin/env python3
"""自动化测试: 验证 JumpServer 连接、命令执行和文件传输。"""

import asyncio
import json
import logging
import os
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jumpserver_mcp_server import JumpServerManager

_config_path = os.path.join(os.path.dirname(__file__), "..", "..", "mcp_config.json")
with open(_config_path, "r", encoding="utf-8") as _f:
    _CFG = json.load(_f)["jumpserver-mcp"]
# 支持两种配置结构：旧的扁平字段，以及新的 instances 多实例结构
if "instances" in _CFG:
    _CFG = _CFG["instances"][os.environ.get("JS_INSTANCE") or next(iter(_CFG["instances"]))]

JS_HOST = _CFG["jumpserver_host"]
JS_PORT = _CFG["jumpserver_port"]
JS_USERNAME = _CFG["jumpserver_username"]
JS_PASSWORD = _CFG["jumpserver_password"]
TARGET_HOST = _CFG["target_host"]


async def main():
    js = JumpServerManager()
    passed = 0
    failed = 0

    # ---------- 测试 1: 连接 ----------
    logger.info("=" * 50)
    logger.info("测试 1: 连接 JumpServer 并导航到目标主机")
    try:
        t0 = time.time()
        js.connect(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
        elapsed = time.time() - t0
        logger.info(f"  PASS ({elapsed:.1f}s) - 已连接到 {TARGET_HOST}")
        passed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1
        js.close()
        return

    # ---------- 测试 2: 简单命令 ----------
    logger.info("=" * 50)
    logger.info("测试 2: hostname 命令")
    try:
        stdout, stderr, ec = await js.execute("hostname")
        logger.info(f"  stdout: {stdout!r}")
        logger.info(f"  exit_code: {ec}")
        if stdout.strip() and ec == 0:
            logger.info("  PASS")
            passed += 1
        else:
            logger.info("  FAIL - 输出异常")
            failed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    # ---------- 测试 3: whoami ----------
    logger.info("=" * 50)
    logger.info("测试 3: whoami 命令")
    try:
        stdout, stderr, ec = await js.execute("whoami")
        logger.info(f"  stdout: {stdout!r}")
        logger.info(f"  exit_code: {ec}")
        if "appuser" in stdout and ec == 0:
            logger.info("  PASS")
            passed += 1
        else:
            logger.info("  FAIL - 用户不匹配")
            failed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    # ---------- 测试 4: 管道命令 ----------
    logger.info("=" * 50)
    logger.info("测试 4: ps aux | grep ssh")
    try:
        stdout, stderr, ec = await js.execute("ps aux | grep -i ssh | head -5")
        logger.info(f"  stdout: {stdout[:300]!r}")
        logger.info(f"  exit_code: {ec}")
        logger.info("  PASS")
        passed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    # ---------- 测试 5: 非零退出码 ----------
    logger.info("=" * 50)
    logger.info("测试 5: 错误命令 (ls /nonexistent)")
    try:
        stdout, stderr, ec = await js.execute("ls /nonexistent_path_xyz")
        logger.info(f"  stdout: {stdout!r}")
        logger.info(f"  exit_code: {ec}")
        if ec != 0:
            logger.info("  PASS - 正确捕获非零退出码")
            passed += 1
        else:
            logger.info("  FAIL - 应该返回非零退出码")
            failed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    # ---------- 测试 6: 文件上传 ----------
    logger.info("=" * 50)
    logger.info("测试 6: 文件上传 (SFTP)")
    try:
        local_file = os.path.join(os.path.dirname(os.path.dirname(__file__)), "requirements.txt")
        result = await js.upload(local_file, "js_test_upload.txt")
        logger.info(f"  {result}")
        # 验证
        stdout, _, _ = await js.execute(f"cat /tmp/{JS_USERNAME}-ai/js_test_upload.txt")
        if "paramiko" in stdout:
            logger.info("  PASS")
            passed += 1
        else:
            logger.info("  FAIL - 上传内容不匹配")
            failed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    # ---------- 测试 9: 文件下载 ----------
    logger.info("=" * 50)
    logger.info("测试 9: 文件下载 (SFTP)")
    try:
        local_path = os.path.join(os.path.dirname(__file__), "js_test_download.txt")
        result = await js.download("js_test_upload.txt", local_path)
        logger.info(f"  {result}")
        if os.path.isfile(local_path):
            with open(local_path) as f:
                content = f.read().strip()
            logger.info(f"  内容: {content[:80]}")
            if "paramiko" in content:
                logger.info("  PASS")
                passed += 1
            else:
                logger.info("  FAIL - 下载内容不匹配")
                failed += 1
            os.remove(local_path)
        else:
            logger.info("  FAIL - 下载文件不存在")
            failed += 1
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        failed += 1

    await js.execute(f"rm -f /tmp/{JS_USERNAME}-ai/js_test_upload.txt")

    # ---------- 清理 ----------
    js.close()

    logger.info("\n" + "=" * 50)
    logger.info(f"结果: {passed} 通过, {failed} 失败 (共 {passed + failed} 项)")
    if failed > 0:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
