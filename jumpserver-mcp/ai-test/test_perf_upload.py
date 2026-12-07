#!/usr/bin/env python3
"""SFTP 上传性能专项测试 — 不同大小文件的上传耗时对比。"""

import asyncio
import json
import logging
import os
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import shlex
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


def make_test_file(path: str, size_kb: int):
    """生成指定大小的随机数据文件。"""
    with open(path, "wb") as f:
        f.write(os.urandom(size_kb * 1024))


async def main():
    js = JumpServerManager()
    sizes_kb = [50, 200, 500, 1024]  # 50KB, 200KB, 500KB, 1MB
    tmp_dir = os.path.dirname(__file__)
    results = []

    # ---------- 连接 ----------
    logger.info("=" * 60)
    logger.info("连接到 JumpServer ...")
    t0 = time.monotonic()
    js.connect(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
    logger.info(f"连接成功 ({(time.monotonic() - t0):.1f}s)")
    logger.info("=" * 60)

    for skb in sizes_kb:
        local = os.path.join(tmp_dir, f"_perf_{skb}kb.bin")
        remote = f"js-mcp-perf-test-{skb}kb.bin"
        remote_target = f"/tmp/{JS_USERNAME}-ai/{remote}"
        make_test_file(local, skb)

        # 预热一次 execute（排除 shell 冷启动干扰）
        await js.execute("true", timeout=10)

        t1 = time.monotonic()
        try:
            result = await js.upload(local, remote)
            elapsed = time.monotonic() - t1

            # 校验文件大小
            stdout, _, ec = await js.execute(f"wc -c < {shlex.quote(remote_target)}")
            if ec == 0 and stdout.strip() == str(skb * 1024):
                check = "校验通过"
            else:
                check = f"校验失败: remote={stdout.strip()}, expected={skb * 1024}"

            results.append((skb, elapsed, check))
            logger.info(f"  {skb}KB → {elapsed:.2f}s  ({check})")

            # 清理远程文件
            await js.execute(f"rm -f {shlex.quote(remote_target)}")
        except Exception as e:
            results.append((skb, None, str(e)))
            logger.info(f"  {skb}KB → FAIL: {e}")

        # 清理本地文件
        os.remove(local)

    # ---------- 汇总 ----------
    logger.info("\n" + "=" * 60)
    logger.info("汇总结果:")
    logger.info(f"{'大小':>8}  {'耗时':>8}  {'速率':>12}  {'状态'}")
    logger.info("-" * 60)
    for skb, elapsed, check in results:
        if elapsed is not None:
            rate = f"{skb / elapsed:.1f} KB/s"
            logger.info(f"  {skb:>4}KB  {elapsed:>7.2f}s  {rate:>10}  {check}")
        else:
            logger.info(f"  {skb:>4}KB  {'FAIL':>7}  {'':>10}  {check}")

    js.close()


if __name__ == "__main__":
    asyncio.run(main())
