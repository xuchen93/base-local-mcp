#!/usr/bin/env python3
"""base64 上传功能专项测试 + 诊断（逃生舱用例组，默认跳过）。

base64_fallback 默认关闭后，这条路径只在显式开启时才有意义，因此默认不参与
`pytest ai-test/` 的批量执行。需要验证逃生舱时：

  JS_ESCAPE_HATCH_TEST=1 uv run ... pytest jumpserver-mcp/ai-test/test_base64_upload.py -v
  python jumpserver-mcp/ai-test/test_base64_upload.py            # 直接跑诊断
"""

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import shlex
import sys
import time

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("JS_ESCAPE_HATCH_TEST") != "1",
    reason="逃生舱用例组：base64_fallback 默认关闭，设置 JS_ESCAPE_HATCH_TEST=1 才运行",
)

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

CHUNK_SIZE = 256 * 1024


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def make_random_file(path: str, size: int):
    with open(path, "wb") as f:
        remaining = size
        while remaining > 0:
            chunk = min(remaining, 65536)
            f.write(os.urandom(chunk))
            remaining -= chunk


def make_zero_file(path: str, size: int):
    with open(path, "wb") as f:
        f.write(b"\x00" * size)


def make_pattern_file(path: str, size: int):
    pattern = b"".join(
        f"LINE_{i:06d}: ABCDEFGHIJKLMNOPQRSTUVWXYZ 0123456789 !@#$%^&*()\n".encode()
        for i in range(max(1, size // 80))
    )
    with open(path, "wb") as f:
        f.write(pattern[:size])


def _parse_wc_output(text: str) -> int:
    numbers = re.findall(r'\b(\d+)\b', text)
    if numbers:
        return int(numbers[-1])
    return -1


# ============================================================
# 诊断
# ============================================================

async def run_diagnostics(js: JumpServerManager) -> dict:
    """诊断远程环境和 _send_heredoc 机制是否正常。"""
    info = {}
    ws = f"/tmp/{JS_USERNAME}-ai"

    logger.info("=" * 60)
    logger.info("远程环境诊断")
    logger.info("=" * 60)

    # 1. 基本命令可用性
    logger.info("\n[1] 基本命令可用性:")
    for cmd in ["base64", "base64 --help", "which base64", "type base64",
                "cat --help 2>&1 | head -1", "ls --help 2>&1 | head -1"]:
        stdout, stderr, ec = await js.execute(cmd, timeout=10)
        ok = "OK" if ec == 0 else f"exit={ec}"
        logger.info(f"  {ok:>8}  {cmd:40s} → {stdout.strip()[:80]}")
        if stderr.strip():
            logger.info(f"          stderr: {stderr.strip()[:80]}")

    # 2. 简单 base64 编码/解码
    logger.info("\n[2] 简单 base64 往返:")
    test_str = "Hello_World_123"
    stdout, _, ec = await js.execute(
        f"echo -n {shlex.quote(test_str)} | base64 | base64 -d", timeout=10
    )
    info["base64_roundtrip"] = test_str in stdout
    status = "OK" if test_str in stdout else "FAIL"
    logger.info(f"  [{status}] echo '{test_str}' | base64 | base64 -d → {stdout.strip()!r}")

    # 3. 直接测试 _send_heredoc（小文本 → 文件）
    logger.info("\n[3] _send_heredoc 机制测试 (小文本 → 文件):")
    heredoc_test_file = f"{ws}/_diag_heredoc.txt"
    heredoc_content = "line1_hello\nline2_world\nline3_!@#$\n"
    _, ec = await js._send_heredoc(
        heredoc_content,
        f"cat > {shlex.quote(heredoc_test_file)}",
        timeout=30,
    )
    logger.info(f"  _send_heredoc 退出码: {ec}")

    if ec == 0:
        stdout, _, ec2 = await js.execute(f"cat {shlex.quote(heredoc_test_file)}", timeout=10)
        logger.info(f"  文件内容 ({len(stdout)} bytes): {stdout.strip()!r}")
        info["heredoc_text_ok"] = heredoc_content.strip() in stdout

        stdout2, _, _ = await js.execute(f"wc -c < {shlex.quote(heredoc_test_file)}", timeout=10)
        logger.info(f"  wc -c: {stdout2.strip()!r}")
    else:
        info["heredoc_text_ok"] = False

    # 清理
    await js.execute(f": > {shlex.quote(heredoc_test_file)} 2>/dev/null; true", timeout=10)

    # 4. _send_heredoc + base64 写入二进制文件
    logger.info("\n[4] _send_heredoc + base64 解码测试:")
    raw_bytes = bytes(range(256))  # 0x00-0xFF
    b64_text = "\n".join(
        base64.b64encode(raw_bytes).decode("ascii")[i:i + 2048]
        for i in range(0, len(base64.b64encode(raw_bytes).decode("ascii")), 2048)
    )
    b64_stage = f"{ws}/_diag_stage.b64"
    b64_target = f"{ws}/_diag_decoded.bin"

    # 写入 stage 文件
    _, ec = await js._send_heredoc(b64_text, f"cat > {shlex.quote(b64_stage)}", timeout=30)
    logger.info(f"  cat > stage 退出码: {ec}")

    # 检查 stage 文件
    stdout, _, _ = await js.execute(f"wc -c < {shlex.quote(b64_stage)}", timeout=10)
    stage_size = _parse_wc_output(stdout)
    logger.info(f"  stage 文件大小: {stage_size} (预期约 {len(b64_text)})")
    info["stage_file_ok"] = stage_size > 0

    # 解码
    _, stderr, ec = await js.execute(
        f"base64 -d {shlex.quote(b64_stage)} > {shlex.quote(b64_target)}", timeout=10
    )
    logger.info(f"  base64 -d 退出码: {ec}, stderr: {stderr.strip()!r}")

    # 检查目标文件
    stdout, _, _ = await js.execute(f"wc -c < {shlex.quote(b64_target)}", timeout=10)
    target_size = _parse_wc_output(stdout)
    info["decoded_file_ok"] = target_size == 256
    status = "OK" if target_size == 256 else "FAIL"
    logger.info(f"  [{status}] 目标文件大小: {target_size} (预期 256)")

    # 清理
    for f in [b64_stage, b64_target]:
        await js.execute(f": > {shlex.quote(f)} 2>/dev/null; true", timeout=10)

    # 5. _send_heredoc 发送 base64 二进制数据（模拟一个完整 chunk）
    logger.info("\n[5] _send_heredoc 发 base64 → 解码 → 验证 (1KB 随机数据):")
    test_data = os.urandom(1024)
    b64_encoded = base64.b64encode(test_data).decode("ascii")
    b64_wrapped = "\n".join(
        b64_encoded[i:i + 2048] for i in range(0, len(b64_encoded), 2048)
    )
    stage = f"{ws}/_diag_full.b64"
    target = f"{ws}/_diag_full.bin"

    _, ec = await js._send_heredoc(b64_wrapped, f"cat > {shlex.quote(stage)}", timeout=30)
    logger.info(f"  cat > stage 退出码: {ec}")

    stdout, _, _ = await js.execute(f"wc -c < {shlex.quote(stage)}", timeout=10)
    stage_sz = _parse_wc_output(stdout)
    info["full_stage_ok"] = stage_sz == len(b64_wrapped)
    logger.info(f"  stage 大小: {stage_sz} (预期 {len(b64_wrapped)})")

    _, stderr, ec = await js.execute(
        f"base64 -d {shlex.quote(stage)} > {shlex.quote(target)}", timeout=10
    )
    stdout, _, _ = await js.execute(f"wc -c < {shlex.quote(target)}", timeout=10)
    target_sz = _parse_wc_output(stdout)
    info["full_target_ok"] = target_sz == 1024
    status = "OK" if target_sz == 1024 else "FAIL"
    logger.info(f"  [{status}] 目标大小: {target_sz} (预期 1024)")

    for f in [stage, target]:
        await js.execute(f": > {shlex.quote(f)} 2>/dev/null; true", timeout=10)

    # 汇总
    logger.info("\n" + "-" * 40)
    all_ok = all(v for v in info.values() if isinstance(v, bool))
    logger.info(f"诊断结果: {'全部通过' if all_ok else '存在问题'}")
    for k, v in info.items():
        logger.info(f"  {k}: {'OK' if v else 'FAIL'}")
    return info


# ============================================================
# 上传测试
# ============================================================

async def verify_remote_sha256(js: JumpServerManager, remote_path: str,
                                expected_sha: str) -> tuple:
    """Returns: (True, msg) = match, (False, msg) = mismatch, (None, msg) = no tool."""
    stdout, stderr, ec = await js.execute(
        f"sha256sum {shlex.quote(remote_path)} 2>/dev/null || "
        f"sha256 {shlex.quote(remote_path)} 2>/dev/null || "
        f"echo 'NO_SHA256_TOOL'",
        timeout=30,
    )
    if ec != 0 or "NO_SHA256_TOOL" in stdout:
        return None, "远程无 sha256 工具"
    remote_sha = stdout.strip().split()[0] if stdout.strip() else ""
    if remote_sha == expected_sha:
        return True, f"SHA256 匹配"
    else:
        return False, f"SHA256 不匹配"


async def test_single(js: JumpServerManager, label: str, size: int,
                      file_type: str = "random") -> dict:
    tmp_dir = os.path.dirname(__file__)
    local = os.path.join(tmp_dir, f"_base64_test_{label}.bin")
    remote_name = f"js-base64-test-{label}.bin"
    remote_target = f"/tmp/{JS_USERNAME}-ai/{remote_name}"

    if file_type == "random":
        make_random_file(local, size)
    elif file_type == "zero":
        make_zero_file(local, size)
    elif file_type == "pattern":
        make_pattern_file(local, size)

    local_sha = sha256_file(local)
    chunks = (size + CHUNK_SIZE - 1) // CHUNK_SIZE

    result = {
        "label": label, "size": size, "chunks": chunks,
        "elapsed_s": 0.0, "rate_kbps": 0.0,
        "sha_match": None, "size_match": False,
        "error": None, "passed": False,
    }

    try:
        t1 = time.monotonic()
        await js._upload_via_base64(local, remote_target)
        elapsed = time.monotonic() - t1
        result["elapsed_s"] = elapsed
        result["rate_kbps"] = (size / 1024) / elapsed if elapsed > 0 else 0

        stdout, _, ec = await js.execute(
            f"wc -c < {shlex.quote(remote_target)}", timeout=10
        )
        remote_size = _parse_wc_output(stdout)
        result["size_match"] = remote_size == size
        if not result["size_match"]:
            logger.warning(
                f"  [DEBUG] {label}: wc -c raw={stdout!r} → parsed={remote_size}, expected={size}"
            )

        sha_ok, sha_msg = await verify_remote_sha256(js, remote_target, local_sha)
        result["sha_match"] = sha_ok

        if sha_ok is None:
            result["passed"] = result["size_match"]
            sha_display = "N/A"
        else:
            result["passed"] = result["size_match"] and bool(sha_ok)
            sha_display = "OK" if sha_ok else "FAIL"

        status = "OK" if result["passed"] else "FAIL"
        logger.info(
            f"  [{status}] {label}: {size/1024:.1f}KB, {chunks} chunk(s), "
            f"{elapsed:.1f}s, {result['rate_kbps']:.0f} KB/s, "
            f"size={'OK' if result['size_match'] else 'FAIL'}, sha={sha_display}"
            + (f" ({sha_msg})" if sha_ok is False else "")
        )
    except Exception as e:
        result["error"] = str(e)
        logger.info(f"  [FAIL] {label}: {size/1024:.1f}KB — {e}")
    finally:
        try:
            await js.execute(f": > {shlex.quote(remote_target)} 2>/dev/null; true", timeout=10)
        except Exception:
            pass
        if os.path.isfile(local):
            os.remove(local)

    return result


async def test_nonexistent_file(js: JumpServerManager) -> dict:
    logger.info("\n--- 错误场景: 本地文件不存在 ---")
    try:
        await js._upload_via_base64("/nonexistent/path/file.bin", "fail.bin")
        logger.info("  [FAIL] 应该抛出 FileNotFoundError 却没有")
        return {"passed": False, "error": "未抛出预期异常"}
    except FileNotFoundError:
        logger.info("  [OK] 正确抛出 FileNotFoundError")
        return {"passed": True, "error": None}
    except Exception as e:
        logger.info(f"  [WARN] 异常: {type(e).__name__}: {e}")
        return {"passed": False, "error": str(e)}


async def main():
    import argparse as ap
    parser = ap.ArgumentParser(description="base64 上传功能专测")
    parser.add_argument("--diagnose-only", action="store_true", help="仅诊断")
    parser.add_argument("--skip-diagnose", action="store_true", help="跳过诊断")
    args = parser.parse_args()

    js = JumpServerManager()

    logger.info("=" * 60)
    logger.info("JumpServer base64 上传功能专项测试")
    logger.info(f"堡垒机: {JS_HOST}:{JS_PORT} → 目标: {TARGET_HOST}")
    logger.info("=" * 60)

    logger.info("\n连接 JumpServer ...")
    t0 = time.monotonic()
    try:
        js.connect(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
        logger.info(f"连接成功 ({(time.monotonic() - t0):.1f}s)")
    except Exception as e:
        logger.error(f"连接失败: {e}")
        return

    # ---- 诊断 ----
    if not args.skip_diagnose:
        diag = await run_diagnostics(js)

    if args.diagnose_only:
        js.close()
        return

    # ---- 如果诊断发现关键问题，询问是否继续 ----
    if not args.skip_diagnose:
        criticals = ["heredoc_text_ok", "full_target_ok"]
        if not all(diag.get(k, False) for k in criticals):
            logger.warning(
                "\n⚠ 诊断发现关键问题，上传测试大概率失败。"
                "请先检查 _send_heredoc 和 base64 机制。"
                "使用 --skip-diagnose 强制运行上传测试。"
            )
            js.close()
            return

    all_results = []

    # 第一组: 文件大小梯度
    logger.info("\n" + "=" * 60)
    logger.info("第一组: 文件大小梯度测试")
    logger.info("=" * 60)

    await js.execute("true", timeout=10)  # 预热

    configs = [
        ("1KB_random",      1 * 1024,             "random"),
        ("10KB_random",   10 * 1024,             "random"),
        ("100KB_random", 100 * 1024,             "random"),
        ("255K_chunk-1", CHUNK_SIZE - 1024,      "random"),
        ("256K_boundary", CHUNK_SIZE,            "random"),
        ("257K_chunk+1", CHUNK_SIZE + 1024,      "random"),
        ("500K_2chunks", 500 * 1024,             "random"),
        ("1MB_4chunks", 1024 * 1024,             "random"),
    ]
    for label, size, ftype in configs:
        r = await test_single(js, label, size, ftype)
        all_results.append(r)

    # 第二组: 数据类型
    logger.info("\n" + "=" * 60)
    logger.info("第二组: 数据类型测试")
    logger.info("=" * 60)
    r = await test_single(js, "zero_50KB", 50 * 1024, "zero")
    all_results.append(r)

    # 第三组: 错误场景
    logger.info("\n" + "=" * 60)
    logger.info("第三组: 错误场景测试")
    logger.info("=" * 60)
    r = await test_nonexistent_file(js)
    all_results.append({
        "label": "nonexistent_file", "size": 0, "chunks": 0,
        "elapsed_s": 0, "rate_kbps": 0,
        "sha_match": False, "size_match": False,
        "error": r.get("error"), "passed": r["passed"],
    })

    # 汇总
    logger.info("\n\n" + "=" * 70)
    logger.info("测试汇总")
    logger.info("=" * 70)
    logger.info(f"{'测试项':<22} {'大小':>8} {'块':>3} {'耗时':>8} {'速率':>10} {'结果'}")
    logger.info("-" * 70)

    passed = 0
    failed = 0
    for r in all_results:
        status = "OK" if r["passed"] else "FAIL"
        if r["passed"]:
            passed += 1
        else:
            failed += 1
        size_str = f"{r['size']/1024:.0f}KB" if r["size"] > 0 else "N/A"
        elapsed_str = f"{r['elapsed_s']:.1f}s" if r["elapsed_s"] > 0 else "-"
        rate_str = f"{r['rate_kbps']:.0f}KB/s" if r["rate_kbps"] > 0 else "-"
        error_hint = f"  ({r['error'][:60]})" if r.get("error") else ""
        logger.info(
            f"  [{status}] {r['label']:<18} {size_str:>8} {r['chunks']:>3} "
            f"{elapsed_str:>8} {rate_str:>10}{error_hint}"
        )
    logger.info("-" * 70)
    logger.info(f"通过: {passed}/{len(all_results)}, 失败: {failed}/{len(all_results)}")
    if failed > 0:
        logger.warning(f"\n⚠ {failed} 项失败！")
    else:
        logger.info("\n✓ 全部通过！")

    js.close()
    logger.info("连接已关闭。")


if __name__ == "__main__":
    asyncio.run(main())
