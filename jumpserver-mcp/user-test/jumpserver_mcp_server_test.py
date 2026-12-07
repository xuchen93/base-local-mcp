#!/usr/bin/env python3
"""
JumpServer MCP Server 测试工具 — 交互式命令行调试。

直接运行此文件即可连接到 JumpServer 堡垒机进行功能验证。
  python user-test/jumpserver_mcp_server_test.py

所有测试入参在 main() 函数中写死，修改后直接生效。
"""

import asyncio
import json
import logging
import os
import sys
import time

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jumpserver_mcp_server import JumpServerManager, JOB_STATUS_LABEL

_config_path = os.path.join(os.path.dirname(__file__), "..", "..", "mcp_config.json")
with open(_config_path, "r", encoding="utf-8") as _f:
    _CFG = json.load(_f)["jumpserver-mcp"]
# 支持两种配置结构：旧的扁平字段，以及新的 instances 多实例结构
if "instances" in _CFG:
    _CFG = _CFG["instances"][os.environ.get("JS_INSTANCE") or next(iter(_CFG["instances"]))]


# ============================================================
# 交互式调试
# ============================================================

async def run_debug(js_host: str, js_port: int, js_username: str,
                    js_password: str, target_host: str):
    """交互式调试入口。"""
    js = JumpServerManager()

    logger.info(f"""
╔══════════════════════════════════════════════╗
║     JumpServer MCP Server - 测试工具         ║
╚══════════════════════════════════════════════╝
堡垒机: {js_host}:{js_port}  用户: {js_username}
目标机: {target_host}
""")
    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("JumpServer 连接成功，已导航到目标主机!\n")
    except Exception as e:
        logger.info(f"连接失败: {e}")
        return

    logger.info("可用命令:")
    logger.info("  exec <命令>              在目标主机执行命令")
    logger.info("  async <命令>             后台异步执行命令")
    logger.info("  jobs                     列出后台任务")
    logger.info("  job_status <job_id>      查询任务状态")
    logger.info("  job_kill <job_id>        终止任务")

    logger.info("  up <本地> <远程>         上传文件 (SFTP)")
    logger.info("  down <远程> <本地>       下载文件 (SFTP)")
    logger.info("  status                   连接状态")
    logger.info("  reconnect                重新连接")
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
                rest = line[5:].strip()  # line.split(maxsplit=2) 会丢弃第3个及以后的参数
                if not rest:
                    logger.info("用法: exec <命令>")
                    continue
                await _do_exec(js, rest)
            elif cmd == "async":
                rest = line[6:].strip()
                if not rest:
                    logger.info("用法: async <命令>")
                    continue
                await _do_exec_async(js, rest)
            elif cmd == "jobs":
                await _do_list_jobs(js)
            elif cmd == "job_status":
                if len(parts) < 2:
                    logger.info("用法: job_status <job_id>")
                    continue
                await _do_job_status(js, parts[1])
            elif cmd == "job_kill":
                if len(parts) < 2:
                    logger.info("用法: job_kill <job_id>")
                    continue
                await _do_job_kill(js, parts[1])
            elif cmd == "up":
                if len(parts) < 3:
                    logger.info("用法: up <本地路径> <远程路径>")
                    continue
                await _do_upload(js, parts[1], parts[2])
            elif cmd == "down":
                if len(parts) < 3:
                    logger.info("用法: down <远程路径> <本地路径>")
                    continue
                await _do_download(js, parts[1], parts[2])
            elif cmd == "status":
                _do_status(js)
            elif cmd == "reconnect":
                await _do_reconnect(js)
            else:
                await _do_exec(js, line)
    finally:
        js.close()
        logger.info("\n连接已关闭.")


async def _do_exec(js: JumpServerManager, command: str, timeout: int = 30):
    try:
        stdout, stderr, exit_code = await js.execute(command, timeout)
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


async def _do_exec_async(js: JumpServerManager, command: str):
    try:
        job = await js.execute_async(command)
        logger.info(
            f"任务已启动\n"
            f"  job_id: {job['job_id']}\n"
            f"  pid:    {job['pid']}\n"
            f"  命令:   {job['command']}\n"
            f"  时间:   {job['start_time']}"
        )
    except Exception as e:
        logger.info(f"启动失败: {e}")


async def _do_job_status(js: JumpServerManager, job_id: str):
    try:
        job = await js.get_job_status(job_id)
        label = JOB_STATUS_LABEL.get(job["status"], job["status"])
        ec = f" (退出码: {job['exit_code']})" if job["exit_code"] is not None else ""
        logger.info(f"job_id: {job['job_id']}  |  pid: {job['pid']}  |  状态: {label}{ec}")
        logger.info(f"命令: {job['command']}")
        out = job.get("stdout", "")
        if out and out != "(无输出)":
            logger.info(f"\n--- STDOUT ---\n{out.rstrip()}")
        err = job.get("stderr", "")
        if err and err != "(无 stderr)":
            logger.info(f"\n--- STDERR ---\n{err.rstrip()}")
    except Exception as e:
        logger.info(f"查询失败: {e}")


async def _do_job_kill(js: JumpServerManager, job_id: str):
    try:
        job = await js.kill_job(job_id)
        logger.info(f"已终止 job {job['job_id']} (pid: {job['pid']})")
    except Exception as e:
        logger.info(f"终止失败: {e}")


async def _do_list_jobs(js: JumpServerManager):
    jobs = await js.list_jobs()
    if not jobs:
        logger.info("(无后台任务)")
        return
    logger.info(f"共 {len(jobs)} 个任务:")
    for j in jobs:
        label = JOB_STATUS_LABEL.get(j["status"], j["status"])
        ec = f" (退出码: {j['exit_code']})" if j.get("exit_code") is not None else ""
        logger.info(f"  [{j['job_id']}] {label}{ec}  |  pid={j['pid']}  |  {j['command'][:60]}")



async def _do_upload(js: JumpServerManager, local_path: str, remote_path: str):
    try:
        result = await js.upload(local_path, remote_path)
        logger.info(result)
    except FileNotFoundError as e:
        logger.info(f"上传失败: {e}")
    except Exception as e:
        logger.info(f"上传失败: {e}")


async def _do_download(js: JumpServerManager, remote_path: str, local_path: str):
    try:
        result = await js.download(remote_path, local_path)
        logger.info(result)
    except Exception as e:
        logger.info(f"下载失败: {e}")


def _do_status(js: JumpServerManager):
    if js.connected and js._connected_to_target:
        logger.info(f"已连接: JumpServer {js._js_host}:{js._js_port}"
              f" → 目标主机 {js._target_host}")
    elif js.connected:
        logger.info(f"JumpServer 已连接 ({js._js_host}:{js._js_port})，目标主机未导航")
    else:
        logger.info("未连接")


async def _do_reconnect(js: JumpServerManager):
    result = js.reconnect()
    logger.info(result)


# ============================================================
# 专项测试
# ============================================================


async def run_basic_test(js_host: str, js_port: int, js_username: str,
                         js_password: str, target_host: str):
    """基础功能测试：连接、执行命令、状态查询。"""
    js = JumpServerManager()
    logger.info("=" * 50)
    logger.info("基础功能测试")
    logger.info("=" * 50)

    # 1. 连接测试
    logger.info("\n[1] 连接测试...")
    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("  OK 连接成功")
    except Exception as e:
        logger.info(f"  FAIL 连接失败: {e}")
        return False

    # 2. 状态测试
    logger.info("\n[2] 状态测试...")
    if js.connected and js._connected_to_target:
        logger.info(f"  OK 已连接: {js._js_host} -> {js._target_host}")
    else:
        logger.info("  FAIL 状态异常")
        js.close()
        return False

    # 3. whoami
    logger.info("\n[3] whoami...")
    stdout, stderr, ec = await js.execute("whoami")
    logger.info(f"  stdout: {stdout.strip()}, exit_code: {ec}")
    ok = ec == 0
    logger.info(f"  {'OK' if ok else 'FAIL'}")

    # 4. hostname
    logger.info("\n[4] hostname...")
    stdout, stderr, ec = await js.execute("hostname")
    logger.info(f"  stdout: {stdout.strip()}, exit_code: {ec}")
    ok = ec == 0
    logger.info(f"  {'OK' if ok else 'FAIL'}")

    # 5. 管道和复杂命令
    logger.info("\n[5] 管道命令 (echo hello | wc -c)...")
    stdout, stderr, ec = await js.execute("echo hello | wc -c")
    logger.info(f"  stdout: {stdout.strip()}, exit_code: {ec}")
    ok = ec == 0
    logger.info(f"  {'OK' if ok else 'FAIL'}")

    js.close()
    logger.info("\n" + "=" * 50)
    logger.info("基础测试完成")
    logger.info("=" * 50)
    return True


async def run_async_job_test(js_host: str, js_port: int, js_username: str,
                             js_password: str, target_host: str):
    """异步任务测试。"""
    js = JumpServerManager()
    logger.info("\n" + "=" * 50)
    logger.info("异步任务测试")
    logger.info("=" * 50)

    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("OK 连接成功")
    except Exception as e:
        logger.info(f"FAIL 连接失败: {e}")
        return

    # 1. 启动后台任务
    logger.info("\n[1] 启动后台任务 (sleep 10 && echo 'async_done')...")
    try:
        job = await js.execute_async("sleep 10 && echo 'async_done'")
        job_id = job["job_id"]
        logger.info(f"  OK job_id: {job_id}, pid: {job['pid']}")
    except Exception as e:
        logger.info(f"  FAIL 启动失败: {e}")
        js.close()
        return

    # 2. 立即查询（running）
    logger.info("\n[2] 立即查询状态...")
    status = await js.get_job_status(job_id)
    logger.info(f"  状态: {status['status']}")
    logger.info(f"  {'OK' if status['status'] == 'running' else 'WARN'}")

    # 3. 列出所有任务
    logger.info("\n[3] 列出所有任务...")
    jobs = await js.list_jobs()
    logger.info(f"  共 {len(jobs)} 个: {[j['job_id'] for j in jobs]}")
    logger.info(f"  {'OK' if jobs else 'FAIL'}")

    # 4. 等待完成
    logger.info("\n[4] 等待完成 (sleep 12s)...")
    time.sleep(12)
    status = await js.get_job_status(job_id)
    out = status.get("stdout", "")
    ok = "async_done" in out and status.get("exit_code") == 0
    logger.info(f"  状态: {status['status']}, 退出码: {status.get('exit_code')}")
    logger.info(f"  输出: {out[:100]}")
    logger.info(f"  {'OK' if ok else 'FAIL'}")

    js.close()
    logger.info("\n" + "=" * 50)
    logger.info("异步任务测试完成")
    logger.info("=" * 50)
    return True


async def run_kill_job_test(js_host: str, js_port: int, js_username: str,
                            js_password: str, target_host: str):
    """终止任务测试。"""
    js = JumpServerManager()
    logger.info("\n" + "=" * 50)
    logger.info("终止任务测试")
    logger.info("=" * 50)

    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("OK 连接成功")
    except Exception as e:
        logger.info(f"FAIL 连接失败: {e}")
        return

    # 1. 启动长时间任务
    logger.info("\n[1] 启动长时间任务 (sleep 300)...")
    try:
        job = await js.execute_async("sleep 300")
        job_id = job["job_id"]
        logger.info(f"  OK job_id: {job_id}, pid: {job['pid']}")
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        js.close()
        return

    # 2. 确认运行
    status = await js.get_job_status(job_id)
    logger.info(f"\n[2] 状态: {status['status']}")
    logger.info(f"  {'OK' if status['status'] == 'running' else 'WARN'}")

    # 3. 终止
    logger.info(f"\n[3] 终止 {job_id}...")
    try:
        result = await js.kill_job(job_id)
        logger.info(f"  OK 状态: {result['status']}")
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        js.close()
        return

    # 4. 确认终止
    status = await js.get_job_status(job_id)
    logger.info(f"\n[4] 终止后状态: {status['status']}")
    logger.info(f"  {'OK' if status['status'] == 'killed' else 'FAIL'}")

    js.close()
    logger.info("\n" + "=" * 50)
    logger.info("终止任务测试完成")
    logger.info("=" * 50)
    return True


async def run_upload_download_test(js_host: str, js_port: int, js_username: str,
                                   js_password: str, target_host: str):
    """文件上传下载测试。"""
    js = JumpServerManager()
    logger.info("\n" + "=" * 50)
    logger.info("文件上传下载测试")
    logger.info("=" * 50)

    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("OK 连接成功")
    except Exception as e:
        logger.info(f"FAIL 连接失败: {e}")
        return

    test_content = "Hello from JumpServer test!\nLine 2\n"
    local_test = os.path.join(os.path.dirname(__file__), "_test_upload.txt")
    with open(local_test, "w", newline="\n") as f:
        f.write(test_content)
    remote_path = "_js_test_upload.txt"
    remote_target = f"/tmp/{js_username}-ai/{remote_path}"

    # 上传
    logger.info(f"\n[1] 上传 -> {remote_path}...")
    try:
        result = await js.upload(local_test, remote_path)
        logger.info(f"  {result}")
    except Exception as e:
        logger.info(f"  FAIL: {e}")
        os.remove(local_test)
        js.close()
        return

    # 验证
    logger.info("\n[2] 验证远程文件...")
    stdout, _, ec = await js.execute(f"cat {remote_target}")
    ok = test_content.strip() in stdout.replace("\r", "") and ec == 0
    logger.info(f"  {'OK' if ok else 'FAIL'}")

    # 下载
    local_dl = os.path.join(os.path.dirname(__file__), "_test_download.txt")
    logger.info(f"\n[3] 下载 -> {local_dl}...")
    try:
        result = await js.download(remote_path, local_dl)
        logger.info(f"  {result}")
    except Exception as e:
        logger.info(f"  FAIL: {e}")

    # 验证下载
    logger.info("\n[4] 验证下载文件...")
    if os.path.isfile(local_dl):
        with open(local_dl, "r") as f:
            dl_content = f.read()
        ok = test_content.strip() in dl_content
        logger.info(f"  {'OK' if ok else 'FAIL'}")
    else:
        logger.info("  FAIL 文件不存在")

    # 清理
    for p in [local_test, local_dl]:
        if os.path.isfile(p):
            os.remove(p)
    await js.execute(f"rm -f {remote_target}")

    js.close()
    logger.info("\n" + "=" * 50)
    logger.info("文件上传下载测试完成")
    logger.info("=" * 50)
    return True


async def run_reconnect_test(js_host: str, js_port: int, js_username: str,
                             js_password: str, target_host: str):
    """重连测试。"""
    js = JumpServerManager()
    logger.info("\n" + "=" * 50)
    logger.info("重连测试")
    logger.info("=" * 50)

    try:
        js.connect(js_host, js_port, js_username, js_password, target_host)
        logger.info("OK 首次连接成功")
    except Exception as e:
        logger.info(f"FAIL 连接失败: {e}")
        return

    stdout, _, ec = await js.execute("echo first_connect")
    logger.info(f"  命令输出: {stdout.strip()}")

    logger.info("\n[2] 关闭连接...")
    js.close()
    logger.info(f"  {'OK' if not js.connected else 'WARN'}")

    logger.info("\n[3] 重新连接...")
    result = js.reconnect()
    logger.info(f"  {result}")

    if js.connected:
        stdout, _, ec = await js.execute("echo reconnected")
        logger.info(f"  重连后命令: {stdout.strip()}")
        logger.info(f"  {'OK' if 'reconnected' in stdout else 'FAIL'}")
    else:
        logger.info("  FAIL 重连后不可用")

    js.close()
    logger.info("\n" + "=" * 50)
    logger.info("重连测试完成")
    logger.info("=" * 50)
    return True



def main():
    # 测试入参统一在 ../../mcp_config.json 中维护
    JS_HOST = _CFG["jumpserver_host"]
    JS_PORT = _CFG["jumpserver_port"]
    JS_USERNAME = _CFG["jumpserver_username"]
    JS_PASSWORD = _CFG["jumpserver_password"]
    TARGET_HOST = _CFG["target_host"]

    import argparse
    parser = argparse.ArgumentParser(description="JumpServer MCP Server 测试工具")
    parser.add_argument("--mode", choices=["debug", "basic", "async", "kill",
                        "upload", "reconnect", "all"],
                        default="debug", help="测试模式 (默认: debug)")
    args = parser.parse_args()

    modes = {
        "debug": lambda: asyncio.run(run_debug(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),
        "basic": lambda: asyncio.run(run_basic_test(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),
        "async": lambda: asyncio.run(run_async_job_test(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),
        "kill": lambda: asyncio.run(run_kill_job_test(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),
        "upload": lambda: asyncio.run(run_upload_download_test(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),
        "reconnect": lambda: asyncio.run(run_reconnect_test(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)),

    }

    if args.mode == "all":
        logger.info("运行全部测试...\n")
        tests = [
            ("基础功能", run_basic_test),
            ("异步任务", run_async_job_test),
            ("终止任务", run_kill_job_test),
            ("上传下载", run_upload_download_test),
            ("重连", run_reconnect_test),

        ]
        results = []
        for name, fn in tests:
            r = asyncio.run(fn(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST))
            results.append((name, r))
        logger.info("\n" + "=" * 50)
        logger.info("测试汇总")
        logger.info("=" * 50)
        for name, ok in results:
            logger.info(f"  {name}: {'OK' if ok else 'FAIL'}")
    else:
        modes[args.mode]()


if __name__ == "__main__":
    main()
