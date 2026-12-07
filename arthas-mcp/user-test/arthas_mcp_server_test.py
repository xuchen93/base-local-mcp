#!/usr/bin/env python3
"""
Arthas MCP Server — 用户交互式调试脚本。

通过硬编码参数直接调用 ArthasManager 各方法，验证端到端流程。
运行: uv run python arthas-mcp/user-test/arthas_mcp_server_test.py
"""

import asyncio
import importlib.util
import os
import sys


def _import_module_from_file(module_name: str, file_path: str):
    """从指定文件路径动态导入 Python 模块。"""
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法加载模块: {file_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


# ============================================================
# 测试参数 — 在此处修改
# ============================================================

JS_HOST = os.environ.get("JS_HOST", "127.0.0.1")
JS_PORT = int(os.environ.get("JS_PORT", "2222"))
JS_USERNAME = os.environ.get("JS_USERNAME", "placeholder")
JS_PASSWORD = os.environ.get("JS_PASSWORD", "placeholder")
TARGET_HOST = os.environ.get("TARGET_HOST", "example-host")
SERVICE_NAME = os.environ.get("SERVICE_NAME", "example-service")


async def main():
    _PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    _ARTHAS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    sys.path.insert(0, _PROJECT_DIR)
    sys.path.insert(0, _ARTHAS_DIR)

    _js_path = os.path.join(_PROJECT_DIR, "jumpserver-mcp", "jumpserver_mcp_server.py")
    _jumpserver_module = _import_module_from_file("jumpserver_mcp_server", _js_path)
    JumpServerManager = _jumpserver_module.JumpServerManager

    from environment import ArthasTarget
    from arthas_mcp_server import ArthasManager

    js = JumpServerManager()
    js.configure(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)

    # 自动检测环境类型（K8s / 物理机）
    target = await ArthasTarget.detect(js, SERVICE_NAME)
    print(f"检测到目标环境: {type(target).__name__} → {target.identity()}")

    am = ArthasManager(target, SERVICE_NAME)

    print("=" * 60)
    print("1. arthas_status (初始)")
    print("=" * 60)
    print(await am.get_status())

    print("\n" + "=" * 60)
    print("2. arthas_attach")
    print("=" * 60)
    try:
        result = await am.attach()
        print(result)
    except Exception as e:
        print(f"attach 失败: {e}")
        js.close()
        return

    print("\n" + "=" * 60)
    print("3. arthas_status (attach 后)")
    print("=" * 60)
    print(await am.get_status())

    print("\n" + "=" * 60)
    print("4. arthas_execute: thread -n 3")
    print("=" * 60)
    try:
        output = await am.execute("thread -n 3", timeout=30)
        print(output)
    except Exception as e:
        print(f"execute 失败: {e}")

    print("\n" + "=" * 60)
    print("5. arthas_execute: jvm")
    print("=" * 60)
    try:
        output = await am.execute("jvm", timeout=30)
        print(output)
    except Exception as e:
        print(f"execute 失败: {e}")

    print("\n" + "=" * 60)
    print("6. arthas_stop")
    print("=" * 60)
    try:
        result = await am.stop()
        print(result)
    except Exception as e:
        print(f"stop 失败: {e}")

    print("\n" + "=" * 60)
    print("7. arthas_status (stop 后)")
    print("=" * 60)
    print(await am.get_status())

    js.close()
    print("\n全部测试完成")


if __name__ == "__main__":
    asyncio.run(main())
