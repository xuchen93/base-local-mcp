#!/usr/bin/env python3
"""
Arthas MCP Server — AI 自动化测试：MCP 协议测试。

验证 MCP 服务端启动、参数解析、工具签名。
运行: uv run python arthas-mcp/ai-test/test_mcp_protocol.py
"""

import importlib.util
import inspect
import os
import subprocess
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


def test_mcp_server_startup():
    """验证 MCP 服务端可以启动并响应。"""
    result = subprocess.run(
        [
            "uv", "run", "--with-requirements",
            "arthas-mcp/requirements.txt",
            "python", "arthas-mcp/arthas_mcp_server.py",
            "--help",
        ],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, f"--help 失败: {result.stderr}"
    assert "Arthas MCP Server" in result.stdout
    print("PASS: MCP 服务端 --help 正常")


def test_mcp_server_requires_args():
    """验证缺少必填参数时报错。"""
    result = subprocess.run(
        [
            "uv", "run", "--with-requirements",
            "arthas-mcp/requirements.txt",
            "python", "arthas-mcp/arthas_mcp_server.py",
        ],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode != 0, "缺少参数应该报错"
    print("PASS: 缺少必填参数正确报错")


def test_mcp_tool_signatures():
    """验证 4 个 MCP 工具函数签名正确。"""
    _PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    sys.path.insert(0, _PROJECT_DIR)
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    _arthas_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "arthas_mcp_server.py")
    _arthas_module = _import_module_from_file("arthas_mcp_server", _arthas_path)

    assert inspect.iscoroutinefunction(_arthas_module.arthas_attach)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_execute)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_stop)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_status)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_execute_async)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_job_status)
    assert inspect.iscoroutinefunction(_arthas_module.arthas_job_kill)
    print("PASS: 7 个工具函数签名正确")


if __name__ == "__main__":
    test_mcp_server_startup()
    test_mcp_server_requires_args()
    test_mcp_tool_signatures()
    print("\n全部 MCP 协议测试通过")
