#!/usr/bin/env python3
"""
Arthas MCP Server — AI 自动化测试：直接测试 ArthasManager。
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


# 测试参数 — 从环境变量读取，未设置则使用默认值
JS_HOST = os.environ.get("JS_HOST", "127.0.0.1")
JS_PORT = int(os.environ.get("JS_PORT", "2222"))
JS_USERNAME = os.environ.get("JS_USERNAME", "placeholder")
JS_PASSWORD = os.environ.get("JS_PASSWORD", "placeholder")
TARGET_HOST = os.environ.get("TARGET_HOST", "example-host")
SERVICE_NAME = os.environ.get("SERVICE_NAME", "example-service")

_PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_ARTHAS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _PROJECT_DIR)
sys.path.insert(0, _ARTHAS_DIR)

_js_path = os.path.join(_PROJECT_DIR, "jumpserver-mcp", "jumpserver_mcp_server.py")
_jumpserver_module = _import_module_from_file("jumpserver_mcp_server", _js_path)
JumpServerManager = _jumpserver_module.JumpServerManager

from environment import ArthasTarget
from arthas_mcp_server import ArthasManager


class TestArthasDirect:
    """直接测试 ArthasManager 各方法。"""

    @classmethod
    def setup_class(cls):
        cls.js = JumpServerManager()
        cls.js.configure(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
        target = asyncio.run(ArthasTarget.detect(cls.js, SERVICE_NAME))
        cls.am = ArthasManager(target, SERVICE_NAME)

    @classmethod
    def teardown_class(cls):
        cls.js.close()

    def test_01_initial_status_not_attached(self):
        """初始状态: 未 attach。"""
        status = asyncio.run(self.am.get_status())
        assert status["attached"] is False
        assert status["pid"] is None
        assert status["port"] is None

    def test_02_attach_success(self):
        """attach: 成功绑定 agent。"""
        result = asyncio.run(self.am.attach())
        assert result["success"] is True
        assert isinstance(result["pid"], int)
        assert isinstance(result["port"], int)
        assert result["service_name"] == SERVICE_NAME

    def test_03_status_after_attach(self):
        """attach 后状态正确。"""
        status = asyncio.run(self.am.get_status())
        assert status["attached"] is True
        assert status["pid"] is not None
        assert status["port"] is not None
        assert status["last_activity"] > 0

    def test_04_attach_idempotent(self):
        """attach 幂等: 再次 attach 返回已有信息。"""
        result = asyncio.run(self.am.attach())
        assert result["success"] is True

    def test_05_execute_thread(self):
        """execute: 执行 thread 命令。"""
        output = asyncio.run(self.am.execute("thread -n 3", timeout=30))
        assert "Threads Total:" in output or "ID" in output or len(output) > 0

    def test_06_execute_jvm(self):
        """execute: 执行 jvm 命令。"""
        output = asyncio.run(self.am.execute("jvm", timeout=30))
        assert len(output) > 0

    def test_07_execute_without_attach_should_fail(self):
        """execute 前未 attach: 返回明确错误。"""
        js2 = JumpServerManager()
        js2.configure(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
        target = asyncio.run(ArthasTarget.detect(js2, SERVICE_NAME))
        am2 = ArthasManager(target, SERVICE_NAME)
        output = asyncio.run(am2.execute("thread"))
        assert "尚未绑定" in output or "未 attach" in output
        js2.close()

    def test_08_stop_success(self):
        """stop: 成功停止 agent。"""
        result = asyncio.run(self.am.stop())
        assert "已停止" in result

    def test_09_status_after_stop(self):
        """stop 后状态重置。"""
        status = asyncio.run(self.am.get_status())
        assert status["attached"] is False
        assert status["pid"] is None

    def test_10_stop_idempotent(self):
        """stop 幂等: 未 attach 时调用不报错。"""
        result = asyncio.run(self.am.stop())
        assert "未在运行" in result


def _run(fn):
    try:
        fn()
        return True
    except Exception as e:
        print(f"  Error: {e}")
        return False


if __name__ == "__main__":
    test = TestArthasDirect()
    test.setup_class()
    try:
        for name in sorted(d for d in dir(test) if d.startswith("test_")):
            fn = getattr(test, name)
            status = "PASS" if _run(fn) else "FAIL"
            print(f"{name}: {status}")
    finally:
        test.teardown_class()
