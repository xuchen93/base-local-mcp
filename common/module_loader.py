"""公共模块加载工具 — 从文件路径动态导入 Python 模块。

用于导入目录名含连字符（无法作为 Python 包名）的模块，
如 jumpserver-mcp/jumpserver_mcp_server.py。
"""

import importlib.util
import sys


def import_module_from_file(module_name: str, file_path: str):
    """从指定文件路径动态导入 Python 模块。

    Args:
        module_name: 导入后的模块名（如 "jumpserver_mcp_server"）
        file_path: 模块的绝对文件路径

    Returns:
        导入的模块对象

    Raises:
        ImportError: 无法加载模块时抛出
    """
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法加载模块: {file_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module
