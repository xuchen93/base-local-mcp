"""
K8s 模式端到端验证：JumpServer → example-k8s-node → Pod task-dispatch → Arthas。

运行: cd arthas-mcp && python ai-test/test_k8s_e2e.py
"""

import asyncio
import importlib.util
import os
import sys

_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_ARTHAS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _PARENT_DIR)
sys.path.insert(0, _ARTHAS_DIR)  # environment/ 子包和 arthas_mcp_server.py 都在 arthas-mcp/ 下

# jumpserver-mcp 含连字符，用 importlib 动态导入
def _import_module_from_file(module_name: str, file_path: str):
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法加载模块: {file_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module

_js_path = os.path.join(_PARENT_DIR, "jumpserver-mcp", "jumpserver_mcp_server.py")
_jumpserver_module = _import_module_from_file("jumpserver_mcp_server", _js_path)
JumpServerManager = _jumpserver_module.JumpServerManager

_arthas_path = os.path.join(_PARENT_DIR, "arthas-mcp", "arthas_mcp_server.py")
_arthas_module = _import_module_from_file("arthas_mcp_server", _arthas_path)
ArthasManager = _arthas_module.ArthasManager

from environment import ArthasTarget

# 测试参数
JS_HOST = os.environ.get("JS_HOST", "127.0.0.1")
JS_PORT = int(os.environ.get("JS_PORT", "2222"))
JS_USERNAME = os.environ.get("JS_USERNAME", "placeholder")
JS_PASSWORD = os.environ.get("JS_PASSWORD", "placeholder")
TARGET_HOST = os.environ.get("TARGET_HOST", "example-k8s-node")
SERVICE_NAME = os.environ.get("SERVICE_NAME", "task-dispatch")


async def main():
    print("=" * 60)
    print("K8s 模式端到端验证")
    print(f"目标: {TARGET_HOST}, 服务: {SERVICE_NAME}")
    print("=" * 60)

    # 1. 创建 JumpServer 连接
    print("\n[1] 创建 JumpServer 连接...")
    js = JumpServerManager()
    js.configure(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)

    try:
        # 2. 自动检测环境
        print("\n[2] 自动检测目标环境...")
        target = await ArthasTarget.detect(js, SERVICE_NAME)
        print(f"    检测结果: {type(target).__name__} → {target.identity()}")

        # 3. 创建 ArthasManager
        print("\n[3] 创建 ArthasManager...")
        mgr = ArthasManager(target, SERVICE_NAME)

        # 4. Attach
        print("\n[4] 执行 arthas_attach...")
        result = await mgr.attach()
        print(f"    结果: {result}")

        # 5. Execute 测试命令
        print("\n[5] 执行 arthas_execute('jvm')...")
        output = await mgr.execute("jvm", timeout=30)
        print(f"    输出:\n{output[:500]}")

        # 6. Status
        print("\n[6] 执行 arthas_status...")
        status = await mgr.get_status()
        print(f"    attached={status.get('attached')}, pid={status.get('pid')}, port={status.get('port')}")
        actual = status.get("actual", {})
        print(f"    actual: agent_responding={actual.get('agent_responding')}, "
              f"pid_alive={actual.get('pid_alive')}, port_in_use={actual.get('port_in_use')}")

        # 7. Stop
        print("\n[7] 执行 arthas_stop...")
        stop_msg = await mgr.stop()
        print(f"    {stop_msg}")

        print("\n" + "=" * 60)
        print("验证通过")
        print("=" * 60)

    finally:
        js.close()
        print("\n连接已关闭")


if __name__ == "__main__":
    asyncio.run(main())
