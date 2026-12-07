#!/usr/bin/env python3
"""nacos-mcp skill 的命令行适配层：参数解析、凭据加载与 JSON 输出。

业务实现全部来自 nacos_client；本进程内构建工具表后直接调用，不拉起 MCP 子进程，
因此 skill 不依赖 nacos_mcp_server.py，只与它共享 nacos_client.py。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile

MODULE_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(MODULE_DIR))
sys.path.insert(0, str(MODULE_DIR.parent))

# 退出码约定：0 成功，1 工具返回业务错误，2 client 自身参数或连接错误。
EXIT_TOOL_ERROR = 1
EXIT_CLIENT_ERROR = 2

# 依赖缺失也属于 client 自身错误：顶层导入失败时必须仍输出结构化错误并返回 2，
# 不能把 traceback 直接抛给调用方（python scripts/client.py 需要可编程判断）。
try:
    import nacos_client  # noqa: E402
    from mcp.server import MCPServer  # noqa: E402
except Exception as exc:  # noqa: BLE001 - 依赖缺失/路径错误都统一成 client_error
    print(json.dumps({"error": f"{type(exc).__name__}: {exc}", "client_error": True}, ensure_ascii=False))
    sys.exit(EXIT_CLIENT_ERROR)

# 审计是旁路能力：导入失败只关闭审计，不能让 client 本身启动失败。
try:
    from common import audit  # noqa: E402
except Exception:  # noqa: BLE001
    audit = None

SKILL_DIR = Path(__file__).resolve().parents[1]
CREDENTIALS = SKILL_DIR / "credentials.json"

# 环境接入信息由 deployment 提供，凭据文件只覆盖需要个性化或改指向的部分。
ENV_OVERRIDES = {
    "NACOS_DEV_URL": "dev_url",
    "NACOS_DEV_USERNAME": "dev_username",
    "NACOS_DEV_PASSWORD": "dev_password",
    "NACOS_TEST_URL": "test_url",
    "NACOS_TEST_USERNAME": "test_username",
    "NACOS_TEST_PASSWORD": "test_password",
    "ALIYUN_MSE_REGION_ID": "aliyun_mse_region_id",
    "ALIYUN_MSE_INSTANCE_ID": "aliyun_mse_instance_id",
    "ALIYUN_MSE_ENDPOINT": "aliyun_mse_endpoint",
}


def force_utf8_stdio() -> None:
    """输出 JSON 固定使用 UTF-8，否则 Windows 默认代码页会让中文结果变成替换字符。"""
    os.environ["PYTHONUTF8"] = "1"
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")


def load_credentials(path: Path) -> dict:
    if not path.is_file():
        raise FileNotFoundError(f"凭据文件不存在，请复制 credentials.example.json 为 {path}")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not value:
        raise ValueError("credentials.json 不能为空")
    return value


def configured(value: object) -> str:
    text = str(value or "").strip()
    return "" if text.startswith("<") else text


def apply_env_overrides(credentials: dict) -> None:
    """把凭据文件里的可选环境接入信息写入进程环境，交给 nacos_client.configure 统一读取。"""
    for env_name, config_name in ENV_OVERRIDES.items():
        value = configured(credentials.get(config_name))
        if value:
            os.environ[env_name] = value


def result_json(result) -> object:
    text = "\n".join(item.text for item in result.content if hasattr(item, "text"))
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def is_error(result, payload: object) -> bool:
    """该服务的业务错误以 status=failed 或 error 字段返回，MCP 层 isError 不一定置位。"""
    if getattr(result, "is_error", False):
        return True
    if isinstance(payload, dict):
        return bool(payload.get("error")) or payload.get("status") == "failed"
    if isinstance(payload, str):
        return payload.startswith(("错误:", "失败:"))
    return False


def parse_arguments(text: str) -> dict:
    """先解析参数再执行工具，避免把语法错误拖到会话内部变成无信息量的异常组。"""
    value = json.loads(text) if text else {}
    if not isinstance(value, dict):
        raise ValueError("--arguments 必须是 JSON 对象")
    return value


def build_registry() -> MCPServer:
    """在进程内注册与 MCP server 完全相同的工具表，用于参数校验与 schema 输出。"""
    registry = MCPServer("nacos-mcp")
    for spec in nacos_client.TOOL_SPECS:
        registry.add_tool(nacos_client.tool_callable(spec), name=spec.name)
    return registry


def describe_exception(exc: BaseException) -> str:
    """任何异常都取叶子异常，避免 ExceptionGroup 把真实原因藏起来。"""
    groups = getattr(exc, "exceptions", None)
    while groups:
        exc = groups[0]
        groups = getattr(exc, "exceptions", None)
    return f"{type(exc).__name__}: {exc}"


async def run(args: argparse.Namespace) -> int:
    force_utf8_stdio()
    credentials = load_credentials(Path(args.credentials).expanduser())
    apply_env_overrides(credentials)
    nacos_client.configure(
        aliyun_mse_access_key_id=configured(credentials.get("aliyun_mse_access_key_id")),
        aliyun_mse_access_key_secret=configured(credentials.get("aliyun_mse_access_key_secret")),
        log_dir=args.log_dir,
    )
    registry = build_registry()
    if audit is not None:
        # client 调用审计：与 MCP server 共用同一份工具表，只标记来源为 client。
        audit.instrument(registry, "nacos-mcp", source="client")

    if args.list_tools:
        tools = await registry.list_tools()
        print(json.dumps({"tools": [{
            "name": tool.name,
            "description": tool.description,
            "input_schema": tool.input_schema,
        } for tool in tools]}, ensure_ascii=False))
        return 0
    if not args.tool:
        raise ValueError("必须指定 --tool，或使用 --list-tools")
    if args.tool not in nacos_client.TOOLS_BY_NAME:
        available = ", ".join(nacos_client.TOOLS_BY_NAME)
        raise ValueError(f"未知工具: {args.tool}；可选: {available}")
    # SDK 会静默丢弃未知参数，拼写错误会退化成全量查询，必须在调用前拒绝。
    nacos_client.validate_arguments(nacos_client.TOOLS_BY_NAME[args.tool], args.arguments)

    result = await registry.call_tool(args.tool, args.arguments)
    payload = result_json(result)
    print(json.dumps(payload, ensure_ascii=False, default=str))
    return EXIT_TOOL_ERROR if is_error(result, payload) else 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Call nacos-mcp through nacos_client")
    parser.add_argument("--credentials", default=str(CREDENTIALS))
    parser.add_argument("--tool")
    parser.add_argument("--arguments", default="{}", help="JSON object")
    parser.add_argument("--list-tools", action="store_true")
    parser.add_argument("--log-dir", default=str(Path(tempfile.gettempdir()) / "nacos-mcp-skill-logs"))
    args = parser.parse_args()
    try:
        args.arguments = parse_arguments(args.arguments)
        code = asyncio.run(run(args))
    except Exception as exc:  # noqa: BLE001 - 统一转成结构化错误，避免堆栈刷屏和凭据外泄
        print(json.dumps({"error": describe_exception(exc), "client_error": True}, ensure_ascii=False))
        sys.exit(EXIT_CLIENT_ERROR)
    sys.exit(code)


if __name__ == "__main__":
    main()