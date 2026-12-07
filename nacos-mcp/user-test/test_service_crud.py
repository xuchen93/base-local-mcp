#!/usr/bin/env python3
"""通过 stdio MCP 协议验证服务配置工具，测试数据会自动清理。"""

import asyncio
import json
import os
import sys
from datetime import datetime

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


SERVER = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "nacos_mcp_server.py"))


def result_payload(result) -> dict:
    text = "\n".join(item.text for item in result.content if hasattr(item, "text"))
    return json.loads(text)


def summary(result: dict) -> dict:
    fields = (
        "status",
        "action",
        "env",
        "service",
        "config_format",
        "version",
        "total_count",
        "error_type",
        "message",
    )
    value = {key: result[key] for key in fields if key in result}
    if "content" in result:
        value["content_length"] = len(result["content"])
    if "configs" in result:
        value["config_count"] = len(result["configs"])
        value["config_fields"] = sorted(result["configs"][0]) if result["configs"] else []
    return value


async def call(session: ClientSession, tool: str, arguments: dict) -> dict:
    return result_payload(await session.call_tool(tool, arguments))


async def main() -> None:
    env = sys.argv[1] if len(sys.argv) > 1 else "dev"
    suffix = datetime.now().strftime("%Y%m%d%H%M%S%f")
    service = f"codex-nacos-service-api-{suffix}.yaml"
    created = False
    latest_version = ""
    params = StdioServerParameters(
        command=sys.executable,
        args=[SERVER, "--log-dir", "/tmp/codex-nacos-service-api-logs"],
    )

    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            print(json.dumps({"tools": [tool.name for tool in tools.tools]}, ensure_ascii=False))

            try:
                listed = await call(session, "nacos_list_service_configs", {"env": env, "service": "cdr"})
                print(json.dumps({"list": summary(listed)}, ensure_ascii=False))

                created_result = await call(
                    session,
                    "nacos_create_service_config",
                    {"env": env, "service": service, "content": "verification:\n  revision: 1\n"},
                )
                print(json.dumps({"create": summary(created_result)}, ensure_ascii=False))
                if created_result.get("status") != "success":
                    raise RuntimeError(f"Create failed: {created_result}")
                created = True
                latest_version = created_result["version"]

                read_result = await call(
                    session,
                    "nacos_get_service_config",
                    {"env": env, "service": service},
                )
                print(json.dumps({"read": summary(read_result)}, ensure_ascii=False))
                if "revision: 1" not in read_result.get("content", ""):
                    raise RuntimeError(f"Read verification failed: {read_result}")

                updated_result = await call(
                    session,
                    "nacos_update_service_config",
                    {
                        "env": env,
                        "service": service,
                        "content": "verification:\n  revision: 2\n",
                        "expected_version": latest_version,
                    },
                )
                print(json.dumps({"update": summary(updated_result)}, ensure_ascii=False))
                if updated_result.get("status") != "success":
                    raise RuntimeError(f"Update failed: {updated_result}")
                latest_version = updated_result["version"]

                read_updated = await call(
                    session,
                    "nacos_get_service_config",
                    {"env": env, "service": service},
                )
                print(json.dumps({"read_updated": summary(read_updated)}, ensure_ascii=False))
                if "revision: 2" not in read_updated.get("content", ""):
                    raise RuntimeError(f"Update verification failed: {read_updated}")
            finally:
                if created:
                    deleted = await call(
                        session,
                        "nacos_delete_service_config",
                        {
                            "env": env,
                            "service": service,
                            "expected_version": latest_version,
                        },
                    )
                    print(json.dumps({"delete": summary(deleted)}, ensure_ascii=False))
                    if deleted.get("status") != "success":
                        raise RuntimeError(f"Delete failed: {deleted}")

            after_delete = await call(
                session,
                "nacos_list_service_configs",
                {"env": env, "service": service},
            )
            print(json.dumps({"after_delete": summary(after_delete)}, ensure_ascii=False))
            if after_delete.get("total_count") != 0:
                raise RuntimeError(f"Delete verification failed: {after_delete}")


if __name__ == "__main__":
    asyncio.run(main())
