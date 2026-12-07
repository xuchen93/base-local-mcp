"""阿里云 MSE 分支的执行细节审计。

beta/prod 的 Nacos 走阿里云 SDK，不经过 NacosClient._request；这里确认 SDK 调用同样
产生执行细节，且配置正文不进审计。使用假 SDK，不访问阿里云。
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server import MCPServer

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "nacos-mcp"))

import nacos_client as nacos  # noqa: E402
from common import audit  # noqa: E402
from common.audit.config import AuditConfig  # noqa: E402


class RecordingStore:
    enabled = True

    def __init__(self):
        self.rows = []
        self.config = AuditConfig(
            enabled=True, host="127.0.0.1", port=5432, dbname="audit", user="audit",
            password="", connect_timeout=1, default_env="local", max_details_per_call=200,
        )

    def enqueue(self, table, row):
        self.rows.append((table, row))

    def flush(self, timeout=3.0):
        pass


class FakeBody:
    def __init__(self, success=True):
        self.success = success

    def to_map(self):
        return {"Code": "200" if self.success else "500", "Success": self.success, "Message": "ok"}


class FakeMseSdk:
    endpoint = "mse.cn-hangzhou.aliyuncs.com"

    def __init__(self, success=True):
        self.success = success
        self.requests = []

    def _call(self, action, request):
        self.requests.append((action, request))
        return SimpleNamespace(status_code=200, body=FakeBody(self.success))

    def create_nacos_config(self, request):
        return self._call("CreateNacosConfig", request)

    def get_nacos_config(self, request):
        return self._call("GetNacosConfig", request)


@pytest.fixture
def store():
    recorder = RecordingStore()
    audit.set_store(recorder)
    try:
        yield recorder
    finally:
        audit.set_store(None)


def _call_tool(tool) -> None:
    server = MCPServer("nacos-mcp")
    server.add_tool(tool, name="tool")
    audit.instrument(server, "nacos-mcp", source="client")
    asyncio.run(server.call_tool("tool", {}))


def _details(store):
    return [row for table, row in store.rows if table == "log_local_exec_detail"]


@pytest.mark.skipif(nacos.mse_models is None, reason="需要阿里云 MSE SDK")
def test_mse_create_config_records_action_and_locator_without_content(store):
    sdk = FakeMseSdk()
    client = nacos.AliyunMseNacosClient("ak", "sk", "cn-hangzhou", "inst-prod", sdk_client=sdk)
    content = "spring:\n  datasource:\n    password: S3cret\n"

    async def tool():
        result = client.create_config("demo-gateway.yml", "DEFAULT_GROUP", content, "prod", "yaml")
        return {"status": result["status"]}

    _call_tool(tool)

    detail = _details(store)[0]
    assert detail["action_type"] == "http"
    assert detail["action_name"] == "POST CreateNacosConfig"
    assert detail["target"] == "https://mse.cn-hangzhou.aliyuncs.com"
    assert detail["http_status"] == 200
    assert detail["response_status"] == "ok"
    assert detail["request_summary"] == {
        "instance_id": "inst-prod", "namespace_id": "prod",
        "data_id": "demo-gateway.yml", "group": "DEFAULT_GROUP", "content_length": len(content),
    }
    # 审计记录里不能出现配置正文或其中的密码。
    assert "S3cret" not in json.dumps(detail, ensure_ascii=False, default=str)
    assert "datasource" not in json.dumps(detail, ensure_ascii=False, default=str)
    # SDK 收到的请求仍带完整正文：审计不改变业务调用。
    assert sdk.requests[0][1].content.startswith("spring:")


@pytest.mark.skipif(nacos.mse_models is None, reason="需要阿里云 MSE SDK")
def test_mse_business_failure_marks_detail_failed(store):
    sdk = FakeMseSdk(success=False)
    client = nacos.AliyunMseNacosClient("ak", "sk", "cn-hangzhou", "inst-prod", sdk_client=sdk)

    async def tool():
        return {"status": client.get_config("demo-gateway.yml", "DEFAULT_GROUP", "prod")["status"]}

    _call_tool(tool)

    detail = _details(store)[0]
    assert detail["action_name"] == "POST GetNacosConfig"
    assert detail["response_status"] == "failed"
