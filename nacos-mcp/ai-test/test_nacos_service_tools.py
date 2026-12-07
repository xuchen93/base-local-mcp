import asyncio
import io
import json
import os
import sys
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse


sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import nacos_client as nacos_module
import nacos_mcp_server as server_module


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        if isinstance(self.payload, bytes):
            return self.payload
        return json.dumps(self.payload).encode("utf-8")


class FakeHTTP:
    def __init__(self):
        self.requests = []
        self.responses = []

    def queue(self, payload):
        self.responses.append(payload)

    def __call__(self, req, timeout):
        parsed = urlparse(req.full_url)
        self.requests.append(
            {
                "method": req.get_method(),
                "path": parsed.path,
                "query": parse_qs(parsed.query, keep_blank_values=True),
                "body": parse_qs(req.data.decode("utf-8"), keep_blank_values=True) if req.data else {},
            }
        )
        payload = self.responses.pop(0)
        if isinstance(payload, Exception):
            raise payload
        return FakeResponse(payload)


def make_http_client(http):
    environments = {
        env: nacos_module.NacosEnvironment(env, "http://nacos.example/nacos", "user", "pass")
        for env in ("dev", "test")
    }
    return nacos_module.NacosClient(environments, urlopen=http)


def not_found():
    return HTTPError("http://nacos.example", 404, "Not Found", {}, io.BytesIO(b"config data not exist"))


def run(coro):
    return asyncio.run(coro)


def config_item(data_id="crm-cdr.properties", content="old=true", group="DEFAULT_GROUP", tenant="dev"):
    config_type = data_id.rsplit(".", 1)[-1] if "." in data_id else "text"
    if config_type == "yml":
        config_type = "yaml"
    return {
        "dataId": data_id,
        "group": group,
        "tenant": tenant,
        "type": config_type,
        "content": content,
    }


def test_service_tools_are_registered():
    tools = run(server_module.mcp.list_tools())
    assert {tool.name for tool in tools} == {
        "nacos_query_variables",
        "nacos_list_service_configs",
        "nacos_get_service_config",
        "nacos_create_service_config",
        "nacos_update_service_config",
        "nacos_delete_service_config",
    }


def test_list_uses_env_namespace_and_does_not_return_raw_content(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(nacos_module.nacos_list_service_configs(env="dev"))

    assert result["status"] == "success"
    assert result["env"] == "dev"
    assert result["configs"][0]["service"] == "crm-cdr"
    assert set(result["configs"][0]) == {"service", "config_ref", "config_format", "version"}
    assert "old=true" not in json.dumps(result)
    assert http.requests[1]["query"]["tenant"] == ["dev"]


def test_get_resolves_unique_crm_alias_in_real_namespace(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    http.queue(b"old=true")
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(nacos_module.nacos_get_service_config(env="dev", service="cdr"))

    assert result["status"] == "success"
    assert result["service"] == "crm-cdr"
    assert result["content"] == "old=true"
    assert result["version"].startswith("sha256:")
    assert http.requests[2]["query"]["group"] == ["DEFAULT_GROUP"]
    assert http.requests[2]["query"]["tenant"] == ["dev"]


def test_get_rejects_ambiguous_service_without_reading_content(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue(
        {
            "totalCount": 2,
            "pageItems": [
                config_item("app.yaml", "a: 1"),
                config_item("app.json", '{"a": 1}'),
            ],
        }
    )
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(nacos_module.nacos_get_service_config(env="dev", service="app"))

    assert result["status"] == "failed"
    assert result["error_type"] == "ambiguous"
    assert len(result["candidates"]) == 2
    assert len(http.requests) == 2

    http.queue(
        {
            "totalCount": 2,
            "pageItems": [
                config_item("app.yaml", "a: 1"),
                config_item("app.json", '{"a": 1}'),
            ],
        }
    )
    http.queue(b"a: 1")
    selected = run(
        nacos_module.nacos_get_service_config(
            env="dev",
            config_ref=result["candidates"][0]["config_ref"],
        )
    )
    assert selected["status"] == "success"
    assert selected["config_format"] == "json" or selected["config_format"] == "yaml"


def test_create_rejects_existing_logical_service(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(
        nacos_module.nacos_create_service_config(
            env="dev",
            service="cdr",
            config_format="properties",
            content="new=true",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "already_exists"
    assert len(http.requests) == 2


def test_create_writes_default_group_and_verifies_content(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 0, "pageItems": []})
    http.queue(b"true")
    http.queue(b"enabled: true")
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(
        nacos_module.nacos_create_service_config(
            env="dev",
            service="sample",
            config_format="yaml",
            content="enabled: true",
        )
    )

    assert result["status"] == "success"
    assert result["action"] == "created"
    assert result["service"] == "sample"
    publish = http.requests[2]
    assert publish["body"]["dataId"] == ["sample.yaml"]
    assert publish["body"]["group"] == ["DEFAULT_GROUP"]
    assert publish["body"]["tenant"] == ["dev"]


def test_update_checks_version_and_allows_empty_properties(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    http.queue(b"old=true")
    http.queue(b"true")
    http.queue(b"")
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))
    version = nacos_module._content_version("old=true")

    result = run(
        nacos_module.nacos_update_service_config(
            env="dev",
            service="cdr",
            content="",
            expected_version=version,
        )
    )

    assert result["status"] == "success"
    assert result["action"] == "updated"
    assert http.requests[3]["body"]["content"] == [""]
    assert http.requests[3]["body"]["casMd5"] == [nacos_module._content_md5("old=true")]


def test_update_rejects_stale_version_before_write(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    http.queue(b"old=true")
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(
        nacos_module.nacos_update_service_config(
            env="dev",
            service="cdr",
            content="new=true",
            expected_version="sha256:stale",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "conflict"
    assert len(http.requests) == 3


def test_delete_waits_until_config_is_not_found(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    http.queue({"totalCount": 1, "pageItems": [config_item()]})
    http.queue(b"old=true")
    http.queue(b"true")
    http.queue(not_found())
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(nacos_module.nacos_delete_service_config(env="dev", service="cdr"))

    assert result == {"status": "success", "action": "deleted", "env": "dev", "service": "crm-cdr"}
    assert http.requests[3]["method"] == "DELETE"


def test_list_reads_all_backend_pages_before_filtering(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token", "tokenTtl": 18000})
    first_page = [config_item(f"service-{index}.yaml", f"index: {index}") for index in range(500)]
    http.queue({"totalCount": 501, "pageItems": first_page})
    http.queue({"totalCount": 501, "pageItems": [config_item("target.yaml", "found: true")]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_http_client(http))

    result = run(nacos_module.nacos_list_service_configs(env="dev", service="target"))

    assert result["status"] == "success"
    assert result["total_count"] == 1
    assert result["configs"][0]["service"] == "target"
    assert [request["query"].get("pageNo") for request in http.requests[1:]] == [["1"], ["2"]]


class FakeTeaBody:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)

    def to_map(self):
        return dict(self.__dict__)


class FakeTeaResponse:
    def __init__(self, body):
        self.body = body


class StatefulMseSdk:
    def __init__(self):
        self.item = None
        self.requests = []

    def list_nacos_configs(self, request):
        self.requests.append(("list", request))
        result = [self.item.copy()] if self.item else []
        return FakeTeaResponse(FakeTeaBody(code=200, success=True, total_count=len(result), result=result))

    def get_nacos_config(self, request):
        self.requests.append(("get", request))
        if not self.item:
            return FakeTeaResponse(FakeTeaBody(code=404, success=False, message="config data not exist"))
        return FakeTeaResponse(FakeTeaBody(code=200, success=True, content=self.item["content"]))

    def create_nacos_config(self, request):
        self.requests.append(("create", request))
        self.item = {
            "dataId": request.data_id,
            "group": request.group,
            "namespaceId": request.namespace_id,
            "type": request.type,
            "content": request.content,
        }
        return FakeTeaResponse(FakeTeaBody(code=200, success=True))

    def update_nacos_config(self, request):
        self.requests.append(("update", request))
        self.item["content"] = request.content
        return FakeTeaResponse(FakeTeaBody(code=200, success=True))

    def delete_nacos_config(self, request):
        self.requests.append(("delete", request))
        self.item = None
        return FakeTeaResponse(FakeTeaBody(code=200, success=True))


def test_mse_environments_support_same_service_crud_tools(monkeypatch):
    sdk = StatefulMseSdk()
    mse_client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-test",
        instance_id="mse-test",
        sdk_client=sdk,
    )
    monkeypatch.setattr(nacos_module, "mse_nacos_client", mse_client)

    created = run(
        nacos_module.nacos_create_service_config(
            env="beta", service="sample", config_format="yaml", content="revision: 1"
        )
    )
    read = run(nacos_module.nacos_get_service_config(env="beta", service="sample"))
    updated = run(
        nacos_module.nacos_update_service_config(
            env="beta", service="sample", content="revision: 2", expected_version=read["version"]
        )
    )
    deleted = run(
        nacos_module.nacos_delete_service_config(
            env="beta", service="sample", expected_version=updated["version"]
        )
    )

    assert [created["status"], read["status"], updated["status"], deleted["status"]] == [
        "success",
        "success",
        "success",
        "success",
    ]
    create_request = next(request for action, request in sdk.requests if action == "create")
    update_request = next(request for action, request in sdk.requests if action == "update")
    assert create_request.namespace_id == "beta"
    assert create_request.group == "DEFAULT_GROUP"
    assert update_request.md_5 == nacos_module._content_md5("revision: 1")


def test_prod_service_lookup_lists_the_configured_group(monkeypatch):
    class RecordingMseClient:
        def __init__(self):
            self.calls = []

        def list_configs(self, **kwargs):
            self.calls.append(kwargs)
            return {"status": "success", "total_count": 1, "result": [{
                "dataId": "crm-customer.properties",
                "group": "DEFAULT_GROUP",
                "namespaceId": "prod",
            }]}

    client = RecordingMseClient()
    monkeypatch.setattr(nacos_module, "mse_nacos_client", client)
    policy = nacos_module.ENVIRONMENT_POLICIES["prod"]

    result = nacos_module._list_config_page(policy, 1, 500)

    assert result["total_count"] == 1
    assert client.calls == [{
        "namespace_id": "prod",
        "group": "DEFAULT_GROUP",
        "data_id": "",
        "page_no": 1,
        "page_size": 500,
        "instance_id": nacos_module.DEFAULT_ALIYUN_MSE_PROD_INSTANCE_ID,
    }]
