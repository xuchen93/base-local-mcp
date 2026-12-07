import asyncio
import json
import os
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest


sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import nacos_mcp_server as nacos_module


class FakeResponse:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status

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

    def queue(self, payload, status=200):
        self.responses.append(FakeResponse(payload, status=status))

    def __call__(self, req, timeout):
        body = req.data.decode("utf-8") if req.data else ""
        parsed = urlparse(req.full_url)
        self.requests.append(
            {
                "method": req.get_method(),
                "path": parsed.path,
                "query": parse_qs(parsed.query),
                "body": parse_qs(body),
                "headers": dict(req.headers),
                "timeout": timeout,
            }
        )
        if not self.responses:
            raise AssertionError(f"Unexpected request: {req.get_method()} {req.full_url}")
        return self.responses.pop(0)


def make_client(http):
    envs = {
        "dev": nacos_module.NacosEnvironment(
            name="dev",
            base_url="http://nacos-dev.example/nacos/",
            username="dev-user",
            password="dev-pass",
        ),
        "test": nacos_module.NacosEnvironment(
            name="test",
            base_url="http://nacos-test.example/nacos/",
            username="test-user",
            password="test-pass",
        ),
    }
    return nacos_module.NacosClient(envs, urlopen=http)


class FakeTeaBody:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)

    def to_map(self):
        return dict(self.__dict__)


class FakeTeaResponse:
    def __init__(self, body):
        self.body = body


class FakeMseSdkClient:
    def __init__(self):
        self.get_requests = []
        self.list_requests = []
        self.cluster_requests = []

    def get_nacos_config(self, request):
        self.get_requests.append(request)
        content = f"content for {request.data_id}"
        return FakeTeaResponse(
            FakeTeaBody(
                code=200,
                success=True,
                message="success",
                content=content,
            )
        )

    def list_nacos_configs(self, request):
        self.list_requests.append(request)
        return FakeTeaResponse(
            FakeTeaBody(
                code=200,
                success=True,
                message="success",
                total_count=1,
                page_number=1,
                page_size=20,
                result=[
                    {"dataId": "crm-op-api.properties", "group": "DEFAULT_GROUP", "namespaceId": "beta"},
                    {"dataId": "other.yaml", "group": "DEFAULT_GROUP", "namespaceId": ""},
                ],
            )
        )

    def list_clusters(self, request):
        self.cluster_requests.append(request)
        return FakeTeaResponse(
            FakeTeaBody(
                success=True,
                total_count=1,
                data=[{"clusterId": "mse-cn-test", "clusterAliasName": "mes-nacos"}],
            )
        )


class FakeMseSdkClientWithoutContent(FakeMseSdkClient):
    def get_nacos_config(self, request):
        self.get_requests.append(request)
        return FakeTeaResponse(
            FakeTeaBody(
                code=200,
                success=True,
                message="OK",
            )
        )


class FakeMseSdkClientWithNestedContent(FakeMseSdkClient):
    def get_nacos_config(self, request):
        self.get_requests.append(request)
        return FakeTeaResponse(
            FakeTeaBody(
                code=200,
                success=True,
                message="OK",
                data=FakeTeaBody(content=f"nested content for {request.data_id}"),
            )
        )


def test_client_logs_in_and_gets_config_with_v1_names():
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue(b"server:\n  port: 8080")
    client = make_client(http)

    result = client.get_config("dev", data_id="app.yaml", group="DEFAULT_GROUP", namespace_id="public")

    assert result["status"] == "success"
    assert result["data"] == "server:\n  port: 8080"
    assert [request["path"] for request in http.requests] == [
        "/nacos/v1/auth/login",
        "/nacos/v1/cs/configs",
    ]
    assert http.requests[0]["body"] == {"username": ["dev-user"], "password": ["dev-pass"]}
    assert http.requests[1]["query"]["accessToken"] == ["token-1"]
    assert http.requests[1]["query"]["dataId"] == ["app.yaml"]
    assert http.requests[1]["query"]["group"] == ["DEFAULT_GROUP"]
    assert http.requests[1]["query"]["tenant"] == ["public"]


def test_mse_client_gets_config_with_sdk_request_fields():
    sdk_client = FakeMseSdkClient()
    client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-hangzhou",
        instance_id="mse-cn-test",
        sdk_client=sdk_client,
    )

    result = client.get_config(data_id="app.yaml", group="DEFAULT_GROUP", namespace_id="public")

    assert result["status"] == "success"
    assert result["data"] == "content for app.yaml"
    request = sdk_client.get_requests[0]
    assert request.instance_id == "mse-cn-test"
    assert request.data_id == "app.yaml"
    assert request.group == "DEFAULT_GROUP"
    assert request.namespace_id == "public"


def test_mse_client_reports_success_without_config_content():
    sdk_client = FakeMseSdkClientWithoutContent()
    client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-hangzhou",
        instance_id="mse-cn-test",
        sdk_client=sdk_client,
    )

    result = client.get_config(data_id="app.yaml", group="DEFAULT_GROUP", namespace_id="public")

    assert result["status"] == "success"
    assert result["content_available"] is False
    assert result["content_read_status"] == "missing_content"
    assert "does not include config content" in result["content_read_message"]


def test_mse_client_lists_configs_with_sdk_request_fields():
    sdk_client = FakeMseSdkClient()
    client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-hangzhou",
        instance_id="mse-cn-test",
        sdk_client=sdk_client,
    )

    result = client.list_configs(
        namespace_id="public",
        group="DEFAULT_GROUP",
        data_id="app",
        page_no=1,
        page_size=20,
    )

    assert result["status"] == "success"
    assert result["total_count"] == 1
    request = sdk_client.list_requests[0]
    assert request.instance_id == "mse-cn-test"
    assert request.namespace_id == "public"
    assert request.group == "DEFAULT_GROUP"
    assert request.data_id == "app"
    assert request.page_num == 1
    assert request.page_size == 20


def test_mse_get_config_tool_returns_failed_when_not_configured(monkeypatch):
    monkeypatch.setattr(nacos_module, "mse_nacos_client", None)

    result = asyncio.run(
        nacos_module.aliyun_mse_get_config(
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="public",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "runtime"
    assert "not initialized" in result["message"]


def test_mse_get_config_tool_uses_configured_client(monkeypatch):
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.aliyun_mse_get_config(
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="public",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "aliyun-mse"
    assert result["data"] == "content for app.yaml"


def test_mse_list_configs_tool_uses_configured_client(monkeypatch):
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.aliyun_mse_list_configs(
            namespace_id="beta",
            group="DEFAULT_GROUP",
            data_id="crm",
            page_no=2,
            page_size=30,
            instance_id="mse-cn-override",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "aliyun-mse"
    assert result["total_count"] == 1
    request = sdk_client.list_requests[0]
    assert request.namespace_id == "beta"
    assert request.group == "DEFAULT_GROUP"
    assert request.data_id == "crm"
    assert request.page_num == 2
    assert request.page_size == 30
    assert request.instance_id == "mse-cn-override"


def test_mse_list_configs_tool_returns_failed_when_not_configured(monkeypatch):
    monkeypatch.setattr(nacos_module, "mse_nacos_client", None)

    result = asyncio.run(
        nacos_module.aliyun_mse_list_configs(
            namespace_id="beta",
            group="DEFAULT_GROUP",
            data_id="crm",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "runtime"
    assert "not initialized" in result["message"]


def test_mse_client_allows_per_call_instance_id_when_default_is_empty():
    sdk_client = FakeMseSdkClient()
    client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-hangzhou",
        instance_id="",
        sdk_client=sdk_client,
    )

    result = client.get_config(
        data_id="app.yaml",
        group="DEFAULT_GROUP",
        namespace_id="public",
        instance_id="mse-cn-test",
    )

    assert result["status"] == "success"
    assert sdk_client.get_requests[0].instance_id == "mse-cn-test"


def test_mse_client_lists_clusters_for_instance_discovery():
    sdk_client = FakeMseSdkClient()
    client = nacos_module.AliyunMseNacosClient(
        access_key_id="ak",
        access_key_secret="secret",
        region_id="cn-hangzhou",
        instance_id="",
        sdk_client=sdk_client,
    )

    result = client.list_clusters(page_no=1, page_size=20)

    assert result["status"] == "success"
    assert result["total_count"] == 1
    assert sdk_client.cluster_requests[0].region_id == "cn-hangzhou"
    assert sdk_client.cluster_requests[0].page_num == 1


def test_mse_list_clusters_tool_uses_configured_client(monkeypatch):
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(nacos_module.aliyun_mse_list_clusters(page_no=1, page_size=20))

    assert result["status"] == "success"
    assert result["env"] == "aliyun-mse"
    assert result["total_count"] == 1


def test_mse_list_clusters_tool_returns_failed_when_not_configured(monkeypatch):
    monkeypatch.setattr(nacos_module, "mse_nacos_client", None)

    result = asyncio.run(nacos_module.aliyun_mse_list_clusters(page_no=1, page_size=20))

    assert result["status"] == "failed"
    assert result["error_type"] == "runtime"
    assert "not initialized" in result["message"]


def test_nacos_get_config_routes_beta_to_aliyun_mse(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_get_config(
            env="beta",
            data_id="cdr.properties",
            group="DEFAULT_GROUP",
            namespace_id="",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "beta"
    assert result["backend"] == "aliyun-mse"
    assert result["data"] == "content for cdr.properties"
    assert http.requests == []
    assert sdk_client.get_requests[0].data_id == "cdr.properties"


def test_nacos_get_config_routes_prod_to_aliyun_mse(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_get_config(
            env="prod",
            data_id="cdr.properties",
            group="DEFAULT_GROUP",
            namespace_id="",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "prod"
    assert result["backend"] == "aliyun-mse"
    assert result["data"] == "content for cdr.properties"
    assert http.requests == []
    assert sdk_client.get_requests[0].data_id == "cdr.properties"
    assert sdk_client.get_requests[0].namespace_id == "prod"
    assert sdk_client.get_requests[0].group == "DEFAULT_GROUP"


def test_nacos_list_configs_routes_beta_to_aliyun_mse(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_list_configs(
            env="beta",
            namespace_id="",
            group="DEFAULT_GROUP",
            data_id="cdr",
            page_no=2,
            page_size=50,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "beta"
    assert result["backend"] == "aliyun-mse"
    assert http.requests == []
    request = sdk_client.list_requests[0]
    assert request.data_id == "crm-cdr.properties"
    assert request.namespace_id == "beta"
    assert request.group == "DEFAULT_GROUP"
    assert request.page_num == 2
    assert request.page_size == 50


def test_nacos_search_config_routes_prod_keyword_to_mse_and_reads_matches(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="prod",
            keyword="cdr",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "prod"
    assert result["backend"] == "aliyun-mse"
    assert result["namespace_id"] == "prod"
    assert result["group"] == "DEFAULT_GROUP"
    assert result["matches"][0]["data_id"] == "crm-cdr.properties"
    assert result["matches"][0]["content"] == "content for crm-cdr.properties"
    assert http.requests == []
    assert sdk_client.list_requests == []
    assert sdk_client.get_requests[0].data_id == "crm-cdr.properties"
    assert sdk_client.get_requests[0].namespace_id == "prod"


def test_nacos_search_config_marks_mse_direct_mapping_without_content(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClientWithoutContent()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="prod",
            keyword="cdr",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["backend"] == "aliyun-mse"
    assert result["matches"][0]["data_id"] == "crm-cdr.properties"
    assert result["matches"][0]["content"] == ""
    assert result["matches"][0]["content_available"] is False
    assert result["matches"][0]["content_read_status"] == "missing_content"
    assert result["matches"][0]["content_read_message"]
    assert sdk_client.list_requests == []
    assert sdk_client.get_requests[0].data_id == "crm-cdr.properties"


def test_nacos_search_config_reads_nested_mse_config_content(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClientWithNestedContent()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="prod",
            keyword="cdr",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["matches"][0]["data_id"] == "crm-cdr.properties"
    assert result["matches"][0]["content"] == "nested content for crm-cdr.properties"
    assert result["matches"][0]["content_available"] is True
    assert result["matches"][0]["content_read_status"] == "content"
    assert sdk_client.list_requests == []
    assert sdk_client.get_requests[0].data_id == "crm-cdr.properties"


def test_nacos_publish_config_rejects_beta_because_mse_is_read_only(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_publish_config(
            env="beta",
            data_id="route.json",
            group="DEFAULT_GROUP",
            content="{}",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "readonly"
    assert "beta" in result["message"]
    assert http.requests == []


def test_nacos_env_status_includes_beta_and_prod_as_aliyun_mse_backend(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(nacos_module.nacos_env_status())

    by_env = {item["env"]: item for item in result}
    assert sorted(by_env) == ["beta", "dev", "prod", "test"]
    assert by_env["beta"]["backend"] == "aliyun-mse"
    assert by_env["prod"]["backend"] == "aliyun-mse"
    assert by_env["beta"]["region_id"] == "cn-hangzhou"
    assert by_env["prod"]["region_id"] == "cn-hangzhou"
    assert by_env["dev"]["backend"] == "nacos-http"


def test_nacos_search_config_routes_beta_keyword_to_mse_and_reads_matches(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="beta",
            keyword="op-api",
            include_content=True,
            page_size=100,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "beta"
    assert result["backend"] == "aliyun-mse"
    assert result["keyword"] == "op-api"
    assert result["total_count"] == 1
    assert result["namespace_id"] == "beta"
    assert result["group"] == "DEFAULT_GROUP"
    assert result["matches"][0]["data_id"] == "crm-op-api.properties"
    assert result["matches"][0]["content"] == "content for crm-op-api.properties"
    assert http.requests == []
    assert sdk_client.list_requests == []
    assert sdk_client.get_requests[0].data_id == "crm-op-api.properties"
    assert sdk_client.get_requests[0].namespace_id == "beta"
    assert sdk_client.get_requests[0].group == "DEFAULT_GROUP"


def test_nacos_search_config_maps_other_beta_services_to_crm_properties(monkeypatch):
    http = FakeHTTP()
    sdk_client = FakeMseSdkClient()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))
    monkeypatch.setattr(
        nacos_module,
        "mse_nacos_client",
        nacos_module.AliyunMseNacosClient(
            access_key_id="ak",
            access_key_secret="secret",
            region_id="cn-hangzhou",
            instance_id="mse-cn-test",
            sdk_client=sdk_client,
        ),
    )

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="beta",
            keyword="order-api",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["matches"][0]["data_id"] == "crm-order-api.properties"
    assert result["matches"][0]["content"] == "content for crm-order-api.properties"
    assert sdk_client.list_requests == []
    assert sdk_client.get_requests[0].data_id == "crm-order-api.properties"


def test_nacos_search_config_uses_local_nacos_for_test_without_extra_env_checks(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "test-user"})
    http.queue(
        {
            "totalCount": 1,
            "pageItems": [{"dataId": "op-api.yaml", "group": "DEFAULT_GROUP", "tenant": "test"}],
        }
    )
    http.queue(b"local op-api content")
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="test",
            keyword="op-api",
            group="DEFAULT_GROUP",
            namespace_id="test",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "test"
    assert result["backend"] == "nacos-http"
    assert result["matches"][0]["data_id"] == "op-api.yaml"
    assert result["matches"][0]["content"] == "local op-api content"
    assert [request["path"] for request in http.requests] == [
        "/nacos/v1/auth/login",
        "/nacos/v1/cs/configs",
        "/nacos/v1/cs/configs",
    ]


def test_nacos_search_config_falls_back_to_resolved_crm_data_id_for_local_nacos(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 0, "pageItems": []})
    http.queue(b"callback.is-last-outbound-call.tenant-ids=1001,1002")
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="dev",
            keyword="cdr",
            group="DEFAULT_GROUP",
            namespace_id="dev",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "dev"
    assert result["backend"] == "nacos-http"
    assert result["matches"][0]["data_id"] == "crm-cdr.properties"
    assert result["matches"][0]["namespace_id"] == "dev"
    assert result["matches"][0]["content"] == "callback.is-last-outbound-call.tenant-ids=1001,1002"
    assert http.requests[1]["query"]["search"] == ["blur"]
    assert http.requests[1]["query"]["dataId"] == ["*cdr*"]
    assert http.requests[2]["query"]["dataId"] == ["crm-cdr.properties"]


def test_nacos_list_configs_falls_back_to_blur_when_accurate_misses(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 0, "pageItems": []})
    http.queue(
        {
            "totalCount": 1,
            "pageItems": [{"dataId": "demo-proxy.yaml", "group": "DEFAULT_GROUP", "tenant": "dev"}],
        }
    )
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_list_configs(
            env="dev",
            namespace_id="dev",
            group="DEFAULT_GROUP",
            data_id="demo",
        )
    )

    assert result["status"] == "success"
    assert http.requests[1]["query"]["search"] == ["accurate"]
    assert http.requests[1]["query"]["dataId"] == ["demo"]
    assert http.requests[2]["query"]["search"] == ["blur"]
    assert http.requests[2]["query"]["dataId"] == ["*demo*"]
    assert result["data"]["match_mode"] == "blur"
    assert result["data"]["requested_data_id"] == "demo"


def test_nacos_search_config_uses_blur_for_partial_service_name(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue(
        {
            "totalCount": 1,
            "pageItems": [{"dataId": "demo-proxy.yaml", "group": "DEFAULT_GROUP", "tenant": "dev"}],
        }
    )
    http.queue(b"demo:\n  request-log: true\n")
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="dev",
            keyword="demo",
            group="DEFAULT_GROUP",
            namespace_id="dev",
            include_content=True,
        )
    )

    assert result["status"] == "success"
    assert result["name_search_mode"] == "blur"
    assert result["matches"][0]["data_id"] == "demo-proxy.yaml"
    assert http.requests[1]["query"]["search"] == ["blur"]
    assert http.requests[1]["query"]["dataId"] == ["*demo*"]


def test_nacos_search_config_scans_content_keys_when_data_id_misses(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 0, "pageItems": []})
    http.queue(
        {
            "totalCount": 1,
            "pageItems": [{"dataId": "demo-proxy.yaml", "group": "DEFAULT_GROUP", "tenant": "dev"}],
        }
    )
    http.queue(
        b"demo:\n"
        b"  tenant-info-list-json: W3si\n"
        b"  auth:\n"
        b"    appKey: fake\n"
    )
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_search_config(
            env="dev",
            keyword="demo.tenant-info-list-json",
            group="DEFAULT_GROUP",
            namespace_id="dev",
            include_content=False,
        )
    )

    assert result["status"] == "success"
    assert result["total_count"] == 1
    assert result["matches"][0]["data_id"] == "demo-proxy.yaml"
    assert result["matches"][0]["matched_in"] == "content"
    assert result["matches"][0]["matched_keys"] == ["demo.tenant-info-list-json"]
    assert "content" not in result["matches"][0]
    assert result["content_scan"] == {"scanned_configs": 1, "truncated": False}
    assert http.requests[2]["query"]["dataId"] == ["*"]
    assert http.requests[2]["query"]["search"] == ["blur"]


def test_nacos_list_namespaces_tool_uses_configured_http_client(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"code": 200, "data": [{"namespace": "dev", "namespaceShowName": "dev"}]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(nacos_module.nacos_list_namespaces(env="dev"))

    assert result["status"] == "success"
    assert result["env"] == "dev"
    assert result["backend"] == "nacos-http"
    assert result["data"][0]["namespace"] == "dev"
    assert http.requests[1]["path"] == "/nacos/v1/console/namespaces"


def test_nacos_list_namespaces_tool_rejects_mse_env_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(nacos_module.nacos_list_namespaces(env="prod"))

    assert result["status"] == "failed"
    assert result["error_type"] == "unsupported"
    assert "prod environment is backed by Alibaba Cloud MSE" in result["message"]
    assert http.requests == []


def test_nacos_list_configs_tool_uses_http_for_dev(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 1, "pageItems": [{"dataId": "app.yaml", "group": "DEFAULT_GROUP"}]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_list_configs(
            env="dev",
            namespace_id="dev",
            group="DEFAULT_GROUP",
            data_id="app",
            page_no=2,
            page_size=50,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "dev"
    assert result["backend"] == "nacos-http"
    assert result["data"]["totalCount"] == 1
    assert http.requests[1]["query"]["tenant"] == ["dev"]
    assert http.requests[1]["query"]["dataId"] == ["app"]
    assert http.requests[1]["query"]["pageNo"] == ["2"]


def test_nacos_get_config_tool_uses_http_for_test(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "test-user"})
    http.queue(b"server.port=8080")
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_get_config(
            env="test",
            data_id="app.properties",
            group="DEFAULT_GROUP",
            namespace_id="test",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "test"
    assert result["backend"] == "nacos-http"
    assert result["data"] == "server.port=8080"
    assert http.requests[1]["query"]["dataId"] == ["app.properties"]


def test_publish_config_reuses_cached_token_and_posts_content():
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"code": 0, "message": "success", "data": True})
    http.queue({"code": 0, "message": "success", "data": True})
    client = make_client(http)

    first = client.publish_config(
        "dev",
        data_id="app.yaml",
        group="DEFAULT_GROUP",
        content="a: 1",
        namespace_id="dev",
        config_type="yaml",
        description="application config",
    )
    second = client.publish_config(
        "dev",
        data_id="app.yaml",
        group="DEFAULT_GROUP",
        content="a: 2",
        namespace_id="dev",
        config_type="yaml",
    )

    assert first["data"] is True
    assert second["data"] is True
    assert [request["path"] for request in http.requests].count("/nacos/v1/auth/login") == 1
    publish_body = http.requests[1]["body"]
    assert publish_body["dataId"] == ["app.yaml"]
    assert publish_body["group"] == ["DEFAULT_GROUP"]
    assert publish_body["tenant"] == ["dev"]
    assert publish_body["type"] == ["yaml"]
    assert publish_body["content"] == ["a: 1"]


def test_nacos_delete_config_is_not_exposed_as_mcp_tool():
    module_doc = nacos_module.__doc__ or ""
    assert "nacos_delete_config" not in module_doc
    assert not hasattr(nacos_module, "nacos_delete_config")


def test_mcp_tool_returns_unknown_environment_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_get_config(
            env="missing",
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "environment"
    assert "missing" in result["message"]
    assert "dev, test, beta, prod" in result["message"]
    assert http.requests == []


def test_mcp_tool_rejects_namespace_name_as_environment_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_get_config(
            env="public",
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "environment"
    assert "public" in result["message"]
    assert "namespace_id" in result["message"]
    assert "dev, test, beta, prod" in result["message"]
    assert http.requests == []


def test_tools_use_configured_client_and_return_structured_publish_result(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-2", "tokenTtl": 18000, "username": "test-user"})
    http.queue({"code": 0, "message": "success", "data": True})
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_publish_config(
            env="test",
            data_id="route.json",
            group="DEFAULT_GROUP",
            content='{"enabled": true}',
            namespace_id="",
            config_type="json",
            description="route config",
            config_tags="gateway",
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "test"
    assert result["data"] is True
    assert http.requests[1]["body"]["configTags"] == ["gateway"]


def test_nacos_publish_config_tool_rejects_prod_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_publish_config(
            env="prod",
            data_id="route.json",
            group="DEFAULT_GROUP",
            content="{}",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "readonly"
    assert "prod environment is backed by Alibaba Cloud MSE" in result["message"]
    assert http.requests == []


def test_nacos_list_config_history_tool_uses_http_for_dev(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 1, "pageItems": [{"nid": "1001", "dataId": "app.yaml"}]})
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_list_config_history(
            env="dev",
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="dev",
            page_no=3,
            page_size=40,
        )
    )

    assert result["status"] == "success"
    assert result["env"] == "dev"
    assert result["backend"] == "nacos-http"
    assert result["data"]["totalCount"] == 1
    assert http.requests[1]["path"] == "/nacos/v1/cs/history"
    assert http.requests[1]["query"]["dataId"] == ["app.yaml"]
    assert http.requests[1]["query"]["pageNo"] == ["3"]


def test_nacos_list_config_history_tool_rejects_mse_env_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(
        nacos_module.nacos_list_config_history(
            env="beta",
            data_id="app.yaml",
            group="DEFAULT_GROUP",
            namespace_id="beta",
        )
    )

    assert result["status"] == "failed"
    assert result["error_type"] == "unsupported"
    assert "beta environment is backed by Alibaba Cloud MSE" in result["message"]
    assert http.requests == []


def test_nacos_get_config_history_tool_uses_http_for_test(monkeypatch):
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "test-user"})
    http.queue({"nid": "1001", "dataId": "app.yaml", "content": "a: 1"})
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(nacos_module.nacos_get_config_history(env="test", nid="1001"))

    assert result["status"] == "success"
    assert result["env"] == "test"
    assert result["backend"] == "nacos-http"
    assert result["data"]["nid"] == "1001"
    assert http.requests[1]["path"] == "/nacos/v1/cs/history"
    assert http.requests[1]["query"]["nid"] == ["1001"]


def test_nacos_get_config_history_tool_rejects_mse_env_without_http_call(monkeypatch):
    http = FakeHTTP()
    monkeypatch.setattr(nacos_module, "nacos_client", make_client(http))

    result = asyncio.run(nacos_module.nacos_get_config_history(env="prod", nid="1001"))

    assert result["status"] == "failed"
    assert result["error_type"] == "unsupported"
    assert "prod environment is backed by Alibaba Cloud MSE" in result["message"]
    assert http.requests == []


def test_delete_config_calls_v3_delete_with_query_params():
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"code": 0, "message": "success", "data": True})
    client = make_client(http)

    result = client.delete_config("dev", data_id="old.yaml", group="DEFAULT_GROUP", namespace_id="dev")

    assert result["data"] is True
    assert http.requests[1]["method"] == "DELETE"
    assert http.requests[1]["query"]["dataId"] == ["old.yaml"]
    assert http.requests[1]["query"]["group"] == ["DEFAULT_GROUP"]
    assert http.requests[1]["query"]["tenant"] == ["dev"]


def test_list_namespaces_uses_console_namespace_endpoint():
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"code": 200, "data": [{"namespace": "dev", "namespaceShowName": "dev"}]})
    client = make_client(http)

    result = client.list_namespaces("dev")

    assert result["status"] == "success"
    assert http.requests[1]["path"] == "/nacos/v1/console/namespaces"


def test_list_configs_uses_search_accurate_and_v1_query_params():
    http = FakeHTTP()
    http.queue({"accessToken": "token-1", "tokenTtl": 18000, "username": "dev-user"})
    http.queue({"totalCount": 1, "pageItems": [{"dataId": "app.yaml", "group": "DEFAULT_GROUP"}]})
    client = make_client(http)

    result = client.list_configs("dev", namespace_id="dev", group="DEFAULT_GROUP", data_id="app", page_no=2, page_size=50)

    assert result["status"] == "success"
    assert http.requests[1]["path"] == "/nacos/v1/cs/configs"
    assert http.requests[1]["query"]["search"] == ["accurate"]
    assert http.requests[1]["query"]["tenant"] == ["dev"]
    assert http.requests[1]["query"]["group"] == ["DEFAULT_GROUP"]
    assert http.requests[1]["query"]["dataId"] == ["app"]
    assert http.requests[1]["query"]["pageNo"] == ["2"]


def test_run_mode_registers_dev_test_local_environments_without_logging_passwords(monkeypatch):
    created = {}

    class FakeMCP:
        def run(self, transport):
            created["transport"] = transport

    monkeypatch.setattr(nacos_module, "mcp", FakeMCP())
    monkeypatch.setattr(nacos_module, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(nacos_module.logger, "info", lambda message: created.setdefault("logs", []).append(message))

    nacos_module.run_mcp_mode(
        dev_url="http://dev.example/nacos/",
        dev_username="dev-user",
        dev_password="dev-secret",
        test_url="http://test.example/nacos/",
        test_username="test-user",
        test_password="test-secret",
        aliyun_mse_access_key_id="",
        aliyun_mse_access_key_secret="",
    )

    assert created["transport"] == "stdio"
    assert sorted(nacos_module.nacos_client.environment_names()) == ["dev", "test"]
    assert "dev-secret" not in "\n".join(created["logs"])
    assert "test-secret" not in "\n".join(created["logs"])


def test_run_mode_initializes_mse_client_without_logging_secret(monkeypatch):
    created = {}

    class FakeMCP:
        def run(self, transport):
            created["transport"] = transport

    class FakeMseClient:
        def __init__(self, **kwargs):
            created["mse_kwargs"] = kwargs

    monkeypatch.setattr(nacos_module, "mcp", FakeMCP())
    monkeypatch.setattr(nacos_module, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(nacos_module.logger, "info", lambda message: created.setdefault("logs", []).append(message))
    monkeypatch.setattr(nacos_module, "AliyunMseNacosClient", FakeMseClient)

    nacos_module.run_mcp_mode(
        aliyun_mse_access_key_id="ak",
        aliyun_mse_access_key_secret="secret",
        aliyun_mse_region_id="cn-hangzhou",
        aliyun_mse_instance_id="mse-cn-test",
    )

    assert created["transport"] == "stdio"
    assert created["mse_kwargs"]["instance_id"] == "mse-cn-test"
    assert created["mse_kwargs"]["access_key_secret"] == "secret"
    assert "secret" not in "\n".join(created["logs"])
    assert "ak" not in "\n".join(created["logs"])


def test_run_mode_uses_explicit_mse_defaults(monkeypatch):
    created = {}

    class FakeMCP:
        def run(self, transport):
            created["transport"] = transport

    class FakeMseClient:
        def __init__(self, **kwargs):
            created["mse_kwargs"] = kwargs

    monkeypatch.setattr(nacos_module, "mcp", FakeMCP())
    monkeypatch.setattr(nacos_module, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(nacos_module.logger, "info", lambda message: created.setdefault("logs", []).append(message))
    monkeypatch.setattr(nacos_module, "AliyunMseNacosClient", FakeMseClient)

    nacos_module.run_mcp_mode(
        aliyun_mse_access_key_id="ak",
        aliyun_mse_access_key_secret="secret",
        aliyun_mse_region_id="cn-hangzhou",
        aliyun_mse_endpoint="mse.cn-hangzhou.aliyuncs.com",
        aliyun_mse_instance_id="mse-cn-test",
    )

    assert created["transport"] == "stdio"
    assert created["mse_kwargs"]["region_id"] == "cn-hangzhou"
    assert created["mse_kwargs"]["endpoint"] == "mse.cn-hangzhou.aliyuncs.com"
    assert created["mse_kwargs"]["instance_id"] == "mse-cn-test"


def test_run_mode_skips_mse_client_when_credentials_missing(monkeypatch):
    created = {}

    class FakeMCP:
        def run(self, transport):
            created["transport"] = transport

    monkeypatch.delenv("ALIYUN_MSE_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("ALIYUN_MSE_ACCESS_KEY_SECRET", raising=False)
    monkeypatch.setattr(nacos_module, "mcp", FakeMCP())
    monkeypatch.setattr(nacos_module, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(nacos_module.logger, "info", lambda message: created.setdefault("logs", []).append(message))

    nacos_module.run_mcp_mode()

    assert created["transport"] == "stdio"
    assert nacos_module.mse_nacos_client is None


def test_run_mode_uses_explicit_dev_test_config_without_cli_credentials(monkeypatch):
    created = {}

    class FakeMCP:
        def run(self, transport):
            created["transport"] = transport

    monkeypatch.setattr(nacos_module, "mcp", FakeMCP())
    monkeypatch.setattr(nacos_module, "setup_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(nacos_module.logger, "info", lambda message: created.setdefault("logs", []).append(message))

    nacos_module.run_mcp_mode(
        dev_url="http://nacos.example/nacos",
        dev_username="testuser",
        dev_password="",
        test_url="http://nacos.example/nacos",
        test_username="testuser",
        test_password="",
        aliyun_mse_access_key_id="",
        aliyun_mse_access_key_secret="",
    )

    assert created["transport"] == "stdio"
    status = nacos_module.nacos_client.environment_status()
    assert [item["env"] for item in status] == ["dev", "test"]
    assert {item["base_url"] for item in status} == {"http://nacos.example/nacos"}
    assert {item["username"] for item in status} == {"testuser"}


def test_mcp_tool_descriptions_are_chinese():
    module_doc = nacos_module.__doc__ or ""
    assert "list configured" not in module_doc

    tool_names = [
        "nacos_env_status",
        "nacos_list_namespaces",
        "nacos_list_configs",
        "nacos_get_config",
        "nacos_publish_config",
        "nacos_list_config_history",
        "nacos_get_config_history",
    ]
    for tool_name in tool_names:
        doc = getattr(nacos_module, tool_name).__doc__ or ""
        assert doc.strip()
        assert "list configured" not in doc
