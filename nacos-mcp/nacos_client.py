#!/usr/bin/env python3
"""Nacos 配置中心的底层实现。

MCP server 与 skill CLI 都只做协议/参数适配；环境、Namespace、Group、Data ID
以及 HTTP/MSE 路由等业务语义全部在本模块，两个入口不会各写一套。
"""

import base64
import hashlib
import json
import inspect
import os
import sys
import time
import xml.etree.ElementTree as ElementTree
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen as urllib_urlopen

import yaml

try:
    from alibabacloud_mse20190531.client import Client as MseOpenApiClient
    from alibabacloud_mse20190531 import models as mse_models
    from alibabacloud_tea_openapi.models import Config as OpenApiConfig
except ImportError:
    MseOpenApiClient = None
    mse_models = None
    OpenApiConfig = None

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import audit
from common.logger import logger, setup_logging, truncate_for_log


DEFAULT_GROUP = os.getenv("NACOS_GROUP", "DEFAULT_GROUP")
DEFAULT_TIMEOUT_SECONDS = 10
TOKEN_REFRESH_SKEW_SECONDS = 60
VERIFY_ATTEMPTS = 10
VERIFY_INTERVAL_SECONDS = 0.5
MAX_PAGE_SIZE = 500
KNOWN_CONFIG_EXTENSIONS = (".properties", ".yaml", ".yml", ".json", ".xml", ".txt")
FORMAT_SUFFIXES = {
    "properties": ".properties",
    "yaml": ".yaml",
    "yml": ".yml",
    "json": ".json",
    "xml": ".xml",
    "text": "",
}
# 环境接入信息不内置到仓库：由部署方通过环境变量或启动参数注入。
DEFAULT_NACOS_URL = os.getenv("NACOS_URL", "")
DEFAULT_NACOS_USERNAME = os.getenv("NACOS_USERNAME", "")
DEFAULT_NACOS_PASSWORD = os.getenv("NACOS_PASSWORD", "")
DEFAULT_ALIYUN_MSE_REGION_ID = os.getenv("ALIYUN_MSE_REGION_ID", "")
DEFAULT_ALIYUN_MSE_ENDPOINT = os.getenv("ALIYUN_MSE_ENDPOINT", "")
DEFAULT_ALIYUN_MSE_INSTANCE_ID = os.getenv("ALIYUN_MSE_INSTANCE_ID", "")
DEFAULT_ALIYUN_MSE_PROD_INSTANCE_ID = os.getenv("ALIYUN_MSE_PROD_INSTANCE_ID", "")
ALIYUN_MSE_ENV_NAME = "aliyun-mse"
BETA_ENV_NAME = "beta"
PROD_ENV_NAME = "prod"
MSE_ENV_NAMES = (BETA_ENV_NAME, PROD_ENV_NAME)
VALID_ENV_ORDER = ("dev", "test", BETA_ENV_NAME, PROD_ENV_NAME)
NAMESPACE_LIKE_ENV_NAMES = {"public", "local"}
BETA_MSE_GROUP = DEFAULT_GROUP
MSE_NAMESPACE_IDS = {
    BETA_ENV_NAME: "beta",
    PROD_ENV_NAME: "prod",
}
MSE_GROUPS = {
    BETA_ENV_NAME: BETA_MSE_GROUP,
    PROD_ENV_NAME: DEFAULT_GROUP,
}
VARIABLES_DIR = Path(__file__).with_name("variables")
VARIABLE_ENVS = ("dev", "test", "beta", "prod")


@dataclass(frozen=True)
class EnvironmentPolicy:
    name: str
    backend: str
    namespace_id: str
    group: str = DEFAULT_GROUP
    instance_id: str = ""


# 环境名是唯一公共定位维度，固定策略避免调用方遗漏 Namespace 后误操作 public。
ENVIRONMENT_POLICIES = {
    "dev": EnvironmentPolicy("dev", "nacos-http", "dev"),
    "test": EnvironmentPolicy("test", "nacos-http", "test"),
    "beta": EnvironmentPolicy("beta", "aliyun-mse", "beta", DEFAULT_GROUP, DEFAULT_ALIYUN_MSE_INSTANCE_ID),
    "prod": EnvironmentPolicy("prod", "aliyun-mse", "prod", DEFAULT_GROUP, DEFAULT_ALIYUN_MSE_PROD_INSTANCE_ID),
}


@dataclass(frozen=True)
class NacosEnvironment:
    name: str
    base_url: str
    username: str
    password: str

    def normalized_base_url(self) -> str:
        base = self.base_url.rstrip("/")
        return base if base.endswith("/nacos") else f"{base}/nacos"


class NacosClientError(RuntimeError):
    def __init__(self, message: str, error_type: str = "runtime", details: dict | None = None):
        super().__init__(message)
        self.error_type = error_type
        self.details = details or {}


class NacosClient:
    def __init__(
        self,
        environments: dict[str, NacosEnvironment],
        urlopen: Callable = urllib_urlopen,
        timeout: int = DEFAULT_TIMEOUT_SECONDS,
    ):
        self._environments = dict(environments)
        self._urlopen = urlopen
        self._timeout = timeout
        self._tokens: dict[str, dict] = {}

    def environment_names(self) -> list[str]:
        return sorted(self._environments.keys())

    def environment_status(self) -> list[dict]:
        now = time.time()
        status = []
        for name in self.environment_names():
            token = self._tokens.get(name) or {}
            expires_at = float(token.get("expires_at") or 0)
            status.append(
                {
                    "env": name,
                    "base_url": self._environments[name].normalized_base_url(),
                    "username": self._environments[name].username,
                    "token_cached": expires_at > now,
                    "token_expires_in_seconds": max(0, int(expires_at - now)) if expires_at else 0,
                }
            )
        return status

    def list_namespaces(self, env: str) -> dict:
        return self._api_call(env, "GET", "/v1/console/namespaces")

    def list_configs(
        self,
        env: str,
        namespace_id: str = "",
        group: str = "",
        data_id: str = "",
        page_no: int = 1,
        page_size: int = 20,
    ) -> dict:
        params = {
            "search": "accurate",
            "tenant": namespace_id,
            "group": group,
            "dataId": data_id,
            "pageNo": max(1, page_no),
            "pageSize": max(1, min(page_size, 500)),
        }
        return self._api_call(env, "GET", "/v1/cs/configs", params=params)

    def get_config(self, env: str, data_id: str, group: str = DEFAULT_GROUP, namespace_id: str = "") -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        return self._api_call(
            env,
            "GET",
            "/v1/cs/configs",
            params={"dataId": data_id, "group": group, "tenant": namespace_id},
        )

    def publish_config(
        self,
        env: str,
        data_id: str,
        group: str,
        content: str,
        namespace_id: str = "",
        config_type: str = "text",
        description: str = "",
        config_tags: str = "",
        cas_md5: str = "",
    ) -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        if content is None:
            raise NacosClientError("Missing required parameter: content", "validation")
        body = {
            "dataId": data_id,
            "group": group,
            "tenant": namespace_id,
            "content": content,
            "type": config_type or "text",
        }
        if config_tags:
            body["configTags"] = config_tags
        if description:
            body["desc"] = description
        if cas_md5:
            body["casMd5"] = cas_md5
        return self._api_call(env, "POST", "/v1/cs/configs", data=body)

    def delete_config(self, env: str, data_id: str, group: str = DEFAULT_GROUP, namespace_id: str = "") -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        return self._api_call(
            env,
            "DELETE",
            "/v1/cs/configs",
            params={"dataId": data_id, "group": group, "tenant": namespace_id},
        )

    def list_config_history(
        self,
        env: str,
        data_id: str,
        group: str = DEFAULT_GROUP,
        namespace_id: str = "",
        page_no: int = 1,
        page_size: int = 20,
    ) -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        return self._api_call(
            env,
            "GET",
            "/v1/cs/history",
            params={
                "dataId": data_id,
                "group": group,
                "tenant": namespace_id,
                "pageNo": max(1, page_no),
                "pageSize": max(1, min(page_size, 500)),
            },
        )

    def get_config_history(self, env: str, nid: str) -> dict:
        self._validate_required("nid", nid)
        return self._api_call(env, "GET", "/v1/cs/history", params={"nid": nid})

    def _api_call(self, env_name: str, method: str, path: str, params: dict | None = None, data: dict | None = None) -> dict:
        env = self._get_env(env_name)
        token = self._access_token(env)
        query = {"accessToken": token}
        if params:
            query.update({key: value for key, value in params.items() if value is not None})
        body = None if data is None else urlencode(data).encode("utf-8")
        raw = self._request(env, method, path, query=query, body=body)
        result = self._parse_response(raw)
        if isinstance(result, dict) and "status" not in result:
            if "code" in result:
                result = {"status": "success" if result.get("code") in (0, 200) else "failed", **result}
            else:
                result = {"status": "success", "data": result}
        return result

    def _access_token(self, env: NacosEnvironment) -> str:
        cached = self._tokens.get(env.name)
        now = time.time()
        if cached and cached.get("access_token") and cached.get("expires_at", 0) > now:
            return cached["access_token"]

        body = urlencode({"username": env.username, "password": env.password}).encode("utf-8")
        raw = self._request(env, "POST", "/v1/auth/login", body=body, authenticated=False)
        result = self._parse_response(raw)
        token = result.get("accessToken") if isinstance(result, dict) else ""
        if not token:
            raise NacosClientError("Nacos login did not return accessToken.", "auth")
        ttl = int(result.get("tokenTtl") or 18000)
        self._tokens[env.name] = {
            "access_token": token,
            "expires_at": now + max(1, ttl - TOKEN_REFRESH_SKEW_SECONDS),
        }
        return token

    def _request(
        self,
        env: NacosEnvironment,
        method: str,
        path: str,
        query: dict | None = None,
        body: bytes | None = None,
        authenticated: bool = True,
    ) -> bytes:
        base = env.normalized_base_url()
        url = f"{base}{path}"
        if query:
            url = f"{url}?{urlencode(query)}"
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded; charset=utf-8"
        req = Request(url, data=body, headers=headers, method=method)
        # 执行细节切面：只记录方法、脱敏 URL、状态码和字节数，不落请求/响应正文。
        with audit.exec_detail(
            "http",
            f"{method} {path}",
            target=url,
            request={"body_length": len(body) if body else 0},
        ) as detail:
            try:
                with self._urlopen(req, timeout=self._timeout) as response:
                    detail.set_http_status(getattr(response, "status", 200))
                    raw = response.read()
                    detail.set_response({"bytes": len(raw)})
                    return raw
            except HTTPError as exc:
                detail.set_http_status(exc.code)
                detail_text = exc.read().decode("utf-8", errors="replace") if hasattr(exc, "read") else str(exc)
                error_type = "auth" if exc.code in (401, 403) and authenticated else "http"
                detail.set_error(error_type, f"Nacos HTTP {exc.code}")
                raise NacosClientError(f"Nacos HTTP {exc.code}: {detail_text}", error_type) from exc
            except URLError as exc:
                detail.set_error("network", exc.reason)
                raise NacosClientError(f"Nacos request failed: {exc.reason}", "network") from exc

    def _get_env(self, env_name: str) -> NacosEnvironment:
        env = self._environments.get(env_name)
        if not env:
            available = ", ".join(self.environment_names()) or "(none)"
            raise NacosClientError(f"Unknown Nacos environment '{env_name}'. Available: {available}", "environment")
        return env

    @staticmethod
    def _parse_response(raw: bytes) -> dict:
        text = raw.decode("utf-8", errors="replace")
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            if text.lower() == "true":
                return {"status": "success", "data": True}
            if text.lower() == "false":
                return {"status": "failed", "data": False}
            return {"status": "success", "data": text}
        if not isinstance(parsed, dict):
            return {"status": "success", "data": parsed}
        return parsed

    @staticmethod
    def _validate_required(name: str, value: str) -> None:
        if value is None or str(value) == "":
            raise NacosClientError(f"Missing required parameter: {name}", "validation")


class AliyunMseNacosClient:
    def __init__(
        self,
        access_key_id: str,
        access_key_secret: str,
        region_id: str,
        instance_id: str,
        endpoint: str = "",
        sdk_client=None,
    ):
        self._validate_required("access_key_id", access_key_id)
        self._validate_required("access_key_secret", access_key_secret)
        self._validate_required("region_id", region_id)
        self.region_id = region_id
        self.instance_id = instance_id
        self._sdk_client = sdk_client or self._build_sdk_client(access_key_id, access_key_secret, region_id, endpoint)

    def _sdk_call(self, action: str, call: Callable, request, target: dict) -> dict:
        # MSE 是 beta/prod 的实际出网点，不经过 NacosClient._request：这里补执行细节，
        # 只记 action 与定位字段（实例、namespace、data_id、group），配置正文不进审计。
        endpoint = getattr(self._sdk_client, "endpoint", "") or ""
        with audit.exec_detail(
            "http", f"POST {action}", target=f"https://{endpoint}" if endpoint else "",
            request=target,
        ) as detail:
            response = call(request)
            status_code = getattr(response, "status_code", None)
            if isinstance(status_code, int):
                detail.set_http_status(status_code)
            result = self._normalize_response(response)
            if result.get("status") != "success":
                detail.set_status("failed")
            return result

    def list_configs(
        self,
        namespace_id: str = "",
        group: str = "",
        data_id: str = "",
        page_no: int = 1,
        page_size: int = 20,
        instance_id: str = "",
    ) -> dict:
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        resolved_instance_id = instance_id or self.instance_id
        self._validate_required("instance_id", resolved_instance_id)
        request = mse_models.ListNacosConfigsRequest(
            instance_id=resolved_instance_id,
            namespace_id=namespace_id,
            group=group,
            data_id=data_id,
            page_num=max(1, page_no),
            page_size=max(1, min(page_size, 500)),
            region_id=self.region_id,
        )
        return self._sdk_call(
            "ListNacosConfigs", self._sdk_client.list_nacos_configs, request,
            {"instance_id": resolved_instance_id, "namespace_id": namespace_id,
             "data_id": data_id, "group": group},
        )

    def get_config(
        self,
        data_id: str,
        group: str = DEFAULT_GROUP,
        namespace_id: str = "",
        instance_id: str = "",
    ) -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        resolved_instance_id = instance_id or self.instance_id
        self._validate_required("instance_id", resolved_instance_id)
        request = mse_models.GetNacosConfigRequest(
            instance_id=resolved_instance_id,
            namespace_id=namespace_id,
            data_id=data_id,
            group=group,
        )
        return self._sdk_call(
            "GetNacosConfig", self._sdk_client.get_nacos_config, request,
            {"instance_id": resolved_instance_id, "namespace_id": namespace_id,
             "data_id": data_id, "group": group},
        )

    def create_config(
        self,
        data_id: str,
        group: str,
        content: str,
        namespace_id: str,
        config_type: str,
        description: str = "",
        config_tags: str = "",
        instance_id: str = "",
    ) -> dict:
        self._validate_write_params(data_id, group, content)
        resolved_instance_id = instance_id or self.instance_id
        self._validate_required("instance_id", resolved_instance_id)
        request = mse_models.CreateNacosConfigRequest(
            instance_id=resolved_instance_id,
            namespace_id=namespace_id,
            data_id=data_id,
            group=group,
            content=content,
            type=config_type,
            desc=description or None,
            tags=config_tags or None,
        )
        return self._sdk_call(
            "CreateNacosConfig", self._sdk_client.create_nacos_config, request,
            {"instance_id": resolved_instance_id, "namespace_id": namespace_id,
             "data_id": data_id, "group": group, "content_length": len(content)},
        )

    def update_config(
        self,
        data_id: str,
        group: str,
        content: str,
        namespace_id: str,
        config_type: str,
        description: str = "",
        config_tags: str = "",
        cas_md5: str = "",
        instance_id: str = "",
    ) -> dict:
        self._validate_write_params(data_id, group, content)
        resolved_instance_id = instance_id or self.instance_id
        self._validate_required("instance_id", resolved_instance_id)
        request = mse_models.UpdateNacosConfigRequest(
            instance_id=resolved_instance_id,
            namespace_id=namespace_id,
            data_id=data_id,
            group=group,
            content=content,
            type=config_type,
            desc=description or None,
            tags=config_tags or None,
            md_5=cas_md5 or None,
        )
        return self._sdk_call(
            "UpdateNacosConfig", self._sdk_client.update_nacos_config, request,
            {"instance_id": resolved_instance_id, "namespace_id": namespace_id,
             "data_id": data_id, "group": group, "content_length": len(content)},
        )

    def delete_config(self, data_id: str, group: str, namespace_id: str, instance_id: str = "") -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        resolved_instance_id = instance_id or self.instance_id
        self._validate_required("instance_id", resolved_instance_id)
        request = mse_models.DeleteNacosConfigRequest(
            instance_id=resolved_instance_id,
            namespace_id=namespace_id,
            data_id=data_id,
            group=group,
        )
        return self._sdk_call(
            "DeleteNacosConfig", self._sdk_client.delete_nacos_config, request,
            {"instance_id": resolved_instance_id, "namespace_id": namespace_id,
             "data_id": data_id, "group": group},
        )

    def list_clusters(self, page_no: int = 1, page_size: int = 20) -> dict:
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        request = mse_models.ListClustersRequest(
            region_id=self.region_id,
            page_num=max(1, page_no),
            page_size=max(1, min(page_size, 500)),
        )
        return self._sdk_call(
            "ListClusters", self._sdk_client.list_clusters, request,
            {"region_id": self.region_id},
        )

    def _validate_write_params(self, data_id: str, group: str, content: str) -> None:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        if content is None:
            raise NacosClientError("Missing required parameter: content", "validation")
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        self._validate_required("instance_id", self.instance_id)

    @staticmethod
    def _build_sdk_client(access_key_id: str, access_key_secret: str, region_id: str, endpoint: str):
        if MseOpenApiClient is None or OpenApiConfig is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        config = OpenApiConfig(
            access_key_id=access_key_id,
            access_key_secret=access_key_secret,
            region_id=region_id,
        )
        if endpoint:
            config.endpoint = endpoint
        return MseOpenApiClient(config)

    @classmethod
    def _normalize_response(cls, response) -> dict:
        body = getattr(response, "body", response)
        data = cls._to_plain_data(body)
        if isinstance(data, dict):
            code = data.get("code") or data.get("Code")
            success = data.get("success")
            status = "success" if success is True or code in (0, 200, "0", "200", None) else "failed"
            content = _extract_config_content(data)
            if content != "" and "data" not in data:
                data["data"] = content
            if status == "success" and "content_available" not in data:
                data["content_available"] = isinstance(content, str) and content != ""
                if data["content_available"]:
                    data["content_read_status"] = "content"
                else:
                    data["content_read_status"] = "missing_content"
                    data["content_read_message"] = (
                        "Alibaba Cloud MSE returned success, but the response does not include config content."
                    )
            return {"status": status, **data}
        return {"status": "success", "data": data}

    @classmethod
    def _to_plain_data(cls, value):
        if hasattr(value, "to_map"):
            return cls._to_plain_data(value.to_map())
        if isinstance(value, dict):
            return {cls._to_snake_case(key): cls._to_plain_data(item) for key, item in value.items()}
        if isinstance(value, list):
            return [cls._to_plain_data(item) for item in value]
        return value

    @staticmethod
    def _to_snake_case(value: str) -> str:
        text = str(value)
        result = []
        for index, char in enumerate(text):
            if char.isupper() and index > 0 and (not text[index - 1].isupper()):
                result.append("_")
            result.append(char.lower())
        return "".join(result)

    @staticmethod
    def _validate_required(name: str, value: str) -> None:
        if value is None or str(value) == "":
            raise NacosClientError(f"Missing required parameter: {name}", "validation")


nacos_client: NacosClient | None = None
mse_nacos_client: AliyunMseNacosClient | None = None


def _load_variables() -> list[dict]:
    """读取 ``variables/<env>.json``；文件由部署方自行导出后放入。

    每次查询重新读取，以支持导出脚本更新文件后无需重启 MCP 即可刷新结果。
    """
    records: list[dict] = []
    missing = []
    for env_name in VARIABLE_ENVS:
        path = VARIABLES_DIR / f"{env_name}.json"
        if not path.exists():
            missing.append(str(path))
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise NacosClientError(f"Failed to read variables file {path}: {exc}", "variables") from exc
        items = payload.get("variables") if isinstance(payload, dict) else payload
        if not isinstance(items, list):
            raise NacosClientError(f"Variables file {path} does not contain a list.", "variables")
        for item in items:
            if isinstance(item, dict):
                # 兼容旧文件，同时统一返回 env/key/value 三个查询字段。
                records.append({
                    "env": str(item.get("env") or env_name),
                    "key": item.get("key", ""),
                    "value": item.get("value", ""),
                })
    if missing:
        raise NacosClientError(
            "Environment variable files are missing. Run the export script first.",
            "variables",
            {"missing_files": missing},
        )
    return records


def _client() -> NacosClient:
    if nacos_client is None:
        raise NacosClientError("Nacos MCP is not initialized.", "runtime")
    return nacos_client


def _mse_client() -> AliyunMseNacosClient:
    if mse_nacos_client is None:
        raise NacosClientError("Alibaba Cloud MSE Nacos MCP is not initialized.", "runtime")
    return mse_nacos_client


def _tool_error(exc: Exception) -> dict:
    if isinstance(exc, NacosClientError):
        error_type = exc.error_type
    else:
        error_type = "runtime"
    result = {
        "status": "failed",
        "error_type": error_type,
        "message": str(exc),
    }
    if isinstance(exc, NacosClientError) and exc.details:
        result.update(exc.details)
    return result


def _with_env(env: str, result: dict) -> dict:
    if isinstance(result, dict):
        return {"env": env, **result}
    return {"env": env, "status": "success", "data": result}


def _with_backend(env: str, backend: str, result: dict) -> dict:
    wrapped = _with_env(env, result)
    return {"backend": backend, **wrapped}


def _normalize_env_name(env: str) -> str:
    return str(env or "").strip().lower()


def _is_mse_env(env: str) -> bool:
    return _normalize_env_name(env) in MSE_ENV_NAMES


def _known_environment_names() -> list[str]:
    try:
        names = list(_client().environment_names())
    except NacosClientError:
        names = []
    for env_name in MSE_ENV_NAMES:
        if env_name not in names:
            names.append(env_name)
    return sorted(names, key=lambda name: VALID_ENV_ORDER.index(name) if name in VALID_ENV_ORDER else len(VALID_ENV_ORDER))


def _validate_known_env(env: str) -> str:
    env_name = _normalize_env_name(env)
    if _is_mse_env(env_name):
        return env_name
    if env_name in _client().environment_names():
        return env_name

    available = ", ".join(_known_environment_names()) or "(none)"
    message = f"Unknown Nacos environment '{env}'. Available: {available}."
    if env_name in NAMESPACE_LIKE_ENV_NAMES:
        message += " Use env as one of dev/test/beta/prod; put public/local in namespace_id when needed."
    raise NacosClientError(message, "environment")


def _mse_namespace_id(env: str, namespace_id: str = "") -> str:
    env_name = _normalize_env_name(env)
    return namespace_id or MSE_NAMESPACE_IDS.get(env_name, env_name)


def _mse_group(env: str, group: str = "") -> str:
    env_name = _normalize_env_name(env)
    return group or MSE_GROUPS.get(env_name, DEFAULT_GROUP)


def _mse_instance_id(env: str) -> str:
    policy = ENVIRONMENT_POLICIES.get(_normalize_env_name(env))
    # skill client 可按 mcp_config.template.json 注入实例；未注入时沿用原环境策略。
    return os.getenv("ALIYUN_MSE_INSTANCE_ID") or (policy.instance_id if policy and policy.instance_id else DEFAULT_ALIYUN_MSE_INSTANCE_ID)


def _readonly_mse_error(env: str, action: str) -> dict:
    env_name = _normalize_env_name(env)
    return _tool_error(
        NacosClientError(
            f"{env_name} environment is backed by Alibaba Cloud MSE and does not support {action}.",
            "readonly",
        )
    )


def _mse_status(env: str) -> dict:
    client = _mse_client()
    return {
        "env": env,
        "backend": "aliyun-mse",
        "region_id": client.region_id,
        "instance_id_configured": bool(client.instance_id),
        "namespace_id": MSE_NAMESPACE_IDS.get(env, env),
    }


def _extract_config_items(result: dict) -> list[dict]:
    if not isinstance(result, dict):
        return []
    nested = result.get("data")
    if isinstance(nested, dict):
        nested_items = _extract_config_items(nested)
        if nested_items:
            return nested_items
    items = (
        result.get("pageItems")
        or result.get("page_items")
        or result.get("configurations")
        or result.get("result")
        or result.get("data")
        or []
    )
    return items if isinstance(items, list) else []


def _normalize_config_item(item: dict, default_namespace_id: str = "", default_group: str = "") -> dict:
    if not isinstance(item, dict):
        return {"data_id": str(item), "group": default_group, "namespace_id": default_namespace_id}
    data_id = item.get("dataId") or item.get("data_id") or item.get("DataId") or ""
    group = item.get("group") or item.get("Group") or default_group
    namespace_id = (
        item.get("tenant")
        or item.get("namespaceId")
        or item.get("namespace_id")
        or item.get("NamespaceId")
        or default_namespace_id
    )
    return {
        "data_id": data_id,
        "group": group,
        "namespace_id": namespace_id,
        "raw": item,
    }


def _matches_keyword(item: dict, keyword: str) -> bool:
    if not keyword:
        return True
    haystack = " ".join(
        str(item.get(key, ""))
        for key in ("data_id", "group", "namespace_id")
    ).lower()
    return str(keyword).lower() in haystack


def _matches_data_id(item: dict, keyword: str) -> bool:
    """Match search terms against Data ID only, avoiding group/namespace false positives."""
    return str(keyword).casefold() in str(item.get("data_id", "")).casefold()


def _result_total_count(result: dict) -> int | None:
    if not isinstance(result, dict):
        return None
    for key in ("total_count", "totalCount"):
        value = result.get(key)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                return None
    nested = result.get("data")
    return _result_total_count(nested) if isinstance(nested, dict) else None


def _list_all_mse_config_items(
    namespace_id: str, group: str, page_size: int, instance_id: str = ""
) -> tuple[dict, list[dict]]:
    first_result: dict = {}
    items: list[dict] = []
    page_no = 1
    while True:
        result = _mse_client().list_configs(namespace_id, group, "", page_no, page_size, instance_id)
        if page_no == 1:
            first_result = result
        page_items = _extract_config_items(result)
        items.extend(page_items)
        total_count = _result_total_count(result)
        if not page_items or (total_count is not None and len(items) >= total_count) or len(page_items) < page_size:
            break
        page_no += 1
    return first_result, items


def _content_from_config_result(result: dict) -> str:
    return _extract_config_content(result)


def _extract_config_content(value) -> str:
    if isinstance(value, str):
        return value
    if not isinstance(value, dict):
        return ""

    for key in ("data", "content"):
        content = value.get(key)
        if isinstance(content, str) and content != "":
            return content

    for key in ("configuration", "data", "result"):
        nested = value.get(key)
        content = _extract_config_content(nested)
        if content:
            return content

    return ""


def _copy_content_diagnostics(target: dict, content_result: dict) -> None:
    if not isinstance(content_result, dict):
        return
    for key in ("content_available", "content_read_status", "content_read_message"):
        if key in content_result:
            target[key] = content_result[key]


def _search_summary_result(
    env: str,
    backend: str,
    keyword: str,
    namespace_id: str,
    group: str,
    list_result: dict,
    matches: list[dict],
) -> dict:
    return {
        "status": "success",
        "env": env,
        "backend": backend,
        "keyword": keyword,
        "namespace_id": namespace_id,
        "group": group,
        "total_count": len(matches),
        "source_total_count": list_result.get("totalCount") or list_result.get("total_count"),
        "matches": matches,
    }


def _resolve_beta_data_id(keyword: str) -> str:
    normalized = str(keyword or "").strip().lower()
    if normalized and "." not in normalized and "/" not in normalized and "\\" not in normalized:
        return f"crm-{normalized}.properties"
    return keyword


def _resolved_data_id_match(
    keyword: str,
    group: str,
    namespace_id: str,
    content_result: dict,
) -> dict:
    resolved_data_id = _resolve_beta_data_id(keyword)
    match = {
        "data_id": resolved_data_id,
        "group": group,
        "namespace_id": namespace_id,
        "content": _content_from_config_result(content_result),
        "resolved_from": keyword,
    }
    _copy_content_diagnostics(match, content_result)
    return match


@dataclass(frozen=True)
class ConfigTarget:
    env: str
    namespace_id: str
    group: str
    data_id: str
    config_format: str
    version: str = ""

    @property
    def service(self) -> str:
        return _split_config_name(self.data_id)[0]


def _environment_policy(env: str) -> EnvironmentPolicy:
    env_name = _normalize_env_name(env)
    policy = ENVIRONMENT_POLICIES.get(env_name)
    if policy is None:
        available = ", ".join(ENVIRONMENT_POLICIES)
        raise NacosClientError(f"Unknown Nacos environment '{env}'. Available: {available}.", "environment")
    if policy.backend == "nacos-http":
        _client()
    else:
        _mse_client()
    return policy


def _split_config_name(data_id: str) -> tuple[str, str]:
    value = str(data_id or "").strip()
    lowered = value.lower()
    for suffix in KNOWN_CONFIG_EXTENSIONS:
        if lowered.endswith(suffix):
            config_format = suffix[1:]
            return value[: -len(suffix)], "yaml" if config_format == "yml" else config_format
    return value, "text"


def _content_version(content: str) -> str:
    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
    return f"sha256:{digest}"


def _content_md5(content: str) -> str:
    return hashlib.md5(content.encode("utf-8")).hexdigest()


def _encode_config_ref(target: ConfigTarget) -> str:
    payload = {
        "v": 1,
        "env": target.env,
        "namespace": target.namespace_id,
        "group": target.group,
        "data_id": target.data_id,
    }
    raw = json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_config_ref(config_ref: str, env: str) -> dict:
    try:
        padding = "=" * (-len(config_ref) % 4)
        payload = json.loads(base64.urlsafe_b64decode(config_ref + padding).decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise NacosClientError("Invalid config_ref.", "validation") from exc
    required = {"env", "namespace", "group", "data_id"}
    if not isinstance(payload, dict) or not required.issubset(payload):
        raise NacosClientError("Invalid config_ref.", "validation")
    if payload["env"] != env:
        raise NacosClientError("config_ref belongs to another environment.", "validation")
    return payload


def _item_value(item: dict, *keys, default=""):
    for key in keys:
        value = item.get(key)
        if value is not None and value != "":
            return value
    return default


def _target_from_item(policy: EnvironmentPolicy, item: dict) -> ConfigTarget:
    data_id = str(_item_value(item, "dataId", "data_id", "DataId"))
    group = str(_item_value(item, "group", "Group", default=policy.group))
    namespace_id = str(
        _item_value(item, "tenant", "namespaceId", "namespace_id", "NamespaceId", default=policy.namespace_id)
    )
    listed_format = str(_item_value(item, "type", "config_type")).lower()
    inferred_format = _split_config_name(data_id)[1]
    config_format = "yaml" if listed_format == "yml" else (listed_format or inferred_format)
    md5 = str(_item_value(item, "md5", "md_5"))
    content = item.get("content")
    version = _content_version(content) if isinstance(content, str) else (f"md5:{md5}" if md5 else "")
    return ConfigTarget(policy.name, namespace_id, group, data_id, config_format, version)


def _public_metadata(target: ConfigTarget) -> dict:
    return {
        "service": target.service,
        "config_format": target.config_format,
        "config_ref": _encode_config_ref(target),
        "version": target.version,
    }


def _extract_total_count(result: dict) -> int | None:
    if not isinstance(result, dict):
        return None
    for key in ("totalCount", "total_count"):
        value = result.get(key)
        if value is not None:
            try:
                return int(value)
            except (TypeError, ValueError):
                return None
    nested = result.get("data")
    return _extract_total_count(nested) if isinstance(nested, dict) else None


def _list_config_page(policy: EnvironmentPolicy, page_no: int, page_size: int) -> dict:
    if policy.backend == "nacos-http":
        return _client().list_configs(
            policy.name,
            namespace_id=policy.namespace_id,
            group=policy.group,
            data_id="",
            page_no=page_no,
            page_size=page_size,
        )
    return _mse_client().list_configs(
        namespace_id=policy.namespace_id,
        # MSE does not reliably return configs from the service's non-default
        # group when group is omitted, so always pass the configured group.
        group=policy.group,
        data_id="",
        page_no=page_no,
        page_size=page_size,
        instance_id=policy.instance_id,
    )


def _list_all_targets(policy: EnvironmentPolicy) -> list[ConfigTarget]:
    targets = []
    seen = set()
    page_no = 1
    while page_no <= 100:
        result = _list_config_page(policy, page_no, MAX_PAGE_SIZE)
        if result.get("status") == "failed":
            raise NacosClientError(str(result.get("message") or "Failed to list Nacos configs."), "backend")
        items = _extract_config_items(result)
        for item in items:
            target = _target_from_item(policy, item)
            key = (target.namespace_id, target.group, target.data_id)
            if target.data_id and key not in seen:
                targets.append(target)
                seen.add(key)
        total_count = _extract_total_count(result)
        if not items or len(items) < MAX_PAGE_SIZE or (total_count is not None and len(targets) >= total_count):
            break
        page_no += 1
    return sorted(targets, key=lambda target: (target.service.casefold(), target.data_id.casefold(), target.group))


def _logical_service_keys(target: ConfigTarget) -> set[str]:
    stem = target.service.casefold()
    keys = {stem}
    # CRM 服务允许省略组织约定前缀，但只在实际列表中唯一匹配时生效。
    if stem.startswith("crm-"):
        keys.add(stem[4:])
    return keys


def _ambiguous_error(service: str, matches: list[ConfigTarget]) -> NacosClientError:
    return NacosClientError(
        f"Service '{service}' matches multiple configs; choose one config_ref from candidates.",
        "ambiguous",
        {"candidates": [_public_metadata(target) for target in matches]},
    )


def _resolve_target(
    policy: EnvironmentPolicy,
    service: str,
    config_ref: str = "",
    targets: list[ConfigTarget] | None = None,
) -> ConfigTarget:
    targets = targets if targets is not None else _list_all_targets(policy)
    if config_ref:
        payload = _decode_config_ref(config_ref, policy.name)
        matches = [
            target
            for target in targets
            if target.namespace_id == payload["namespace"]
            and target.group == payload["group"]
            and target.data_id == payload["data_id"]
        ]
        if len(matches) == 1:
            return matches[0]
        raise NacosClientError("The config referenced by config_ref no longer exists.", "not_found")

    normalized = str(service or "").strip().casefold()
    if not normalized:
        raise NacosClientError("Missing required parameter: service", "validation")

    physical_matches = [target for target in targets if target.data_id.casefold() == normalized]
    if len(physical_matches) == 1:
        return physical_matches[0]
    if len(physical_matches) > 1:
        raise _ambiguous_error(service, physical_matches)

    logical_matches = [target for target in targets if normalized in _logical_service_keys(target)]
    if len(logical_matches) == 1:
        return logical_matches[0]
    if len(logical_matches) > 1:
        raise _ambiguous_error(service, logical_matches)
    raise NacosClientError(f"Service '{service}' was not found in {policy.name}.", "not_found")


def _normalize_config_format(config_format: str) -> str:
    normalized = str(config_format or "").strip().lower()
    if normalized == "yml":
        normalized = "yaml"
    if normalized not in {"properties", "yaml", "json", "xml", "text"}:
        supported = ", ".join(("properties", "yaml", "json", "xml", "text"))
        raise NacosClientError(f"Unsupported config_format '{config_format}'. Supported: {supported}.", "validation")
    return normalized


def _new_target(policy: EnvironmentPolicy, service: str, config_format: str) -> ConfigTarget:
    service_name = str(service or "").strip()
    if not service_name:
        raise NacosClientError("Missing required parameter: service", "validation")
    if "/" in service_name or "\\" in service_name:
        raise NacosClientError("service must not contain path separators.", "validation")

    stem, inferred_format = _split_config_name(service_name)
    has_known_extension = stem != service_name
    if has_known_extension:
        normalized_format = inferred_format
        if config_format and _normalize_config_format(config_format) != normalized_format:
            raise NacosClientError("config_format does not match the service file extension.", "validation")
        data_id = service_name
    else:
        if not config_format:
            raise NacosClientError(
                "config_format is required when service does not include a known file extension.",
                "validation",
            )
        normalized_format = _normalize_config_format(config_format)
        suffix = FORMAT_SUFFIXES[normalized_format]
        data_id = f"{service_name}{suffix}"
    return ConfigTarget(policy.name, policy.namespace_id, policy.group, data_id, normalized_format)


def _validate_content(content: str | None, config_format: str) -> str:
    if content is None:
        raise NacosClientError("Missing required parameter: content", "validation")
    try:
        if config_format == "json":
            json.loads(content)
        elif config_format == "yaml":
            yaml.safe_load(content)
        elif config_format == "xml":
            ElementTree.fromstring(content)
    except (json.JSONDecodeError, yaml.YAMLError, ElementTree.ParseError) as exc:
        raise NacosClientError(f"Invalid {config_format} content: {exc}", "validation") from exc
    return content


def _find_result_content(value):
    if isinstance(value, dict):
        for key in ("content", "data"):
            candidate = value.get(key)
            if isinstance(candidate, str):
                return candidate
        for key in ("configuration", "data", "result"):
            found = _find_result_content(value.get(key))
            if found is not None:
                return found
    return None


def _backend_error(result: dict, fallback: str) -> NacosClientError:
    message = str(result.get("message") or result.get("Message") or fallback)
    error_type = "not_found" if _is_not_found_message(message) else "backend"
    return NacosClientError(message, error_type)


def _is_not_found_message(message: str) -> bool:
    normalized = str(message or "").lower()
    return any(marker in normalized for marker in ("404", "not exist", "not found", "config data not exist"))


def _read_target(policy: EnvironmentPolicy, target: ConfigTarget) -> tuple[str, str]:
    try:
        if policy.backend == "nacos-http":
            result = _client().get_config(policy.name, target.data_id, target.group, target.namespace_id)
        else:
            result = _mse_client().get_config(
                target.data_id, target.group, target.namespace_id, _mse_instance_id(target.env)
            )
    except NacosClientError as exc:
        if _is_not_found_message(str(exc)):
            raise NacosClientError(str(exc), "not_found") from exc
        raise
    if result.get("status") == "failed":
        raise _backend_error(result, f"Failed to read service '{target.service}'.")
    content = _find_result_content(result)
    if content is None:
        raise NacosClientError(
            f"Nacos returned no content for service '{target.service}'.",
            "unverified",
        )
    return content, _content_version(content)


def _assert_expected_version(expected_version: str, actual_content: str) -> None:
    actual_version = _content_version(actual_content)
    accepted_versions = {actual_version, f"md5:{_content_md5(actual_content)}"}
    if expected_version and expected_version not in accepted_versions:
        raise NacosClientError(
            "The config changed after it was read; read it again before writing.",
            "conflict",
            {"expected_version": expected_version, "actual_version": actual_version},
        )


def _ensure_write_accepted(result: dict, action: str) -> None:
    if result.get("status") != "success" or result.get("data") is False or result.get("success") is False:
        raise _backend_error(result, f"Nacos {action} request was rejected.")


def _write_target(
    policy: EnvironmentPolicy,
    target: ConfigTarget,
    content: str,
    create: bool,
    cas_md5: str = "",
) -> None:
    api_format = "yaml" if target.config_format == "yml" else target.config_format
    if policy.backend == "nacos-http":
        result = _client().publish_config(
            policy.name,
            target.data_id,
            target.group,
            content,
            target.namespace_id,
            api_format,
            cas_md5=cas_md5,
        )
    elif create:
        result = _mse_client().create_config(
            target.data_id,
            target.group,
            content,
            target.namespace_id,
            api_format,
            # beta/prod are separate MSE Nacos instances.
            instance_id=_mse_instance_id(target.env),
        )
    else:
        result = _mse_client().update_config(
            target.data_id,
            target.group,
            content,
            target.namespace_id,
            api_format,
            cas_md5=cas_md5,
            instance_id=_mse_instance_id(target.env),
        )
    _ensure_write_accepted(result, "create" if create else "update")


def _delete_target(policy: EnvironmentPolicy, target: ConfigTarget) -> None:
    if policy.backend == "nacos-http":
        result = _client().delete_config(policy.name, target.data_id, target.group, target.namespace_id)
    else:
        result = _mse_client().delete_config(
            target.data_id, target.group, target.namespace_id, _mse_instance_id(target.env)
        )
    _ensure_write_accepted(result, "delete")


def _verify_content(policy: EnvironmentPolicy, target: ConfigTarget, expected_content: str) -> str:
    expected_version = _content_version(expected_content)
    for attempt in range(VERIFY_ATTEMPTS):
        try:
            content, version = _read_target(policy, target)
            if content == expected_content:
                return version
        except NacosClientError as exc:
            if exc.error_type not in {"not_found", "unverified"}:
                raise
        if attempt + 1 < VERIFY_ATTEMPTS:
            time.sleep(VERIFY_INTERVAL_SECONDS)
    raise NacosClientError(
        "Nacos accepted the write, but the expected content could not be verified.",
        "unverified",
        {"expected_version": expected_version},
    )


def _verify_deleted(policy: EnvironmentPolicy, target: ConfigTarget) -> None:
    for attempt in range(VERIFY_ATTEMPTS):
        try:
            _read_target(policy, target)
        except NacosClientError as exc:
            if exc.error_type == "not_found":
                return
            if exc.error_type != "unverified":
                raise
        if attempt + 1 < VERIFY_ATTEMPTS:
            time.sleep(VERIFY_INTERVAL_SECONDS)
    raise NacosClientError(
        "Nacos accepted the delete, but the config still exists.",
        "unverified",
    )


async def aliyun_mse_list_configs(
    namespace_id: str = "",
    group: str = "",
    data_id: str = "",
    page_no: int = 1,
    page_size: int = 20,
    instance_id: str = "",
) -> dict:
    """读取阿里云 MSE Nacos 配置列表；只读，不会写入云端配置。"""
    try:
        result = _mse_client().list_configs(namespace_id, group, data_id, page_no, page_size, instance_id)
        logger.info(
            f"Aliyun MSE Nacos configs listed: namespace={namespace_id}, "
            f"group={group}, data_id={data_id}, page_no={page_no}, page_size={page_size}"
        )
        return _with_env(ALIYUN_MSE_ENV_NAME, result)
    except Exception as exc:
        logger.error(f"Aliyun MSE Nacos list configs failed: error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def aliyun_mse_get_config(
    data_id: str = "",
    group: str = DEFAULT_GROUP,
    namespace_id: str = "",
    instance_id: str = "",
) -> dict:
    """读取阿里云 MSE Nacos 单个配置项；按 dataId、group 和 namespace_id 定位。"""
    try:
        result = _mse_client().get_config(data_id, group, namespace_id, instance_id)
        logger.info(f"Aliyun MSE Nacos config read: namespace={namespace_id}, group={group}, data_id={data_id}")
        return _with_env(ALIYUN_MSE_ENV_NAME, result)
    except Exception as exc:
        logger.error(f"Aliyun MSE Nacos get config failed: data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def aliyun_mse_list_clusters(page_no: int = 1, page_size: int = 20) -> dict:
    """列出阿里云 MSE 集群，用于发现 Nacos instance_id；只读。"""
    try:
        result = _mse_client().list_clusters(page_no, page_size)
        logger.info(f"Aliyun MSE clusters listed: page_no={page_no}, page_size={page_size}")
        return _with_env(ALIYUN_MSE_ENV_NAME, result)
    except Exception as exc:
        logger.error(f"Aliyun MSE list clusters failed: error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_env_status() -> list[dict] | dict:
    """查看已配置的 Nacos 环境和 accessToken 缓存状态；不会返回密码。"""
    try:
        status = [{"backend": "nacos-http", **item} for item in _client().environment_status()]
        if mse_nacos_client is not None:
            status.extend(_mse_status(env_name) for env_name in MSE_ENV_NAMES)
        return sorted(status, key=lambda item: item["env"])
    except Exception as exc:
        return _tool_error(exc)


async def nacos_query_variables(env: str = "", key: str = "", value: str = "") -> dict:
    """查询环境变量；env、key、value 均可省略。

    Nacos 配置内容中的 `${xxx}` 表示变量占位符；需要获取 xxx 的实际值时，
    应调用本工具按 key 查询。参数有值时使用不区分大小写的模糊匹配；
    全部省略时返回四套环境的全部变量。
    """
    try:
        env_name = _normalize_env_name(env)
        key_filter = str(key or "").casefold()
        value_filter = str(value or "").casefold()
        # 变量文件由部署方导出后放入 variables/<env>.json。
        records = _load_variables()
        matches = [
            item
            for item in records
            if (not env_name or env_name in str(item.get("env", "")).casefold())
            and (not key_filter or key_filter in str(item.get("key", "")).casefold())
            and (not value_filter or value_filter in str(item.get("value", "")).casefold())
        ]
        return {
            "status": "success",
            "env": env_name,
            "key": key or "",
            "value": value or "",
            "total_count": len(matches),
            "variables": matches,
        }
    except Exception as exc:
        logger.error(
            f"Variables query failed: env={env}, key={key}, error={truncate_for_log(exc)}"
        )
        return _tool_error(exc)


async def nacos_list_namespaces(env: str = "dev") -> dict:
    """列出指定 Nacos 环境中的命名空间。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            raise NacosClientError(
                f"{env_name} environment is backed by Alibaba Cloud MSE; list namespaces is not supported by this tool.",
                "unsupported",
            )
        result = _client().list_namespaces(env_name)
        logger.info(f"Nacos namespaces listed: env={env_name}")
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos list namespaces failed: env={env}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_list_configs(
    env: str = "dev",
    namespace_id: str = "",
    group: str = "",
    data_id: str = "",
    page_no: int = 1,
    page_size: int = 20,
) -> dict:
    """按命名空间、分组和 dataId 搜索 Nacos 配置项，支持分页。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            namespace_id = _mse_namespace_id(env_name, namespace_id)
            group = _mse_group(env_name, group)
            data_id = _resolve_beta_data_id(data_id)
            result = _mse_client().list_configs(
                namespace_id, group, data_id, page_no, page_size, _mse_instance_id(env_name)
            )
            logger.info(
                f"Aliyun MSE Nacos configs listed via {env_name} env: namespace={namespace_id}, "
                f"group={group}, data_id={data_id}, page_no={page_no}, page_size={page_size}"
            )
            return _with_backend(env_name, "aliyun-mse", result)
        result = _client().list_configs(env_name, namespace_id, group, data_id, page_no, page_size)
        logger.info(
            f"Nacos configs listed: env={env_name}, namespace={namespace_id}, "
            f"group={group}, data_id={data_id}, page_no={page_no}, page_size={page_size}"
        )
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos list configs failed: env={env}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_get_config(
    env: str = "dev",
    data_id: str = "",
    group: str = DEFAULT_GROUP,
    namespace_id: str = "",
) -> dict:
    """读取单个 Nacos 配置项，按 dataId、group 和 namespace_id 定位。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            namespace_id = _mse_namespace_id(env_name, namespace_id)
            group = _mse_group(env_name, group)
            data_id = _resolve_beta_data_id(data_id)
            result = _mse_client().get_config(data_id, group, namespace_id, _mse_instance_id(env_name))
            logger.info(f"Aliyun MSE Nacos config read via {env_name} env: namespace={namespace_id}, group={group}, data_id={data_id}")
            return _with_backend(env_name, "aliyun-mse", result)
        result = _client().get_config(env_name, data_id, group, namespace_id)
        logger.info(f"Nacos config read: env={env_name}, namespace={namespace_id}, group={group}, data_id={data_id}")
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos get config failed: env={env}, data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_search_config(
    env: str = "dev",
    keyword: str = "",
    namespace_id: str = "",
    group: str = DEFAULT_GROUP,
    include_content: bool = True,
    max_matches: int = 5,
    page_size: int = 100,
) -> dict:
    """按关键词快速搜索 Nacos 配置；beta 自动走阿里云 MSE，可直接返回匹配配置内容。"""
    try:
        if not keyword:
            raise NacosClientError("Missing required parameter: keyword", "validation")

        max_matches = max(1, min(max_matches, 20))
        page_size = max(1, min(page_size, 500))

        env_name = _validate_known_env(env)

        if _is_mse_env(env_name):
            backend = "aliyun-mse"
            namespace_id = _mse_namespace_id(env_name, namespace_id)
            group = _mse_group(env_name, group)
            # MSE's data_id filter is an exact lookup in this API. Fetch metadata first so
            # short service keywords (for example "zybang") can resolve to any exact Data ID.
            list_result, raw_items = _list_all_mse_config_items(
                namespace_id, group, page_size, _mse_instance_id(env_name)
            )
            candidates = [_normalize_config_item(item, namespace_id, group) for item in raw_items]
            all_matches = [item for item in candidates if _matches_data_id(item, keyword)]
            matches = all_matches[:max_matches]
            # Read content only for a unique Data ID; this prevents an ambiguous keyword
            # from silently returning the wrong configuration.
            if include_content and len(all_matches) == 1:
                item = matches[0]
                content_result = _mse_client().get_config(
                    item["data_id"], item["group"] or group, item["namespace_id"], _mse_instance_id(env_name)
                )
                item["content"] = _content_from_config_result(content_result)
                _copy_content_diagnostics(item, content_result)
            elif len(all_matches) > 1:
                for item in matches:
                    item["content_read_status"] = "ambiguous_data_id"
                    item["content_read_message"] = (
                        "Keyword matched multiple Data IDs; provide the precise data_id to read one configuration."
                    )
            if include_content and len(all_matches) > 1:
                logger.info(
                    f"Nacos quick search via {env_name} MSE found ambiguous Data IDs: keyword={keyword}, "
                    f"namespace={namespace_id}, group={group}, matches={len(matches)}"
                )
            logger.info(
                f"Nacos quick search via {env_name} MSE: keyword={keyword}, namespace={namespace_id}, "
                f"group={group}, matches={len(matches)}"
            )
            return _search_summary_result(env_name, backend, keyword, namespace_id, group, list_result, matches)

        backend = "nacos-http"
        list_result = _client().list_configs(env_name, namespace_id, group, keyword, 1, page_size)
        raw_items = _extract_config_items(list_result)
        candidates = [_normalize_config_item(item, namespace_id, group) for item in raw_items]
        matches = [item for item in candidates if _matches_keyword(item, keyword)][:max_matches]
        resolved_data_id = _resolve_beta_data_id(keyword)
        if not matches and resolved_data_id != keyword:
            try:
                content_result = _client().get_config(env_name, resolved_data_id, group, namespace_id)
                matches = [_resolved_data_id_match(keyword, group, namespace_id, content_result)]
                logger.info(
                    f"Nacos quick search via {env_name} direct data_id fallback: keyword={keyword}, "
                    f"data_id={resolved_data_id}, namespace={namespace_id}, group={group}"
                )
            except NacosClientError as exc:
                logger.info(
                    f"Nacos quick search direct data_id fallback missed: env={env_name}, "
                    f"keyword={keyword}, data_id={resolved_data_id}, error={truncate_for_log(exc)}"
                )
        if include_content:
            for item in matches:
                if "content" in item:
                    continue
                content_result = _client().get_config(env_name, item["data_id"], item["group"] or group, item["namespace_id"])
                item["content"] = _content_from_config_result(content_result)
                _copy_content_diagnostics(item, content_result)
        logger.info(
            f"Nacos quick search: env={env_name}, keyword={keyword}, namespace={namespace_id}, "
            f"group={group}, matches={len(matches)}"
        )
        return _search_summary_result(env_name, backend, keyword, namespace_id, group, list_result, matches)
    except Exception as exc:
        logger.error(f"Nacos quick search failed: env={env}, keyword={keyword}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_publish_config(
    env: str = "dev",
    data_id: str = "",
    group: str = DEFAULT_GROUP,
    content: str = "",
    namespace_id: str = "",
    config_type: str = "text",
    description: str = "",
    config_tags: str = "",
) -> dict:
    """创建或更新单个 Nacos 配置项；会写入所选环境。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            return _readonly_mse_error(env_name, "publish_config")
        result = _client().publish_config(
            env_name,
            data_id=data_id,
            group=group,
            content=content,
            namespace_id=namespace_id,
            config_type=config_type,
            description=description,
            config_tags=config_tags,
        )
        logger.info(
            f"Nacos config published: env={env_name}, namespace={namespace_id}, "
            f"group={group}, data_id={data_id}, type={config_type}, content_length={len(content)}"
        )
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos publish config failed: env={env}, data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_delete_config(
    env: str = "dev",
    data_id: str = "",
    group: str = DEFAULT_GROUP,
    namespace_id: str = "",
) -> dict:
    """删除单个 Nacos 配置项；会写入所选环境。"""
    try:
        env_name = _validate_known_env(env)
        # 删除与发布保持同一写权限边界，beta/prod 的 MSE 接入继续只读。
        if _is_mse_env(env_name):
            return _readonly_mse_error(env_name, "delete_config")
        result = _client().delete_config(env_name, data_id, group, namespace_id)
        logger.info(
            f"Nacos config deleted: env={env_name}, namespace={namespace_id}, "
            f"group={group}, data_id={data_id}"
        )
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos delete config failed: env={env}, data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_list_config_history(
    env: str = "dev",
    data_id: str = "",
    group: str = DEFAULT_GROUP,
    namespace_id: str = "",
    page_no: int = 1,
    page_size: int = 20,
) -> dict:
    """查询单个 Nacos 配置项的变更历史，按 dataId、group 和 namespace_id 定位。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            raise NacosClientError(
                f"{env_name} environment is backed by Alibaba Cloud MSE; history is not supported by this tool.",
                "unsupported",
            )
        result = _client().list_config_history(env_name, data_id, group, namespace_id, page_no, page_size)
        logger.info(f"Nacos config history listed: env={env_name}, namespace={namespace_id}, group={group}, data_id={data_id}")
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos list config history failed: env={env}, data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_get_config_history(env: str = "dev", nid: str = "") -> dict:
    """读取单条 Nacos 配置历史记录，按历史记录 nid 定位。"""
    try:
        env_name = _validate_known_env(env)
        if _is_mse_env(env_name):
            raise NacosClientError(
                f"{env_name} environment is backed by Alibaba Cloud MSE; history is not supported by this tool.",
                "unsupported",
            )
        result = _client().get_config_history(env_name, nid)
        logger.info(f"Nacos config history read: env={env_name}, nid={nid}")
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos get config history failed: env={env}, nid={nid}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


def _encode_cursor(offset: int) -> str:
    return base64.urlsafe_b64encode(str(offset).encode("ascii")).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str) -> int:
    if not cursor:
        return 0
    try:
        padding = "=" * (-len(cursor) % 4)
        return max(0, int(base64.urlsafe_b64decode(cursor + padding).decode("ascii")))
    except (ValueError, UnicodeDecodeError) as exc:
        raise NacosClientError("Invalid cursor.", "validation") from exc


async def nacos_list_service_configs(
    env: str = "dev",
    service: str = "",
    limit: int = 50,
    cursor: str = "",
) -> dict:
    """列出指定环境的服务配置；可按服务名筛选，不返回配置正文。"""
    try:
        policy = _environment_policy(env)
        targets = _list_all_targets(policy)
        keyword = str(service or "").strip().casefold()
        if keyword:
            targets = [
                target
                for target in targets
                if keyword in target.service.casefold() or keyword in target.data_id.casefold()
            ]
        page_size = max(1, min(int(limit), 100))
        offset = _decode_cursor(cursor)
        page = targets[offset : offset + page_size]
        next_offset = offset + len(page)
        return {
            "status": "success",
            "env": policy.name,
            "total_count": len(targets),
            "configs": [_public_metadata(target) for target in page],
            "next_cursor": _encode_cursor(next_offset) if next_offset < len(targets) else "",
        }
    except Exception as exc:
        logger.error(f"Nacos service configs list failed: env={env}, service={service}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_get_service_config(
    env: str = "dev",
    service: str = "",
    config_ref: str = "",
) -> dict:
    """读取指定环境中唯一匹配的服务配置。

    返回内容中的 `${xxx}` 是变量占位符；需要查询 xxx 的具体值时调用
    nacos_query_variables，并使用对应环境和 key 进行查询。
    """
    try:
        policy = _environment_policy(env)
        target = _resolve_target(policy, service, config_ref)
        content, version = _read_target(policy, target)
        return {
            "status": "success",
            "env": policy.name,
            "service": target.service,
            "config_ref": _encode_config_ref(target),
            "config_format": target.config_format,
            "version": version,
            "content": content,
        }
    except Exception as exc:
        logger.error(f"Nacos service config read failed: env={env}, service={service}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_create_service_config(
    service: str,
    content: str,
    env: str = "dev",
    config_format: str = "",
) -> dict:
    """在指定环境创建服务配置；已存在同名配置时拒绝覆盖。"""
    try:
        policy = _environment_policy(env)
        targets = _list_all_targets(policy)
        target = _new_target(policy, service, config_format)
        requested_keys = _logical_service_keys(target)
        collisions = [
            existing
            for existing in targets
            if existing.data_id.casefold() == target.data_id.casefold()
            or requested_keys.intersection(_logical_service_keys(existing))
        ]
        if collisions:
            raise NacosClientError(
                f"Service '{service}' already exists in {policy.name}; use update instead.",
                "already_exists",
                {"candidates": [_public_metadata(existing) for existing in collisions]},
            )
        validated_content = _validate_content(content, target.config_format)
        # HTTP v1 的发布接口是 upsert；全量预检和写后读回用于降低并发覆盖风险。
        _write_target(policy, target, validated_content, create=True)
        version = _verify_content(policy, target, validated_content)
        logger.info(f"Nacos service config created: env={policy.name}, service={target.service}")
        return {
            "status": "success",
            "action": "created",
            "env": policy.name,
            "service": target.service,
            "config_ref": _encode_config_ref(target),
            "config_format": target.config_format,
            "version": version,
        }
    except Exception as exc:
        logger.error(f"Nacos service config create failed: env={env}, service={service}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_update_service_config(
    content: str,
    env: str = "dev",
    service: str = "",
    expected_version: str = "",
    config_ref: str = "",
) -> dict:
    """更新指定环境中唯一匹配的服务配置，并可校验读取时的版本。"""
    try:
        policy = _environment_policy(env)
        target = _resolve_target(policy, service, config_ref)
        actual_content, _ = _read_target(policy, target)
        _assert_expected_version(expected_version, actual_content)
        validated_content = _validate_content(content, target.config_format)
        _write_target(
            policy,
            target,
            validated_content,
            create=False,
            cas_md5=_content_md5(actual_content),
        )
        version = _verify_content(policy, target, validated_content)
        logger.info(f"Nacos service config updated: env={policy.name}, service={target.service}")
        return {
            "status": "success",
            "action": "updated",
            "env": policy.name,
            "service": target.service,
            "config_ref": _encode_config_ref(target),
            "config_format": target.config_format,
            "version": version,
        }
    except Exception as exc:
        logger.error(f"Nacos service config update failed: env={env}, service={service}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


async def nacos_delete_service_config(
    env: str = "dev",
    service: str = "",
    expected_version: str = "",
    config_ref: str = "",
) -> dict:
    """删除指定环境中唯一匹配的服务配置，并确认配置最终不存在。"""
    try:
        policy = _environment_policy(env)
        target = _resolve_target(policy, service, config_ref)
        actual_content, _ = _read_target(policy, target)
        _assert_expected_version(expected_version, actual_content)
        _delete_target(policy, target)
        _verify_deleted(policy, target)
        logger.info(f"Nacos service config deleted: env={policy.name}, service={target.service}")
        return {
            "status": "success",
            "action": "deleted",
            "env": policy.name,
            "service": target.service,
        }
    except Exception as exc:
        logger.error(f"Nacos service config delete failed: env={env}, service={service}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


def _build_environments() -> dict[str, NacosEnvironment]:
    # dev/test 共用一个接入地址，可用 NACOS_DEV_* / NACOS_TEST_* 单独覆盖。
    nacos_url = os.getenv("NACOS_URL", DEFAULT_NACOS_URL)
    nacos_username = os.getenv("NACOS_USERNAME", DEFAULT_NACOS_USERNAME)
    nacos_password = os.getenv("NACOS_PASSWORD", DEFAULT_NACOS_PASSWORD)
    return {
        "dev": NacosEnvironment(
            "dev", os.getenv("NACOS_DEV_URL", nacos_url),
            os.getenv("NACOS_DEV_USERNAME", nacos_username),
            os.getenv("NACOS_DEV_PASSWORD", nacos_password),
        ),
        "test": NacosEnvironment(
            "test", os.getenv("NACOS_TEST_URL", nacos_url),
            os.getenv("NACOS_TEST_USERNAME", nacos_username),
            os.getenv("NACOS_TEST_PASSWORD", nacos_password),
        ),
    }


def configure(
    aliyun_mse_access_key_id: str = "",
    aliyun_mse_access_key_secret: str = "",
    log_dir: str = "",
) -> tuple[NacosClient, AliyunMseNacosClient | None]:
    """初始化底层客户端；MCP server 与 skill CLI 都调用这里，环境与凭据来源保持一致。"""
    global nacos_client, mse_nacos_client
    mse_region_id = os.getenv("ALIYUN_MSE_REGION_ID", DEFAULT_ALIYUN_MSE_REGION_ID)
    mse_instance_id = os.getenv("ALIYUN_MSE_INSTANCE_ID", DEFAULT_ALIYUN_MSE_INSTANCE_ID)
    mse_endpoint = os.getenv("ALIYUN_MSE_ENDPOINT", DEFAULT_ALIYUN_MSE_ENDPOINT)
    setup_logging("nacos-mcp", log_dir)
    nacos_client = NacosClient(_build_environments())
    if aliyun_mse_access_key_id or aliyun_mse_access_key_secret:
        mse_nacos_client = AliyunMseNacosClient(
            access_key_id=aliyun_mse_access_key_id,
            access_key_secret=aliyun_mse_access_key_secret,
            # MSE 拓扑由部署方通过环境变量提供，AccessKey 保持为启动参数。
            region_id=mse_region_id,
            instance_id=mse_instance_id,
            endpoint=mse_endpoint,
        )
    else:
        mse_nacos_client = None
    logger.info(
        f"Nacos MCP initialized: envs={','.join(nacos_client.environment_names())}, "
        f"local_url={NacosEnvironment('dev', DEFAULT_NACOS_URL, DEFAULT_NACOS_USERNAME, '').normalized_base_url()}, "
        f"mse_envs={','.join(MSE_ENV_NAMES)}, "
        f"aliyun_mse_enabled={mse_nacos_client is not None}, "
        f"aliyun_mse_region={mse_region_id}, "
        f"aliyun_mse_instance_id={mse_instance_id}"
    )
    return nacos_client, mse_nacos_client


@dataclass(frozen=True)
class ToolSpec:
    """一个对外工具的声明：处理函数即唯一实现，适配层只负责协议与参数转换。"""

    name: str
    handler: Callable[..., Awaitable[dict]]


TOOL_SPECS: tuple[ToolSpec, ...] = (
    ToolSpec("nacos_query_variables", nacos_query_variables),
    ToolSpec("nacos_list_service_configs", nacos_list_service_configs),
    ToolSpec("nacos_get_service_config", nacos_get_service_config),
    ToolSpec("nacos_create_service_config", nacos_create_service_config),
    ToolSpec("nacos_update_service_config", nacos_update_service_config),
    ToolSpec("nacos_delete_service_config", nacos_delete_service_config),
)
TOOLS_BY_NAME: dict[str, ToolSpec] = {spec.name: spec for spec in TOOL_SPECS}


def validate_arguments(spec: ToolSpec, arguments: dict) -> None:
    """拒绝未知参数，避免拼写错误被静默当成默认参数。

    MCP SDK 的参数模型默认丢弃多余字段，因此 `{"en": "dev"}` 会让
    nacos_query_variables 按全部省略执行，返回四套环境变量（含明文密码）。
    SDK 在进入工具函数前就丢掉未知字段，只能由调用方在调用前显式校验。
    """
    allowed = set(inspect.signature(spec.handler, eval_str=True).parameters)
    unexpected = sorted(set(arguments) - allowed)
    if unexpected:
        raise ValueError(
            f"未知参数: {', '.join(unexpected)}；{spec.name} 支持: {', '.join(sorted(allowed))}"
        )


def tool_callable(spec: ToolSpec) -> Callable[..., Awaitable[dict]]:
    """返回可直接注册的工具函数：保留原签名供 schema 推导，供两个适配层共用。

    Nacos 的工具函数本身已把异常转成 status=failed 的结构化结果，这里不再包一层，
    避免错误类型被二次改写。
    """
    handler = spec.handler

    async def tool(**kwargs) -> dict:
        return await handler(**kwargs)

    tool.__name__ = spec.name
    tool.__doc__ = spec.handler.__doc__
    # SDK 用 inspect.signature 生成 input schema；这里显式暴露底层签名而不是 **kwargs。
    tool.__signature__ = inspect.signature(spec.handler, eval_str=True)
    return tool

