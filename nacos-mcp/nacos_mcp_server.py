#!/usr/bin/env python3
"""
Nacos MCP 服务。

工具:
  - nacos_env_status: 查看已配置的 Nacos 环境和 accessToken 缓存状态，不返回密码。
  - nacos_list_namespaces: 列出指定 Nacos 环境中的命名空间。
  - nacos_list_configs: 按命名空间、分组和 dataId 搜索 Nacos 配置项。
  - nacos_get_config: 读取单个 Nacos 配置项。
  - nacos_search_config: 按关键词快速搜索配置并可直接读取匹配内容。
  - nacos_publish_config: 创建或更新单个 Nacos 配置项。
  - nacos_list_config_history: 查询单个 Nacos 配置项的变更历史。
  - nacos_get_config_history: 读取单条 Nacos 配置历史记录。
"""

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen as urllib_urlopen

from mcp.server.fastmcp import FastMCP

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
# 环境接入信息不内置到仓库：由部署方通过环境变量或启动参数注入。
DEFAULT_NACOS_URL = os.getenv("NACOS_URL", "")
DEFAULT_NACOS_USERNAME = os.getenv("NACOS_USERNAME", "")
DEFAULT_NACOS_PASSWORD = os.getenv("NACOS_PASSWORD", "")
DEFAULT_ALIYUN_MSE_ACCESS_KEY_ID = os.getenv("ALIYUN_MSE_ACCESS_KEY_ID", "")
DEFAULT_ALIYUN_MSE_ACCESS_KEY_SECRET = os.getenv("ALIYUN_MSE_ACCESS_KEY_SECRET", "")
DEFAULT_ALIYUN_MSE_REGION_ID = os.getenv("ALIYUN_MSE_REGION_ID", "")
DEFAULT_ALIYUN_MSE_ENDPOINT = os.getenv("ALIYUN_MSE_ENDPOINT", "")
DEFAULT_ALIYUN_MSE_INSTANCE_ID = os.getenv("ALIYUN_MSE_INSTANCE_ID", "")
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
    def __init__(self, message: str, error_type: str = "runtime"):
        super().__init__(message)
        self.error_type = error_type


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
        search: str = "accurate",
    ) -> dict:
        params = {
            "search": search or "accurate",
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
    ) -> dict:
        self._validate_required("data_id", data_id)
        self._validate_required("group", group)
        self._validate_required("content", content)
        body = {
            "dataId": data_id,
            "group": group,
            "tenant": namespace_id,
            "content": content,
            "type": config_type or "text",
        }
        if config_tags:
            body["configTags"] = config_tags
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
        try:
            with self._urlopen(req, timeout=self._timeout) as response:
                return response.read()
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace") if hasattr(exc, "read") else str(exc)
            error_type = "auth" if exc.code in (401, 403) and authenticated else "http"
            raise NacosClientError(f"Nacos HTTP {exc.code}: {detail}", error_type) from exc
        except URLError as exc:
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
        response = self._sdk_client.list_nacos_configs(request)
        return self._normalize_response(response)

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
        response = self._sdk_client.get_nacos_config(request)
        return self._normalize_response(response)

    def list_clusters(self, page_no: int = 1, page_size: int = 20) -> dict:
        if mse_models is None:
            raise NacosClientError("Alibaba Cloud MSE SDK is not installed.", "dependency")
        request = mse_models.ListClustersRequest(
            region_id=self.region_id,
            page_num=max(1, page_no),
            page_size=max(1, min(page_size, 500)),
        )
        response = self._sdk_client.list_clusters(request)
        return self._normalize_response(response)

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


mcp = FastMCP("nacos-mcp")
nacos_client: NacosClient | None = None
mse_nacos_client: AliyunMseNacosClient | None = None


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
    return {
        "status": "failed",
        "error_type": error_type,
        "message": str(exc),
    }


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


def _extract_total_count(result: dict) -> int:
    """从 Nacos/MSE 返回结构中读取 totalCount，兼容外层被包装的情况。"""
    if not isinstance(result, dict):
        return 0
    candidates = [result]
    nested = result.get("data")
    if isinstance(nested, dict):
        candidates.append(nested)
    for candidate in candidates:
        for key in ("totalCount", "total_count"):
            value = candidate.get(key)
            if value is None:
                continue
            try:
                return int(value)
            except (TypeError, ValueError):
                return 0
    return 0


def _to_blur_pattern(value: str) -> str:
    """Nacos 2.x 的 blur 模式需要显式通配符，这里统一补齐为前后模糊。"""
    text = str(value or "").strip()
    if not text:
        return ""
    if "*" in text or "?" in text:
        return text
    return f"*{text}*"


def _annotate_list_result(result: dict, extra: dict) -> dict:
    if not isinstance(result, dict):
        return result
    data = result.get("data")
    if not isinstance(data, dict):
        data = {}
        result["data"] = data
    data.update(extra)
    return result


def _match_content_keys(content: str, keyword: str) -> list[str]:
    """在配置正文中查找 key 名包含关键词的行，只返回 key，不回传值。"""
    needle = str(keyword or "").strip().lower()
    if not content or not needle:
        return []
    matched: list[str] = []
    stack: list[tuple[int, str]] = []
    for line in str(content).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith("//"):
            continue
        indent = len(line) - len(line.lstrip(" "))
        candidates = [index for index in (stripped.find(":"), stripped.find("=")) if index > 0]
        separator_index = min(candidates) if candidates else -1
        if separator_index <= 0:
            continue
        key = stripped[:separator_index].strip()
        if not key or " " in key:
            continue
        while stack and stack[-1][0] >= indent:
            stack.pop()
        full_key = ".".join([parent for _, parent in stack] + [key])
        stack.append((indent, key))
        if needle in full_key.lower() and full_key not in matched:
            matched.append(full_key)
    return matched


def _scan_configs_by_content(
    env_name: str,
    namespace_id: str,
    group: str,
    keyword: str,
    page_size: int,
    max_configs: int,
    use_mse: bool,
    include_content: bool = False,
) -> dict:
    """逐条扫描配置正文，按 key 级命中返回结果，用于定位配置项内部的 key。"""
    client = _mse_client() if use_mse else _client()
    scanned = 0
    truncated = False
    matches: list[dict] = []
    page_no = 1
    while scanned < max_configs:
        if use_mse:
            list_result = client.list_configs(namespace_id, group, "", page_no, min(page_size, 500))
        else:
            list_result = client.list_configs(env_name, namespace_id, group, "*", page_no, min(page_size, 500), search="blur")
        raw_items = _extract_config_items(list_result)
        if not raw_items:
            break
        for raw in raw_items:
            if scanned >= max_configs:
                truncated = True
                break
            scanned += 1
            item = _normalize_config_item(raw, namespace_id, group)
            content = _content_from_config_result(raw) if isinstance(raw, dict) else ""
            if not content:
                try:
                    if use_mse:
                        content_result = client.get_config(item["data_id"], item["group"] or DEFAULT_GROUP, item["namespace_id"])
                    else:
                        content_result = client.get_config(env_name, item["data_id"], item["group"] or DEFAULT_GROUP, item["namespace_id"])
                    content = _content_from_config_result(content_result)
                except NacosClientError:
                    continue
            matched_keys = _match_content_keys(content, keyword)
            if not matched_keys:
                continue
            entry = {
                "data_id": item["data_id"],
                "group": item["group"],
                "namespace_id": item["namespace_id"],
                "matched_in": "content",
                "matched_keys": matched_keys,
                "resolved_from": keyword,
            }
            if include_content:
                entry["content"] = content
            matches.append(entry)
        total_count = _extract_total_count(list_result)
        if total_count and scanned >= total_count:
            break
        page_no += 1
    return {"matches": matches, "scanned": scanned, "truncated": truncated}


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
    extra: dict | None = None,
) -> dict:
    summary = {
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
    if extra:
        summary.update(extra)
    return summary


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


@mcp.tool()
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


@mcp.tool()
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


@mcp.tool()
async def aliyun_mse_list_clusters(page_no: int = 1, page_size: int = 20) -> dict:
    """列出阿里云 MSE 集群，用于发现 Nacos instance_id；只读。"""
    try:
        result = _mse_client().list_clusters(page_no, page_size)
        logger.info(f"Aliyun MSE clusters listed: page_no={page_no}, page_size={page_size}")
        return _with_env(ALIYUN_MSE_ENV_NAME, result)
    except Exception as exc:
        logger.error(f"Aliyun MSE list clusters failed: error={truncate_for_log(exc)}")
        return _tool_error(exc)


@mcp.tool()
async def nacos_env_status() -> list[dict] | dict:
    """查看已配置的 Nacos 环境和 accessToken 缓存状态；不会返回密码。"""
    try:
        status = [{"backend": "nacos-http", **item} for item in _client().environment_status()]
        if mse_nacos_client is not None:
            status.extend(_mse_status(env_name) for env_name in MSE_ENV_NAMES)
        return sorted(status, key=lambda item: item["env"])
    except Exception as exc:
        return _tool_error(exc)


@mcp.tool()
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


@mcp.tool()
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
            result = _mse_client().list_configs(namespace_id, group, data_id, page_no, page_size)
            logger.info(
                f"Aliyun MSE Nacos configs listed via {env_name} env: namespace={namespace_id}, "
                f"group={group}, data_id={data_id}, page_no={page_no}, page_size={page_size}"
            )
            return _with_backend(env_name, "aliyun-mse", result)
        match_mode = "accurate"
        if data_id and "*" in str(data_id):
            result = _client().list_configs(env_name, namespace_id, group, data_id, page_no, page_size, search="blur")
            match_mode = "blur"
        else:
            result = _client().list_configs(env_name, namespace_id, group, data_id, page_no, page_size)
            # Nacos 2.x 的 accurate 模式只支持 dataId 全等，前缀/片段查询会静默返回 0 条
            if data_id and _extract_total_count(result) == 0:
                pattern = _to_blur_pattern(data_id)
                result = _client().list_configs(env_name, namespace_id, group, pattern, page_no, page_size, search="blur")
                match_mode = "blur"
                _annotate_list_result(result, {"requested_data_id": data_id, "data_id_pattern": pattern})
        _annotate_list_result(result, {"match_mode": match_mode})
        logger.info(
            f"Nacos configs listed: env={env_name}, namespace={namespace_id}, "
            f"group={group}, data_id={data_id}, page_no={page_no}, page_size={page_size}, match_mode={match_mode}"
        )
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos list configs failed: env={env}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


@mcp.tool()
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
            result = _mse_client().get_config(data_id, group, namespace_id)
            logger.info(f"Aliyun MSE Nacos config read via {env_name} env: namespace={namespace_id}, group={group}, data_id={data_id}")
            return _with_backend(env_name, "aliyun-mse", result)
        result = _client().get_config(env_name, data_id, group, namespace_id)
        logger.info(f"Nacos config read: env={env_name}, namespace={namespace_id}, group={group}, data_id={data_id}")
        return _with_backend(env_name, "nacos-http", result)
    except Exception as exc:
        logger.error(f"Nacos get config failed: env={env}, data_id={data_id}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


@mcp.tool()
async def nacos_search_config(
    env: str = "dev",
    keyword: str = "",
    namespace_id: str = "",
    group: str = DEFAULT_GROUP,
    include_content: bool = True,
    max_matches: int = 5,
    page_size: int = 100,
    search_content: bool = True,
    max_scan_configs: int = 200,
) -> dict:
    """按关键词快速搜索 Nacos 配置；beta 自动走阿里云 MSE，可直接返回匹配配置内容。"""
    try:
        if not keyword:
            raise NacosClientError("Missing required parameter: keyword", "validation")

        max_matches = max(1, min(max_matches, 20))
        page_size = max(1, min(page_size, 500))
        max_scan_configs = max(0, min(max_scan_configs, 2000))

        env_name = _validate_known_env(env)

        if _is_mse_env(env_name):
            backend = "aliyun-mse"
            namespace_id = _mse_namespace_id(env_name, namespace_id)
            group = _mse_group(env_name, group)
            resolved_data_id = _resolve_beta_data_id(keyword)
            if resolved_data_id != keyword:
                try:
                    content_result = _mse_client().get_config(resolved_data_id, group, namespace_id)
                    match = _resolved_data_id_match(keyword, group, namespace_id, content_result)
                    logger.info(
                        f"Nacos quick search via {env_name} MSE direct mapping: keyword={keyword}, "
                        f"data_id={resolved_data_id}, namespace={namespace_id}, group={group}"
                    )
                    return _search_summary_result(
                        env_name,
                        backend,
                        keyword,
                        namespace_id,
                        group,
                        {"total_count": 1},
                        [match],
                        {"name_search_mode": "resolved_data_id"},
                    )
                except NacosClientError as exc:
                    # 猜出来的 dataId 不存在时继续按列表检索，不能整体报错中断
                    logger.info(
                        f"Nacos quick search MSE direct mapping missed: env={env_name}, "
                        f"keyword={keyword}, data_id={resolved_data_id}, error={truncate_for_log(exc)}"
                    )

            list_result = _mse_client().list_configs(namespace_id, group, keyword, 1, page_size)
            raw_items = _extract_config_items(list_result)
            candidates = [_normalize_config_item(item, namespace_id, group) for item in raw_items]
            matches = [item for item in candidates if _matches_keyword(item, keyword)][:max_matches]
            content_scan = None
            if not matches and search_content and max_scan_configs > 0:
                content_scan = _scan_configs_by_content(
                    env_name, namespace_id, group, keyword, page_size, max_scan_configs, True, include_content
                )
                matches = content_scan["matches"][:max_matches]
            if include_content:
                for item in matches:
                    if item.get("content"):
                        continue
                    content_result = _mse_client().get_config(item["data_id"], item["group"] or group, item["namespace_id"])
                    item["content"] = _content_from_config_result(content_result)
                    _copy_content_diagnostics(item, content_result)
            logger.info(
                f"Nacos quick search via {env_name} MSE: keyword={keyword}, namespace={namespace_id}, "
                f"group={group}, matches={len(matches)}, content_scan={content_scan is not None}"
            )
            extra = {"name_search_mode": "list"}
            if content_scan is not None:
                extra["content_scan"] = {
                    "scanned_configs": content_scan["scanned"],
                    "truncated": content_scan["truncated"],
                }
            return _search_summary_result(env_name, backend, keyword, namespace_id, group, list_result, matches, extra)

        backend = "nacos-http"
        # 关键词检索默认走 blur + 通配符，否则 Nacos 2.x 会当成 dataId 全等匹配
        pattern = _to_blur_pattern(keyword)
        list_result = _client().list_configs(env_name, namespace_id, group, pattern, 1, page_size, search="blur")
        raw_items = _extract_config_items(list_result)
        candidates = [_normalize_config_item(item, namespace_id, group) for item in raw_items]
        matches = [item for item in candidates if _matches_keyword(item, keyword)][:max_matches]
        name_search_mode = "blur"
        resolved_data_id = _resolve_beta_data_id(keyword)
        if not matches and resolved_data_id != keyword:
            try:
                content_result = _client().get_config(env_name, resolved_data_id, group, namespace_id)
                matches = [_resolved_data_id_match(keyword, group, namespace_id, content_result)]
                name_search_mode = "resolved_data_id"
                logger.info(
                    f"Nacos quick search via {env_name} direct data_id fallback: keyword={keyword}, "
                    f"data_id={resolved_data_id}, namespace={namespace_id}, group={group}"
                )
            except NacosClientError as exc:
                logger.info(
                    f"Nacos quick search direct data_id fallback missed: env={env_name}, "
                    f"keyword={keyword}, data_id={resolved_data_id}, error={truncate_for_log(exc)}"
                )
        content_scan = None
        if not matches and search_content and max_scan_configs > 0:
            content_scan = _scan_configs_by_content(
                env_name, namespace_id, group, keyword, page_size, max_scan_configs, False, include_content
            )
            matches = content_scan["matches"][:max_matches]
        if include_content:
            for item in matches:
                if "content" in item:
                    continue
                content_result = _client().get_config(env_name, item["data_id"], item["group"] or group, item["namespace_id"])
                item["content"] = _content_from_config_result(content_result)
                _copy_content_diagnostics(item, content_result)
        logger.info(
            f"Nacos quick search: env={env_name}, keyword={keyword}, namespace={namespace_id}, "
            f"group={group}, matches={len(matches)}, name_search_mode={name_search_mode}, "
            f"content_scan={content_scan is not None}"
        )
        extra = {"name_search_mode": name_search_mode}
        if content_scan is not None:
            extra["content_scan"] = {
                "scanned_configs": content_scan["scanned"],
                "truncated": content_scan["truncated"],
            }
        return _search_summary_result(env_name, backend, keyword, namespace_id, group, list_result, matches, extra)
    except Exception as exc:
        logger.error(f"Nacos quick search failed: env={env}, keyword={keyword}, error={truncate_for_log(exc)}")
        return _tool_error(exc)


@mcp.tool()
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


@mcp.tool()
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


@mcp.tool()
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


def _build_environments(
    dev_url: str,
    dev_username: str,
    dev_password: str,
    test_url: str,
    test_username: str,
    test_password: str,
) -> dict[str, NacosEnvironment]:
    return {
        "dev": NacosEnvironment("dev", dev_url, dev_username, dev_password),
        "test": NacosEnvironment("test", test_url, test_username, test_password),
    }


def run_mcp_mode(
    dev_url: str = DEFAULT_NACOS_URL,
    dev_username: str = DEFAULT_NACOS_USERNAME,
    dev_password: str = DEFAULT_NACOS_PASSWORD,
    test_url: str = DEFAULT_NACOS_URL,
    test_username: str = DEFAULT_NACOS_USERNAME,
    test_password: str = DEFAULT_NACOS_PASSWORD,
    aliyun_mse_access_key_id: str = DEFAULT_ALIYUN_MSE_ACCESS_KEY_ID,
    aliyun_mse_access_key_secret: str = DEFAULT_ALIYUN_MSE_ACCESS_KEY_SECRET,
    aliyun_mse_region_id: str = DEFAULT_ALIYUN_MSE_REGION_ID,
    aliyun_mse_instance_id: str = DEFAULT_ALIYUN_MSE_INSTANCE_ID,
    aliyun_mse_endpoint: str = DEFAULT_ALIYUN_MSE_ENDPOINT,
    log_dir: str = "",
):
    global nacos_client, mse_nacos_client
    setup_logging("nacos-mcp", log_dir)
    nacos_client = NacosClient(
        _build_environments(
            dev_url=dev_url,
            dev_username=dev_username,
            dev_password=dev_password,
            test_url=test_url,
            test_username=test_username,
            test_password=test_password,
        )
    )
    if aliyun_mse_access_key_id or aliyun_mse_access_key_secret:
        mse_nacos_client = AliyunMseNacosClient(
            access_key_id=aliyun_mse_access_key_id,
            access_key_secret=aliyun_mse_access_key_secret,
            region_id=aliyun_mse_region_id,
            instance_id=aliyun_mse_instance_id,
            endpoint=aliyun_mse_endpoint,
        )
    else:
        mse_nacos_client = None
    logger.info(
        f"Nacos MCP initialized: envs={','.join(nacos_client.environment_names())}, "
        f"dev_url={NacosEnvironment('dev', dev_url, dev_username, '').normalized_base_url()}, "
        f"test_url={NacosEnvironment('test', test_url, test_username, '').normalized_base_url()}, "
        f"mse_envs={','.join(MSE_ENV_NAMES)}, "
        f"aliyun_mse_enabled={mse_nacos_client is not None}, "
        f"aliyun_mse_region={aliyun_mse_region_id}, "
        f"aliyun_mse_instance_id={aliyun_mse_instance_id}"
    )
    # 审计切面放在协议分发层：所有工具都经过 call_tool，无需逐个改函数。
    audit.instrument(mcp, "nacos-mcp", source="server")
    mcp.run(transport="stdio")


def main():
    parser = argparse.ArgumentParser(description="Nacos MCP Server - read and write Nacos configuration center")
    parser.add_argument("--dev-url", default=DEFAULT_NACOS_URL, help="Dev environment Nacos console URL")
    parser.add_argument("--dev-username", default=DEFAULT_NACOS_USERNAME, help="Dev environment Nacos username")
    parser.add_argument("--dev-password", default=DEFAULT_NACOS_PASSWORD, help="Dev environment Nacos password")
    parser.add_argument("--test-url", default=DEFAULT_NACOS_URL, help="Test environment Nacos console URL")
    parser.add_argument("--test-username", default=DEFAULT_NACOS_USERNAME, help="Test environment Nacos username")
    parser.add_argument("--test-password", default=DEFAULT_NACOS_PASSWORD, help="Test environment Nacos password")
    parser.add_argument("--aliyun-mse-access-key-id", default=DEFAULT_ALIYUN_MSE_ACCESS_KEY_ID, help="Alibaba Cloud AccessKey ID for MSE Nacos")
    parser.add_argument("--aliyun-mse-access-key-secret", default=DEFAULT_ALIYUN_MSE_ACCESS_KEY_SECRET, help="Alibaba Cloud AccessKey Secret for MSE Nacos")
    parser.add_argument("--aliyun-mse-region-id", default=DEFAULT_ALIYUN_MSE_REGION_ID, help="Alibaba Cloud MSE region ID")
    parser.add_argument("--aliyun-mse-instance-id", default=DEFAULT_ALIYUN_MSE_INSTANCE_ID, help="Alibaba Cloud MSE Nacos instance ID")
    parser.add_argument("--aliyun-mse-endpoint", default=DEFAULT_ALIYUN_MSE_ENDPOINT, help="Alibaba Cloud MSE OpenAPI endpoint")
    parser.add_argument("--log-dir", default="", help="log output directory")
    args = parser.parse_args()

    run_mcp_mode(
        dev_url=args.dev_url,
        dev_username=args.dev_username,
        dev_password=args.dev_password,
        test_url=args.test_url,
        test_username=args.test_username,
        test_password=args.test_password,
        aliyun_mse_access_key_id=args.aliyun_mse_access_key_id,
        aliyun_mse_access_key_secret=args.aliyun_mse_access_key_secret,
        aliyun_mse_region_id=args.aliyun_mse_region_id,
        aliyun_mse_instance_id=args.aliyun_mse_instance_id,
        aliyun_mse_endpoint=args.aliyun_mse_endpoint,
        log_dir=args.log_dir,
    )


if __name__ == "__main__":
    main()
