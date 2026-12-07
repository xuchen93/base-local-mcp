#!/usr/bin/env python3
"""资产根发现（三级）单元测试 — 不依赖任何真实 JumpServer。

运行：
    uv run --with-requirements jumpserver-mcp/requirements.txt --with pytest \
        pytest jumpserver-mcp/ai-test/test_asset_root.py -v
"""
import io
import json
import os
import sys
import urllib.error

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.join(REPO_ROOT, "jumpserver-mcp"))

import jumpserver_mcp_server as srv  # noqa: E402


TARGET = "192.0.2.12"


class FakeSFTP:
    """最小 SFTP 假实现：只支持 listdir / stat / mkdir。"""

    def __init__(self, tree: dict[str, list[str]], unreadable: set[str] | None = None):
        self.tree = tree
        self.unreadable = unreadable or set()
        self.listdir_calls: list[str] = []
        self.created: list[str] = []

    def listdir(self, path: str):
        self.listdir_calls.append(path)
        if path in self.unreadable or path not in self.tree:
            raise OSError(2, "No such file or directory")
        return list(self.tree[path])

    def stat(self, path: str):
        if path not in self.tree:
            raise OSError(2, "No such file or directory")
        return type("Stat", (), {"st_size": 0, "st_mode": 0o040755})()

    def mkdir(self, path: str):
        self.created.append(path)
        self.tree[path] = []

    def close(self):
        pass


def make_manager(**kwargs) -> "srv.JumpServerManager":
    m = srv.JumpServerManager()
    m.configure("jms.example.com", 2222, "user", "pwd", TARGET, **kwargs)
    return m


def sftp_tree(nodes: dict[str, list[str]]) -> FakeSFTP:
    tree = {"/Default": sorted(nodes)}
    for node, assets in nodes.items():
        tree[f"/Default/{node}"] = assets
    return tree and FakeSFTP(tree)


# ---------------------------------------------------------------- Core API

class _FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_api_asset_and_node_tree_are_joined(monkeypatch):
    """新版 API 直接给出 address + 所属节点，一步即可拼出资产根。"""
    calls = []
    responses = [
        [{"id": "a1", "name": "example-host", "address": TARGET,
          "nodes": [{"id": "n1", "name": "release"}]}],
    ]
    def fake_urlopen(request, timeout=None):
        calls.append(request)
        return _FakeResponse(json.dumps(responses[len(calls) - 1]).encode())
    monkeypatch.setattr(srv.urllib.request, "urlopen", fake_urlopen)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    sftp = sftp_tree({"release": ["example-host"]})
    sftp.tree["/Default/release/example-host"] = []
    assert m._resolve_asset_root(sftp) == "/Default/release/example-host"
    assert calls[0].full_url.endswith("/api/v1/perms/users/self/assets/")
    assert calls[0].get_header("Authorization") == "Bearer k"


def test_api_falls_back_to_asset_account_layer(monkeypatch):
    """新版资产层下还有账号层（映射目标机 /tmp），需要再降一层。"""
    def fake_urlopen(request, timeout=None):
        return _FakeResponse(json.dumps(
            [{"id": "a1", "name": "example-host", "address": TARGET,
              "nodes": [{"id": "n1", "name": "release"}]}]
        ).encode())
    monkeypatch.setattr(srv.urllib.request, "urlopen", fake_urlopen)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    sftp = sftp_tree({"release": ["example-host"]})
    asset = "/Default/release/example-host"
    sftp.tree[asset] = ["appuser", "appuser(ssh key)"]
    sftp.tree[f"{asset}/appuser"] = ["tomcat.1", "poifiles"]
    assert m._resolve_asset_root(sftp) == f"{asset}/appuser"


def test_legacy_asset_layer_without_account_dir_is_kept(monkeypatch):
    """旧版资产层直接映射目标机根（能看到系统目录），不再降级。"""
    def fake_urlopen(request, timeout=None):
        return _FakeResponse(json.dumps(
            [{"id": "a1", "name": "asset", "address": TARGET, "nodes": [{"name": "n1"}]}]
        ).encode())
    monkeypatch.setattr(srv.urllib.request, "urlopen", fake_urlopen)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    sftp = sftp_tree({"n1": ["asset"]})
    sftp.tree["/Default/n1/asset"] = ["bin", "etc", "home", "tmp", "var"]
    assert m._resolve_asset_root(sftp) == "/Default/n1/asset"


def test_api_failure_degrades_to_listdir(monkeypatch):
    def boom(request, timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(srv.urllib.request, "urlopen", boom)
    sftp = sftp_tree({"n1": [f"real-{TARGET}"]})
    sftp.tree[f"/Default/n1/real-{TARGET}"] = ["bin", "etc", "tmp"]
    m = make_manager(api_url="https://jms.example.com", api_token="k")
    assert m._resolve_asset_root(sftp) == f"/Default/n1/real-{TARGET}"


# ---------------------------------------------------------------- 直连模式根布局

def _direct_api(monkeypatch, name="example-host", node="release"):
    def fake_urlopen(request, timeout=None):
        return _FakeResponse(json.dumps(
            [{"id": "a1", "name": name, "address": TARGET,
              "nodes": [{"id": "n1", "name": node}]}]
        ).encode())
    monkeypatch.setattr(srv.urllib.request, "urlopen", fake_urlopen)


def test_direct_mode_root_without_default_prefix(monkeypatch):
    """直连会话的 SFTP 根是 /<资产名>，没有 /Default/<节点> 前缀。"""
    _direct_api(monkeypatch)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "direct"
    sftp = FakeSFTP({
        "/": ["example-host"],
        "/example-host": ["appuser", "appuser(ssh key)"],
        "/example-host/appuser": ["tomcat.1", "poifiles"],
    })
    assert m._resolve_asset_root(sftp) == "/example-host/appuser"


def test_direct_mode_root_without_api_uses_single_candidate(monkeypatch):
    """API 不可用时，直连根只有唯一资产目录即可采用。"""
    def boom(request, timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(srv.urllib.request, "urlopen", boom)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "direct"
    sftp = FakeSFTP({
        "/": ["example-host"],
        "/example-host": ["appuser"],
        "/example-host/appuser": ["tmp"],
    })
    assert m._resolve_asset_root(sftp) == "/example-host/appuser"


def test_direct_root_ignores_default_and_ambiguous_roots(monkeypatch):
    """直连布局不认识 /Default；多资产且无 API 归属时不猜。"""
    def boom(request, timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(srv.urllib.request, "urlopen", boom)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "direct"
    sftp = FakeSFTP({"/": ["Default", "asset-a", "asset-b"]})
    with pytest.raises(RuntimeError) as exc:
        m._resolve_asset_root(sftp)
    assert "直连模式" in str(exc.value)


def test_menu_mode_does_not_fall_back_to_direct_root(monkeypatch):
    """menu 会话只认 /Default 布局，不再跨布局试探。"""
    def boom(request, timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(srv.urllib.request, "urlopen", boom)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "menu"
    sftp = FakeSFTP({
        "/": ["example-host"],
        "/example-host": ["appuser"],
        "/example-host/appuser": ["tmp"],
    })
    with pytest.raises(RuntimeError) as exc:
        m._resolve_asset_root(sftp)
    assert "/Default" in str(exc.value)


class _FakeClient:
    def __init__(self, sftp):
        self._sftp = sftp
        self.opened = 0

    def open_sftp(self):
        self.opened += 1
        return self._sftp


def test_prime_asset_root_at_connect_records_root(monkeypatch):
    """连接收尾时即确认 SFTP 根，后续操作直接用缓存。"""
    _direct_api(monkeypatch)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "direct"
    sftp = FakeSFTP({
        "/": ["example-host"],
        "/example-host": ["appuser"],
        "/example-host/appuser": ["tmp"],
    })
    m._client = _FakeClient(sftp)
    m._prime_asset_root_at_connect()
    assert m._asset_sftp_root() == "/example-host/appuser"
    assert m._asset_root_error == ""


def test_prime_asset_root_failure_is_recorded_not_raised(monkeypatch):
    """确认失败不阻断连接，但原因要记录下来供状态查询/文件工具使用。"""
    def boom(request, timeout=None):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(srv.urllib.request, "urlopen", boom)
    m = make_manager(api_url="http://jms.example.com", api_token="k")
    m._active_connect_mode = "direct"
    m._client = _FakeClient(FakeSFTP({}))
    m._prime_asset_root_at_connect()
    assert m._asset_sftp_root() == ""
    assert "直连模式" in m._asset_root_error



def test_api_login_is_automatic_when_token_missing(monkeypatch):
    requests = []
    payloads = [{"token": "bearer-token", "keyword": "Bearer"},
                [{"id": "a1", "name": "asset", "address": TARGET,
                  "nodes": [{"id": "n1", "name": "Default"}]}]]
    def fake_urlopen(request, timeout=None):
        requests.append(request)
        return _FakeResponse(json.dumps(payloads[len(requests) - 1]).encode())
    monkeypatch.setattr(srv.urllib.request, "urlopen", fake_urlopen)
    m = make_manager(api_url="http://jms.example.com")
    sftp = sftp_tree({"Default": ["asset"]})
    sftp.tree["/Default/Default/asset"] = ["bin", "etc", "tmp"]
    assert m._resolve_asset_root(sftp) == "/Default/Default/asset"
    assert requests[0].full_url.endswith("/api/v1/authentication/auth/")
    assert requests[1].get_header("Authorization") == "Bearer bearer-token"


# ---------------------------------------------------------------- listdir 兜底

def test_suffix_match_is_exact_not_substring():
    sftp = sftp_tree({
        "n1": ["asset-192.0.2.120", "asset-192.0.2.12"],
    })
    m = make_manager()
    assert m._resolve_asset_root(sftp) == "/Default/n1/asset-192.0.2.12"


def test_ambiguous_candidates_fail_with_list():
    sftp = sftp_tree({
        "n1": [f"asset-a-{TARGET}"],
        "n2": [f"asset-b-{TARGET}"],
    })
    m = make_manager()
    with pytest.raises(RuntimeError) as exc:
        m._resolve_asset_root(sftp)
    msg = str(exc.value)
    assert "asset-a" in msg and "asset-b" in msg
    assert "资产授权" in msg


def test_missing_asset_root_raises_not_silent():
    sftp = sftp_tree({"n1": ["unrelated-192.0.2.1"]})
    m = make_manager()
    with pytest.raises(RuntimeError) as exc:
        m._resolve_asset_root(sftp)
    assert TARGET in str(exc.value)
    assert m._asset_sftp_root() == ""


def test_unreadable_default_root_raises_actionable_error():
    sftp = FakeSFTP({})
    m = make_manager()
    with pytest.raises(RuntimeError) as exc:
        m._resolve_asset_root(sftp)
    assert "/Default" in str(exc.value)


# ---------------------------------------------------------------- 缓存

def test_cache_avoids_repeated_listdir():
    sftp = sftp_tree({"n1": [f"asset-{TARGET}"]})
    m = make_manager()
    m._resolve_asset_root(sftp)
    calls = len(sftp.listdir_calls)

    m._resolve_asset_root(sftp)
    assert len(sftp.listdir_calls) == calls  # 命中缓存，不再扫描


def test_invalidate_forces_rediscovery():
    sftp = sftp_tree({"n1": [f"asset-{TARGET}"]})
    m = make_manager()
    m._resolve_asset_root(sftp)
    calls = len(sftp.listdir_calls)

    m.invalidate_asset_root()
    m._resolve_asset_root(sftp)
    assert len(sftp.listdir_calls) > calls


def test_expired_cache_triggers_rediscovery(monkeypatch):
    sftp = sftp_tree({"n1": [f"asset-{TARGET}"]})
    m = make_manager()
    m._resolve_asset_root(sftp)
    calls = len(sftp.listdir_calls)

    real_monotonic = srv.time.monotonic
    monkeypatch.setattr(srv.time, "monotonic", lambda: real_monotonic() + m._asset_root_ttl + 1)
    m._resolve_asset_root(sftp)
    assert len(sftp.listdir_calls) > calls


# ---------------------------------------------------------------- 路径映射

def test_target_path_mapping_uses_resolved_root():
    m = make_manager()
    m._remember_asset_root("/Default/n1/asset-192.0.2.12", "listdir")
    mapped = m._target_path_to_sftp_path("/tmp/appuser-project/a.txt")
    assert mapped == "/Default/n1/asset-192.0.2.12/appuser-project/a.txt"


def test_mapping_without_root_raises():
    m = make_manager()
    with pytest.raises(RuntimeError):
        m._target_path_to_sftp_path("/tmp/x-ai/a.txt")


def test_parent_dir_created_only_under_asset_root():
    m = make_manager()
    sftp = FakeSFTP({"/Default/n1/asset": []})
    sftp.tree["/Default/n1/asset"] = []
    root = "/Default/n1/asset"
    m._ensure_sftp_parent_dir(sftp, f"{root}/a/b/c.txt", root)
    assert f"{root}/a" in sftp.created
    assert f"{root}/a/b" in sftp.created


# ---------------------------------------------------------------- 输出截断

def test_truncate_output_keeps_head_and_tail():
    m = make_manager()
    m._EXEC_OUTPUT_LIMIT = 1000
    text = "A" * 800 + "B" * 800
    out = m._truncate_output(text)
    assert out.startswith("A") and out.endswith("B")
    assert "已省略" in out
    assert len(out) < len(text) + 200


def test_truncate_output_passthrough_when_small():
    m = make_manager()
    assert m._truncate_output("hello") == "hello"
