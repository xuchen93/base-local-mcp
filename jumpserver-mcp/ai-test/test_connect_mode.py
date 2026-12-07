#!/usr/bin/env python3
"""connect_mode 状态机单元测试 — 不依赖真实 JumpServer / SSH。

运行：
    uv run --no-project --with-requirements jumpserver-mcp/requirements.txt --with pytest \
        pytest jumpserver-mcp/ai-test/test_connect_mode.py -v
"""
import os
import sys

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.join(REPO_ROOT, "jumpserver-mcp"))

import jumpserver_mcp_server as srv  # noqa: E402

TARGET = "192.0.2.12"


class FakeManager(srv.JumpServerManager):
    """把 SSH/PTY 交互全部替换掉，只验证连接方式的编排逻辑。"""

    def __init__(self, direct_screen="[ops@host ~]$ ", menu_screen="Opt> ", probe_ok=True,
                 tui_screen=None):
        super().__init__()
        self.direct_screen = direct_screen
        self.menu_screen = menu_screen
        # 传 tui_screen 才模拟新版全屏 TUI；否则走旧版 Opt> 菜单
        self.tui_screen = tui_screen
        self.probe_ok = probe_ok
        self.opened: list[str] = []
        self.sent: list[str] = []
        self.closed = 0
        self._username = ""

    # --- 替换真实 I/O ---
    def _open_shell(self, username, timeout=30):
        self.opened.append(username)
        self._username = username
        self._chan = _FakeChan(self)

    def _read_until_any(self, markers, timeout=10):
        if self.tui_screen is not None:
            # 新版全屏 TUI 的各个提示
            if any(m in markers for m in srv._TUI_LIST_READY):
                return self.tui_screen
            if any(m in markers for m in srv._TUI_CONNECT_DIALOG):
                return "Connect - example-host"
            if any(m in markers for m in srv._TUI_CONNECTING):
                return "[ops@host ~]$ "
            if any(m in markers for m in srv._TUI_ACCOUNT_SEARCH):
                return "Account · Search:"
            return "[ops@host ~]$ "
        if "Opt>" in markers:
            return self.menu_screen
        # 目标 shell 提示符：直连时会话里 username 有两段 @
        return self.direct_screen if self._username.count("@") == 2 else "[u@host ~]$ "

    def _probe_target_shell(self, timeout=10):
        return self.probe_ok, "fake"

    def _detect_target_uid(self, timeout=10):
        return 1003, ""

    def _prepare_target_tmp_dir(self, timeout=10):
        return True, ""

    def close(self):
        self.closed += 1
        self._client = None
        self._chan = None

    def send(self, text):
        self.sent.append(text)


class _FakeChan:
    def __init__(self, owner):
        self.owner = owner
        self.closed = False

    def send(self, text):
        self.owner.sent.append(text)

    def recv_ready(self):
        return False

    def close(self):
        self.closed = True


def manager(connect_mode="menu", asset_account=""):
    m = FakeManager()
    m.configure("jms", 2222, "u", "p", TARGET,
                connect_mode=connect_mode, asset_account=asset_account)
    return m


# ---------------------------------------------------------------- menu

def test_menu_mode_uses_asset_menu():
    m = manager("menu")
    m.connect("jms", 2222, "u", "p", TARGET)

    assert m.opened == ["u"]                    # 不带资产账号
    assert m.sent == [f"{TARGET}\r"]            # 走菜单输入
    assert m._active_connect_mode == "menu"


# ---------------------------------------------------------------- direct

def test_direct_mode_skips_menu():
    m = manager("direct", "ops")
    m.connect("jms", 2222, "u", "p", TARGET)

    assert m.opened == [f"u@ops@{TARGET}"]
    assert m.sent == []                         # 不往菜单发任何东西
    assert m._active_connect_mode == "direct"


def test_direct_mode_requires_asset_account():
    m = manager("direct", "")
    with pytest.raises(ConnectionError) as exc:
        m.connect("jms", 2222, "u", "p", TARGET)
    assert "asset_account" in str(exc.value)


def test_direct_mode_failure_does_not_fall_back():
    m = FakeManager(direct_screen="未发现匹配的用户名 ops\r\n")
    m.configure("jms", 2222, "u", "p", TARGET, connect_mode="direct", asset_account="ops")
    with pytest.raises(ConnectionError) as exc:
        m.connect("jms", 2222, "u", "p", TARGET)
    assert "直连" in str(exc.value)
    assert m.sent == []                          # 没有退到菜单


# ---------------------------------------------------------------- auto

def test_auto_mode_falls_back_on_bad_account():
    m = FakeManager(direct_screen="未发现匹配的用户名 ops\r\n")
    m.configure("jms", 2222, "u", "p", TARGET, connect_mode="auto", asset_account="ops")
    m.connect("jms", 2222, "u", "p", TARGET)

    # 先直连、失败后重连走菜单
    assert m.opened == [f"u@ops@{TARGET}", "u"]
    assert m.sent == [f"{TARGET}\r"]
    assert m._active_connect_mode == "menu"
    assert m.closed >= 1                         # 直连失败时清理过连接


def test_auto_mode_without_account_goes_menu():
    m = manager("auto", "")
    m.connect("jms", 2222, "u", "p", TARGET)

    assert m.opened == ["u"]
    assert m._active_connect_mode == "menu"


def test_auto_mode_direct_success():
    m = manager("auto", "ops")
    m.connect("jms", 2222, "u", "p", TARGET)

    assert m.opened == [f"u@ops@{TARGET}"]
    assert m._active_connect_mode == "direct"


# ---------------------------------------------------------------- 配置校验

def test_invalid_connect_mode_rejected():
    m = srv.JumpServerManager()
    with pytest.raises(ValueError):
        m.configure("jms", 2222, "u", "p", TARGET, connect_mode="turbo")


# ---------------------------------------------------------------- 新版全屏 TUI

CR = chr(13)

def test_tui_menu_searches_then_connects():
    """新版 Koko：/ 搜索 → 回车筛选 → 回车开框 → 回车连接。"""
    m = FakeManager(tui_screen="Matched 25 assets")
    m.configure("jms", 2222, "u", "p", TARGET, connect_mode="menu")
    m.connect("jms", 2222, "u", "p", TARGET)

    assert m.opened == ["u"]
    assert m.sent == ["/", TARGET] + [CR] * 3
    assert m._active_connect_mode == "menu"


def test_tui_menu_accepts_chinese_ui():
    """客户端语言为中文时，列表与连接提示均为中文。"""
    m = FakeManager(tui_screen="▶ 共匹配 25 台资产，均可连接")
    m.configure("jms", 2222, "u", "p", TARGET, connect_mode="menu")
    m.connect("jms", 2222, "u", "p", TARGET)
    assert m._active_connect_mode == "menu"


def test_tui_menu_rejects_zero_match():
    m = FakeManager(tui_screen="▶ 共匹配 0 台资产")
    m.configure("jms", 2222, "u", "p", TARGET, connect_mode="menu")
    with pytest.raises(ConnectionError) as exc:
        m.connect("jms", 2222, "u", "p", TARGET)
    assert "未匹配到" in str(exc.value)


def test_tui_menu_filters_account_when_configured():
    """配置 asset_account 时，连接对话框内先按账号名筛选。"""
    m = FakeManager(tui_screen="Matched 1 assets")
    m.configure("jms", 2222, "u", "p", TARGET,
                connect_mode="menu", asset_account="ops")
    m.connect("jms", 2222, "u", "p", TARGET)
    assert "/" in m.sent and "ops" in m.sent


def test_matched_count_parses_both_languages():
    assert srv.JumpServerManager._last_matched_count("Matched 25 assets") == 25
    assert srv.JumpServerManager._last_matched_count("▶ 共匹配 3 台资产") == 3
    assert srv.JumpServerManager._last_matched_count("no summary") is None
