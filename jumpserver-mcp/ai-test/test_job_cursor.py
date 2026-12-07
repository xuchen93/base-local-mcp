#!/usr/bin/env python3
"""job 游标增量与 wait_job 单元测试 — 不依赖真实 JumpServer。

运行：
    uv run --no-project --with-requirements jumpserver-mcp/requirements.txt --with pytest \
        pytest jumpserver-mcp/ai-test/test_job_cursor.py -v
"""
import asyncio
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.join(REPO_ROOT, "jumpserver-mcp"))

import jumpserver_mcp_server as srv  # noqa: E402


class FakeJobManager(srv.JumpServerManager):
    """把远程文件读取替换成本地字符串模拟。"""

    def __init__(self, chunks: list[str], exit_after: int | None = None):
        super().__init__()
        self.chunks = chunks          # 每次读取一批"之后的新增输出"
        self.reads = 0
        self.exit_after = exit_after  # 第几次读取后任务结束
        self.text = ""
        self.job_id = "j1"
        self._target_uid = 1003
        self._jobs[self.job_id] = {
            "job_id": self.job_id, "pid": 1234, "command": "x",
            "out_f": "/tmp/o", "err_f": "/tmp/e", "exit_f": "/tmp/x",
            "status": "running", "exit_code": None, "start_time": "now",
        }

    async def execute(self, command, timeout=30):
        # 合并查询（状态 + 增量 + 偏移）一次返回
        if "@@OUT@@" in command:
            if "tail -c +" in command:
                offset = int(command.split("tail -c +")[1].split()[0]) - 1
                piece = self.text[offset:]
            else:  # 旧行为分支：tail -n N
                n = int(command.split("tail -n ")[1].split()[0])
                piece = "\n".join(self.text.splitlines()[-n:])
            done = self.exit_after is not None and self.reads >= self.exit_after
            state = "done:0" if done else "alive"
            return (
                f"S:{state}\nSIZE:{len(self.text)}\n@@OUT@@\n"
                f"{piece}@@ERR@@\n@@END@@"
            ), "", 0
        # 兼容旧行为（不传 cursor 时的 tail -n）
        if command.startswith("tail -n"):
            n = int(command.split("tail -n")[1].split()[0])
            return "\n".join(self.text.splitlines()[-n:]), "", 0
        return "", "", 0

    def advance(self):
        if self.reads < len(self.chunks):
            self.text += self.chunks[self.reads]
        self.reads += 1


def run(coro):
    return asyncio.run(coro)


def test_cursor_returns_only_new_bytes():
    m = FakeJobManager(chunks=["aaaa\n", "bbbb\n"])
    m.advance()
    first = run(m.get_job_status("j1", cursor=0))
    assert first["stdout"].strip() == "aaaa"
    assert first["next_cursor"] == 5

    m.advance()
    second = run(m.get_job_status("j1", cursor=first["next_cursor"]))
    assert second["stdout"].strip() == "bbbb"    # 不重复上一段
    assert second["next_cursor"] == 10


def test_cursor_with_no_new_output_is_empty():
    m = FakeJobManager(chunks=["aaaa\n"])
    m.advance()
    run(m.get_job_status("j1", cursor=0))
    again = run(m.get_job_status("j1", cursor=5))
    assert again["stdout"].strip() == ""
    assert again["has_new_output"] is False
    assert again["next_cursor"] == 5


def test_legacy_mode_still_returns_tail():
    m = FakeJobManager(chunks=["l1\nl2\nl3\n"])
    m.advance()
    res = run(m.get_job_status("j1", tail_lines=2))
    assert "l2" in res["stdout"] and "l1" not in res["stdout"]
    assert "next_cursor" not in res


def test_wait_job_returns_when_new_output_arrives():
    m = FakeJobManager(chunks=["", "new\n"], exit_after=None)
    # 第一次 wait 时还没有新输出，第二次才有
    async def scenario():
        m.advance()                       # reads=1, text=""
        first = await m.wait_job("j1", timeout=0.6, cursor=0)
        m.advance()                       # reads=2, text="new\n"
        second = await m.wait_job("j1", timeout=0.6, cursor=first.get("next_cursor", 0))
        return first, second
    first, second = run(scenario())
    assert first.get("waited_out") is True
    assert second["stdout"].strip() == "new"


def test_wait_job_returns_immediately_when_finished():
    m = FakeJobManager(chunks=["done\n"], exit_after=0)
    m.advance()
    res = run(m.wait_job("j1", timeout=10, cursor=0))
    assert res["status"] == "done"
    assert res["exit_code"] == 0
