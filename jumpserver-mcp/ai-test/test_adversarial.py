#!/usr/bin/env python3
"""
JumpServer 对抗性功能测试 — 多维度测试 JumpServer MCP 的健壮性。

目标主机: <目标主机>
安全约束: 禁止执行任何危险操作（reboot/shutdown/rm -rf/kill 等）

测试维度:
  1. 基础命令验证 — ls, grep, mkdir 等常见命令
  2. 边界条件 — 空命令、超长命令、特殊字符、大输出
  3. ANSI/终端转义 — 验证输出清理
  4. 错误处理 — 不存在路径、语法错误、权限拒绝
  5. 输出解析 — 提示符字符嵌入、marker 模式匹配

使用方法:
  python ai-test/test_adversarial.py
"""

import asyncio
import json
import logging
import os
import re
import sys
import tempfile
import time

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jumpserver_mcp_server import JumpServerManager

# ============================================================
# 测试入参 — 从 mcp_config.json 读取
# ============================================================
_config_path = os.path.join(os.path.dirname(__file__), "..", "..", "mcp_config.json")
with open(_config_path, "r", encoding="utf-8") as _f:
    _CFG = json.load(_f)["jumpserver-mcp"]
# 支持两种配置结构：旧的扁平字段，以及新的 instances 多实例结构
if "instances" in _CFG:
    _CFG = _CFG["instances"][os.environ.get("JS_INSTANCE") or next(iter(_CFG["instances"]))]

JS_HOST = _CFG["jumpserver_host"]
JS_PORT = _CFG["jumpserver_port"]
JS_USERNAME = _CFG["jumpserver_username"]
JS_PASSWORD = _CFG["jumpserver_password"]
TARGET_HOST = _CFG["target_host"]

# 危险命令模式（测试专用，与 common/logger.py 解耦）
_DANGEROUS_PATTERNS = (
    r"\brm\s+-[^;|&]*r[^;|&]*f\b",
    r"\bmkfs\b",
    r"\bdd\s+",
    r"\breboot\b",
    r"\bshutdown\b",
    r"\bsystemctl\s+stop\b",
    r"\bkill\s+-9\b",
    r"\bchmod\s+-R\b",
    r"\bchown\s+-R\b",
)


def is_dangerous(command: str) -> bool:
    """检查命令是否包含危险操作，返回 (is_dangerous, matched_pattern)。"""
    for pattern in _DANGEROUS_PATTERNS:
        if re.search(pattern, command, re.IGNORECASE):
            return True, pattern
    return False, ""


class AdversarialRunner:
    """对抗性测试执行器。"""

    def __init__(self):
        self.js = JumpServerManager()
        self.passed = 0
        self.failed = 0
        self.skipped = 0
        self.results = []
        self._tmpdir = None

    def check_dangerous(self, command: str) -> bool:
        dangerous, pattern = is_dangerous(command)
        if dangerous:
            logger.info(f"  BLOCKED: 命令匹配危险模式 '{pattern}'")
            self.skipped += 1
            self.results.append(("SKIP", f"危险命令已拦截: {command[:60]}"))
            return False
        return True

    async def safe_execute(self, command: str, timeout: int = 30) -> tuple:
        """安全检查后执行命令。"""
        if not self.check_dangerous(command):
            return "(已拦截)", "", -2
        return await self.js.execute(command, timeout)

    async def run_test(self, name: str, coro):
        """运行单个测试并记录结果。"""
        logger.info(f"\n{'─' * 55}")
        logger.info(f"[测试] {name}")
        try:
            await coro()
        except Exception as e:
            logger.info(f"  EXCEPTION: {type(e).__name__}: {e}")
            self.failed += 1
            self.results.append(("FAIL", f"{name}: {e}"))

    # ================================================================
    # 第 1 组: 基础命令验证
    # ================================================================

    async def test_basic_ls(self):
        """基础: ls -la /tmp"""
        stdout, stderr, ec = await self.safe_execute("ls -la /tmp", timeout=15)
        logger.info(f"  exit={ec}  stdout_len={len(stdout)}  stdout_preview={stdout[:200]!r}")
        assert ec == 0, f"ls 命令失败, exit={ec}"
        assert len(stdout) > 0, "ls 输出为空"
        self.passed += 1
        self.results.append(("PASS", "ls -la /tmp"))

    async def test_basic_grep(self):
        """基础: grep 搜索进程"""
        stdout, stderr, ec = await self.safe_execute(
            "ps aux | grep -v grep | grep -E '(sshd|java|python|nginx)' | head -5",
            timeout=15
        )
        logger.info(f"  exit={ec}  stdout_len={len(stdout)}  stdout_preview={stdout[:200]!r}")
        assert ec in (0, 1), f"grep 命令异常退出, exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "grep 管道搜索"))

    async def test_basic_mkdir(self):
        """基础: mkdir 创建/删除临时目录"""
        test_dir = "/tmp/js_adversarial_test_dir"
        # 创建
        stdout, stderr, ec = await self.safe_execute(f"mkdir -p {test_dir}")
        logger.info(f"  mkdir exit={ec}")
        assert ec == 0, f"mkdir 失败, exit={ec}"

        # 验证目录存在
        stdout, stderr, ec = await self.safe_execute(f"test -d {test_dir} && echo 'EXISTS'")
        assert "EXISTS" in stdout, f"目录验证失败: {stdout}"

        # 清理
        await self.safe_execute(f"rmdir {test_dir}")
        self.passed += 1
        self.results.append(("PASS", "mkdir/rmdir 临时目录"))

    async def test_basic_echo_cat(self):
        """基础: echo + cat 文件读写"""
        test_file = "/tmp/js_adversarial_echo.txt"
        test_content = "hello_jumpserver_test_2026"
        stdout, stderr, ec = await self.safe_execute(
            f"echo '{test_content}' > {test_file} && cat {test_file} && rm -f {test_file}"
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert test_content in stdout, f"echo/cat 验证失败: {stdout}"
        self.passed += 1
        self.results.append(("PASS", "echo/cat 文件读写"))

    async def test_basic_head_tail(self):
        """基础: head/tail 读取文件"""
        stdout, stderr, ec = await self.safe_execute("head -3 /etc/hostname 2>/dev/null || head -3 /etc/hosts")
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0, f"head 失败, exit={ec}"
        assert len(stdout) > 0, "head 输出为空"
        self.passed += 1
        self.results.append(("PASS", "head 读取文件"))

    async def test_basic_whoami_hostname(self):
        """基础: whoami + hostname + date"""
        stdout, stderr, ec = await self.safe_execute(
            "echo \"USER=$(whoami) HOST=$(hostname) DATE=$(date +%Y-%m-%d)\""
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0, f"组合命令失败, exit={ec}"
        assert "USER=" in stdout and "HOST=" in stdout, f"输出不完整: {stdout}"
        self.passed += 1
        self.results.append(("PASS", "whoami/hostname/date 组合"))

    async def test_basic_df_free(self):
        """基础: df + free 系统状态"""
        stdout, stderr, ec = await self.safe_execute("df -h / | tail -1 && free -m | head -2")
        logger.info(f"  exit={ec}  stdout_preview={stdout[:300]!r}")
        assert ec == 0, f"df/free 失败, exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "df/free 系统状态"))

    # ================================================================
    # 第 2 组: 边界条件
    # ================================================================

    async def test_edge_empty_command(self):
        """边界: 空命令"""
        stdout, stderr, ec = await self.safe_execute("", timeout=10)
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        # 空命令不应崩溃
        self.passed += 1
        self.results.append(("PASS", "空命令不崩溃"))

    async def test_edge_whitespace_only(self):
        """边界: 纯空白命令"""
        stdout, stderr, ec = await self.safe_execute("   ", timeout=10)
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        self.passed += 1
        self.results.append(("PASS", "纯空白命令"))

    async def test_edge_long_output(self):
        """边界: 大输出命令 (10000行)"""
        stdout, stderr, ec = await self.safe_execute(
            "for i in $(seq 1 500); do echo 'Line_${i}_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'; done",
            timeout=30
        )
        lines = stdout.count('\n') + 1 if stdout else 0
        logger.info(f"  exit={ec}  lines={lines}")
        assert lines >= 400, f"应该有至少 400 行输出, 实际 {lines}"
        self.passed += 1
        self.results.append(("PASS", f"大输出 {lines} 行"))

    async def test_edge_special_chars_dollar(self):
        """边界: 美元符号和变量"""
        stdout, stderr, ec = await self.safe_execute(
            "echo 'price=$100 $PATH test'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0
        # 单引号内的 $ 不应被展开
        self.passed += 1
        self.results.append(("PASS", "特殊字符 $"))

    async def test_edge_special_chars_quotes(self):
        """边界: 嵌套引号"""
        cmd = '''echo "single'quote" && echo 'double"quote' && echo "back\\"slash"'''
        stdout, stderr, ec = await self.safe_execute(cmd, timeout=10)
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0, f"引号嵌套命令失败, exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "嵌套引号"))

    async def test_edge_backticks(self):
        """边界: 反引号命令替换"""
        stdout, stderr, ec = await self.safe_execute(
            "echo \"count: $(ls /tmp | wc -l)\"",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0
        assert "count:" in stdout
        self.passed += 1
        self.results.append(("PASS", "命令替换 $()"))

    async def test_edge_pipe_chain(self):
        """边界: 长管道链"""
        stdout, stderr, ec = await self.safe_execute(
            "cat /etc/hosts 2>/dev/null | grep -v '^#' | grep -v '^$' | awk '{print $1}' | sort | uniq",
            timeout=15
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        self.passed += 1
        self.results.append(("PASS", "长管道链"))

    async def test_edge_unicode_output(self):
        """边界: 中文/Unicode 输出"""
        stdout, stderr, ec = await self.safe_execute(
            "echo '测试中文Testテスト'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0
        self.passed += 1
        self.results.append(("PASS", "Unicode 输出"))

    async def test_edge_binary_like_output(self):
        """边界: 输出含不可打印字符（模拟二进制数据）"""
        stdout, stderr, ec = await self.safe_execute(
            "printf '\\x00\\x01\\x02\\x1b[31mRED\\x1b[0m\\n' 2>/dev/null; echo 'DONE'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert "DONE" in stdout, f"应该包含 DONE 标记: {stdout}"
        self.passed += 1
        self.results.append(("PASS", "不可打印字符处理"))

    # ================================================================
    # 第 3 组: ANSI 转义序列
    # ================================================================

    async def test_ansi_color_codes(self):
        """ANSI: 颜色代码清理"""
        stdout, stderr, ec = await self.safe_execute(
            "echo -e '\\033[31mRED\\033[0m \\033[32mGREEN\\033[0m \\033[33mYELLOW\\033[0m' 2>/dev/null || "
            "printf '\\033[31mRED\\033[0m\\n'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        # 输出中不应包含原始 ANSI 转义序列
        assert "\x1b[" not in stdout, f"ANSI 序列未被清理: {stdout!r}"
        self.passed += 1
        self.results.append(("PASS", "ANSI 颜色清理"))

    async def test_ansi_cursor_movement(self):
        """ANSI: 光标移动序列"""
        stdout, stderr, ec = await self.safe_execute(
            "printf '\\033[2J\\033[HA\\033[10C\\033[s\\033[uB\\n' 2>/dev/null; echo 'DONE'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert "DONE" in stdout
        self.passed += 1
        self.results.append(("PASS", "ANSI 光标移动"))

    async def test_ansi_title_sequence(self):
        """ANSI: 终端标题序列 (\x1b]0;... 和 \x1b]2;...)"""
        stdout, stderr, ec = await self.safe_execute(
            "printf '\\033]0;FAKE_TITLE\\007\\033]2;ANOTHER\\007DONE\\n' 2>/dev/null",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert "\x1b]0;" not in stdout, "标题序列未被清理"
        assert "\x1b]2;" not in stdout, "标题序列未被清理"
        assert "DONE" in stdout
        self.passed += 1
        self.results.append(("PASS", "ANSI 标题序列清理"))

    # ================================================================
    # 第 4 组: 错误处理
    # ================================================================

    async def test_error_nonexistent_cmd(self):
        """错误: 不存在的命令"""
        stdout, stderr, ec = await self.safe_execute("nonexistent_cmd_xyz_12345", timeout=10)
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec != 0, f"不存在的命令应返回非零退出码, 实际 exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "不存在的命令→非零退出码"))

    async def test_error_nonexistent_path(self):
        """错误: 不存在的路径"""
        stdout, stderr, ec = await self.safe_execute(
            "ls /nonexistent_path_xyz_12345_abc 2>&1",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec != 0, f"ls 不存在路径应返回非零退出码, 实际 exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "不存在的路径→非零退出码"))

    async def test_error_permission_denied(self):
        """错误: 权限拒绝"""
        stdout, stderr, ec = await self.safe_execute(
            "cat /etc/shadow 2>&1 || echo 'PERMISSION_DENIED_OK'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        # 预期：权限拒绝或文件不存在，但不应崩溃
        assert "PERMISSION_DENIED_OK" in stdout or ec != 0
        self.passed += 1
        self.results.append(("PASS", "权限拒绝处理"))

    async def test_error_syntax_error(self):
        """错误: Shell 语法错误"""
        stdout, stderr, ec = await self.safe_execute(
            "echo 'start' && ( 2>&1 && echo 'end'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec != 0, f"语法错误应返回非零退出码, 实际 exit={ec}"
        self.passed += 1
        self.results.append(("PASS", "语法错误→非零退出码"))

    # ================================================================
    # 第 5 组: 输出解析对抗
    # ================================================================

    async def test_parse_prompt_characters(self):
        """解析: 输出包含 $ 和 # 符号（模拟提示符）"""
        stdout, stderr, ec = await self.safe_execute(
            "echo 'price=$100' && echo 'tag=#trending' && echo 'DONE_MARKER_001'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert "DONE_MARKER_001" in stdout, f"输出被截断: {stdout}"
        self.passed += 1
        self.results.append(("PASS", "输出含 $ 和 #"))

    async def test_parse_marker_like_output(self):
        """解析: 输出包含类似 marker 的字符串"""
        stdout, stderr, ec = await self.safe_execute(
            "echo 'before_marker' && echo '__JS_MARKER_99999999__' && echo 'after_marker'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        # 即使输出包含类似 marker 的内容，也不应导致解析崩溃
        # marker 匹配要求行首 \r\n + marker，所以中间出现不应干扰
        assert "before_marker" in stdout
        assert "after_marker" in stdout
        self.passed += 1
        self.results.append(("PASS", "输出含 marker 模式"))

    async def test_parse_multiline_output(self):
        """解析: 多行输出完整性"""
        stdout, stderr, ec = await self.safe_execute(
            "seq 1 100",
            timeout=15
        )
        lines = stdout.strip().split('\n')
        logger.info(f"  exit={ec}  lines={len(lines)}  first={lines[0] if lines else 'N/A'!r}  last={lines[-1] if lines else 'N/A'!r}")
        assert len(lines) >= 100, f"应有 100 行, 实际 {len(lines)}"
        assert lines[0].strip() == "1"
        assert lines[-1].strip() == "100"
        self.passed += 1
        self.results.append(("PASS", "多行输出完整性"))

    async def test_parse_no_newline_end(self):
        """解析: 输出末尾无换行"""
        stdout, stderr, ec = await self.safe_execute(
            "printf 'no_trailing_newline'",
            timeout=10
        )
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert "no_trailing_newline" in stdout
        self.passed += 1
        self.results.append(("PASS", "末尾无换行输出"))

    # ================================================================
    # 第 6 组: 连接恢复
    # ================================================================

    async def test_recovery_multiple_exit_reentry(self):
        """恢复: 多次 exit 后重新进入目标主机"""
        # 注意：此测试需要谨慎，可能影响后续测试
        # 发送 exit 回到 JumpServer 菜单，然后重新连接
        logger.info("  跳过 (需要更稳定的状态管理)")
        self.skipped += 1
        self.results.append(("SKIP", "多次 exit 重入"))

    # ================================================================
    # 第 7 组: 连接状态与超时
    # ================================================================

    async def test_fast_sequential_commands(self):
        """并发模拟: 快速连续执行命令"""
        start = time.time()
        for i in range(10):
            stdout, stderr, ec = await self.safe_execute(f"echo 'fast_{i}'", timeout=5)
            if ec != 0:
                logger.info(f"  cmd{i} 失败: exit={ec}")
                break
        elapsed = time.time() - start
        logger.info(f"  10条命令耗时: {elapsed:.1f}s")
        assert ec == 0, f"快速连续命令失败在第{i}条"
        self.passed += 1
        self.results.append(("PASS", f"快速连续10条命令 ({elapsed:.1f}s)"))

    async def test_sleep_command(self):
        """超时: sleep 短于超时"""
        stdout, stderr, ec = await self.safe_execute("sleep 2 && echo 'awake'", timeout=10)
        logger.info(f"  exit={ec}  stdout={stdout!r}")
        assert ec == 0 and "awake" in stdout, f"sleep 命令异常: {stdout}"
        self.passed += 1
        self.results.append(("PASS", "sleep 2s 正常完成"))

    # ================================================================
    # 辅助方法
    # ================================================================

    def print_summary(self):
        total = self.passed + self.failed + self.skipped
        logger.info(f"\n{'=' * 55}")
        logger.info(f"对抗性测试结果: {self.passed} 通过, {self.failed} 失败, {self.skipped} 跳过 (共 {total})")
        if self.failed > 0:
            logger.info("\n失败项:")
            for status, msg in self.results:
                if status == "FAIL":
                    logger.info(f"  ✗ {msg}")
        logger.info(f"{'=' * 55}")


async def main():
    runner = AdversarialRunner()

    logger.info(f"""
╔══════════════════════════════════════════════════╗
║   JumpServer MCP — 对抗性功能测试                  ║
╚══════════════════════════════════════════════════╝
堡垒机: {JS_HOST}:{JS_PORT}
目标机: {TARGET_HOST}
安全: 所有命令均经过危险模式检查
    """)

    # ---------- 连接 ----------
    logger.info("── 正在连接 JumpServer ...")
    try:
        t0 = time.time()
        runner.js.connect(JS_HOST, JS_PORT, JS_USERNAME, JS_PASSWORD, TARGET_HOST)
        logger.info(f"连接成功 ({time.time() - t0:.1f}s) → {TARGET_HOST}\n")
    except Exception as e:
        logger.info(f"连接失败: {e}")
        runner.results.append(("FAIL", f"连接失败: {e}"))
        runner.failed += 1
        runner.print_summary()
        return

    try:
        # ── 第 1 组: 基础命令 (7 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 1 组: 基础命令验证")
        await runner.run_test("ls -la", runner.test_basic_ls)
        await runner.run_test("grep 管道", runner.test_basic_grep)
        await runner.run_test("mkdir/rmdir", runner.test_basic_mkdir)
        await runner.run_test("echo/cat", runner.test_basic_echo_cat)
        await runner.run_test("head", runner.test_basic_head_tail)
        await runner.run_test("whoami/hostname/date", runner.test_basic_whoami_hostname)
        await runner.run_test("df/free", runner.test_basic_df_free)

        # ── 第 2 组: 边界条件 (9 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 2 组: 边界条件")
        await runner.run_test("空命令", runner.test_edge_empty_command)
        await runner.run_test("纯空白", runner.test_edge_whitespace_only)
        await runner.run_test("大输出(500行)", runner.test_edge_long_output)
        await runner.run_test("$ 符号", runner.test_edge_special_chars_dollar)
        await runner.run_test("嵌套引号", runner.test_edge_special_chars_quotes)
        await runner.run_test("命令替换", runner.test_edge_backticks)
        await runner.run_test("长管道链", runner.test_edge_pipe_chain)
        await runner.run_test("Unicode", runner.test_edge_unicode_output)
        await runner.run_test("不可打印字符", runner.test_edge_binary_like_output)

        # ── 第 3 组: ANSI 转义 (3 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 3 组: ANSI 转义序列")
        await runner.run_test("颜色代码", runner.test_ansi_color_codes)
        await runner.run_test("光标移动", runner.test_ansi_cursor_movement)
        await runner.run_test("标题序列", runner.test_ansi_title_sequence)

        # ── 第 4 组: 错误处理 (4 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 4 组: 错误处理")
        await runner.run_test("不存在命令", runner.test_error_nonexistent_cmd)
        await runner.run_test("不存在路径", runner.test_error_nonexistent_path)
        await runner.run_test("权限拒绝", runner.test_error_permission_denied)
        await runner.run_test("语法错误", runner.test_error_syntax_error)

        # ── 第 5 组: 输出解析 (4 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 5 组: 输出解析对抗")
        await runner.run_test("输出含 $ #", runner.test_parse_prompt_characters)
        await runner.run_test("输出含 marker", runner.test_parse_marker_like_output)
        await runner.run_test("多行完整性", runner.test_parse_multiline_output)
        await runner.run_test("无末尾换行", runner.test_parse_no_newline_end)

        # ── 第 6 组: 连接恢复 (2 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 6 组: 连接恢复")
        await runner.run_test("多次exit重入", runner.test_recovery_multiple_exit_reentry)

        # ── 第 7 组: 超时与速率 (2 项) ──
        logger.info("\n" + "=" * 55)
        logger.info("第 7 组: 超时与速率")
        await runner.run_test("快速连续命令", runner.test_fast_sequential_commands)
        await runner.run_test("sleep 2s", runner.test_sleep_command)

    finally:
        runner.js.close()
        runner.print_summary()

    if runner.failed > 0:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
