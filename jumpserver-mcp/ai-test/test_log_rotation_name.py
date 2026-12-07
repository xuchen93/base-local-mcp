#!/usr/bin/env python3
"""自动化测试: 验证公共日志不会生成 loguru 默认时间戳归档名。"""

import os
import sys
import re
import tempfile
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from common.logger import setup_logging, setup_mcp_call_logging, logger


def _write_yesterday_log(path: str) -> str:
    yesterday = date.today() - timedelta(days=1)
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"{yesterday:%Y-%m-%d} 01:02:03.000 | INFO  | old line\n")
    yesterday_ts = datetime.combine(yesterday, datetime.min.time()).timestamp()
    os.utime(path, (yesterday_ts, yesterday_ts))
    return f"{yesterday:%Y-%m-%d}"


def _set_yesterday_mtime(path: str) -> str:
    yesterday = date.today() - timedelta(days=1)
    yesterday_ts = datetime.combine(yesterday, datetime.min.time()).timestamp()
    os.utime(path, (yesterday_ts, yesterday_ts))
    return f"{yesterday:%Y-%m-%d}"


def _assert_no_loguru_timestamp_archive(log_dir: str, prefix: str) -> None:
    bad = []
    pattern = re.compile(rf"^{re.escape(prefix)}\.\d{{4}}-\d{{2}}-\d{{2}}_\d{{2}}-\d{{2}}-\d{{2}}_\d+\.log$")
    for name in os.listdir(log_dir):
        if pattern.match(name):
            bad.append(name)
    if bad:
        raise AssertionError(f"发现不期望的 loguru 时间戳归档名: {bad}")


def main():
    with tempfile.TemporaryDirectory() as tmp:
        detail_dir = os.path.join(tmp, ".base-local-mcp", "jumpserver-mcp", "logs")
        os.makedirs(detail_dir, exist_ok=True)

        detail_log = os.path.join(detail_dir, "jumpserver-mcp.log")
        setup_logging("jumpserver-mcp", tmp)
        logger.info("old detail line")
        detail_suffix = _set_yesterday_mtime(detail_log)
        logger.info("new detail line")
        logger.remove()

        expected_detail_archive = f"jumpserver-mcp.log.{detail_suffix}"
        assert expected_detail_archive in os.listdir(detail_dir)
        _assert_no_loguru_timestamp_archive(detail_dir, "jumpserver-mcp")

    with tempfile.TemporaryDirectory() as tmp:
        call_dir = os.path.join(tmp, ".base-local-mcp", "jumpserver-mcp", "logs")
        os.makedirs(call_dir, exist_ok=True)

        call_log = os.path.join(call_dir, "jumpserver-mcp-call.log")
        call_suffix = _write_yesterday_log(call_log)
        setup_logging("jumpserver-mcp", tmp)
        setup_mcp_call_logging("jumpserver-mcp", tmp)
        logger.bind(mcp_call=True).info("request-id|tool|{}")
        logger.remove()

        expected_call_archive = f"jumpserver-mcp-call.log.{call_suffix}"
        assert expected_call_archive in os.listdir(call_dir)
        _assert_no_loguru_timestamp_archive(call_dir, "jumpserver-mcp-call")

    print("PASS: 日志归档命名符合预期")


if __name__ == "__main__":
    main()
