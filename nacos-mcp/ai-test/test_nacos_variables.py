import asyncio
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import nacos_client as nacos_module


def _write_variables(tmp_path: Path) -> None:
    for env in ("dev", "test", "beta", "prod"):
        (tmp_path / f"{env}.json").write_text(
            json.dumps({"variables": [{"key": "A", "value": env}, {"key": "SHARED", "value": "1"}]}),
            encoding="utf-8",
        )


def test_query_variables_supports_empty_filters_and_fuzzy_filters(tmp_path, monkeypatch):
    _write_variables(tmp_path)
    monkeypatch.setattr(nacos_module, "VARIABLES_DIR", tmp_path)

    all_result = asyncio.run(nacos_module.nacos_query_variables())
    assert all_result["status"] == "success"
    assert all_result["total_count"] == 8

    filtered = asyncio.run(nacos_module.nacos_query_variables(env="DE", key="sh", value="1"))
    assert filtered["total_count"] == 1
    assert filtered["variables"][0]["env"] == "dev"


def test_query_variables_returns_empty_for_unknown_environment(tmp_path, monkeypatch):
    _write_variables(tmp_path)
    monkeypatch.setattr(nacos_module, "VARIABLES_DIR", tmp_path)
    result = asyncio.run(nacos_module.nacos_query_variables(env="stage"))
    assert result["status"] == "success"
    assert result["total_count"] == 0
