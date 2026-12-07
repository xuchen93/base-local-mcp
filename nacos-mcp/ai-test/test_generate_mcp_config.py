import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import sys


REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from generate_mcp_config import generate_mcp_json, write_skill_variables


def test_explicitly_enabled_mcp_is_generated_without_cli_parameters():
    config, _ = generate_mcp_json(
        {
            "nacos-mcp": {
                "_enabled": True,
                "aliyun_mse_access_key_id": "<个人 AccessKey ID>",
                "aliyun_mse_access_key_secret": "<个人 AccessKey Secret>",
            }
        },
        str(REPO_ROOT),
    )

    args = config["mcpServers"]["nacos-mcp"]["args"]
    assert "--aliyun-mse-access-key-id" not in args
    assert "--aliyun-mse-access-key-secret" not in args


def test_nacos_config_only_generates_personal_mse_credentials():
    config, _ = generate_mcp_json(
        {
            "nacos-mcp": {
                "_enabled": True,
                "aliyun_mse_access_key_id": "personal-ak",
                "aliyun_mse_access_key_secret": "personal-secret",
            }
        },
        str(REPO_ROOT),
    )

    args = config["mcpServers"]["nacos-mcp"]["args"]
    assert args[-4:] == [
        "--aliyun-mse-access-key-id",
        "personal-ak",
        "--aliyun-mse-access-key-secret",
        "personal-secret",
    ]


def test_skill_variables_are_synced_from_mcp_config_sections():
    params = {
        "nacos-mcp": {"aliyun_mse_access_key_id": "ak", "aliyun_mse_access_key_secret": "secret"},
    }
    with TemporaryDirectory() as directory:
        paths = write_skill_variables(params, directory)
        assert len(paths) == 1
        assert json.loads(
            (Path(directory) / "nacos-mcp/skill/credentials.json").read_text(encoding="utf-8")
        ) == {"aliyun_mse_access_key_id": "ak", "aliyun_mse_access_key_secret": "secret"}
        # Windows 的 os.chmod 只能切换只读位，权限断言仅在支持 POSIX 权限的平台上有效。
        if os.name != "nt":
            assert oct(
                (Path(directory) / "nacos-mcp/skill/credentials.json").stat().st_mode & 0o777
            ) == "0o600"
