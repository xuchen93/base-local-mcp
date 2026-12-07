#!/usr/bin/env python3
"""
根据用户填写的参数文件，自动生成 MCP 服务接入说明文件。

会自动扫描项目下所有 *_mcp_server.py 文件来发现 MCP 服务，无需手动注册。

参数文件的 key 直接对应 CLI 参数名（下划线自动转为连字符）：
  "host"         → --host
  "jumpserver_host" → --jumpserver-host

用法:
  python generate_mcp_config.py

参数文件格式示例 (mcp_config.json):
{
    "_说明": "顶层 _说明 会被自动忽略。不需要的模块直接删除整段即可。",
    "ssh-mcp": {
        "host": "192.0.2.10",
        "port": 22,
        "username": "root",
        "password": "your_password"
    },
    "jumpserver-mcp": {
        "instances": {
            "my-instance": {
                "jumpserver_host": "192.0.2.1",
                "jumpserver_port": 2222,
                "jumpserver_username": "your_username",
                "jumpserver_password": "your_password",
                "target_host": "192.0.2.10"
            }
        }
    },
    "arthas-mcp": {
        "instances": {
            "example-instance": {
                "jumpserver_host": "192.0.2.1",
                "target_host": "example-host",
                "service_name": "example-service"
            }
        }
    }
}

规则:
  - 值包含 "<>" 视为未填写，该字段/实例被跳过
  - 值为 null 视为可选参数未提供，该字段被跳过
  - 填了 instances 则展开为多个 MCP 服务端（命名: {模块}-{实例名}-env）
  - 没填 instances 则按单节点模式生成（命名: {模块名}）
  - 只填写你需要启用的 MCP 即可，未填写的不会被生成
"""

import json
import logging
import os
import sys
import tempfile
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger(__name__)


# 这些文件属于 skill 的本地变量，不参与 MCP 启动参数生成；单独同步可避免 skill
# client 重新解析 mcp_config.json，也让凭据继续由 .gitignore 保护。
SKILL_VARIABLE_FILES = {
    "nacos-mcp": Path("nacos-mcp/skill/credentials.json"),
}


def write_skill_variables(params: dict, project_root: str) -> list[str]:
    """将 mcp_config.json 中 skill 对应配置同步到各自的本地变量文件。

    只同步显式配置的 skill；说明字段和多节点字段不属于 skill client 的
    凭据变量。使用临时文件替换，避免生成过程中留下半截凭据文件。
    """
    written: list[str] = []
    root = Path(project_root)
    for mcp_name, relative_path in SKILL_VARIABLE_FILES.items():
        source = params.get(mcp_name)
        if not isinstance(source, dict):
            continue
        variables = {
            key: value
            for key, value in source.items()
            if not key.startswith("_") and key != "instances"
        }
        target = root / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        # 凭据文件只应由当前用户读写；临时文件也放在同一目录以保证替换原子性。
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=target.parent, delete=False,
            prefix=f".{target.name}.", suffix=".tmp",
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(variables, temporary, ensure_ascii=False, indent=2)
            temporary.write("\n")
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, target)
        os.chmod(target, 0o600)
        written.append(str(target).replace("\\", "/"))
    return written


def discover_mcp_servers(project_root: str) -> dict[str, str]:
    """扫描项目根目录的子目录，发现所有 MCP 服务。

    识别规则：子目录下存在 *_mcp_server.py 文件。

    Returns:
        {mcp_name: script_path}，如 {"ssh-mcp": "/path/to/ssh-mcp/ssh_mcp_server.py"}
    """
    servers = {}
    for entry in sorted(os.scandir(project_root), key=lambda e: e.name):
        if not entry.is_dir():
            continue
        try:
            files = sorted(os.listdir(entry.path))
        except OSError as exc:
            logger.warning(f"跳过不可读取目录 {entry.path}: {exc}")
            continue
        for file in files:
            if file.endswith("_mcp_server.py"):
                servers[entry.name] = os.path.join(entry.path, file).replace("\\", "/")
                break
    return servers


def params_to_cli_args(params: dict) -> list[str]:
    """将参数字典转换为 CLI 参数列表。

    规则：key 中的下划线转为连字符，加上 -- 前缀，值转为字符串。
      {"host": "192.0.2.1", "target_host": "foo"} → ["--host", "192.0.2.1", "--target-host", "foo"]
    """
    args = []
    for key, value in params.items():
        cli_arg = "--" + key.replace("_", "-")
        args.append(cli_arg)
        args.append(str(value))
    return args


def _is_placeholder(value) -> bool:
    """检查值是否为未配置的占位符。null 或由尖括号包裹的字符串均视为未填写。"""
    if value is None:
        return True
    if isinstance(value, str) and value.strip().startswith("<") and value.strip().endswith(">"):
        return True
    return False


def _sanitize_name(name: str) -> str:
    """规范化 MCP 名称：不允许含 `.`，统一替换为 `-`。"""
    return name.replace(".", "-")


def _extract_params(mcp_params: dict) -> dict:
    """从 MCP 配置中提取 CLI 参数，跳过 _ 前缀的说明字段和占位符值。

    不会提取 "instances" 字段（由调用方单独处理）。
    """
    result = {}
    for key, value in mcp_params.items():
        if key.startswith("_"):
            continue
        if key == "instances":
            continue
        if _is_placeholder(value):
            continue
        result[key] = value
    return result


def _is_explicitly_enabled(mcp_params: dict) -> bool:
    """允许无需 CLI 参数的 MCP 仅通过配置段显式启用。"""
    return mcp_params.get("_enabled") is True


def generate_mcp_json(params: dict, project_root: str) -> tuple[dict, dict[str, str]]:
    """根据参数文件和自动发现的 MCP 服务，生成完整的 mcpServers 配置。

    支持两种模式：
      - 单节点：MCP 配置中直接填写参数，生成一个 MCP 服务端
      - 多节点：MCP 配置中填写 instances 字段，每个实例生成独立服务端

    Returns:
        (config, servers): mcpServers 配置字典和发现的 MCP 服务映射
    """
    servers = discover_mcp_servers(project_root)
    config = {"mcpServers": {}}

    # 仅根据当前存在的服务目录生成配置，避免旧配置段产生失效启动项。
    unknown_mcp_names = sorted(set(params) - set(servers))
    for mcp_name in unknown_mcp_names:
        logger.warning(f"忽略不存在的 MCP 服务配置: {mcp_name}")

    for mcp_name, script_path in servers.items():
        if mcp_name not in params:
            logger.debug(f"跳过 {mcp_name}: 参数文件中未配置")
            continue

        mcp_params = params[mcp_name]
        if not isinstance(mcp_params, dict):
            continue

        mcp_dir = os.path.dirname(script_path)
        requirements_path = os.path.join(mcp_dir, "requirements.txt").replace("\\", "/")

        # 检查是否有有效的 instances 配置
        instances = mcp_params.get("instances", {})
        has_valid_instances = (
            isinstance(instances, dict)
            and any(
                not _is_placeholder(k) and _extract_params(v)
                for k, v in instances.items()
            )
        )

        if has_valid_instances:
            # 多节点模式：每个 instance 展开为独立 MCP 服务端
            # 使用 -env 区分实例配置与 MCP 模块名，避免生成名称再次以 -mcp 结尾。
            # 命名规则: arthas-mcp + instance "example-instance" → arthas-example-instance-env
            base = mcp_name.rsplit("-mcp", 1)[0] if mcp_name.endswith("-mcp") else mcp_name
            for inst_name, inst_params in instances.items():
                if _is_placeholder(inst_name):
                    continue
                cli_params = _extract_params(inst_params)
                if not cli_params:
                    logger.debug(f"跳过 {mcp_name}/{inst_name}: 所有字段均为占位符")
                    continue

                generated_name = _sanitize_name(f"{base}-{inst_name}-env")
                uv_args = ["run"]
                if os.path.exists(requirements_path):
                    uv_args.extend(["--with-requirements", requirements_path])
                uv_args.extend([
                    "python",
                    script_path,
                    *params_to_cli_args(cli_params),
                ])
                config["mcpServers"][generated_name] = {
                    "type": "stdio",
                    "command": "uv",
                    "args": uv_args,
                }
        else:
            # 单节点模式：直接用顶层参数
            cli_params = _extract_params(mcp_params)
            if not cli_params and not _is_explicitly_enabled(mcp_params):
                logger.debug(f"跳过 {mcp_name}: 所有字段均为占位符")
                continue

            uv_args = ["run"]
            if os.path.exists(requirements_path):
                uv_args.extend(["--with-requirements", requirements_path])
            uv_args.extend([
                "python",
                script_path,
                *params_to_cli_args(cli_params),
            ])

            config["mcpServers"][_sanitize_name(mcp_name)] = {
                "type": "stdio",
                "command": "uv",
                "args": uv_args,
            }

    return config, servers


def _args_to_command_string(command: str, args: list) -> str:
    """将 command + args 拼接为可直接复制粘贴到终端执行的命令行字符串。"""
    parts = [command]
    for arg in args:
        # 包含空格或双引号的参数需要引号包裹
        if " " in arg or '"' in arg:
            escaped = arg.replace('"', '\\"')
            parts.append(f'"{escaped}"')
        else:
            parts.append(arg)
    return " ".join(parts)


def generate_mcp_commands(config: dict) -> dict[str, str]:
    """从 mcpServers 配置中提取每个服务的启动命令行。

    Returns:
        {server_name: "uv run --with-requirements ... python xxx.py --host ...", ...}
    """
    commands = {}
    for name, server_config in config.get("mcpServers", {}).items():
        commands[name] = _args_to_command_string(
            server_config["command"],
            server_config["args"],
        )
    return commands


def _toml_string(value: str) -> str:
    """将字符串编码为 TOML basic string。"""
    return json.dumps(str(value), ensure_ascii=False)


def generate_codex_toml(config: dict) -> str:
    """将 mcpServers 配置转换为 Codex config.toml 的 mcp_servers 段。"""
    lines = []

    for name, server_config in config.get("mcpServers", {}).items():
        if lines:
            lines.append("")
        lines.extend([
            f"[mcp_servers.{_toml_string(name)}]",
            f"command = {_toml_string(server_config['command'])}",
            "args = [",
        ])
        for arg in server_config.get("args", []):
            lines.append(f"  {_toml_string(arg)},")
        lines.append("]")

    return "\n".join(lines) + "\n"


def generate_mcp_server_markdown(config: dict, commands: dict[str, str], codex_toml: str) -> str:
    """生成聚合说明文件，包含三种可复制格式。"""
    claude_json = json.dumps(config, indent=2, ensure_ascii=False)
    commands_json = json.dumps(commands, indent=2, ensure_ascii=False)
    return f"""# MCP Server 配置

由 `generate_mcp_config.py` 自动生成。修改 `mcp_config.json` 后重新运行生成。

> 注意：本文档包含明文连接参数，仅用于本地接入复制，不要提交到代码仓库。

## 1. Claude Code / 通用 MCP JSON

复制到项目根目录 `.mcp.json`：

```json
{claude_json}
```

## 2. MCP 启动命令

复制到 `mcp_commands.json`，或直接复制单条命令调试：

```json
{commands_json}
```

## 3. Codex MCP 配置

复制到项目级 `.codex/config.toml`。Codex 只会在受信任项目中加载项目配置。

```toml
{codex_toml.rstrip()}
```
"""


def main():
    script_dir = Path(__file__).resolve().parent
    project_root = str(script_dir).replace("\\", "/")
    params_path = os.path.join(project_root, "mcp_config.json")
    output_path = os.path.join(project_root, "mcp_server.md")

    if not os.path.exists(params_path):
        logger.error(f"参数文件不存在: {params_path}")
        logger.info("请先创建参数文件，格式参考下方示例:")
        logger.info("  cp mcp_config.template.json mcp_config.json")
        logger.info("  然后编辑 mcp_config.json 填入真实参数。")
        sys.exit(1)

    with open(params_path, "r", encoding="utf-8") as f:
        raw_params = json.load(f)

    # 过滤掉顶层 _ 前缀的说明字段（如 _说明）
    params = {k: v for k, v in raw_params.items() if not k.startswith("_")}

    config, servers = generate_mcp_json(params, project_root)
    skill_variables = write_skill_variables(params, project_root)

    if not config["mcpServers"]:
        logger.warning("参数文件中没有找到任何 MCP 配置，生成的 .mcp.json 将为空。")

    commands = generate_mcp_commands(config)
    codex_toml = generate_codex_toml(config)
    markdown = generate_mcp_server_markdown(config, commands, codex_toml)

    with open(output_path, "w", encoding="utf-8") as f:
        f.write(markdown)

    enabled = list(config["mcpServers"].keys())
    logger.info(f"已生成: {output_path}")
    logger.info(f"发现的 MCP 服务 ({len(servers)}): "
                f"{', '.join(servers.keys())}")
    logger.info(f"启用的 MCP 服务器 ({len(enabled)}): {', '.join(enabled)}")
    if skill_variables:
        logger.info(f"已同步 skill 变量文件 ({len(skill_variables)}): {', '.join(skill_variables)}")


if __name__ == "__main__":
    main()
