# Repository Guidelines

## Project Structure & Module Organization

本仓库维护多个相互独立的 Python MCP 服务。`ssh-mcp/`、`jumpserver-mcp/`、`arthas-mcp/` 和 `nacos-mcp/` 各自包含服务入口、专属 `requirements.txt` 以及测试目录。自动化或协议测试放在对应模块的 `ai-test/`，需要人工操作或外部环境的脚本放在 `user-test/`。共享日志和模块加载逻辑位于 `common/`；根目录的 `generate_mcp_config.py` 根据 `mcp_config.json` 生成客户端配置说明。

### MCP 服务分层

改造后的模块（`nacos-mcp`）按三层组织，业务只实现一次：

| 文件 | 职责 |
| --- | --- |
| `<module>/<name>_client.py` | 唯一业务实现（登录、API 调用、校验），不导入 `mcp` |
| `<module>/<name>_mcp_server.py` | MCP 协议壳：按 `TOOL_SPECS` 注册工具、封装结果、驱动 stdio |
| `<module>/skill/scripts/client.py` | CLI 壳：凭据、`--tool` / `--list-tools`、JSON 输出与退出码 |

| 约定 | 说明 |
| --- | --- |
| 工具清单 | 只在 `*_client.py` 的 `TOOL_SPECS` 声明，并由 `tool_callable` 保留函数签名供 schema 推导；新增工具不改两个入口 |
| skill 调用 | 进程内直接导入 `*_client`，不拉起 MCP 子进程；凭据不进入命令行参数 |
| server 入口 | 与 skill 共用同一份 `*_client`，不再 re-export 业务符号；保留独立运行能力供其他 MCP 客户端使用 |
| 测试导入 | 测试直接导入 `*_client`；server 模块只用于协议与启动测试 |

## Build, Test, and Development Commands

仓库没有统一的编译步骤；建议使用 Python 3.10+ 与 `uv`，在仓库根目录执行：

```bash
uv pip install -r <module>/requirements.txt
uv run python generate_mcp_config.py
uv run pytest <module>/ai-test
uv run python <module>/ai-test/test_mcp_protocol.py
```

按需为目标模块安装依赖。配置生成命令读取本地 `mcp_config.json` 并输出被忽略的 `mcp_server.md`；协议脚本和 `pytest` 命令分别适合快速冒烟及批量测试。涉及真实 SSH、JumpServer 或 Nacos 的测试，运行前确认凭据和网络可用。

## Coding Style & Naming Conventions

遵循 PEP 8，使用 4 个空格缩进，函数和变量采用 `snake_case`，类采用 `PascalCase`，常量采用 `UPPER_SNAKE_CASE`。MCP 入口文件使用 `<name>_mcp_server.py`，模块目录使用 `<name>-mcp`。保持每个服务的依赖和实现隔离；复用跨模块逻辑时放入 `common/`。提交前清理调试输出、临时文件和生成配置，不要提交凭据。

## Testing Guidelines

测试文件统一位于 `<module>/ai-test/` 或 `<module>/user-test/`，命名通常为 `test_*.py`；遵循现有 `pytest` 与 `unittest` 写法。优先运行受影响模块的测试，再运行协议测试；外部系统测试应在测试说明中标注所需环境。仓库未设置统一覆盖率门槛，但新增行为应覆盖成功路径及关键错误路径。

## Commit & Pull Request Guidelines

历史提交同时使用 Conventional Commits（如 `feat:`、`fix:`、`chore:`）和简短中文描述。新提交建议使用 `<type>: <简短动词描述>`，单次提交聚焦一个 MCP 或一个独立修复。Pull Request 应说明影响的模块、配置或依赖变化，列出已运行的测试命令；涉及配置输出或交互流程时附示例、日志或截图，并关联对应 issue。确认敏感配置未进入 diff 后再请求审阅。

## Security & Configuration Tips

复制 `mcp_config.template.json` 为本地 `mcp_config.json`，凭据只保存在本地或环境变量中。`.mcp.json`、`mcp_config.json`、`mcp_commands.json` 和 `mcp_server.md` 可能含密码，均已被 `.gitignore` 忽略；提交前仍应检查 `git diff` 和日志，避免泄露主机、密钥或令牌。
