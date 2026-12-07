# nacos-mcp skill 配置与维护

技能名 `nacos-mcp`，本文件说明配置来源与实现方式；使用方法见 `SKILL.md`。

## 凭据文件

| 项 | 说明 |
| --- | --- |
| 路径 | `skill/credentials.json`（已被 `.gitignore` 忽略，模板为 `credentials.example.json`） |
| 字段 | 仅 `aliyun_mse_access_key_id`、`aliyun_mse_access_key_secret` 个人 AccessKey，与 `mcp_config.template.json` 的 `nacos-mcp` 段一致 |
| 来源 | 仓库根目录执行 `python generate_mcp_config.py`，从 `mcp_config.json` 的 `nacos-mcp` 段同步；`_` 前缀说明字段与 `instances` 不写入 |

`dev`/`test` 的地址与只读账号、`beta`/`prod` 的 MSE 拓扑（region/instance/endpoint）不在仓库内提供，需要通过环境变量或启动参数注入（`NACOS_DEV_*`、`NACOS_TEST_*`、`ALIYUN_MSE_*`）。`aliyun_mse_*` AccessKey 缺失时 dev/test 仍可用，beta/prod 调用报 `error_type=runtime`；只填其中一个会先命中必填校验，报 `error_type=validation`。

如需临时指向其它环境，仍可手工补充 `dev_url`、`dev_username`、`dev_password`、`test_*`、`aliyun_mse_region_id`、`aliyun_mse_instance_id`、`aliyun_mse_endpoint`，client 会映射到对应环境变量；模板不再默认列出这些字段。

## 变量文件

`nacos_query_variables` 不访问 Nacos，读取的是本地导出文件：

| 项 | 说明 |
| --- | --- |
| 生成 | 由部署方自行导出后放入 |
| 路径 | `nacos-mcp/variables/<env>.json`（`nacos_client.VARIABLES_DIR`），无环境变量覆盖 |
| 缺失 | 报 `error_type=variables`，需重新导出后重试 |

## 分层

业务只实现一次，两个入口都是薄壳：

| 文件 | 职责 |
| --- | --- |
| `nacos_client.py` | 唯一业务实现：环境策略、HTTP/MSE 客户端、配置查询与增删改、校验变量 |
| `nacos_mcp_server.py` | MCP 协议壳：按 `nacos_client.TOOL_SPECS` 注册六个工具并运行 stdio |
| `skill/scripts/client.py` | CLI 壳：凭据、`--tool` / `--list-tools`、JSON 输出与退出码 |

工具清单只有 `nacos_client.TOOL_SPECS` 一处真源；skill 不依赖 `nacos_mcp_server.py`，两者只共享 `nacos_client.py`。

## client 实现

`scripts/client.py` 直接导入 `nacos_client`，在进程内构建同一份工具表后调用，不启动 MCP 子进程：

| 项 | 说明 |
| --- | --- |
| 调用链 | `client.py` → `nacos_client.TOOL_SPECS` → 处理器（同进程）；每次调用都是新进程，登录态不跨调用复用 |
| 环境变量映射 | `dev_url/dev_username/dev_password` → `NACOS_DEV_*`；`test_*` → `NACOS_TEST_*`；`aliyun_mse_region_id/instance_id/endpoint` → `ALIYUN_MSE_*` |
| 兜底 | 未注入时沿用服务内置默认值与环境策略，既有启动方式行为不变 |
| 编码 | 输出统一 UTF-8 |
| 退出码 | 0 成功、1 工具业务错误、2 client 自身错误 |
| 日志 | 默认写入系统临时目录下的 `nacos-mcp-skill-logs`，可用 `--log-dir` 覆盖 |

MCP server 仍可独立运行，供其他 MCP 客户端使用（在**模块目录**执行，而非技能目录）：

```bash
cd <repo>/nacos-mcp && python nacos_mcp_server.py --aliyun-mse-access-key-id ... --aliyun-mse-access-key-secret ...
```

## 依赖与注册

| 项 | 说明 |
| --- | --- |
| 解释器 | 需使用仓库 `.venv`（`python` 已指向该环境） |
| 依赖 | `uv pip install -r nacos-mcp/requirements.txt`（含 `PyYAML`、`alibabacloud_mse20190531`） |
| 注册 | 本目录链接到 `~/.claude/skills/nacos-mcp`（用户级） |