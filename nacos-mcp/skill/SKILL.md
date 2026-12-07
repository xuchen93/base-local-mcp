---
name: nacos-mcp
description: 操作 Nacos 配置中心：按环境（dev/test/beta/prod）查询环境变量、列出/读取/新建/更新/删除服务配置项，含 ${xxx} 占位符取值。不涉及服务注册发现。用于用户要求查看或修改某服务在 Nacos 上的配置。
---

# nacos-mcp

## 调用方式

命令在**技能目录**（`~/.claude/skills/nacos-mcp`）下执行。

```bash
python scripts/client.py --list-tools      # 列出工具与参数 schema（排障用）
python scripts/client.py --tool nacos_query_variables --arguments '{"env":"dev","key":"DB_HOST"}'
python scripts/client.py --tool nacos_list_service_configs --arguments '{"env":"dev","limit":20}'
python scripts/client.py --tool nacos_get_service_config --arguments '{"env":"dev","config_ref":"<config_ref>"}'
```

Windows 上若用 cmd.exe，JSON 参数用双引号并把内部双引号转义；PowerShell 与 Git Bash 可直接用单引号包裹。

工具清单以 `--list-tools` 为准。

已注册原生 MCP 工具时可直接调用等价工具，未注册或需要脚本化时用 `client.py`。

## 工具与参数

| 工具 | 参数 | 说明 |
| --- | --- | --- |
| `nacos_query_variables` | `env`、`key`、`value` 均可选 | 三者都是不区分大小写的**子串**匹配 |
| `nacos_list_service_configs` | `env`、`service`、`limit`（默认 50，上限 100）、`cursor` | 返回 `total_count`、`configs[]`、`next_cursor` |
| `nacos_get_service_config` | `env`、`config_ref` 或 `service` | 返回 `content`、`version`、`config_format` |
| `nacos_create_service_config` | `service`、`content`、`env`、`config_format` | 无 `config_ref`；扩展名无法推断格式时 `config_format` 必填 |
| `nacos_update_service_config` | `content`、`env`、`config_ref` 或 `service`、`expected_version` | |
| `nacos_delete_service_config` | `env`、`config_ref` 或 `service`、`expected_version` | |

## 定位配置

优先级：`config_ref` > `service`。

| 方式 | 规则 |
| --- | --- |
| `config_ref` | 从 `nacos_list_service_configs` 或 `nacos_get_service_config` 原样复制，**不得手工编辑**；改动后可能解码成功但报 `not_found`（误以为配置被删除） |
| `service` | 先精确匹配 `data_id`，再匹配去掉 `crm-` 等前缀的逻辑名；多个候选返回 `ambiguous` 并给出 `candidates` |

分页：把上一页的 `next_cursor` 原样传给 `cursor`，空串表示没有下一页。

## 读写要点

| 要点 | 说明 |
| --- | --- |
| 环境 | `dev`、`test` 走自建 Nacos；`beta`、`prod` 走阿里云 MSE，**可读也可写**，凭据缺失时报 `error_type=runtime` |
| 版本校验 | 更新/删除**必须显式传 `expected_version`**；空值等于放弃并发保护。版本号只能取 `nacos_get_service_config` 返回的 `version`（beta/prod 列表里的 `version` 可能为空） |
| 写入前 | 先 `nacos_get_service_config` 读取现有内容与版本，确认目标环境、服务名后再提交 |
| 内容格式 | `content` 必须符合该配置的 `config_format`（yaml/json/properties），格式不合法会被 `validation` 拒绝 |
| 生产 | `beta`/`prod` 的写入或删除必须由用户明确指定目标配置 |
| 变量查询 | `nacos_query_variables` 读的是本地导出文件，**不读 Nacos**；返回 `total_count:0` 只代表没匹配到，不代表环境错误；文件缺失报 `error_type=variables` |
| 明文 | 变量查询会回显明文（如各类密码）；只按 `env`+`key` 单点查询，输出时脱敏 |

## 错误处理

返回 `status=failed` 时按 `error_type` 处置，不盲目重试：

| `error_type` | 含义 | 动作 |
| --- | --- | --- |
| `validation` | 参数非法、`config_ref` 与环境不匹配 | 修正参数后重试 |
| `environment` | 环境名非法或未配置 | 改用 `dev`/`test`/`beta`/`prod` |
| `not_found` | 目标配置不存在 | 重新列表确认，不要用旧 `config_ref` 重试 |
| `ambiguous` | 多个候选 | 按返回的 `candidates` 选定后重试 |
| `conflict` | 版本已变 | 重新读取最新内容后重试 |
| `already_exists` | 创建时重名 | 改用更新，或换服务名 |
| `unverified` | 写入后回读无法确认 | 重新读取核对，不要直接重复写入 |
| `auth` / `http` / `network` / `backend` / `dependency` / `runtime` / `variables` | 认证、网络、后端或依赖问题 | 原样报告，不自动重试 |

配置（凭据字段、环境变量映射、依赖、注册）见同目录 `README.md`。
