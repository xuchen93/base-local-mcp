"""本地 MCP 审计切面。

一次工具调用会同时产生三类审计记录，统一使用 ``log_local_*`` 前缀，
字段习惯与业务库中已有的审计表保持一致：

- ``log_local_client_call``：skill CLI 等进程内 client 调用。
- ``log_local_server_call``：MCP 协议层工具调用。
- ``log_local_exec_detail``：一次调用内部的具体执行步骤（HTTP / SSH / 文件传输等）。

每条记录都回答这些问题：

| 问题 | 字段 |
| --- | --- |
| 谁在操作 | ``caller_name``（client 登录账号：邮箱 / 用户名，无登录账号时为空） |
| 在哪台机器上 | ``host_ip``（本机 IP）、``process_id`` |
| 用的哪一版代码 | ``code_version``（语义化版本号，如 ``1.0.0``） |
| 什么时候 | ``called_at``（调用时间）、``created_at``（入库时间） |

不记录计算机名，也不用操作系统用户名冒充操作人：操作人只看 ``caller_name``，
机器信息只留 ``host_ip``（``process_id`` 只出现在 client / server 调用记录中）。

设计约束：
- 切面接入，业务代码只加 ``instrument`` 或 ``exec_detail``，不改变参数和返回值。
- 异步写库，数据库异常或驱动缺失只降级为少一条记录，不阻断工具调用。
- 凭据不记录、业务数据原样记录：规则集中在 ``sanitize``，切面本身不做任何擦除。
"""

from .aspect import exec_detail, instrument, trace_async
from .config import AuditConfig, load_config
from .context import CallContext, current_call, current_request_id
from .store import flush, set_store
from .version import code_version

__all__ = [
    "AuditConfig",
    "CallContext",
    "code_version",
    "current_call",
    "current_request_id",
    "exec_detail",
    "flush",
    "instrument",
    "load_config",
    "set_store",
    "trace_async",
]
