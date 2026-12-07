"""审计记录对应的代码版本。

仓库由各人本地运行，同一时间可能有多个版本在写同一张审计表。每条记录因此带上产生它的
代码版本：排查“同一个工具在不同人机器上表现不一样”时，先对齐版本。

版本用语义化版本号（如 ``1.0.0``），人工维护：审计行为发生变化时递增，便于按版本筛选
记录。不使用 git 提交号，避免记录里出现不可读的哈希。
"""

from __future__ import annotations

# 修改审计记录的内容或取舍规则时递增：MAJOR 表示字段语义不兼容，MINOR 表示新增字段，
# PATCH 表示修复记录错误。
# 2.0.0：删除 user_name / host_name 两列，detail 记录不再携带 process_id。
CODE_VERSION = "2.0.0"


def code_version() -> str:
    """当前代码的语义化版本号（如 ``1.0.0``）。"""
    return CODE_VERSION


__all__ = ["CODE_VERSION", "code_version"]
