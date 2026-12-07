"""
BareMetalTarget — SSH 直连物理机/虚拟机环境。

命令通过 JumpServer SSH 直接在目标主机上执行。
"""

import os
import sys
from typing import Any

_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _PARENT_DIR)
from common.logger import logger

from .base import ArthasTarget


class BareMetalTarget(ArthasTarget):
    """物理机/虚拟机环境，命令通过 JumpServer SSH 直接执行。"""

    _needs_sudo_for_agent = True

    def __init__(self, js: Any):
        self._js = js

    def identity(self) -> str:
        return self._js._target_host

    async def exec_shell(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        return await self._js.execute(command, timeout)

    async def _upload_to_host(self, local_path: str, remote_name: str) -> str:
        """SFTP 上传文件到宿主机 workspace。"""
        return await self._js.upload(local_path, remote_name)

    def _get_js_username(self) -> str:
        return self._js._js_username

    async def deploy_arthas(self) -> str:
        """上传 arthas-bin.tar.gz 并解压到宿主机的 /apps/arthas-server/。

        物理机环境无需容器复制步骤，直接解压到目标目录即可。
        """
        await self._ensure_arthas_on_host(self._remote_arthas_dir)
        return f"Arthas 部署成功: {self._remote_arthas_dir}"
