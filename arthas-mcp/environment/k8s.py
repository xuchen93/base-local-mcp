"""
K8sTarget — kubectl exec 包装。

命令通过 kubectl exec 在 K8s Pod 容器内执行。
"""

import os
import shlex
from typing import Any

import sys
_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _PARENT_DIR)
from common.logger import logger

from .base import ArthasTarget, ContainerRestartedError

# K8s namespace 由部署方通过环境变量指定，未设置时使用 default。
_K8S_NAMESPACE = os.getenv("K8S_NAMESPACE", "default")


class K8sTarget(ArthasTarget):
    """K8s Pod 环境，命令通过 kubectl exec 在容器内执行。"""

    _remote_arthas_dir: str = "/arthas-server"

    def __init__(self, js: Any, pod_name: str):
        self._js = js
        self._pod_name = pod_name
        self._java_bin = "java"  # 默认，attach 时会通过 resolve_java_bin() 覆盖

    def identity(self) -> str:
        return self._pod_name

    def _wrap(self, command: str) -> str:
        """将 shell 命令包装为 kubectl exec。Pod 内以 root 运行，安全去除 sudo 前缀。"""
        cmd = command
        if cmd.startswith("sudo "):
            cmd = cmd[5:]
        return (
            f"sudo kubectl exec -n {_K8S_NAMESPACE} {shlex.quote(self._pod_name)} "
            f"-- sh -c {shlex.quote(cmd)}"
        )

    async def exec_shell(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        return await self._js.execute(self._wrap(command), timeout)

    def needs_port_scan(self) -> bool:
        return False

    async def check_container_alive(self) -> None:
        """检查 K8s Pod 是否仍在运行。Pod 删除/重启时抛出 ContainerRestartedError。"""
        stdout, _, ec = await self._js.execute(
            f"sudo kubectl get pod -n {_K8S_NAMESPACE} {self._pod_name} "
            f"-o jsonpath='{{.status.phase}}' 2>/dev/null || echo GONE",
            timeout=10,
        )
        if ec != 0 or "GONE" in stdout or stdout.strip().lower() not in ("running",):
            raise ContainerRestartedError(
                f"K8s Pod {self._pod_name} 已不在运行状态 (状态: {stdout.strip()})。\n"
                f"请重新启动 MCP 服务以获取新的 Pod 信息。"
            )

    async def _upload_to_host(self, local_path: str, remote_name: str) -> str:
        """通过 JumpServer SFTP 上传文件到 K8s 节点宿主机。"""
        return await self._js.upload(local_path, remote_name)

    def _get_js_username(self) -> str:
        return self._js._js_username

    async def deploy_arthas(self) -> str:
        """上传 arthas-bin.tar.gz 到 K8s 节点宿主机，解压后 kubectl cp 进 Pod。

        宿主机永久存储路径: /apps/arthas-server/（仅首次上传一次）。
        容器内路径: /arthas-server/（临时）。
        """
        _HOST_ARTHAS_DIR = "/apps/arthas-server"

        # 1. 检查 Pod 内是否已完整部署（三重校验）
        stdout, _, ec = await self.exec_shell(
            f"if test -s {self._remote_arthas_dir}/arthas-bin.tar.gz; then "
            f"  if test -s {self._remote_arthas_dir}/arthas-boot.jar; then "
            f"    if test -s {self._remote_arthas_dir}/arthas-client.jar; then "
            f"      echo ALL_OK; else echo INCOMPLETE; fi; "
            f"  else echo INCOMPLETE; fi; "
            f"else echo NOT_FOUND; fi",
            timeout=10,
        )
        if ec == 0 and "ALL_OK" in stdout:
            logger.info(
                f"Arthas 已完整部署于 Pod，跳过: pod={self.identity()}"
            )
            return f"Arthas 已安装于 {self.identity()}:{self._remote_arthas_dir}/"

        # 2. 确保宿主机 /apps/arthas-server/ 就绪
        await self._ensure_arthas_on_host(_HOST_ARTHAS_DIR)

        # 3. Pod 内创建目录
        await self.exec_shell(f"mkdir -p {self._remote_arthas_dir}", timeout=20)

        # 4. kubectl cp 从宿主机复制到 Pod
        stdout, stderr, ec = await self._js.execute(
            f"sudo kubectl cp {_HOST_ARTHAS_DIR}/. "
            f"{_K8S_NAMESPACE}/{self._pod_name}:{self._remote_arthas_dir}/",
            timeout=120,
        )
        if ec != 0:
            raise RuntimeError(
                f"kubectl cp 到 Pod 失败 (exit {ec}): stderr={stderr}"
            )

        # 5. 验证容器内文件真实存在（kubectl cp 可能 exit 0 但文件未完整复制）
        stdout, _, ec = await self.exec_shell(
            f"test -f {self._remote_arthas_dir}/arthas-boot.jar && echo BOOT_OK || echo BOOT_MISSING",
            timeout=10,
        )
        if "BOOT_OK" not in stdout:
            raise RuntimeError(
                "kubectl cp 后验证失败：容器内未找到 arthas-boot.jar"
            )

        logger.info(f"Arthas 部署完成: pod={self.identity()}")
        return f"Arthas 部署成功: {self.identity()}:{self._remote_arthas_dir}/"

    @staticmethod
    async def probe(js: Any, service_name: str,
                    pod_name: str | None = None) -> "K8sTarget | None":
        """通过 kubectl get pods 探测是否为 K8s 环境。

        当多个 Pod 匹配 service_name 时，需要 pod_name 精确指定目标 Pod；
        单 Pod 匹配时忽略 pod_name 参数。
        """
        stdout, _, ec = await js.execute(
            f"sudo kubectl get pods -n {_K8S_NAMESPACE} --no-headers "
            f"2>/dev/null | grep -F {shlex.quote(service_name)}",
            timeout=15,
        )
        if ec != 0 or not stdout.strip():
            return None

        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        if not lines:
            return None

        pod_names = [l.split()[0] for l in lines]

        if pod_name:
            # 有 pod_name：精确匹配
            matched = [n for n in pod_names if n == pod_name]
            if not matched:
                pod_list = "\n".join(f"  - {n}" for n in pod_names)
                raise RuntimeError(
                    f"未找到名为 '{pod_name}' 的 Pod。"
                    f"当前匹配 '{service_name}' 的 Pod ({len(pod_names)} 个):\n"
                    f"{pod_list}\n\n"
                    f"请检查 --pod-name 参数是否正确。"
                )
            selected = matched[0]
        elif len(pod_names) == 1:
            selected = pod_names[0]
        else:
            pod_list = "\n".join(f"  - {n}" for n in pod_names)
            raise RuntimeError(
                f"K8s 命名空间 {_K8S_NAMESPACE} 中找到多个匹配 "
                f"'{service_name}' 的 Pod ({len(pod_names)} 个):\n"
                f"{pod_list}\n\n"
                f"请使用 --pod-name 参数指定目标 Pod 后重新启动 MCP。"
            )

        return K8sTarget(js, selected)
