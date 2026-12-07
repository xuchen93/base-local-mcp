"""
CrictlTarget — crictl exec 直连 K8s 节点容器。

适用场景：JumpServer 连接到 K8s worker 节点，节点上安装了 crictl。
与 K8sTarget（kubectl exec）互补 —— 当集群未配置 kubectl 或无法访问
API server 时，可通过 crictl 直连节点操作容器。

文件部署使用 nsenter 方案（参考 crictl/run_arthas.sh），
不依赖容器内的 tar 等工具。
"""

import json
import os
import shlex
from typing import Any

import sys
_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _PARENT_DIR)
from common.logger import logger

from .base import ArthasTarget, ContainerRestartedError


class CrictlTarget(ArthasTarget):
    """K8s 节点环境，通过 crictl 直接在容器内执行命令。

    适用场景：JumpServer 连接到 K8s worker 节点，节点上安装了 crictl。
    与 K8sTarget（kubectl exec）互补 —— 当集群未配置 kubectl 或无法访问
    API server 时，可通过 crictl 直连节点操作容器。

    文件部署使用 nsenter 方案（参考 crictl/run_arthas.sh），
    不依赖容器内的 tar 等工具。
    """

    _remote_arthas_dir: str = "/arthas-server"

    def __init__(self, js: Any, pod_name: str, container_id: str):
        self._js = js
        self._pod_name = pod_name
        self._container_id = container_id
        self._java_bin = "java"

    def identity(self) -> str:
        return f"{self._pod_name} (crictl:{self._container_id[:12]})"

    def _wrap(self, command: str) -> str:
        """将 shell 命令包装为 crictl exec。

        crictl exec 不支持直接执行复杂 shell，需包装在 sh -c 中。
        去除 sudo 前缀 —— crictl 本身已通过 sudo 调用，容器内为 root。
        """
        cmd = command
        if cmd.startswith("sudo "):
            cmd = cmd[5:]
        return f"sudo crictl exec {shlex.quote(self._container_id)} sh -c {shlex.quote(cmd)}"

    async def exec_shell(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        return await self._js.execute(self._wrap(command), timeout)

    def needs_port_scan(self) -> bool:
        return False

    async def check_container_alive(self) -> None:
        """检查容器是否仍在运行。容器重启/删除时抛出 ContainerRestartedError。"""
        stdout, _, ec = await self._js.execute(
            f"sudo crictl inspect {self._container_id} 2>/dev/null | "
            f"grep -c '\"id\"' 2>/dev/null || echo 0",
            timeout=10,
        )
        if ec != 0 or stdout.strip() == "0":
            raise ContainerRestartedError(
                f"容器 {self._container_id[:12]} 已不存在（可能已重启）。\n"
                f"请重新启动 MCP 服务以获取新的容器 ID。"
            )

    async def _upload_to_host(self, local_path: str, remote_name: str) -> str:
        """通过 JumpServer SFTP 上传文件到节点宿主机。"""
        return await self._js.upload(local_path, remote_name)

    def _get_js_username(self) -> str:
        return self._js._js_username

    async def deploy_arthas(self) -> str:
        """上传 arthas-bin.tar.gz 到节点宿主机，通过 nsenter 管道复制进容器。

        节点解压 tar.gz → nsenter -m 进入容器挂载命名空间 → tar 管道传输。
        参考 crictl/run_arthas.sh 的生产环境实现。

        宿主机永久存储路径: /apps/arthas-server/（仅首次上传一次）。
        容器内路径: /arthas-server/（临时）。
        """
        _HOST_ARTHAS_DIR = "/apps/arthas-server"

        # 1. 检查容器内是否已完整部署（三重校验）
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
                f"Arthas 已完整部署于容器，跳过: {self.identity()}"
            )
            return f"Arthas 已安装于 {self.identity()}:{self._remote_arthas_dir}/"

        # 2. 确保宿主机 /apps/arthas-server/ 就绪
        await self._ensure_arthas_on_host(_HOST_ARTHAS_DIR)

        # 3. 获取容器 PID（crictl inspect → grep pid）
        stdout, stderr, ec = await self._js.execute(
            f"sudo crictl inspect {self._container_id} 2>/dev/null | "
            f"grep -w '\"pid\"' | head -n1 | "
            f"awk -F: '{{print $2}}' | sed 's/[\\\", ]//g'",
            timeout=15,
        )
        if ec != 0 or not stdout.strip() or not stdout.strip().isdigit():
            raise RuntimeError(
                f"无法获取容器 PID: container_id={self._container_id}, "
                f"stdout={stdout}, stderr={stderr}"
            )
        container_pid = stdout.strip()
        logger.info(f"获取容器 PID: {self.identity()}, pid={container_pid}")

        # 4. 容器内创建目标目录
        stdout, stderr, ec = await self.exec_shell(
            f"mkdir -p {self._remote_arthas_dir} && echo MKDIR_OK", timeout=15
        )
        if "MKDIR_OK" not in stdout:
            raise RuntimeError(
                f"容器内创建目录 {self._remote_arthas_dir} 失败: stderr={stderr}"
            )

        # 5. 检查 nsenter 是否可用
        stdout, _, ec = await self._js.execute(
            "which nsenter 2>/dev/null || echo NSENTER_NOT_FOUND", timeout=10
        )
        if "NSENTER_NOT_FOUND" in stdout:
            raise RuntimeError(
                "节点上未找到 nsenter 命令。nsenter 是 crictl 方案必需的依赖，"
                "请确认节点安装了 util-linux 包。"
            )

        # 6. nsenter 复制文件到容器（从宿主机 /apps/arthas-server/ 直接传输）
        stdout, stderr, ec = await self._js.execute(
            f"cd {_HOST_ARTHAS_DIR} && "
            f"tar -czf - . 2>/dev/null | "
            f"sudo nsenter -t {container_pid} -m -u -i -n -p "
            f"tar -xzf - -C {self._remote_arthas_dir} 2>&1 && "
            f"echo NSENTER_OK",
            timeout=60,
        )
        if ec != 0 or "NSENTER_OK" not in stdout:
            raise RuntimeError(
                f"nsenter 复制文件到容器失败 (exit {ec}): stderr={stderr}"
            )

        # 7. 校验容器内文件
        stdout, _, ec = await self.exec_shell(
            f"test -f {self._remote_arthas_dir}/arthas-boot.jar && echo BOOT_OK || echo BOOT_MISSING",
            timeout=10,
        )
        if "BOOT_OK" not in stdout:
            raise RuntimeError(
                "部署后校验失败：容器内未找到 arthas-boot.jar"
            )

        logger.info(f"Arthas 部署完成: {self.identity()}")
        return f"Arthas 部署成功: {self.identity()}:{self._remote_arthas_dir}/"

    @staticmethod
    async def probe(js: Any, service_name: str,
                    pod_name: str | None = None) -> "CrictlTarget | None":
        """通过 crictl 探测 K8s 节点环境。

        探测流程（参考 crictl/run_arthas.sh）：
          1. crictl pods -o json 结构化查找匹配的 Pod
          2. crictl ps -a -o json 结构化获取容器 ID
          3. 返回 CrictlTarget 实例

        当多个 Pod 匹配时，需要 pod_name 精确指定；单 Pod 时忽略。
        容器自动选择 Pod 内第一个容器。

        Returns:
            CrictlTarget 实例，或 None（crictl 不可用 / 无匹配 Pod）。
        Raises:
            RuntimeError: 多个 Pod 匹配且未指定 pod_name，或指定 pod_name 未匹配。
        """
        # 1. crictl pods -o json 获取结构化 Pod 列表
        stdout, _, ec = await js.execute(
            "sudo crictl pods -o json 2>/dev/null",
            timeout=15,
        )
        if ec != 0 or not stdout.strip():
            return None

        try:
            pods_data = json.loads(stdout.strip())
        except json.JSONDecodeError:
            return None

        pod_items = pods_data.get("items", [])
        if not pod_items:
            return None

        # 过滤 Running 状态且名称匹配 service_name 的 Pod
        matching = []
        for item in pod_items:
            metadata = item.get("metadata", {})
            name = metadata.get("name", "")
            state = item.get("state", "")
            if service_name.lower() in name.lower() and state == "SANDBOX_READY":
                matching.append(item)

        if not matching:
            return None

        if pod_name:
            # 指定 pod_name：精确匹配
            matched = [m for m in matching if m["metadata"]["name"] == pod_name]
            if not matched:
                pod_list = "、".join(
                    m['metadata']['name'] for m in matching
                )
                raise RuntimeError(
                    f"未找到名为 '{pod_name}' 的 Pod。"
                    f"当前匹配 '{service_name}' 的 Pod ({len(matching)} 个): {pod_list}。"
                    f"请检查 --pod-name 参数是否正确。"
                )
            pod_info = matched[0]
        elif len(matching) == 1:
            pod_info = matching[0]
        else:
            pod_list = "、".join(
                m['metadata']['name'] for m in matching
            )
            raise RuntimeError(
                f"crictl 节点上找到多个匹配 '{service_name}' 的 Pod "
                f"({len(matching)} 个): {pod_list}。"
                f"请使用 --pod-name 参数指定目标 Pod 后重新启动 MCP。"
            )

        pod_name = pod_info["metadata"]["name"]
        pod_id = pod_info["id"]

        # 2. crictl ps -a -o json 获取结构化容器列表
        stdout, _, ec = await js.execute(
            "sudo crictl ps -a -o json 2>/dev/null",
            timeout=15,
        )
        if ec != 0 or not stdout.strip():
            raise RuntimeError(
                f"找到 Pod '{pod_name}' 但未找到对应容器。"
                f"请确认 Pod 中有运行中的容器。"
            )

        try:
            containers_data = json.loads(stdout.strip())
        except json.JSONDecodeError:
            raise RuntimeError(
                f"找到 Pod '{pod_name}' 但容器列表 JSON 解析失败。"
            )

        container_items = containers_data.get("containers", [])

        # 按 podSandboxId 匹配属于该 Pod 的容器
        pod_containers = [
            c for c in container_items
            if c.get("podSandboxId") == pod_id
        ]

        if not pod_containers:
            raise RuntimeError(
                f"找到 Pod '{pod_name}' 但未找到对应容器。"
                f"请确认 Pod 中有运行中的容器。"
            )

        # 3. 选择 Pod 内第一个运行中的容器（crictl 环境通常单容器）
        container_id = pod_containers[0]["id"]

        if not container_id or len(container_id) < 12:
            raise RuntimeError(
                f"crictl ps 返回无效容器 ID: '{container_id}'"
            )

        return CrictlTarget(js, pod_name, container_id)
