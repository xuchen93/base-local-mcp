"""
Arthas 目标环境抽象层。

提供 BareMetal / K8s(kubectl) / K8s(crictl) 三种环境的统一接口，
屏蔽 SSH 直连、kubectl exec 和 crictl exec 的差异。
ArthasManager 只依赖 ArthasTarget 接口。

子类实现分别位于:
  - .baremetal: BareMetalTarget — SSH 直连物理机
  - .k8s:      K8sTarget — kubectl exec 包装
  - .crictl:   CrictlTarget — crictl exec + nsenter
"""

import os
import re
import shlex
import sys
import time
from abc import ABC, abstractmethod
from typing import Any

_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, _PARENT_DIR)
from common.logger import logger, elapsed_ms

# 本地 Arthas 分发包路径（arthas-bin.tar.gz 在 arthas-mcp/ 根目录）
_LOCAL_ARTHAS_TAR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "arthas-bin.tar.gz"
)

# 预编译正则：从 ss -tlnp 输出提取 PID
_RE_SS_PID = re.compile(r'pid=(\d+)')


def _safe_workspace_dir(js_username: str) -> str:
    """生成安全的远程工作目录路径，防止用户名中的特殊字符导致路径遍历。

    仅保留字母数字、下划线、横线和点号，替换其他字符为下划线。
    目标目录固定在 /tmp/{safe_username}-ai/。
    """
    safe = re.sub(r'[^a-zA-Z0-9_.-]', '_', js_username)
    return f"/tmp/{safe}-ai"


class ContainerRestartedError(RuntimeError):
    """容器已重启（ID 变更），MCP 服务内部持有旧容器 ID，需重启 MCP。"""


# ============================================================
# 抽象基类
# ============================================================

class ArthasTarget(ABC):
    """在目标环境中启动/操作 Arthas 的抽象。

    三个子类：BareMetalTarget（SSH 直连）、K8sTarget（kubectl exec）、
    CrictlTarget（crictl exec，K8s 节点直连）。
    """

    # 目标环境中的 java 可执行文件路径。物理机默认 "java"（在 PATH 中），
    # K8s/Crictl 容器中可能不在 PATH，通过 resolve_java_bin() 覆盖。
    _java_bin: str = "java"

    # BareMetal 环境需要在 agent 启动时加 sudo（物理机进程可能非当前用户），
    # K8s/Crictl 容器内为 root，无需 sudo。
    _needs_sudo_for_agent: bool = False

    # 目标环境中 Arthas jar 包的安装目录。
    # 物理机: /apps/arthas-server；K8s 容器内: /arthas-server（子类覆盖）
    _remote_arthas_dir: str = "/apps/arthas-server"

    # ---- 核心 Arthas 操作（默认实现，子类只需覆盖 exec_shell） ----

    async def start_agent(self, pid: int, port: int, timeout: int = 30) -> tuple[str, str, int]:
        """启动 Arthas agent: java -jar arthas-boot.jar --attach-only <pid> --telnet-port <port>。"""
        sudo = "sudo " if self._needs_sudo_for_agent else ""
        return await self.exec_shell(
            f"{sudo}{self._java_bin} -jar {self._remote_arthas_dir}/arthas-boot.jar "
            f"--attach-only {pid} --telnet-port {port}",
            timeout=timeout,
        )

    async def execute_command(self, port: int, command: str,
                              timeout: int = 30) -> tuple[str, str, int]:
        """执行 Arthas 命令: java -jar arthas-client.jar 127.0.0.1 <port> -c '<command>'。"""
        return await self.exec_shell(
            f"{self._java_bin} -jar {self._remote_arthas_dir}/arthas-client.jar "
            f"127.0.0.1 {port} -c {shlex.quote(command)}",
            timeout=timeout,
        )

    async def stop_agent(self, port: int) -> tuple[str, str, int]:
        """停止 Arthas agent: java -jar arthas-client.jar 127.0.0.1 <port> -c 'stop'。"""
        return await self.exec_shell(
            f"{self._java_bin} -jar {self._remote_arthas_dir}/arthas-client.jar "
            f"127.0.0.1 {port} -c 'stop'",
            timeout=15,
        )

    @abstractmethod
    async def exec_shell(self, command: str, timeout: int = 30) -> tuple[str, str, int]:
        """在目标环境执行任意 shell 命令。返回 (stdout, stderr, exit_code)。"""

    @abstractmethod
    async def deploy_arthas(self) -> str:
        """上传并解压 Arthas 分发包到目标环境。已存在则跳过。返回描述信息。"""

    @abstractmethod
    def identity(self) -> str:
        """人类可读标识（主机名/Pod名/容器ID），用于日志和错误信息。"""

    def needs_port_scan(self) -> bool:
        """是否需要扫描空闲端口。容器/网络隔离环境返回 False（固定端口）。"""
        return True

    async def check_container_alive(self) -> None:
        """检查容器是否仍在运行，容器重启时抛出 ContainerRestartedError。

        BareMetal 环境无容器概念，此方法为 no-op。子类按需重写。
        """

    @abstractmethod
    async def _upload_to_host(self, local_path: str, remote_name: str) -> str:
        """上传文件到目标环境的宿主机。返回远端临时路径。"""

    async def _ensure_arthas_on_host(self, host_dir: str) -> str:
        """上传 arthas-bin.tar.gz 到宿主机并解压到 host_dir。

        公共缓存策略（三层）：
          1. host_dir 内三者俱全 → 跳过全部部署
          2. workspace 内 tar.gz 大小正确 → 跳过上传，直接解压
          3. 否则完整执行：SFTP 上传 → 校验大小 → 解压 → 清理临时文件

        注意：所有远程命令通过 self._js.execute() 直连宿主机执行，
        不使用 self.exec_shell()——K8s/Crictl 的 exec_shell 被 _wrap()
        包装后跑在容器内，无法操作宿主机文件系统。
        BareMetal 的 exec_shell 等同于 _js.execute，因此三种环境均兼容。

        Returns:
            host_dir — 已就绪的 Arthas 宿主机目录路径。
        """
        start = time.monotonic()

        # 1. 检查宿主机目录是否已完整部署（三重校验: tar.gz + boot.jar + client.jar）
        stdout, _, ec = await self._js.execute(
            f"if test -s {host_dir}/arthas-bin.tar.gz; then "
            f"  if test -s {host_dir}/arthas-boot.jar; then "
            f"    if test -s {host_dir}/arthas-client.jar; then "
            f"      echo ALL_OK; else echo INCOMPLETE; fi; "
            f"  else echo INCOMPLETE; fi; "
            f"else echo NOT_FOUND; fi",
            timeout=10,
        )
        if ec == 0 and "ALL_OK" in stdout:
            logger.info(
                f"Arthas 宿主机 {host_dir} 已完整部署，跳过: "
                f"target={self.identity()}"
            )
            return host_dir

        # 2. 检查本地文件
        if not os.path.isfile(_LOCAL_ARTHAS_TAR):
            raise FileNotFoundError(f"本地 Arthas 分发包不存在: {_LOCAL_ARTHAS_TAR}")

        local_size = os.path.getsize(_LOCAL_ARTHAS_TAR)
        workspace = _safe_workspace_dir(self._get_js_username())
        remote_tar = f"{workspace}/arthas-bin.tar.gz"

        # 3. 创建宿主机目录（直连宿主机，绕过容器 _wrap）
        stdout, stderr, ec = await self._js.execute(
            f"sudo mkdir -p {host_dir} {workspace} && "
            f"sudo chown $(whoami) {host_dir} {workspace} && "
            f"echo DIR_OK",
            timeout=30,
        )
        if ec != 0 or "DIR_OK" not in stdout:
            raise RuntimeError(f"无法创建远程目录 (exit {ec}): stderr={stderr}")

        # 4. workspace 级缓存检查：tar.gz 已存在且大小正确则跳过上传
        tar_cached = False
        stdout, _, ec = await self._js.execute(
            f"stat -c%s {remote_tar} 2>/dev/null || wc -c < {remote_tar}",
            timeout=10,
        )
        if ec == 0 and stdout.strip().isdigit():
            cached_size = int(stdout.strip())
            if cached_size == local_size:
                tar_cached = True
                logger.info(
                    f"Arthas tar.gz 已存在且大小正确，跳过上传: "
                    f"target={self.identity()}, size={cached_size}"
                )
            else:
                logger.info(
                    f"Arthas tar.gz 大小不匹配（缓存={cached_size}, 期望={local_size}），"
                    f"重新上传: target={self.identity()}"
                )

        # 5. SFTP 上传（仅缓存未命中时）
        if not tar_cached:
            await self._upload_to_host(_LOCAL_ARTHAS_TAR, "arthas-bin.tar.gz")
            logger.info(
                f"Arthas tar.gz 上传完成: target={self.identity()}, "
                f"elapsed_ms={elapsed_ms(start)}"
            )

        # 6. 解压并保留 tar.gz 到 host_dir，清理 workspace 临时文件
        stdout, stderr, ec = await self._js.execute(
            f"tar -xzf {remote_tar} -C {host_dir} && "
            f"cp {remote_tar} {host_dir}/arthas-bin.tar.gz && "
            f": > {remote_tar} 2>/dev/null && "
            f"echo DEPLOY_OK",
            timeout=60,
        )
        if ec != 0 or "DEPLOY_OK" not in stdout:
            raise RuntimeError(
                f"宿主机解压 Arthas 到 {host_dir} 失败 (exit {ec}): stderr={stderr}"
            )

        logger.info(
            f"Arthas 部署到宿主机 {host_dir} 完成: target={self.identity()}, "
            f"elapsed_ms={elapsed_ms(start)}"
        )
        return host_dir

    @abstractmethod
    def _get_js_username(self) -> str:
        """返回 JumpServer 用户名（供 _ensure_arthas_on_host 使用）。"""

    async def resolve_java_bin(self, pid: int) -> str:
        """解析目标进程中 Java 二进制文件的完整路径。

        容器环境中 java 可能不在 PATH 中，需要从进程 /proc/PID/exe 获取。
        兜底: /proc 不可用时尝试 which java / find。
        """
        stdout, _, ec = await self.exec_shell(
            f"readlink -f /proc/{pid}/exe 2>/dev/null",
            timeout=10,
        )
        if ec == 0 and stdout.strip():
            java_bin = stdout.strip()
            self._java_bin = java_bin
            return java_bin

        # 兜底: 尝试 PATH 搜索
        logger.warning(
            f"无法从 /proc/{pid}/exe 解析 Java 路径，尝试 PATH 搜索: "
            f"pid={pid}"
        )
        stdout2, _, ec2 = await self.exec_shell(
            "which java 2>/dev/null || "
            "find /usr/local /opt -name java -type f 2>/dev/null | head -1 || "
            "echo java",
            timeout=30,
        )
        java_bin = stdout2.strip() if ec2 == 0 and stdout2.strip() else "java"
        self._java_bin = java_bin
        return java_bin

    # ---- 异步命令执行（适用于 trace/watch/monitor 等长时间运行的诊断命令）----

    async def execute_command_async(self, port: int, command: str,
                                     job_id: str, timeout: int = 120) -> str:
        """后台启动 arthas-client，输出写入临时文件。立即返回 job_id。

        前置条件: agent 已在 port 上运行。命令在目标环境后台执行，
        通过 get_command_result() 轮询结果，通过 kill_command() 提前终止。

        Args:
            port: Arthas agent telnet 端口
            command: Arthas 诊断命令（建议带 -n 限制次数以防永久挂起）
            job_id: 唯一任务标识（由调用方生成）
            timeout: 后台命令总超时（秒），控制 arthas-client 执行上限
        Returns:
            job_id
        """
        out_f = f"/tmp/arthas-async-{job_id}.out"
        pid_f = f"/tmp/arthas-async-{job_id}.pid"
        exit_f = f"/tmp/arthas-async-{job_id}.exit"

        # 构造 arthas-client 执行的 shell 脚本
        inner_cmd = (
            f"{self._java_bin} -jar {self._remote_arthas_dir}/arthas-client.jar "
            f"127.0.0.1 {port} -c {shlex.quote(command)}"
        )
        script = f"{inner_cmd}\nrc=$?\necho \"$rc\" > {shlex.quote(exit_f)}\nexit \"$rc\""
        shell_cmd = f"sh -c {shlex.quote(script)}"

        # setsid + nohup 确保进程脱离 PTY session（对标 js_execute_async），
        # stdin 重定向 /dev/null 避免 PTY 关闭时阻塞进程；
        # echo $! > pid_f 将后台 PID 写入文件供 get_command_result/kill_command 使用
        # 使用 sh -c 替代 bash -lc，兼容 Alpine 等无 bash 的容器环境
        nohup_cmd = (
            f"(if command -v setsid >/dev/null 2>&1; then "
            f"setsid nohup {shell_cmd} "
            f"> {shlex.quote(out_f)} 2>&1 < /dev/null & "
            f"echo $! > {shlex.quote(pid_f)}; "
            f"else "
            f"nohup {shell_cmd} "
            f"> {shlex.quote(out_f)} 2>&1 < /dev/null & "
            f"echo $! > {shlex.quote(pid_f)}; "
            f"fi)"
        )

        _, stderr, ec = await self.exec_shell(nohup_cmd, timeout=15)
        if ec != 0:
            raise RuntimeError(
                f"启动后台 Arthas 命令失败 (exit {ec}): stderr={stderr}"
            )
        logger.info(
            f"异步 Arthas 命令已启动: job_id={job_id}, port={port}, "
            f"command={command[:120]}"
        )
        return job_id

    async def get_command_result(self, job_id: str, tail_lines: int = 100) -> dict:
        """查询异步命令的状态和输出。

        Returns:
            {"status": "running"|"done"|"not_found",
             "stdout": "...", "exit_code": int|None}
        """
        out_f = f"/tmp/arthas-async-{job_id}.out"
        pid_f = f"/tmp/arthas-async-{job_id}.pid"
        exit_f = f"/tmp/arthas-async-{job_id}.exit"

        # 1. 读取 PID 文件
        pid_stdout, _, pid_ec = await self.exec_shell(
            f"cat {shlex.quote(pid_f)} 2>/dev/null || echo NO_PID",
            timeout=10,
        )
        if pid_ec != 0 or "NO_PID" in pid_stdout or not pid_stdout.strip().isdigit():
            return {"status": "not_found", "stdout": "", "exit_code": None}

        pid = pid_stdout.strip()

        # 2. 检查进程是否存活
        alive_out, _, _ = await self.exec_shell(
            f"kill -0 {pid} 2>/dev/null && echo alive || echo dead",
            timeout=10,
        )
        alive = "alive" in alive_out

        # 3. 读取输出
        tail_n = max(1, min(tail_lines, 500))
        stdout, _, _ = await self.exec_shell(
            f"tail -n {tail_n} {shlex.quote(out_f)} 2>/dev/null",
            timeout=10,
        )

        # 4. 读取退出码（进程已结束时）
        exit_code = None
        if not alive:
            ec_out, _, _ = await self.exec_shell(
                f"cat {shlex.quote(exit_f)} 2>/dev/null || echo -1",
                timeout=10,
            )
            try:
                exit_code = int(ec_out.strip())
            except (ValueError, TypeError):
                exit_code = -1

        if alive:
            return {
                "status": "running",
                "stdout": stdout.strip() or "(等待中)",
                "exit_code": None,
            }
        else:
            return {
                "status": "done",
                "stdout": stdout.strip() or "(无输出)",
                "exit_code": exit_code,
            }

    async def kill_command(self, job_id: str) -> dict:
        """终止后台异步命令。

        Returns:
            {"killed": bool, "msg": "..."}
        """
        pid_f = f"/tmp/arthas-async-{job_id}.pid"
        out_f = f"/tmp/arthas-async-{job_id}.out"
        exit_f = f"/tmp/arthas-async-{job_id}.exit"

        pid_stdout, _, pid_ec = await self.exec_shell(
            f"cat {shlex.quote(pid_f)} 2>/dev/null || echo NO_PID",
            timeout=10,
        )
        if pid_ec != 0 or "NO_PID" in pid_stdout or not pid_stdout.strip().isdigit():
            return {"killed": False, "msg": f"任务 {job_id} 不存在或已结束"}

        pid = pid_stdout.strip()

        # 安全终止：先 SIGTERM，确认存活后再 SIGKILL；移除 true 防止静默失败
        await self.exec_shell(
            f"kill -- -{pid} 2>/dev/null; kill {pid} 2>/dev/null; "
            f"sleep 1; "
            f"kill -0 {pid} 2>/dev/null && (kill -9 -{pid} 2>/dev/null; kill -9 {pid} 2>/dev/null) || true",
            timeout=15,
        )

        # 验证进程是否已被终止
        alive_out, _, _ = await self.exec_shell(
            f"kill -0 {pid} 2>/dev/null && echo ALIVE || echo DEAD",
            timeout=10,
        )
        killed = "DEAD" in alive_out

        if killed:
            # 仅在确认终止后清理临时文件
            await self.exec_shell(
                f": > {shlex.quote(pid_f)} 2>/dev/null; : > {shlex.quote(out_f)} 2>/dev/null; : > {shlex.quote(exit_f)} 2>/dev/null",
                timeout=5,
            )
            logger.info(f"异步 Arthas 命令已终止: job_id={job_id}, pid={pid}")
            return {"killed": True, "msg": f"任务 {job_id} (PID {pid}) 已终止"}
        else:
            logger.warning(
                f"异步 Arthas 命令终止失败: job_id={job_id}, pid={pid} 仍存活"
            )
            return {"killed": False, "msg": f"任务 {job_id} (PID {pid}) 终止失败，进程仍存活"}

    @staticmethod
    async def detect(js: Any, service_name: str,
                     pod_name: str | None = None) -> "ArthasTarget":
        """自动检测目标环境类型: kubectl → crictl → bare metal。"""
        # 延迟导入子类（相对导入避免循环依赖）
        from .k8s import K8sTarget
        from .crictl import CrictlTarget
        from .baremetal import BareMetalTarget

        # 1. kubectl exec（API server，跨集群）
        target = await K8sTarget.probe(js, service_name, pod_name)
        if target:
            logger.info(f"环境检测: K8s (kubectl) → {target.identity()}")
            return target

        # 2. crictl exec（K8s 节点直连，无需 API server）
        target = await CrictlTarget.probe(js, service_name, pod_name)
        if target:
            logger.info(f"环境检测: K8s (crictl) → {target.identity()}")
            return target

        # 3. 物理机
        target = BareMetalTarget(js)
        logger.info(f"环境检测: 物理机 → {target.identity()}")
        return target
