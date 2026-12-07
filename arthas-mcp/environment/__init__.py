"""Arthas 目标环境子包。

导出 ArthasTarget 抽象基类和 ContainerRestartedError，三个子类位于:
  - .baremetal: BareMetalTarget — SSH 直连物理机
  - .k8s:      K8sTarget — kubectl exec 包装
  - .crictl:   CrictlTarget — crictl exec + nsenter

用法:
    from environment import ArthasTarget, ContainerRestartedError
    target = await ArthasTarget.detect(js, service_name)
"""

from .base import ArthasTarget, ContainerRestartedError

__all__ = ["ArthasTarget", "ContainerRestartedError"]
