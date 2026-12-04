"""网络故障策略：按 (入口, 后端, 路径) 三元组注入链路故障。

- 单路径故障：只阻断某个入口到某后端某路径的连接，其余路径与其他入口不受影响。
- 整后端不可用：直接停掉后端监听进程，所有入口的所有路径同时连接被拒。
策略对象被入口代理的事件循环线程与故障注入线程共同访问，因此用锁保护。
"""

from __future__ import annotations

import threading


class NetworkPolicy:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        # 阻断集合：元素为 (ingress_id, backend_id, path)
        self._blocked: set[tuple[str, str, str]] = set()
        # 变更记录，供报告核对注入时刻
        self.changelog: list[tuple[float, str, str, str, str]] = []

    def block(self, clock_now: float, ingress: str, backend: str, path: str) -> None:
        with self._lock:
            key = (ingress, backend, path)
            if key not in self._blocked:
                self._blocked.add(key)
                self.changelog.append((clock_now, "block", ingress, backend, path))

    def unblock(self, clock_now: float, ingress: str, backend: str, path: str) -> None:
        with self._lock:
            key = (ingress, backend, path)
            if key in self._blocked:
                self._blocked.discard(key)
                self.changelog.append((clock_now, "unblock", ingress, backend, path))

    def evaluate(self, ingress: str, backend: str, path: str) -> str:
        with self._lock:
            return "blackhole" if (ingress, backend, path) in self._blocked else "allow"

    def blocked_snapshot(self) -> set[tuple[str, str, str]]:
        with self._lock:
            return set(self._blocked)
