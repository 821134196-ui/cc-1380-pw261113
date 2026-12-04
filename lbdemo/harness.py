"""实验驱动：搭建真实拓扑、注入故障、产生真实流量并记录时间线。

拓扑：3 个后端（b1/b2/b3）× 3 条路径（/a /b /c），2 个入口（ig1/ig2）。
每个入口对每个 (后端, 路径) 独立探测、独立摘除/回加。
"""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass, field

from .balancer import EventBus, IngressRuntime
from .backend import BackendRuntime
from .clock import Clock
from .httpcore import HTTPError, http_get
from .policy import NetworkPolicy

PATHS = ["/a", "/b", "/c"]
BACKEND_IDS = ["b1", "b2", "b3"]
INGRESS_IDS = ["ig1", "ig2"]
RPS_PER_INGRESS = 25  # 每个入口每秒 25 个真实请求


@dataclass
class FaultStep:
    at: float
    action: str  # block | unblock | backend_stop | backend_restart
    ingress: str = "*"
    backend: str = ""
    path: str = ""
    note: str = ""


@dataclass
class Scenario:
    name: str
    duration: float
    faults: list[FaultStep] = field(default_factory=list)
    description: str = ""


# ---------------- 三个场景 ----------------
def scenario_path_failure() -> Scenario:
    """只有 ig1 -> b1 -> /a 这一条路径坏，验证：
    - 仅该入口该路径摘除，其他入口/其他路径不误摘；
    - 解除后按错峰/金丝雀流程回加。
    """
    return Scenario(
        name="path_failure",
        duration=7.0,
        description="单入口单路径链路阻断（分路径判定，检查误摘）",
        faults=[
            FaultStep(1.0, "block", ingress="ig1", backend="b1", path="/a",
                      note="阻断 ig1->b1 的 /a"),
            FaultStep(4.0, "unblock", ingress="ig1", backend="b1", path="/a",
                      note="恢复该路径链路"),
        ],
    )


def scenario_global_failure() -> Scenario:
    duration = 9.0
    return Scenario(
        name="global_failure",
        duration=duration,
        description="整后端 b1 宕机后恢复（全局判定，检查惊群与金丝雀放量）",
        faults=[
            FaultStep(1.0, "backend_stop", backend="b1", note="停掉整个 b1"),
            FaultStep(5.0, "backend_restart", backend="b1", note="b1 整体恢复"),
        ],
    )


def scenario_overlap() -> Scenario:
    """两类故障重叠：先单路径坏，随后整个后端宕机，再恢复后端，最后解除路径阻断。

    核对：路径阻断期间整后端宕机不会产生“多余的误摘事件”（路径已摘除）；
    后端先恢复但路径仍阻断时该路径不能被回加；阻断解除后各入口独立恢复。
    """
    return Scenario(
        name="overlap",
        duration=11.0,
        description="单路径故障与整后端故障重叠（核对误摘与恢复时序）",
        faults=[
            FaultStep(1.0, "block", ingress="ig1", backend="b1", path="/a",
                      note="先阻断 ig1->b1 /a"),
            FaultStep(2.5, "backend_stop", backend="b1", note="整个 b1 宕机"),
            FaultStep(6.5, "backend_restart", backend="b1", note="b1 恢复，但 /a 链路仍阻断"),
            FaultStep(9.0, "unblock", ingress="ig1", backend="b1", path="/a",
                      note="解除 /a 阻断"),
        ],
    )


SCENARIOS = {
    "path_failure": scenario_path_failure,
    "global_failure": scenario_global_failure,
    "overlap": scenario_overlap,
}


class Harness:
    def __init__(self, scenario: Scenario, outdir: str) -> None:
        self.scenario = scenario
        self.outdir = outdir
        os.makedirs(outdir, exist_ok=True)
        self.clock = Clock()
        self.policy = NetworkPolicy()
        self.backends = {
            bid: BackendRuntime(bid, PATHS, self.clock) for bid in BACKEND_IDS
        }
        self.buses = {
            iid: EventBus(iid, outdir, self.clock) for iid in INGRESS_IDS
        }
        self.ingresses: list[IngressRuntime] = []
        for idx, iid in enumerate(INGRESS_IDS):
            self.ingresses.append(
                IngressRuntime(
                    ingress_id=iid,
                    ingress_index=idx,
                    backends=self.backends,
                    paths=PATHS,
                    policy=self.policy,
                    bus=self.buses[iid],
                    clock=self.clock,
                    rng_seed=1000 + idx,
                )
            )
        self.timeline: list[dict] = []
        self._load_task: asyncio.Task | None = None
        self._fault_task: asyncio.Task | None = None

    def _log_timeline(self, step: FaultStep, extra: str = "") -> None:
        row = {
            "t": round(self.clock.now(), 4),
            "action": step.action,
            "ingress": step.ingress,
            "backend": step.backend,
            "path": step.path,
            "note": step.note,
            "extra": extra,
        }
        self.timeline.append(row)
        with open(os.path.join(self.outdir, "fault_timeline.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    def _apply_fault(self, step: FaultStep) -> None:
        if step.action == "block":
            self.policy.block(self.clock.now(), step.ingress, step.backend, step.path)
        elif step.action == "unblock":
            self.policy.unblock(self.clock.now(), step.ingress, step.backend, step.path)
        elif step.action == "backend_stop":
            self.backends[step.backend].stop()
        elif step.action == "backend_restart":
            self.backends[step.backend].restart()
        else:
            raise ValueError(f"未知故障动作: {step.action}")
        self._log_timeline(step)

    async def _fault_driver(self) -> None:
        faults = sorted(self.scenario.faults, key=lambda s: s.at)
        for step in faults:
            delay = step.at - self.clock.now()
            if delay > 0:
                await asyncio.sleep(delay)
            self._apply_fault(step)

    async def _load_generator(self, ingress: IngressRuntime) -> None:
        """对一个入口持续发真实 HTTP 请求，路径随机轮转。"""
        interval = 1.0 / RPS_PER_INGRESS
        i = 0
        while self.clock.now() < self.scenario.duration:
            path = PATHS[i % len(PATHS)]
            i += 1
            try:
                await http_get("127.0.0.1", ingress.port, path, timeout=1.0)
            except (HTTPError, OSError):
                # 入口自身短暂不可用等情况忽略，请求日志由入口记录
                pass
            await asyncio.sleep(interval)

    async def run_async(self) -> None:
        # 启动后端与入口（真实 TCP 监听）
        for b in self.backends.values():
            b.start()
        for ing in self.ingresses:
            ing.start()
        with open(os.path.join(self.outdir, "topology.json"), "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "paths": PATHS,
                    "backends": {
                        bid: {"ports": rt.ports} for bid, rt in self.backends.items()
                    },
                    "ingresses": {
                        ing.ingress_id: {"port": ing.port, "index": ing.ingress_index}
                        for ing in self.ingresses
                    },
                    "scenario": {
                        "name": self.scenario.name,
                        "description": self.scenario.description,
                        "duration": self.scenario.duration,
                    },
                },
                fh,
                ensure_ascii=False,
                indent=2,
            )
        self._fault_task = asyncio.create_task(self._fault_driver())
        load_tasks = [
            asyncio.create_task(self._load_generator(ing)) for ing in self.ingresses
        ]
        await asyncio.sleep(self.scenario.duration + 0.5)
        for t in load_tasks:
            t.cancel()
        self._fault_task.cancel()
        for ing in self.ingresses:
            ing.stop()
        for b in self.backends.values():
            b.join()

    def run(self) -> None:
        asyncio.run(self.run_async())
