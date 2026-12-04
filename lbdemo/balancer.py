"""入口代理（负载均衡器）。

每个入口是独立线程 + 独立 asyncio 事件循环，互不共享探测结果与摘除状态：
- 主动探测：按固定间隔对每个 (后端, 路径) 发真实 HTTP 请求；
- 被动探测：真实转发流量的成败也计入健康判定；
- 分路径判定：PathHealth 状态机（HEALTHY / EJECTED / HALF_OPEN），每个路径独立摘除；
- 全局判定：后端状态由其全部路径派生（还有可选路径则可用，全摘除则整后端下线）；
- 防惊群：冷却结束后的重开时刻按入口序号错峰 + 抖动；半开期仅金丝雀权重，
  连续 HALF_OPEN_SUCCESSES 次成功才全量回加，失败则重新摘除并指数退避。

摘除与回加的全部决策都通过 EventBus 留痕，事件里携带触发证据。
"""

from __future__ import annotations

import asyncio
import enum
import random
import threading
from dataclasses import dataclass, field

from .clock import Clock
from .httpcore import (
    HTTPError,
    read_request,
    write_response,
    http_get,
)
from .policy import NetworkPolicy

# ---------------- 判定参数（时间单位：秒） ----------------
PROBE_INTERVAL = 0.20          # 主动探测间隔
PROBE_TIMEOUT = 0.15           # 探测/转发超时
FAIL_THRESHOLD_PROBE = 3       # 仅探测连续失败几次摘除
FAIL_THRESHOLD_PASSIVE = 2     # 仅被动（真实流量）连续失败几次摘除
COOLDOWN_BASE = 0.40           # 基础冷却时长
COOLDOWN_MAX = 2.00            # 冷却指数退避上限
HALF_OPEN_SUCCESSES = 2        # 半开期连续成功几次后全量回加
HALF_OPEN_WEIGHT = 0.10        # 半开期金丝雀权重（正常权重为 1）
REOPEN_JITTER = 0.12           # 重开抖动窗口
REOPEN_STAGGER = 0.15          # 按入口序号错峰的步长
EVIDENCE_KEEP = 10             # 每个路径保留的最近证据条数
FORWARD_RETRIES = 2            # 单次入口请求最多尝试的后端数


class PathState(str, enum.Enum):
    HEALTHY = "HEALTHY"
    EJECTED = "EJECTED"
    HALF_OPEN = "HALF_OPEN"


@dataclass
class PathHealth:
    backend_id: str
    path: str
    state: PathState = PathState.HEALTHY
    probe_failures: int = 0       # 主动探测连续失败计数
    passive_failures: int = 0     # 被动（转发）连续失败计数
    half_open_successes: int = 0  # 半开期连续成功计数
    eject_count: int = 0          # 累计摘除次数（用于退避）
    reopen_at: float = 0.0        # 冷却结束、允许重开的时刻
    last_transition_at: float = 0.0
    evidence: list[dict] = field(default_factory=list)  # 最近决策证据

    def add_evidence(self, record: dict) -> None:
        self.evidence.append(record)
        if len(self.evidence) > EVIDENCE_KEEP:
            self.evidence = self.evidence[-EVIDENCE_KEEP:]


@dataclass
class BackendView:
    """全局（后端级）判定视图，由各路径状态派生。"""
    backend_id: str
    selectable_paths: list[str]            # 仍可承接流量的路径（健康或半开）
    healthy_paths: list[str]               # 完全健康的路径
    ejected_paths: list[str]
    is_down: bool


class EventBus:
    """事件与请求日志，入口线程写、驱动线程读；用锁保护。"""

    def __init__(self, ingress_id: str, outdir: str, clock: Clock) -> None:
        self.ingress_id = ingress_id
        self.clock = clock
        self._lock = threading.Lock()
        self.events: list[dict] = []
        self.requests: list[dict] = []
        self._event_fh = open(f"{outdir}/events_{ingress_id}.jsonl", "w", encoding="utf-8")
        self._req_fh = open(f"{outdir}/requests_{ingress_id}.jsonl", "w", encoding="utf-8")

    def emit(self, kind: str, **fields) -> None:
        import json

        evt = {"t": round(self.clock.now(), 4), "ingress": self.ingress_id, "kind": kind, **fields}
        with self._lock:
            self.events.append(evt)
            self._event_fh.write(json.dumps(evt, ensure_ascii=False) + "\n")
            self._event_fh.flush()

    def record_request(self, **fields) -> None:
        import json

        row = {"t": round(self.clock.now(), 4), "ingress": self.ingress_id, **fields}
        with self._lock:
            self.requests.append(row)
            self._req_fh.write(json.dumps(row, ensure_ascii=False) + "\n")
            self._req_fh.flush()

    def close(self) -> None:
        with self._lock:
            self._event_fh.close()
            self._req_fh.close()


class IngressRuntime:
    def __init__(
        self,
        ingress_id: str,
        ingress_index: int,
        backends: dict[str, "BackendRuntime"],  # noqa: F821 - 结构化鸭子类型
        paths: list[str],
        policy: NetworkPolicy,
        bus: EventBus,
        clock: Clock,
        rng_seed: int = 0,
    ) -> None:
        self.ingress_id = ingress_id
        self.ingress_index = ingress_index
        self.backends = backends
        self.paths = list(paths)
        self.policy = policy
        self.bus = bus
        self.clock = clock
        # 每个入口独立 RNG：抖动可复现，且不同入口抖动序列不同
        self.rng = random.Random(rng_seed)
        self.health: dict[tuple[str, str], PathHealth] = {
            (bid, p): PathHealth(backend_id=bid, path=p)
            for bid in backends
            for p in paths
        }
        self._stop = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self.port: int = 0
        self._backend_status: dict[str, str] = {bid: "up" for bid in backends}

    # ---------------- 分路径状态机 ----------------
    def _eject(self, h: PathHealth, reasons: list[dict], trigger: str) -> None:
        h.eject_count += 1
        backoff = min(COOLDOWN_BASE * (2 ** (h.eject_count - 1)), COOLDOWN_MAX)
        # 防惊群核心：重开时刻 = 冷却退避 + 入口序号错峰 + 本入口随机抖动
        stagger = self.ingress_index * REOPEN_STAGGER
        jitter = self.rng.uniform(0, REOPEN_JITTER)
        now = self.clock.now()
        h.reopen_at = now + backoff + stagger + jitter
        old_state = h.state
        h.state = PathState.EJECTED
        h.half_open_successes = 0
        h.last_transition_at = now
        h.add_evidence({"t": round(now, 4), "trigger": trigger, "reasons": reasons})
        self.bus.emit(
            "path_ejected",
            backend=h.backend_id,
            path=h.path,
            prev_state=old_state.value,
            trigger=trigger,
            probe_failures=h.probe_failures,
            passive_failures=h.passive_failures,
            eject_count=h.eject_count,
            backoff=round(backoff, 4),
            stagger=round(stagger, 4),
            jitter=round(jitter, 4),
            reopen_at=round(h.reopen_at, 4),
            evidence=h.evidence[-3:],
        )
        self._refresh_backend(h.backend_id)

    def _readd(self, h: PathHealth, reasons: list[dict]) -> None:
        now = self.clock.now()
        h.state = PathState.HEALTHY
        h.probe_failures = 0
        h.passive_failures = 0
        h.half_open_successes = 0
        h.last_transition_at = now
        h.add_evidence({"t": round(now, 4), "trigger": "half_open_success_streak", "reasons": reasons})
        self.bus.emit(
            "path_readded",
            backend=h.backend_id,
            path=h.path,
            reopen_observed_at=round(now, 4),
            success_streak=HALF_OPEN_SUCCESSES,
            evidence=h.evidence[-3:],
        )
        self._refresh_backend(h.backend_id)

    def observe_probe_result(self, backend_id: str, path: str, ok: bool, detail: str) -> None:
        """主动探测结果进入状态机。"""
        h = self.health[(backend_id, path)]
        now = round(self.clock.now(), 4)
        if ok:
            h.probe_failures = 0
            if h.state == PathState.HALF_OPEN:
                h.half_open_successes += 1
                self.bus.emit(
                    "half_open_probe_ok",
                    backend=backend_id,
                    path=path,
                    streak=h.half_open_successes,
                )
                if h.half_open_successes >= HALF_OPEN_SUCCESSES:
                    self._readd(h, [{"t": now, "kind": "probe", "detail": detail}])
            return
        # 失败
        h.probe_failures += 1
        if h.state == PathState.HALF_OPEN:
            # 金丝雀探测失败：立刻重新摘除并退避
            self._eject(
                h,
                [{"t": now, "kind": "probe", "detail": detail, "stage": "half_open"}],
                trigger="half_open_probe_failure",
            )
        elif h.state == PathState.HEALTHY and h.probe_failures >= FAIL_THRESHOLD_PROBE:
            self._eject(
                h,
                [{"t": now, "kind": "probe", "detail": detail, "count": h.probe_failures}],
                trigger="probe_failure_threshold",
            )

    def observe_passive_result(self, backend_id: str, path: str, ok: bool, detail: str) -> None:
        """真实转发结果（被动探测）进入状态机。"""
        h = self.health[(backend_id, path)]
        now = round(self.clock.now(), 4)
        if ok:
            h.passive_failures = 0
            if h.state == PathState.HALF_OPEN:
                # 真实流量成功同样计入金丝雀成功 streak
                h.half_open_successes += 1
                if h.half_open_successes >= HALF_OPEN_SUCCESSES:
                    self._readd(h, [{"t": now, "kind": "passive", "detail": detail}])
            return
        h.passive_failures += 1
        if h.state == PathState.HALF_OPEN:
            self._eject(
                h,
                [{"t": now, "kind": "passive", "detail": detail, "stage": "half_open"}],
                trigger="half_open_passive_failure",
            )
        elif h.state == PathState.HEALTHY and h.passive_failures >= FAIL_THRESHOLD_PASSIVE:
            self._eject(
                h,
                [{"t": now, "kind": "passive", "detail": detail, "count": h.passive_failures}],
                trigger="passive_failure_threshold",
            )

    # ---------------- 全局（后端级）派生判定 ----------------
    def backend_view(self, backend_id: str) -> BackendView:
        selectable: list[str] = []
        healthy: list[str] = []
        ejected: list[str] = []
        for p in self.paths:
            h = self.health[(backend_id, p)]
            if h.state == PathState.EJECTED:
                ejected.append(p)
            else:
                selectable.append(p)
                if h.state == PathState.HEALTHY:
                    healthy.append(p)
        return BackendView(
            backend_id=backend_id,
            selectable_paths=selectable,
            healthy_paths=healthy,
            ejected_paths=ejected,
            is_down=not selectable,
        )

    def _refresh_backend(self, backend_id: str) -> None:
        view = self.backend_view(backend_id)
        new_status = "down" if view.is_down else "up"
        old_status = self._backend_status[backend_id]
        if new_status == old_status:
            return
        self._backend_status[backend_id] = new_status
        self.bus.emit(
            "backend_status_changed",
            backend=backend_id,
            prev=old_status,
            status=new_status,
            selectable_paths=view.selectable_paths,
            ejected_paths=view.ejected_paths,
            healthy_paths=view.healthy_paths,
            derived_from="path_states",
        )

    # ---------------- 选路 ----------------
    def _pick(self, path: str, tried: set[tuple[str, str]]) -> tuple[str, str, float] | None:
        """在指定路径的候选 (后端, 路径状态) 中加权挑选，避开已尝试的后端。"""
        candidates: list[tuple[str, PathState, float]] = []
        for bid in self.backends:
            h = self.health[(bid, path)]
            if h.state == PathState.EJECTED or bid in tried:
                continue
            weight = HALF_OPEN_WEIGHT if h.state == PathState.HALF_OPEN else 1.0
            candidates.append((bid, h.state, weight))
        if not candidates:
            return None
        total = sum(w for _, _, w in candidates)
        roll = self.rng.uniform(0, total)
        upto = 0.0
        for bid, state, weight in candidates:
            upto += weight
            if roll <= upto:
                return bid, state.value, weight
        bid, state, weight = candidates[-1]
        return bid, state.value, weight

    # ---------------- 真实转发 ----------------
    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        started = self.clock.now()
        try:
            req = await read_request(reader)
        except Exception:
            writer.close()
            return
        path = req.path
        tried: set[tuple[str, str]] = set()
        last_error = "no_backend"
        for _ in range(FORWARD_RETRIES):
            choice = self._pick(path, tried)
            if choice is None:
                break
            backend_id, state_label, weight = choice
            tried.add(backend_id)
            port = self.backends[backend_id].ports[path]
            detail = ""
            try:
                status, body, headers = await http_get(
                    "127.0.0.1",
                    port,
                    path,
                    timeout=PROBE_TIMEOUT,
                    policy=self.policy,
                    policy_key=(self.ingress_id, backend_id, path),
                )
                if status != 200:
                    detail = f"http_{status}"
                    self.observe_passive_result(backend_id, path, False, detail)
                    last_error = detail
                    continue
                self.observe_passive_result(backend_id, path, True, f"forwarded->{backend_id}")
                write_response(
                    writer,
                    200,
                    "OK",
                    body,
                    {
                        "X-Ingress": self.ingress_id,
                        "X-Backend": headers.get("x-backend", backend_id),
                        "X-Backend-Path": path,
                        "X-Path-State": state_label,
                    },
                )
                await writer.drain()
                self.bus.record_request(
                    path=path,
                    ok=True,
                    backend=backend_id,
                    path_state=state_label,
                    weight=weight,
                    latency_ms=round((self.clock.now() - started) * 1000, 3),
                )
                writer.close()
                return
            except HTTPError as exc:
                detail = f"{type(exc).__name__}: {exc}"
                self.observe_passive_result(backend_id, path, False, detail)
                last_error = detail
                continue
        # 所有候选都失败
        write_response(writer, 502, "Bad Gateway", b"all backends unavailable\n")
        await writer.drain()
        self.bus.record_request(
            path=path,
            ok=False,
            backend=None,
            path_state="-",
            weight=0,
            latency_ms=round((self.clock.now() - started) * 1000, 3),
            error=last_error,
        )
        writer.close()

    # ---------------- 主动探测循环（每个 (后端,路径) 一个任务） ----------------
    async def _prober(self, backend_id: str, path: str) -> None:
        h = self.health[(backend_id, path)]
        while not self._stop.is_set():
            if h.state == PathState.EJECTED:
                # 冷却未结束不探测，避免恢复瞬间所有入口同时打爆后端
                wait = h.reopen_at - self.clock.now()
                if wait > 0:
                    await asyncio.sleep(min(wait, 0.05))
                    continue
                # 冷却结束：错峰重开，进入半开（金丝雀）
                h.state = PathState.HALF_OPEN
                h.half_open_successes = 0
                h.last_transition_at = self.clock.now()
                self.bus.emit(
                    "path_half_open",
                    backend=backend_id,
                    path=path,
                    reopen_at=round(h.reopen_at, 4),
                    observed_at=round(self.clock.now(), 4),
                    canary_weight=HALF_OPEN_WEIGHT,
                )
                self._refresh_backend(backend_id)
            # 健康或半开：发真实探测请求
            port = self.backends[backend_id].ports[path]
            try:
                await http_get(
                    "127.0.0.1",
                    port,
                    path,
                    timeout=PROBE_TIMEOUT,
                    policy=self.policy,
                    policy_key=(self.ingress_id, backend_id, path),
                )
                self.observe_probe_result(backend_id, path, True, "probe 200")
            except HTTPError as exc:
                self.observe_probe_result(
                    backend_id, path, False, f"{type(exc).__name__}: {exc}"
                )
            await asyncio.sleep(PROBE_INTERVAL)

    async def _amain(self) -> None:
        loop = asyncio.get_running_loop()
        server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        self.port = server.sockets[0].getsockname()[1]
        probes = [
            loop.create_task(self._prober(bid, p))
            for bid in self.backends
            for p in self.paths
        ]
        self._loop = loop
        self._ready.set()
        stop_event = asyncio.Event()

        def _arm_stop() -> None:
            # 在线程外设置 stop Event 后，由独立守护线程唤醒循环内的 Event
            def watcher() -> None:
                self._stop.wait()
                loop.call_soon_threadsafe(stop_event.set)

            threading.Thread(target=watcher, daemon=True).start()

        _arm_stop()
        await stop_event.wait()
        server.close()
        await server.wait_closed()
        for t in probes:
            t.cancel()
        await asyncio.gather(*probes, return_exceptions=True)
        server.close()
        for t in probes:
            t.cancel()

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._amain())
        finally:
            loop.close()

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name=f"ingress-{self.ingress_id}", daemon=True
        )
        self._thread.start()
        self._ready.wait(timeout=5)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self.bus.close()
