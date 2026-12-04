"""核对引擎：从留痕数据重建决策过程并给出可量化的 PASS/FAIL 判定。

分别按两级判定核对：
- 分路径：path_ejected / path_half_open / path_readded 的对象、时机、证据；
- 全局：backend_status_changed（down/up）由全部路径摘除派生的时机。
重叠故障场景额外核对“误摘”（不该摘的入口/路径是否被摘）与恢复时序。
"""

from __future__ import annotations

import glob
import json
import os
from dataclasses import dataclass, field

# ---------------- 判定上限（秒），留出调度余量 ----------------
EJECT_BOUND = 1.0            # 故障注入 -> 路径摘除
BACKEND_DOWN_BOUND = 1.2     # 整后端停止 -> 全局 down
REOPEN_BOUND = 2.5           # 后端恢复 -> 首次半开重开（含宕机期累积的退避上限）
READD_BOUND = 2.5            # 阻断解除/半开 -> 全量回加
FULL_RECOVER_BOUND = 3.0     # 后端恢复 -> 全局 up
STAGGER_GAP_MIN = 0.08       # 两个入口重开时刻的最小错峰
CANARY_WINDOW = 0.6          # 半开后的金丝雀观察窗
CANARY_SHARE_MAX = 0.4       # 观察窗内打向恢复后端的流量占比上限


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str


@dataclass
class ScenarioReport:
    scenario: str
    checks: list[CheckResult] = field(default_factory=list)
    metrics: dict = field(default_factory=dict)

    def add(self, name: str, ok: bool, detail: str) -> None:
        self.checks.append(CheckResult(name, ok, detail))

    @property
    def passed(self) -> bool:
        return all(c.ok for c in self.checks)


def _load_jsonl(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def _load_run(outdir: str) -> dict:
    events: list[dict] = []
    requests: list[dict] = []
    for path in sorted(glob.glob(os.path.join(outdir, "events_*.jsonl"))):
        events.extend(_load_jsonl(path))
    for path in sorted(glob.glob(os.path.join(outdir, "requests_*.jsonl"))):
        requests.extend(_load_jsonl(path))
    timeline = _load_jsonl(os.path.join(outdir, "fault_timeline.jsonl"))
    events.sort(key=lambda e: e["t"])
    requests.sort(key=lambda r: r["t"])
    return {"events": events, "requests": requests, "timeline": timeline}


def _fault_time(timeline: list[dict], action: str, backend: str, path: str = "") -> float | None:
    for row in timeline:
        if row["action"] == action and row["backend"] == backend and (not path or row["path"] == path):
            return row["t"]
    return None


def _check_common(report: ScenarioReport, run: dict) -> None:
    events, requests = run["events"], run["requests"]
    # 1) 真实流量必须存在
    report.add("存在真实转发流量", len(requests) > 100, f"请求日志 {len(requests)} 条")
    # 2) 全程不应有 502：摘除收敛期由重试 + 其余后端兜底
    failed = [r for r in requests if not r["ok"]]
    report.add("全程无失败请求（摘除期重试兜底）", not failed, f"失败 {len(failed)} 条")
    # 3) EJECTED 状态的路径永远不会被选路
    routed_ejected = [r for r in requests if r.get("path_state") == "EJECTED"]
    report.add("摘除路径不承接流量", not routed_ejected, f"违规转发 {len(routed_ejected)} 条")
    # 4) 摘除/回加事件必须带证据链
    no_evidence = [
        e for e in events
        if e["kind"] in ("path_ejected", "path_readded") and not e.get("evidence")
    ]
    report.add("摘除/回加均携带决策证据", not no_evidence, f"缺证据事件 {len(no_evidence)} 条")
    # 5) 实验结束时所有被摘路径都已回加
    ejected: set[tuple[str, str, str]] = set()
    for e in events:
        if "path" not in e:
            continue
        key = (e["ingress"], e["backend"], e["path"])
        if e["kind"] == "path_ejected":
            ejected.add(key)
        elif e["kind"] == "path_readded":
            ejected.discard(key)
    report.add("结束时无残留摘除", not ejected, f"残留 {sorted(ejected)}")


def _check_path_failure(report: ScenarioReport, run: dict) -> None:
    events, timeline = run["events"], run["timeline"]
    t_block = _fault_time(timeline, "block", "b1", "/a")
    t_unblock = _fault_time(timeline, "unblock", "b1", "/a")

    ig1_ejects_a = [
        e for e in events
        if e["ingress"] == "ig1" and e["kind"] == "path_ejected"
        and e["backend"] == "b1" and e["path"] == "/a"
    ]
    report.add("ig1 摘除 b1/a（分路径判定生效）", len(ig1_ejects_a) >= 1,
               f"摘除 {len(ig1_ejects_a)} 次")
    latency = ig1_ejects_a[0]["t"] - t_block
    report.add(f"摘除时延 <= {EJECT_BOUND}s", latency <= EJECT_BOUND,
               f"{latency:.3f}s")
    report.metrics["ig1_b1a_eject_latency_s"] = round(latency, 3)

    # 误摘核对：ig1 的其他路径、其他后端，以及整个 ig2 都不应有摘除
    wrong = [
        e for e in events
        if e["kind"] == "path_ejected" and not (
            e["ingress"] == "ig1" and e["backend"] == "b1" and e["path"] == "/a"
        )
    ]
    report.add("无任何误摘（其他入口/路径/后端不受影响）", not wrong,
               f"误摘事件 {len(wrong)} 条: "
               f"{[(e['ingress'], e['backend'], e['path']) for e in wrong[:5]]}")

    # 恢复核对：阻断解除后才能回加
    readds = [
        e for e in events
        if e["ingress"] == "ig1" and e["kind"] == "path_readded"
        and e["backend"] == "b1" and e["path"] == "/a"
    ]
    report.add("阻断解除后回加", bool(readds) and readds[0]["t"] >= t_unblock,
               f"首次回加 t={readds[0]['t'] if readds else 'NA'}")
    if readds:
        recover = readds[0]["t"] - t_unblock
        report.add(f"回加耗时 <= {READD_BOUND}s", recover <= READD_BOUND,
                   f"{recover:.3f}s")
        report.metrics["ig1_b1a_recover_s"] = round(recover, 3)


def _global_metrics(events: list[dict], ingress: str, t_restart: float) -> dict:
    b1_ejects = [
        e for e in events
        if e["ingress"] == ingress and e["kind"] == "path_ejected" and e["backend"] == "b1"
    ]
    # 宕机期间会反复“半开->失败->重摘”，产生多组 down/up 翻转；
    # 恢复时序只看后端恢复时刻之后的事件。
    down = next(
        (e for e in events
         if e["ingress"] == ingress and e["kind"] == "backend_status_changed"
         and e["backend"] == "b1" and e["status"] == "down"),
        None,
    )
    up_after = next(
        (e for e in events
         if e["ingress"] == ingress and e["kind"] == "backend_status_changed"
         and e["backend"] == "b1" and e["status"] == "up" and e["t"] >= t_restart),
        None,
    )
    reopen_after = next(
        (e for e in events
         if e["ingress"] == ingress and e["kind"] == "path_half_open"
         and e["backend"] == "b1" and e["t"] >= t_restart),
        None,
    )
    readd_after = next(
        (e for e in events
         if e["ingress"] == ingress and e["kind"] == "path_readded"
         and e["backend"] == "b1" and e["t"] >= t_restart),
        None,
    )
    flap = [
        e for e in events
        if e["ingress"] == ingress and e["kind"] == "backend_status_changed"
        and e["backend"] == "b1" and e["t"] < t_restart
    ]
    return {
        "ejects": b1_ejects,
        "down": down,
        "up": up_after,
        "reopen": reopen_after,
        "readd": readd_after,
        "flap_during_outage": flap,
    }


def _check_global_failure(report: ScenarioReport, run: dict) -> None:
    events, requests, timeline = run["events"], run["requests"], run["timeline"]
    t_stop = _fault_time(timeline, "backend_stop", "b1")
    t_restart = _fault_time(timeline, "backend_restart", "b1")
    per = {iid: _global_metrics(events, iid, t_restart) for iid in ("ig1", "ig2")}

    for iid, m in per.items():
        paths_ejected = {e["path"] for e in m["ejects"]}
        report.add(f"{iid}: b1 三条路径全部独立摘除（全局判定依据）",
                   paths_ejected == {"/a", "/b", "/c"},
                   f"实际 {sorted(paths_ejected)}")
        report.add(f"{iid}: 派生出整后端 down 事件", m["down"] is not None,
                   f"t={m['down']['t'] if m['down'] else 'NA'}")
        if m["down"]:
            d = m["down"]["t"] - t_stop
            report.add(f"{iid}: down 判定 <= {BACKEND_DOWN_BOUND}s", d <= BACKEND_DOWN_BOUND,
                       f"{d:.3f}s")
            report.metrics[f"{iid}_down_latency_s"] = round(d, 3)
        report.add(f"{iid}: 恢复后派生出整后端 up 事件", m["up"] is not None,
                   f"t={m['up']['t'] if m['up'] else 'NA'}")
        if m["up"]:
            d = m["up"]["t"] - t_restart
            report.add(f"{iid}: 全量恢复 <= {FULL_RECOVER_BOUND}s", d <= FULL_RECOVER_BOUND,
                       f"{d:.3f}s")
            report.metrics[f"{iid}_full_recover_s"] = round(d, 3)
        if m["reopen"]:
            d = m["reopen"]["t"] - t_restart
            report.add(f"{iid}: 冷却后首次半开重开 <= {REOPEN_BOUND}s", d <= REOPEN_BOUND,
                       f"{d:.3f}s")
            report.metrics[f"{iid}_reopen_after_restart_s"] = round(d, 3)

    # 惊群核对 1：两个入口的重开时刻必须错峰（不假定先后顺序：
    # 宕机期各自的退避次数不同，恢复顺序可能互换，绝对间隔大即达标）
    r1, r2 = per["ig1"]["reopen"], per["ig2"]["reopen"]
    if r1 and r2:
        gap = abs(r2["t"] - r1["t"])
        earlier = "ig1" if r1["t"] <= r2["t"] else "ig2"
        report.add(
            f"入口间重开错峰 >= {STAGGER_GAP_MIN}s（避免同时打满）",
            gap >= STAGGER_GAP_MIN,
            f"{earlier} 先重开；ig1 t={r1['t']:.3f}, ig2 t={r2['t']:.3f}, "
            f"绝对间隔={gap:.3f}s",
        )
        report.metrics["reopen_stagger_gap_s"] = round(gap, 3)

    # 惊群核对 2：半开后金丝雀窗口内，流向 b1 的流量占比必须受限
    for iid, m in per.items():
        if not m["reopen"]:
            continue
        t0 = m["reopen"]["t"]
        window = [
            r for r in requests
            if r["ingress"] == iid and t0 <= r["t"] <= t0 + CANARY_WINDOW
        ]
        to_b1 = [r for r in window if r.get("backend") == "b1"]
        share = len(to_b1) / len(window) if window else 0.0
        report.add(
            f"{iid}: 金丝雀窗内 b1 流量占比 <= {CANARY_SHARE_MAX:.0%}",
            share <= CANARY_SHARE_MAX,
            f"{share:.1%}（{len(to_b1)}/{len(window)}，半开权重 0.1）",
        )
        report.metrics[f"{iid}_canary_share"] = round(share, 3)

    # 半开 -> 全量回加耗时（恢复后的半开为基准）
    for iid, m in per.items():
        if m["reopen"] and m["readd"]:
            d = m["readd"]["t"] - m["reopen"]["t"]
            report.add(f"{iid}: 半开至回加 <= {READD_BOUND}s", d <= READD_BOUND,
                       f"{d:.3f}s（需连续 2 次成功）")
            report.metrics[f"{iid}_half_open_to_readd_s"] = round(d, 3)


def _check_overlap(report: ScenarioReport, run: dict) -> None:
    events, timeline = run["events"], run["timeline"]
    t_block = _fault_time(timeline, "block", "b1", "/a")
    t_stop = _fault_time(timeline, "backend_stop", "b1")
    t_restart = _fault_time(timeline, "backend_restart", "b1")
    t_unblock = _fault_time(timeline, "unblock", "b1", "/a")

    def rows(ingress: str, kind: str, path: str):
        return [
            e for e in events
            if e["ingress"] == ingress and e["kind"] == kind
            and e["backend"] == "b1" and e["path"] == path
        ]

    # 1) 误摘核对：阻断只针对 ig1，ig2 在后端宕机前不得摘除 b1/a
    ig2_early = [e for e in rows("ig2", "path_ejected", "/a") if e["t"] < t_stop]
    report.add("重叠期 ig2 未因 ig1 的路径阻断而误摘 b1/a", not ig2_early,
               f"提前摘除 {len(ig2_early)} 次")

    # 2) ig1 的 b1/a 在阻断解除前绝不允许回加（后端先恢复也不行）
    early_readd = [
        e for e in rows("ig1", "path_readded", "/a") if e["t"] < t_unblock
    ]
    report.add("后端先恢复但链路仍阻断时 b1/a 不回加", not early_readd,
               f"提前回加 {len(early_readd)} 次")

    # 3) 未被阻断的 /b、/c 在后端恢复后、阻断解除前就应完成回加
    for iid in ("ig1", "ig2"):
        for path in ("/b", "/c"):
            readds = rows(iid, "path_readded", path)
            ok = bool(readds) and t_restart < readds[0]["t"] < t_unblock
            report.add(
                f"{iid} 的 b1{path} 随后端恢复独立回加（不被 /a 阻断拖累）",
                ok,
                f"回加 t={readds[0]['t'] if readds else 'NA'}",
            )

    # 4) 整后端 down/up 两级事件在两个入口都出现
    for iid in ("ig1", "ig2"):
        downs = [
            e for e in events
            if e["ingress"] == iid and e["kind"] == "backend_status_changed"
            and e["backend"] == "b1"
        ]
        statuses = [e["status"] for e in downs]
        report.add(f"{iid}: 重叠期全局判定 down 后再 up",
                    "down" in statuses and "up" in statuses, f"序列={statuses}")

    # 5) 阻断解除后 b1/a 最终回加，且恢复时延达标
    final_readds = rows("ig1", "path_readded", "/a")
    report.add("阻断解除后 b1/a 最终回加",
               bool(final_readds) and final_readds[-1]["t"] >= t_unblock,
               f"回加 t={final_readds[-1]['t'] if final_readds else 'NA'}")
    if final_readds:
        d = final_readds[-1]["t"] - t_unblock
        report.add(f"b1/a 解除后恢复 <= {READD_BOUND}s", d <= READD_BOUND, f"{d:.3f}s")
        report.metrics["b1a_recover_after_unblock_s"] = round(d, 3)

    # 6) 宕机窗口内 b1/a 的摘除次数：后端停止本身不应制造额外摘除对象
    #    （ig1 的 b1/a 在 t_stop 前已摘除；宕机只延续状态，不产生新对象）
    ig1_a = rows("ig1", "path_ejected", "/a")
    already = any(e["t"] < t_stop for e in ig1_a)
    report.add("整后端宕机时 b1/a 已处于摘除态（无重复误摘）", already,
               f"宕机前摘除事件 {sum(1 for e in ig1_a if e['t'] < t_stop)} 次")


CHECKERS = {
    "path_failure": _check_path_failure,
    "global_failure": _check_global_failure,
    "overlap": _check_overlap,
}


def verify_scenario(outdir: str) -> ScenarioReport:
    run = _load_run(outdir)
    with open(os.path.join(outdir, "topology.json"), encoding="utf-8") as fh:
        topo = json.load(fh)
    name = topo["scenario"]["name"]
    report = ScenarioReport(scenario=name)
    _check_common(report, run)
    CHECKERS[name](report, run)
    return report


def write_report(report: ScenarioReport, outdir: str) -> None:
    payload = {
        "scenario": report.scenario,
        "passed": report.passed,
        "metrics": report.metrics,
        "checks": [
            {"name": c.name, "ok": c.ok, "detail": c.detail} for c in report.checks
        ],
    }
    with open(os.path.join(outdir, "report.json"), "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
