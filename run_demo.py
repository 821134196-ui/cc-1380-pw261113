#!/usr/bin/env python3
"""实验入口：运行故障场景并输出核对报告。

用法：
  python3 -I run_demo.py --scenario path_failure
  python3 -I run_demo.py --scenario all
每个场景在独立子进程中运行，端口/状态完全隔离。
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lbdemo.harness import SCENARIOS, Harness
from lbdemo.verify import verify_scenario, write_report


def run_one(name: str, root_out: str) -> bool:
    outdir = os.path.join(root_out, name)
    os.makedirs(outdir, exist_ok=True)
    # 清空旧时间线，避免追加重复
    tl = os.path.join(outdir, "fault_timeline.jsonl")
    if os.path.exists(tl):
        os.remove(tl)
    scenario = SCENARIOS[name]()
    print(f"\n=== 场景 {name}: {scenario.description}（{scenario.duration}s）===")
    Harness(scenario, outdir).run()
    report = verify_scenario(outdir)
    write_report(report, outdir)
    width = max(len(c.name) for c in report.checks)
    for c in report.checks:
        mark = "PASS" if c.ok else "FAIL"
        print(f"  [{mark}] {c.name.ljust(width)}  {c.detail}")
    if report.metrics:
        print("  指标:", json.dumps(report.metrics, ensure_ascii=False))
    print(f"  => 场景结论: {'全部通过' if report.passed else '存在失败项'}")
    return report.passed


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="all",
                    choices=list(SCENARIOS.keys()) + ["all"])
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "out"))
    args = ap.parse_args()

    if args.scenario == "all":
        # 独立子进程隔离运行，避免跨场景端口/线程残留
        failures = []
        for name in SCENARIOS:
            rc = subprocess.call(
                [sys.executable, "-I", os.path.abspath(__file__),
                 "--scenario", name, "--out", args.out]
            )
            if rc != 0:
                failures.append(name)
        print("\n======== 汇总 ========")
        for name in SCENARIOS:
            path = os.path.join(args.out, name, "report.json")
            if os.path.exists(path):
                with open(path, encoding="utf-8") as fh:
                    data = json.load(fh)
                print(f"  {name}: {'PASS' if data['passed'] else 'FAIL'}")
        if failures:
            print(f"失败场景: {failures}")
            return 1
        print("三个场景全部通过")
        return 0

    ok = run_one(args.scenario, args.out)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
