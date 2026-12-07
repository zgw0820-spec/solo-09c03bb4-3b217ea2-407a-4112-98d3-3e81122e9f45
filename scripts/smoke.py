#!/usr/bin/env python3
"""端到端冒烟：对运行中的服务发起关键流程校验（仅用标准库）。

用法：python3 scripts/smoke.py [base_url]
覆盖：用例清单、正常批次、就绪超时、意外退出、空闲服务回收防停滞、
      并发 409、进程位峰值上限、参数校验。
"""
from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILURES: list[str] = []


def req(method: str, path: str, payload: dict | None = None):
    data = json.dumps(payload).encode() if payload is not None else None
    r = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=120) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def check(name: str, cond: bool, extra: str = ""):
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f"  ({extra})" if extra else ""))
    if not cond:
        FAILURES.append(name)


def case_map(report):
    return {c["name"]: c for c in report["cases"]}


def main() -> int:
    # 0. 服务在线
    code, _ = req("GET", "/health")
    check("health", code == 200)

    # 1. 用例清单：7 条内置用例，每条依赖 <= 2 个服务
    code, body = req("GET", "/cases")
    cases = {c["name"]: c for c in body["cases"]}
    check("cases.list", code == 200 and len(cases) == 7)
    check("cases.deps<=2", all(len(c["deps"]) <= 2 for c in cases.values()))
    check("cases.slots_limit=3", body.get("slots_limit") == 3)

    # 2. 正常批次：全部通过；峰值不超 3；服务被复用（启动次数 < 依赖引用次数）
    code, rep = req("POST", "/batches", {"cases": list(cases)})
    check("normal.http200", code == 200)
    check("normal.completed", rep.get("status") == "completed")
    check("normal.all_passed", all(c["status"] == "passed" for c in rep["cases"]),
          json.dumps(rep.get("summary"), ensure_ascii=False))
    check("normal.peak<=3", rep["slots"]["peak"] <= 3, f"peak={rep['slots']['peak']}")
    starts = rep["service_starts"]
    check("normal.services_started", all(starts.get(n, 0) >= 1 for n in ("source", "storage", "receipt")),
          json.dumps(starts))
    dep_refs = sum(len(c["deps"]) for c in rep["cases"])
    check("normal.reuse", sum(starts.values()) < dep_refs,
          f"starts={sum(starts.values())} dep_refs={dep_refs}")

    # 3. 就绪超时：依赖 receipt 的用例报依赖故障，其余照跑
    code, rep = req("POST", "/batches", {
        "cases": ["receipt_post", "backup_with_receipt", "source_listing"],
        "faults": {"not_ready": ["receipt"]},
        "ready_timeout_ms": 1500,
    })
    m = case_map(rep)
    check("timeout.dep_failed", m["receipt_post"]["status"] == "dependency_failed"
          and m["backup_with_receipt"]["status"] == "dependency_failed")
    check("timeout.others_pass", m["source_listing"]["status"] == "passed")
    check("timeout.receipt_failed_flag", rep["services"]["receipt"]["failed"] is True)
    check("timeout.receipt_starts=1", rep["service_starts"]["receipt"] == 1)
    check("timeout.peak<=3", rep["slots"]["peak"] <= 3, f"peak={rep['slots']['peak']}")

    # 4. 意外退出：source 崩溃 => 运行中/待跑的依赖用例报依赖故障，其余照跑
    #    （slow_sync 驻留期间崩溃；backup_object 排在它后面、崩溃时仍在待跑）
    code, rep = req("POST", "/batches", {
        "cases": ["slow_sync", "backup_object", "storage_roundtrip"],
        "faults": {"crash_after_ms": {"source": 800}},
    })
    m = case_map(rep)
    check("crash.slow_sync_dep_failed", m["slow_sync"]["status"] == "dependency_failed",
          m["slow_sync"]["status"])
    check("crash.pending_dep_failed", m["backup_object"]["status"] == "dependency_failed",
          m["backup_object"]["status"])
    check("crash.others_pass", m["storage_roundtrip"]["status"] == "passed")
    check("crash.source_starts=1", rep["service_starts"]["source"] == 1)
    check("crash.peak<=3", rep["slots"]["peak"] <= 3, f"peak={rep['slots']['peak']}")

    # 5. 防停滞：三种服务两两组合，进程位必须靠回收/复用周转，整批完成
    code, rep = req("POST", "/batches", {
        "cases": ["manifest_forward", "backup_object", "backup_with_receipt",
                  "source_listing", "storage_roundtrip", "receipt_post"],
    })
    check("nostall.completed", rep.get("status") == "completed")
    check("nostall.all_passed", all(c["status"] == "passed" for c in rep["cases"]),
          json.dumps(rep.get("summary"), ensure_ascii=False))
    check("nostall.peak<=3", rep["slots"]["peak"] <= 3, f"peak={rep['slots']['peak']}")

    # 6. 并发：一次只跑一批，第二个请求 409；运行中 /status 可见占用
    first: dict = {}

    def run_first():
        _, r = req("POST", "/batches", {"cases": ["slow_sync", "storage_roundtrip"]})
        first.update(r)

    t = threading.Thread(target=run_first)
    t.start()
    time.sleep(0.6)  # 等第一批开跑
    code, _ = req("POST", "/batches", {"cases": ["source_listing"]})
    check("concurrent.409", code == 409, f"got {code}")
    code, snap = req("GET", "/status")
    check("concurrent.status_running", code == 200 and snap.get("running") is True)
    check("concurrent.slots<=3", snap["slots"]["used"] <= 3, f"used={snap['slots']['used']}")
    t.join()
    check("concurrent.first_completed", first.get("status") == "completed"
          and all(c["status"] == "passed" for c in first["cases"]))

    # 7. 参数校验
    code, _ = req("POST", "/batches", {"cases": ["no_such_case"]})
    check("validate.unknown_case_422", code == 422)
    code, _ = req("POST", "/batches", {"cases": []})
    check("validate.empty_422", code == 422)
    code, _ = req("POST", "/batches", {"cases": ["source_listing"], "faults": {"not_ready": ["nope"]}})
    check("validate.unknown_service_422", code == 422)

    print()
    if FAILURES:
        print(f"冒烟失败 {len(FAILURES)} 项: {FAILURES}")
        return 1
    print("冒烟全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
