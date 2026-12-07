"""备份代理 CI：FastAPI 入口。

- POST /batches：实跑一批调用方选中的内置用例（一次只跑一批，冲突返回 409），
  同步等待批次结束并回包逐条结果、各服务启动次数、进程占用峰值；
  可选 samples 按用例编号为 backup_object 指定同名不同内容的样例文件，
  样例用例使用专属替身实例，与其他用例读写隔离；
- GET  /cases：内置用例与替身服务清单；
- GET  /status：当前进程位占用快照（批次运行中可观察）；
- GET  /batches/{id}：历史批次回包。
"""
from __future__ import annotations

import asyncio
import base64
import logging
import os

from fastapi import FastAPI, HTTPException

from .cases import BUILTIN_CASES, SERVICES
from .models import BatchRequest
from .scheduler import BatchRunner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("ci.api")

SLOTS = int(os.environ.get("CI_SLOTS", "3"))
STARTUP_DELAY_MS = int(os.environ.get("CI_STARTUP_DELAY_MS", "300"))
SHUTDOWN_DELAY_MS = int(os.environ.get("CI_SHUTDOWN_DELAY_MS", "150"))

app = FastAPI(title="备份代理 CI", version="1.0.0")

_batch_lock = asyncio.Lock()
_current: BatchRunner | None = None
_history: dict[str, dict] = {}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/cases")
def list_cases():
    return {
        "services": [{"name": n, "description": d} for n, d in SERVICES.items()],
        "cases": [
            {"name": n, "deps": c["deps"], "description": c["description"]}
            for n, c in BUILTIN_CASES.items()
        ],
        "slots_limit": SLOTS,
        "samples": "POST /batches 可带 samples: [{case, name, content_b64}]，"
                   "按用例编号为 backup_object 指定样例文件（专属替身、读写隔离）",
    }


@app.post("/batches")
async def run_batch(req: BatchRequest):
    global _current
    if _batch_lock.locked():
        raise HTTPException(status_code=409, detail="已有批次在运行，一次只跑一批")
    async with _batch_lock:
        runner = BatchRunner(
            case_names=req.cases,
            faults=req.faults.model_dump(),
            slots=SLOTS,
            ready_timeout_ms=req.ready_timeout_ms,
            batch_timeout_ms=req.batch_timeout_ms,
            startup_delay_ms=STARTUP_DELAY_MS,
            shutdown_delay_ms=SHUTDOWN_DELAY_MS,
            samples=[
                {"case": s.case, "name": s.name,
                 "content": base64.b64decode(s.content_b64)}
                for s in req.samples
            ],
        )
        _current = runner
        try:
            report = await runner.run()
        finally:
            _current = None
        _history[report["batch_id"]] = report
        return report


@app.get("/batches")
def list_batches():
    return {
        "batches": [
            {"batch_id": r["batch_id"], "status": r["status"], "summary": r["summary"]}
            for r in _history.values()
        ]
    }


@app.get("/batches/{batch_id}")
def get_batch(batch_id: str):
    report = _history.get(batch_id)
    if report is None:
        raise HTTPException(status_code=404, detail="批次不存在")
    return report


@app.get("/status")
def status():
    if _current is not None:
        return {"running": True, **_current.snapshot()}
    return {
        "running": False,
        "slots": {"limit": SLOTS, "used": 0, "peak": 0},
        "last_batch": next(reversed(_history), None) if _history else None,
    }
