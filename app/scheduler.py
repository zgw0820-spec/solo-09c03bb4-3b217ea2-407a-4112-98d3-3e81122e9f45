"""批次调度器：在有限的进程位内复用服务替身与用例进程。

进程位模型（默认 3 个，可用 CI_SLOTS 调整）：
- 服务替身与用例都是独立子进程，从 spawn 到回收（reap）全程各占 1 个进程位，
  即启动中、运行中、退出（停止）中都占位；
- 用例依赖全部就绪且有空位即开跑；服务未起则先起服务；
- 用例未结束前，其依赖的服务必须保留；空闲服务（无运行中用例使用）可被回收，
  进程位紧张时优先停掉空闲服务，保证整批不停滞；
- 服务就绪超时或意外退出 => 该服务本批标记失败，尚未结束且依赖它的用例
  记为 dependency_failed，其余用例照常运行；
- 批次结束后回收全部服务，回包给出逐条结果、各服务启动次数、进程占用峰值。

样例用例（backup_object + samples）：每条样例用例独占一对替身实例
（source#<编号> / storage#<编号>），源站只放该样例文件、存储初始为空，
样例之间及样例与普通用例的读写因此互不干扰。专属实例与普通服务一样
受进程位约束：空闲时可被回收，待跑用例需要时按原样例参数重新拉起；
故障注入按服务类型（kind）同时作用于共享实例与专属实例。
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .cases import BUILTIN_CASES, SERVICES

log = logging.getLogger("ci.runner")

APP_ROOT = Path(__file__).resolve().parent.parent

CASE_PENDING = "pending"
CASE_RUNNING = "running"
CASE_PASSED = "passed"
CASE_FAILED = "failed"
CASE_DEP_FAILED = "dependency_failed"
CASE_ABORTED = "aborted"


@dataclass
class ServiceInst:
    """一个替身服务实例的生命周期（proc 非 None 即占用 1 个进程位）。"""

    name: str
    kind: str = ""                     # 替身类型（source/storage/receipt）；共享实例 kind==name
    objects: dict[str, bytes] | None = None  # 样例源站的专属数据集（随每次启动传给替身）
    proc: asyncio.subprocess.Process | None = None
    url: str | None = None
    ready: bool = False
    stopping: bool = False
    failed: bool = False          # 本批内永久失败（就绪超时/意外退出）
    starts: int = 0               # 本批启动次数
    last_used: float = 0.0        # 最近一次被用例使用（monotonic），用于 LRU 回收
    not_ready_fault: bool = False
    crash_after_ms: int = 0

    def __post_init__(self) -> None:
        if not self.kind:
            self.kind = self.name

    @property
    def state(self) -> str:
        if self.failed:
            return "failed"
        if self.proc is None:
            return "idle"
        if self.stopping:
            return "stopping"
        return "ready" if self.ready else "starting"


@dataclass
class CaseInst:
    id: int
    name: str
    deps: list[str]
    state: str = CASE_PENDING
    proc: asyncio.subprocess.Process | None = None
    detail: str = ""
    started_at: float = 0.0
    finished_at: float = 0.0
    sample: dict | None = None         # 请求的样例：name / bytes / sha256
    sample_result: dict | None = None  # 工作进程回报的源站读取/存储读回事实


class BatchRunner:
    def __init__(
        self,
        case_names: list[str],
        faults: dict | None = None,
        slots: int = 3,
        ready_timeout_ms: int = 3000,
        batch_timeout_ms: int = 60000,
        startup_delay_ms: int = 300,
        shutdown_delay_ms: int = 150,
        samples: list[dict] | None = None,
    ) -> None:
        self.batch_id = uuid.uuid4().hex[:12]
        self.slots_limit = slots
        self.ready_timeout_ms = ready_timeout_ms
        self.batch_timeout_ms = batch_timeout_ms
        self.startup_delay_ms = startup_delay_ms
        self.shutdown_delay_ms = shutdown_delay_ms

        self.services: dict[str, ServiceInst] = {name: ServiceInst(name) for name in SERVICES}

        # 样例用例的专属替身：source#<编号> 只放该样例文件，storage#<编号> 初始为空。
        # 实例随用例需要拉起，空闲可回收；重起时仍带原样例参数，待跑用例始终取得原样例。
        samples_by_case = {s["case"]: s for s in samples or []}
        for cid, s in samples_by_case.items():
            src = ServiceInst(
                name=f"source#{cid}", kind="source",
                objects={s["name"]: s["content"]},
            )
            dst = ServiceInst(name=f"storage#{cid}", kind="storage")
            self.services[src.name] = src
            self.services[dst.name] = dst

        # 故障注入按服务类型作用于全部实例（共享 + 样例专属）
        faults = faults or {}
        for name in faults.get("not_ready", []):
            for s in self.services.values():
                if s.kind == name:
                    s.not_ready_fault = True
        for name, ms in faults.get("crash_after_ms", {}).items():
            for s in self.services.values():
                if s.kind == name:
                    s.crash_after_ms = int(ms)

        self.cases: list[CaseInst] = []
        for i, n in enumerate(case_names):
            cid = i + 1
            sample = None
            if cid in samples_by_case:
                s = samples_by_case[cid]
                deps = [f"source#{cid}", f"storage#{cid}"]
                sample = {
                    "name": s["name"],
                    "bytes": len(s["content"]),
                    "sha256": hashlib.sha256(s["content"]).hexdigest(),
                }
            else:
                deps = list(BUILTIN_CASES[n]["deps"])
            self.cases.append(CaseInst(id=cid, name=n, deps=deps, sample=sample))

        self._events: asyncio.Queue = asyncio.Queue()
        self._tasks: set[asyncio.Task] = set()
        self.peak = 0
        self.aborted = False
        self._t0 = 0.0
        self.started_at_iso = ""
        self.finished_at_iso = ""

    # ---------- 进程位 ----------

    @property
    def slots_used(self) -> int:
        svc = sum(1 for s in self.services.values() if s.proc is not None)
        cases = sum(1 for c in self.cases if c.proc is not None)
        return svc + cases

    @property
    def slots_free(self) -> int:
        return self.slots_limit - self.slots_used

    def _track_peak(self) -> None:
        self.peak = max(self.peak, self.slots_used)

    # ---------- 主循环 ----------

    async def run(self) -> dict:
        self._t0 = time.monotonic()
        self.started_at_iso = datetime.now(timezone.utc).isoformat()
        deadline = self._t0 + self.batch_timeout_ms / 1000
        log.info("批次 %s 开始：%d 条用例，进程位 %d", self.batch_id, len(self.cases), self.slots_limit)

        while not self._all_cases_done():
            await self._schedule()
            self._track_peak()
            if self._all_cases_done():
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.aborted = True
                log.warning("批次 %s 超时（%d ms），终止未完成用例", self.batch_id, self.batch_timeout_ms)
                self._abort_unfinished()
                break
            try:
                ev = await asyncio.wait_for(self._events.get(), timeout=min(remaining, 5.0))
            except asyncio.TimeoutError:
                continue  # 看门狗：周期性重估（事件驱动之外的兜底）
            self._handle_event(ev)
            self._track_peak()

        await self._teardown()
        self.finished_at_iso = datetime.now(timezone.utc).isoformat()
        report = self._report()
        log.info("批次 %s 结束：%s", self.batch_id, json.dumps(report["summary"], ensure_ascii=False))
        return report

    def _all_cases_done(self) -> bool:
        return all(c.state not in (CASE_PENDING, CASE_RUNNING) for c in self.cases)

    # ---------- 调度 ----------

    async def _schedule(self) -> None:
        # 1) 依赖均就绪且有空位的用例立即开跑
        for c in self.cases:
            if self.slots_free <= 0:
                break
            if c.state == CASE_PENDING and self._deps_ready(c):
                await self._spawn_case(c)
        # 2) 为待跑用例补齐未启动的依赖服务
        for c in self.cases:
            if c.state != CASE_PENDING:
                continue
            for dep in c.deps:
                s = self.services[dep]
                if s.proc is None and not s.failed and self.slots_free > 0:
                    await self._spawn_service(s)
        # 3) 防停滞：进程位占满、没有运行中的用例、仍有待跑用例时，回收空闲服务。
        #    注意：有服务正在启动或停止时不回收——等它们落定后基于完整的就绪集合决策，
        #    否则会把待跑用例急需的服务停掉，陷入“回收-重启”乒乓。
        if (
            self.slots_free <= 0
            and any(c.state == CASE_PENDING for c in self.cases)
            and not any(c.state == CASE_RUNNING for c in self.cases)
            and not any(s.stopping for s in self.services.values())
            and not any(
                s.proc is not None and not s.ready and not s.failed
                for s in self.services.values()
            )
        ):
            victim = self._pick_victim()
            if victim is not None:
                log.info("批次 %s 回收空闲服务 %s 以释放进程位", self.batch_id, victim.name)
                self._stop_service(victim)

    def _deps_ready(self, c: CaseInst) -> bool:
        return all(self.services[d].ready and not self.services[d].failed for d in c.deps)

    def _used_by_running(self, svc_name: str) -> bool:
        return any(c.state == CASE_RUNNING and svc_name in c.deps for c in self.cases)

    def _pick_victim(self) -> ServiceInst | None:
        """挑选可回收的空闲服务：优先让某条待跑用例立即可跑，其次不被任何待跑用例需要，最后 LRU。"""
        idle = [
            s for s in self.services.values()
            if s.proc is not None and s.ready and not s.stopping and not s.failed
            and not self._used_by_running(s.name)
        ]
        if not idle:
            return None
        pending = [c for c in self.cases if c.state == CASE_PENDING]
        ready_names = {
            s.name for s in self.services.values()
            if s.proc is not None and s.ready and not s.stopping and not s.failed
        }

        def need_count(s: ServiceInst) -> int:
            return sum(1 for c in pending if s.name in c.deps)

        enabling = [
            s for s in idle
            if any(all(d in ready_names - {s.name} for d in c.deps) for c in pending)
        ]
        if enabling:
            return min(enabling, key=lambda s: (need_count(s), s.last_used))
        free_ones = [s for s in idle if need_count(s) == 0]
        if free_ones:
            return min(free_ones, key=lambda s: s.last_used)
        return min(idle, key=lambda s: s.last_used)

    # ---------- 进程生命周期 ----------

    async def _spawn_service(self, s: ServiceInst) -> None:
        cmd = [
            sys.executable, "-m", "app.standins", s.kind,
            "--startup-delay-ms", str(self.startup_delay_ms),
            "--shutdown-delay-ms", str(self.shutdown_delay_ms),
        ]
        if s.objects is not None:
            # 样例源站：每次（重）启动都带上原样例数据
            for oname, data in s.objects.items():
                cmd += ["--object", f"{oname}={base64.b64encode(data).decode()}"]
        if s.not_ready_fault:
            cmd.append("--never-ready")
        if s.crash_after_ms > 0:
            cmd += ["--crash-after-ms", str(s.crash_after_ms)]
        proc = await asyncio.create_subprocess_exec(
            *cmd, cwd=str(APP_ROOT),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        s.proc = proc
        s.ready = False
        s.stopping = False
        s.starts += 1
        self._track_peak()
        log.info("批次 %s 启动服务 %s（第 %d 次，占用 %d/%d 位）",
                 self.batch_id, s.name, s.starts, self.slots_used, self.slots_limit)
        self._spawn_task(self._boot_service(s, proc))
        self._spawn_task(self._watch_service(s, proc))

    async def _spawn_case(self, c: CaseInst) -> None:
        cmd = [sys.executable, "-m", "app.case_worker", c.name]
        for d in c.deps:
            svc = self.services[d]
            # 样例专属实例（source#3 等）映射回逻辑依赖名（source）传给工作进程
            cmd += ["--svc", f"{svc.kind}={svc.url}"]
        if c.sample is not None:
            cmd += [
                "--sample-name", c.sample["name"],
                "--sample-sha256", c.sample["sha256"],
                "--sample-bytes", str(c.sample["bytes"]),
            ]
        proc = await asyncio.create_subprocess_exec(
            *cmd, cwd=str(APP_ROOT),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        c.proc = proc
        c.state = CASE_RUNNING
        c.started_at = time.monotonic()
        self._track_peak()
        log.info("批次 %s 开跑用例 #%d %s（占用 %d/%d 位）",
                 self.batch_id, c.id, c.name, self.slots_used, self.slots_limit)
        self._spawn_task(self._watch_case(c, proc))

    def _stop_service(self, s: ServiceInst) -> None:
        if s.proc is None or s.stopping:
            return
        s.stopping = True
        try:
            s.proc.terminate()  # 优雅退出；退出期间进程位仍占用，直至回收
        except ProcessLookupError:
            pass

    def _spawn_task(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _boot_service(self, s: ServiceInst, proc) -> None:
        """读取 PORT 横幅并轮询就绪；超时或异常上报事件。"""
        try:
            line = await asyncio.wait_for(proc.stdout.readline(), timeout=10)
            parts = line.decode(errors="replace").strip().split()
            if len(parts) != 2 or parts[0] != "PORT":
                raise ValueError(f"非法端口横幅: {line!r}")
            s.url = f"http://127.0.0.1:{parts[1]}"
        except Exception as e:
            await self._events.put(("svc_boot_error", s.name, str(e)))
            return
        deadline = time.monotonic() + self.ready_timeout_ms / 1000
        while time.monotonic() < deadline:
            if s.stopping or s.failed or s.proc is None:
                return
            if await self._health_ok(s.url):
                await self._events.put(("svc_ready", s.name))
                return
            await asyncio.sleep(0.1)
        await self._events.put(("svc_ready_timeout", s.name))

    async def _watch_service(self, s: ServiceInst, proc) -> None:
        rc = await proc.wait()
        await self._events.put(("svc_exit", s.name, rc))

    async def _watch_case(self, c: CaseInst, proc) -> None:
        out, err = await proc.communicate()
        await self._events.put(("case_exit", c.id, proc.returncode, out, err))

    @staticmethod
    async def _health_ok(url: str) -> bool:
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", int(url.rsplit(":", 1)[1])), 0.4)
            writer.write(b"GET /health HTTP/1.0\r\nHost: standin\r\nConnection: close\r\n\r\n")
            await asyncio.wait_for(writer.drain(), 0.4)
            line = await asyncio.wait_for(reader.readline(), 0.4)
            writer.close()
            return b" 200 " in line
        except Exception:
            return False

    # ---------- 事件处理 ----------

    def _handle_event(self, ev) -> None:
        kind = ev[0]
        if kind == "svc_ready":
            _, name = ev
            s = self.services[name]
            if s.proc is not None and not s.stopping and not s.failed:
                s.ready = True
                s.last_used = time.monotonic()
                log.info("批次 %s 服务 %s 就绪 %s", self.batch_id, name, s.url)
        elif kind in ("svc_ready_timeout", "svc_boot_error"):
            _, name, *rest = ev
            s = self.services[name]
            if s.proc is not None and not s.failed and not s.stopping:
                reason = "就绪超时" if kind == "svc_ready_timeout" else f"启动失败: {rest[0] if rest else ''}"
                self._fail_service(s, reason)
        elif kind == "svc_exit":
            _, name, rc = ev
            s = self.services[name]
            expected = s.stopping or s.failed
            s.proc = None
            s.ready = False
            s.stopping = False
            s.url = None
            if not expected:
                log.warning("批次 %s 服务 %s 意外退出 rc=%s", self.batch_id, name, rc)
                self._fail_service(s, f"意外退出 rc={rc}", gone=True)
            else:
                log.info("批次 %s 服务 %s 已退出（进程位释放）", self.batch_id, name)
        elif kind == "case_exit":
            _, cid, rc, out, err = ev
            c = self.cases[cid - 1]
            c.proc = None
            c.finished_at = time.monotonic()
            for d in c.deps:
                self.services[d].last_used = c.finished_at
            if c.state != CASE_RUNNING:
                return  # 已被标记为依赖故障/中止
            status, detail, sample_result = self._parse_case_result(out, err)
            if rc == 0 and status == CASE_PASSED:
                c.state = CASE_PASSED
                c.sample_result = sample_result
            else:
                c.state = CASE_FAILED
            c.detail = detail
            log.info("批次 %s 用例 #%d %s -> %s（%s）", self.batch_id, c.id, c.name, c.state, c.detail)

    def _fail_service(self, s: ServiceInst, reason: str, gone: bool = False) -> None:
        s.failed = True
        s.ready = False
        if not gone and s.proc is not None:
            s.stopping = True
            try:
                s.proc.kill()  # 失败服务直接杀掉，尽快释放进程位
            except ProcessLookupError:
                pass
        log.warning("批次 %s 服务 %s 故障：%s", self.batch_id, s.name, reason)
        # 尚未结束且依赖它的用例记为依赖故障，其余照跑
        for c in self.cases:
            if c.state in (CASE_PENDING, CASE_RUNNING) and s.name in c.deps:
                c.state = CASE_DEP_FAILED
                c.detail = f"依赖服务 {s.name} 故障：{reason}"
                c.finished_at = time.monotonic()
                if c.proc is not None:
                    try:
                        c.proc.terminate()
                    except ProcessLookupError:
                        pass
                log.warning("批次 %s 用例 #%d %s 依赖故障（%s）", self.batch_id, c.id, c.name, s.name)

    @staticmethod
    def _parse_case_result(out: bytes, err: bytes):
        """解析工作进程的 RESULT 行，返回 (status, detail, sample_result)。"""
        text = (out or b"").decode(errors="replace")
        for line in reversed(text.strip().splitlines()):
            if line.startswith("RESULT "):
                try:
                    payload = json.loads(line[len("RESULT "):])
                except json.JSONDecodeError:
                    continue
                sample = payload.get("sample")
                return (
                    payload.get("status", CASE_FAILED),
                    str(payload.get("detail", ""))[:300],
                    sample if isinstance(sample, dict) else None,
                )
        tail = ((err or b"").decode(errors="replace").strip().splitlines() or ["无输出"])[-1]
        return CASE_FAILED, f"未输出 RESULT：{tail}"[:300], None

    # ---------- 收尾 ----------

    def _abort_unfinished(self) -> None:
        for c in self.cases:
            if c.state in (CASE_PENDING, CASE_RUNNING):
                c.state = CASE_ABORTED
                c.detail = "批次超时"
                c.finished_at = time.monotonic()
                if c.proc is not None:
                    try:
                        c.proc.kill()
                    except ProcessLookupError:
                        pass

    async def _teardown(self) -> None:
        """批次结束后回收全部服务（退出期间仍占位，等待全部回收完毕）。"""
        for s in self.services.values():
            if s.proc is not None and not s.stopping:
                self._stop_service(s)
        guard = time.monotonic() + 10
        while any(s.proc is not None for s in self.services.values()) and time.monotonic() < guard:
            try:
                ev = await asyncio.wait_for(self._events.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            self._handle_event(ev)
        for s in self.services.values():
            if s.proc is not None:
                try:
                    s.proc.kill()
                except ProcessLookupError:
                    pass
                s.proc = None
        for c in self.cases:
            if c.proc is not None:
                try:
                    c.proc.kill()
                except ProcessLookupError:
                    pass
                c.proc = None
        for t in list(self._tasks):
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    # ---------- 报告 ----------

    def snapshot(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "slots": {"limit": self.slots_limit, "used": self.slots_used, "peak": self.peak},
            "services": {
                n: {"state": s.state, "starts": s.starts} for n, s in self.services.items()
            },
            "cases": [
                {"id": c.id, "name": c.name, "state": c.state} for c in self.cases
            ],
        }

    def _report(self) -> dict:
        cases = []
        for c in self.cases:
            duration = None
            if c.started_at and c.finished_at:
                duration = round((c.finished_at - c.started_at) * 1000)
            entry = {
                "id": c.id,
                "name": c.name,
                "deps": c.deps,
                "status": c.state,
                "detail": c.detail,
                "duration_ms": duration,
            }
            if c.sample is not None:
                # 样例用例：requested 为请求样例；成功时另附工作进程实查的
                # 源站读取 / 存储读回事实（对象名、字节数、SHA-256）
                entry["sample"] = {"requested": dict(c.sample)}
                if c.sample_result:
                    entry["sample"].update(c.sample_result)
            cases.append(entry)
        summary: dict[str, int] = {}
        for c in self.cases:
            summary[c.state] = summary.get(c.state, 0) + 1
        return {
            "batch_id": self.batch_id,
            "status": "aborted" if self.aborted else "completed",
            "slots": {"limit": self.slots_limit, "peak": self.peak},
            "service_starts": {n: s.starts for n, s in self.services.items()},
            "services": {
                n: {"starts": s.starts, "failed": s.failed} for n, s in self.services.items()
            },
            "cases": cases,
            "summary": summary,
            "started_at": self.started_at_iso,
            "finished_at": self.finished_at_iso,
            "duration_ms": round((time.monotonic() - self._t0) * 1000),
        }
