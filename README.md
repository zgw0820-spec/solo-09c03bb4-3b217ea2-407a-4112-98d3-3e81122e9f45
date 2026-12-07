# 备份代理 CI（进程位受限的用例批跑服务）

备份代理的持续集成环境只有 **3 个进程位**，用例进程要和三类外部依赖的本地替身
（源站、对象存储、回执端）共用这 3 个位子。本服务用 FastAPI 实跑调用方选中的
内置用例：一次只跑一批，调度器在进程位约束下自动起停/复用替身服务，批次结束
后回包逐条结果、各服务启动次数与进程占用峰值。

## 进程位模型

- 进程位上限默认 3（`CI_SLOTS` 可调）。
- 替身服务与用例都是独立子进程，**从 spawn 到回收全程占位**：启动中、运行中、
  退出（停止）中都各占 1 位，进程被回收（reap）后才释放。
- 替身启动有就绪过程（默认 300ms，`CI_STARTUP_DELAY_MS`），退出有优雅耗时
  （默认 150ms，`CI_SHUTDOWN_DELAY_MS`），两者都真实占位。

## 调度规则

1. 用例的依赖服务**全部就绪且有空位**即开跑（可多条并行，直到位子占满）。
2. 依赖未起则先起服务；服务被多条用例**共享复用**。
3. 用例未结束前，其依赖的服务**必须保留**（不会被回收）。
4. 进程位占满且没有运行中的用例时，**回收空闲服务**防停滞，选受害者顺序：
   能让某条待跑用例立即可跑的 > 不被任何待跑用例需要的 > 最久未使用的（LRU）。
   有服务正在启动/停止时不回收，等落定后基于完整就绪集合决策。
5. 批次结束后回收全部服务，等待全部退出后才出回包。

## 故障语义

- 服务**就绪超时**或**意外退出** ⇒ 该服务本批标记失败（不再重启），
  尚未结束（待跑/在跑）且依赖它的用例记为 `dependency_failed`，
  在跑的会被终止；**其余用例照常运行**。
- 用例自身退出码非 0 或断言失败 ⇒ `failed`；退出码 0 ⇒ `passed`。
- 整批超时（兜底）⇒ 未完成用例记 `aborted`，批次状态 `aborted`。

## 内置用例（每条最多依赖 2 个服务）

| 用例 | 依赖 | 说明 |
|---|---|---|
| `source_listing` | source | 拉取源站对象清单并校验 |
| `storage_roundtrip` | storage | 写入对象并读回逐字节校验 |
| `backup_object` | source, storage | 源站取对象备份到存储并校验 |
| `receipt_post` | receipt | 投递回执并查询确认 |
| `backup_with_receipt` | storage, receipt | 写存储后向回执端报备 |
| `manifest_forward` | source, receipt | 源站清单转发回执端 |
| `slow_sync` | source, storage | 大对象慢速同步（驻留更久，便于演示并发/故障） |

## 启动

```bash
docker compose up --build        # 服务监听 8000 端口
```

本地开发（等价）：

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

> 必须单 worker：进程位是进程内状态，“一次只跑一批”由应用内锁保证。

## API 演示

```bash
# 内置用例与替身清单
curl -s http://127.0.0.1:8000/cases | python3 -m json.tool

# 正常批次：选中的用例一次跑完，同步返回完整回包
curl -s -X POST http://127.0.0.1:8000/batches -H 'Content-Type: application/json' -d '{
  "cases": ["source_listing", "storage_roundtrip", "backup_object",
            "receipt_post", "backup_with_receipt", "manifest_forward", "slow_sync"]
}' | python3 -m json.tool

# 故障注入：receipt 替身永不就绪 ⇒ 依赖它的用例报 dependency_failed
curl -s -X POST http://127.0.0.1:8000/batches -H 'Content-Type: application/json' -d '{
  "cases": ["receipt_post", "backup_with_receipt", "source_listing"],
  "faults": {"not_ready": ["receipt"]},
  "ready_timeout_ms": 1500
}' | python3 -m json.tool

# 故障注入：source 启动 800ms 后崩溃 ⇒ 在跑/待跑的依赖用例报 dependency_failed
curl -s -X POST http://127.0.0.1:8000/batches -H 'Content-Type: application/json' -d '{
  "cases": ["slow_sync", "backup_object", "storage_roundtrip"],
  "faults": {"crash_after_ms": {"source": 800}}
}' | python3 -m json.tool

# 运行中查询进程位占用快照；并发提交第二批会得到 409
curl -s http://127.0.0.1:8000/status | python3 -m json.tool

# 历史批次
curl -s http://127.0.0.1:8000/batches | python3 -m json.tool
```

一键演示脚本（覆盖以上全部请求）：`bash scripts/demo.sh`

## 回包结构（POST /batches）

```json
{
  "batch_id": "d05988323cba",
  "status": "completed",
  "slots": {"limit": 3, "peak": 3},
  "service_starts": {"source": 2, "storage": 1, "receipt": 2},
  "services": {"source": {"starts": 2, "failed": false}, "...": {}},
  "cases": [
    {"id": 1, "name": "source_listing", "deps": ["source"],
     "status": "passed", "detail": "源站清单 3 个对象校验通过", "duration_ms": 65}
  ],
  "summary": {"passed": 7},
  "started_at": "...", "finished_at": "...", "duration_ms": 3456
}
```

## 实测结果（本仓库提交前自测）

- `python3 scripts/smoke.py`：**31/31 通过**，覆盖：
  - 7 条用例正常批次全 `passed`，峰值 3/3，服务启动 5 次 < 依赖引用 11 次（复用生效）；
  - `not_ready` 故障：2 条依赖用例 `dependency_failed`，其余 `passed`，失败服务仅启动 1 次；
  - `crash_after_ms` 故障：在跑的 `slow_sync` 与待跑的 `backup_object` 均 `dependency_failed`，
    `storage_roundtrip` 照常 `passed`；
  - 三服务两两组合的 6 条用例批次不停滞、全部通过（空闲服务回收生效）；
  - 并发提交第二批返回 409，运行中 `/status` 可见占用 ≤ 3；
  - 未知用例/空批次/未知故障服务均 422。
- 调度日志样例（7 用例批次，可见回收与逐条开跑）：

```text
启动服务 source（第 1 次，占用 1/3 位）
启动服务 storage（第 1 次，占用 2/3 位）
启动服务 receipt（第 1 次，占用 3/3 位）
服务 source 就绪 / 服务 storage 就绪 / 服务 receipt 就绪
回收空闲服务 receipt 以释放进程位
开跑用例 #1 source_listing（占用 3/3 位）-> passed
开跑用例 #2 storage_roundtrip -> passed ...
```

## 目录结构

```
app/
  main.py         FastAPI 入口（POST /batches 一次一批，409 互斥）
  scheduler.py    批次调度器：进程位、服务生命周期、回收与故障传播
  standins.py     源站/对象存储/回执端替身（子进程，支持故障注入）
  case_worker.py  用例工作进程（真实 HTTP 调用替身并输出 RESULT）
  cases.py        内置用例/服务注册表
  models.py       请求模型与校验
scripts/
  demo.sh         API 演示请求
  smoke.py        端到端冒烟（31 项断言）
Dockerfile / docker-compose.yml / requirements.txt
```

## 余项

- 本环境无 Docker，`docker compose up --build` 未实际构建；Dockerfile 与
  compose 已做静态校验（YAML 语法、关键字段），应用在容器外以相同命令实测通过。
- 调度是“正确优先”的贪心策略，未做启动次数最优化（极端依赖交错下可能多重启
  几次服务，回包中的 `service_starts` 如实反映）。
- 历史批次仅存内存，重启即清空。
