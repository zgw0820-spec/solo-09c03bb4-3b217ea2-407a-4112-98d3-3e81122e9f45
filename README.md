# 备份代理 CI（进程位受限的用例批跑服务）

备份代理的持续集成环境只有 **3 个进程位**，用例进程要和三类外部依赖的本地替身
（源站、对象存储、回执端）共用这 3 个位子。本服务用 FastAPI 实跑调用方选中的
内置用例：一次只跑一批，调度器在进程位约束下自动起停/复用替身服务，批次结束
后回包逐条结果、各服务启动次数与进程占用峰值。

支持**样例用例**：按用例编号为 `backup_object` 指定一个文件名和 Base64 内容，
在一批 CI 中演练同名、内容不同文件的备份。每条样例用例独占一对替身实例
（`source#<编号>` / `storage#<编号>`），与其他样例、普通用例的读写完全隔离。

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

## 样例用例（同名不同内容文件的备份演练）

`POST /batches` 可带 `samples` 字段，按**用例编号**（1-based）为该位置的
`backup_object` 用例指定样例文件：

```json
{
  "cases": ["backup_object", "storage_roundtrip", "backup_object"],
  "samples": [
    {"case": 1, "name": "same-name.dat", "content_b64": "cmVwb3J0LXYxOiBoZWxsbyBiYWNrdXAK"},
    {"case": 3, "name": "same-name.dat", "content_b64": "cmVwb3J0LXYyOiBUT1RBTExZIERJRkZFUkVOVCBwYXlsb2FkCg=="}
  ]
}
```

语义与隔离：

- 每条样例用例独占一对替身实例 `source#<编号>` / `storage#<编号>`：
  **源站清单只含指定文件**，**存储开跑时实查为空**，然后走原流程
  （取对象 → 写入 `backup-<文件名>` → 读回逐字节校验）。
- 样例之间、样例与普通用例之间读写互不干扰（专属实例 vs 共享实例）。
- 专属替身与普通替身一样受进程位约束：可被其他用例腾位时**空闲回收**，
  待跑用例需要时**带原样例参数重新拉起**（每次启动都通过 `--object` 传入
  同一份数据），整批不停滞；`service_starts` 如实反映重启次数。
- 故障注入按服务类型作用于全部实例：`not_ready: ["source"]` 会让
  `source#3` 这类专属源站同样永不就绪，依赖它的样例用例记 `dependency_failed`。
- 校验规则：样例只能挂在 `backup_object` 上、编号不可越界/重复、文件名须为
  安全字符（字母数字开头，可含 `._-`，≤128 字符）、内容须为合法 Base64 且
  解码后 ≤ 64 KiB；违反任一返回 422。

报告：成功的样例用例在 `cases[].sample` 中按编号给出**实际**读写事实——

```json
{"id": 1, "name": "backup_object", "deps": ["source#1", "storage#1"], "status": "passed",
 "sample": {
   "requested":    {"name": "same-name.dat", "bytes": 24, "sha256": "d964d68d…"},
   "source_read":  {"name": "same-name.dat", "bytes": 24, "sha256": "d964d68d…"},
   "storage_read": {"name": "backup-same-name.dat", "bytes": 24, "sha256": "d964d68d…"}
 }}
```

`source_read` / `storage_read` 分别为源站读取与存储读回实际得到的对象名、
字节数、SHA-256；未通过的样例用例只带 `requested`。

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

# 样例混跑：用例 #1/#3 备份同名文件 same-name.dat（内容不同），#5 为普通 backup_object
curl -s -X POST http://127.0.0.1:8000/batches -H 'Content-Type: application/json' -d '{
  "cases": ["backup_object", "storage_roundtrip", "backup_object",
            "source_listing", "backup_object"],
  "samples": [
    {"case": 1, "name": "same-name.dat",
     "content_b64": "cmVwb3J0LXYxOiBoZWxsbyBiYWNrdXAK"},
    {"case": 3, "name": "same-name.dat",
     "content_b64": "cmVwb3J0LXYyOiBUT1RBTExZIERJRkZFUkVOVCBwYXlsb2FkCg=="}
  ]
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

- `python3 scripts/smoke.py`：**56/56 通过**，覆盖：
  - 7 条用例正常批次全 `passed`，峰值 3/3，服务启动 5 次 < 依赖引用 11 次（复用生效）；
  - `not_ready` 故障：2 条依赖用例 `dependency_failed`，其余 `passed`，失败服务仅启动 1 次；
  - `crash_after_ms` 故障：在跑的 `slow_sync` 与待跑的 `backup_object` 均 `dependency_failed`，
    `storage_roundtrip` 照常 `passed`；
  - 三服务两两组合的 6 条用例批次不停滞、全部通过（空闲服务回收生效）；
  - 并发提交第二批返回 409，运行中 `/status` 可见占用 ≤ 3；
  - **样例混跑**：同名 `same-name.dat`、内容不同的两条样例（#1/#3）与 3 条普通用例
    同批全 `passed`；#1/#3 的 `sample.source_read`/`storage_read` 分别给出各自的
    对象名、字节数与不同的 SHA-256，普通用例 #5 无 `sample` 字段、不受影响；
  - **样例替身回收再起**：两条样例共 4 个专属替身 > 3 个进程位，`source#2` 被空闲
    回收后带原样例重启（`starts=2`），用例 #2 仍取得原样例并通过；
  - **样例依赖故障**：`not_ready: ["source"]` 使专属源站 `source#1` 永不就绪，
    样例用例 `dependency_failed`，不依赖它的 `storage_roundtrip` 照常 `passed`；
  - 未知用例/空批次/未知故障服务/样例挂错用例/编号越界/重复样例/非法 Base64/非法
    文件名均 422。
- 调度日志样例（两样例批次，可见专属替身的回收与带原样例重启）：

```text
启动服务 source#1（第 1 次，占用 1/3 位）… 启动服务 source#2（第 1 次，占用 3/3 位）
回收空闲服务 source#2 以释放进程位
开跑用例 #1 backup_object（占用 3/3 位）-> passed
启动服务 source#2（第 2 次，占用 3/3 位）   # 重起仍带原样例 --object
回收空闲服务 source#1 / storage#1 以释放进程位
开跑用例 #2 backup_object -> passed（source_read 为 recycled-b.bin 原样例）
```

## 目录结构

```
app/
  main.py         FastAPI 入口（POST /batches 一次一批，409 互斥；samples 解码转发）
  scheduler.py    批次调度器：进程位、服务生命周期、回收与故障传播、样例专属实例
  standins.py     源站/对象存储/回执端替身（子进程，支持故障注入与 --object 专属数据）
  case_worker.py  用例工作进程（真实 HTTP 调用替身并输出 RESULT，样例回报读写事实）
  cases.py        内置用例/服务注册表
  models.py       请求模型与校验（含 samples 交叉校验）
scripts/
  demo.sh         API 演示请求（含同名不同内容样例混跑）
  smoke.py        端到端冒烟（56 项断言）
Dockerfile / docker-compose.yml / requirements.txt
```

## 余项

- 本环境无 Docker，`docker compose up --build` 未实际构建；Dockerfile 与
  compose 已做静态校验（YAML 语法、关键字段），应用在容器外以相同命令实测通过。
- 调度是“正确优先”的贪心策略，未做启动次数最优化（极端依赖交错下可能多重启
  几次服务，回包中的 `service_starts` 如实反映）。
- 样例内容经命令行 `--object` 传给替身进程，故限制 ≤ 64 KiB；如需更大样例，
  可改为经 stdin/临时文件传递。
- 样例专属替身不做跨样例复用（每条样例一对实例），靠“空闲回收 + 带原样例
  重启”周转进程位；故障注入按服务类型作用于共享与专属实例，暂不支持只针对
  某一个专属实例注入。
- 历史批次仅存内存，重启即清空。
