#!/usr/bin/env bash
# API 演示请求：假设服务已在 127.0.0.1:8000 运行（docker compose up --build）
set -euo pipefail
BASE=${BASE:-http://127.0.0.1:8000}
pp() { python3 -m json.tool; }

echo '== 1. 内置用例与替身服务 =='
curl -s "$BASE/cases" | pp

echo
echo '== 2. 正常批次：7 条内置用例一次跑完 =='
curl -s -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["source_listing", "storage_roundtrip", "backup_object",
            "receipt_post", "backup_with_receipt", "manifest_forward", "slow_sync"]
}' | pp

echo
echo '== 3. 依赖就绪超时：receipt 替身永不就绪 =='
curl -s -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["receipt_post", "backup_with_receipt", "source_listing"],
  "faults": {"not_ready": ["receipt"]},
  "ready_timeout_ms": 1500
}' | pp

echo
echo '== 4. 依赖意外退出：source 启动 800ms 后崩溃 =='
curl -s -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["slow_sync", "source_listing", "storage_roundtrip"],
  "faults": {"crash_after_ms": {"source": 800}}
}' | pp

echo
echo '== 5. 样例混跑：同名不同内容的 backup_object 样例 + 普通用例 =='
echo '   用例 #1/#3 备份同名文件 same-name.dat（内容不同），#5 为普通 backup_object'
curl -s -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["backup_object", "storage_roundtrip", "backup_object",
            "source_listing", "backup_object"],
  "samples": [
    {"case": 1, "name": "same-name.dat",
     "content_b64": "cmVwb3J0LXYxOiBoZWxsbyBiYWNrdXAK"},
    {"case": 3, "name": "same-name.dat",
     "content_b64": "cmVwb3J0LXYyOiBUT1RBTExZIERJRkZFUkVOVCBwYXlsb2FkCg=="}
  ]
}' | pp

echo
echo '== 6. 并发冲突：一次只跑一批，第二个请求应得 409 =='
curl -s -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["slow_sync", "storage_roundtrip"]
}' > /tmp/ci-batch-1.json &
BG=$!
sleep 0.3
echo '-- 运行中查询 /status --'
curl -s "$BASE/status" | pp
echo '-- 第二个批次请求 --'
curl -s -w '\nHTTP %{http_code}\n' -X POST "$BASE/batches" -H 'Content-Type: application/json' -d '{
  "cases": ["source_listing"]
}'
wait $BG
echo '-- 第一个批次结果 --'
pp < /tmp/ci-batch-1.json

echo
echo '== 7. 历史批次 =='
curl -s "$BASE/batches" | pp
