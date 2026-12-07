"""用例工作进程：每条用例是一个独立子进程，真实调用替身服务的 HTTP 接口。

用法：
    python -m app.case_worker <case_name> --svc <dep>=<url> [--svc ...]
        [--sample-name NAME --sample-sha256 HEX --sample-bytes N]

退出前向 stdout 打印最后一行 ``RESULT {"status": ..., "detail": ...}``，
退出码 0 表示通过，非 0 表示失败。调度器据此判定用例结果。

带 --sample-* 的 backup_object 为样例用例：连接的是专属替身实例，
先断言源站清单只含指定文件、自己的对象存储为空，再走原流程备份并
读回校验；RESULT 中附带源站读取与存储读回实际得到的对象名、字节数、
SHA-256，由调度器写入批次报告。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

from .cases import BUILTIN_CASES


class CaseError(Exception):
    """用例断言失败。"""


def _http(method: str, url: str, body=None, timeout: float = 5.0):
    """最小 HTTP 客户端，返回 (status, raw_body)；网络异常转为 CaseError。"""
    data = None
    headers = {}
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except Exception as e:  # 连接拒绝/超时等
        raise CaseError(f"{method} {url} 请求异常: {e}")


def _json(raw: bytes):
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        raise CaseError("响应不是合法 JSON")


# ---- 内置用例实现：svc 为 {依赖名: base_url} ----

def case_source_listing(svc):
    code, raw = _http("GET", svc["source"] + "/objects")
    if code != 200:
        raise CaseError(f"源站 /objects 返回 {code}")
    objs = _json(raw).get("objects", [])
    if len(objs) < 2:
        raise CaseError(f"源站对象数量不足: {len(objs)}")
    if any("name" not in o or "size" not in o for o in objs):
        raise CaseError("源站清单条目缺少 name/size")
    return f"源站清单 {len(objs)} 个对象校验通过"


def case_storage_roundtrip(svc):
    name = f"roundtrip-{os.getpid()}.bin"
    payload = (f"roundtrip-pid-{os.getpid()}-".encode()) * 4
    code, _ = _http("PUT", svc["storage"] + f"/objects/{name}", body=payload)
    if code != 201:
        raise CaseError(f"写入对象返回 {code}")
    code, raw = _http("GET", svc["storage"] + f"/objects/{name}")
    if code != 200 or raw != payload:
        raise CaseError("读回内容与写入不一致")
    return f"对象 {name} 写入并读回校验一致（{len(payload)} 字节）"


def case_backup_object(svc):
    code, raw = _http("GET", svc["source"] + "/objects")
    if code != 200:
        raise CaseError(f"源站 /objects 返回 {code}")
    objs = _json(raw).get("objects", [])
    if not objs:
        raise CaseError("源站没有可备份对象")
    name = objs[0]["name"]
    code, content = _http("GET", svc["source"] + f"/objects/{name}")
    if code != 200:
        raise CaseError(f"源站取对象 {name} 返回 {code}")
    code, _ = _http("PUT", svc["storage"] + f"/objects/backup-{name}", body=content)
    if code != 201:
        raise CaseError(f"写入存储返回 {code}")
    code, back = _http("GET", svc["storage"] + f"/objects/backup-{name}")
    if code != 200 or back != content:
        raise CaseError("备份读回校验不一致")
    return f"对象 {name} 已从源站备份到存储并校验一致（{len(content)} 字节）"


def case_backup_object_sample(svc, name: str, sha256: str, nbytes: int):
    """样例版 backup_object：同名不同内容文件的隔离备份演练。

    返回 (detail, sample_fact)：sample_fact 记录源站读取与存储读回
    实际得到的对象名、字节数、SHA-256，供调度器写入批次报告。
    """
    # 1) 源站清单只能看到指定文件
    code, raw = _http("GET", svc["source"] + "/objects")
    if code != 200:
        raise CaseError(f"源站 /objects 返回 {code}")
    objs = _json(raw).get("objects", [])
    names = [o.get("name") for o in objs]
    if names != [name]:
        raise CaseError(f"源站清单应只含 {name}，实际: {names}")
    if objs[0].get("size") != nbytes:
        raise CaseError(f"源站清单中 {name} 大小 {objs[0].get('size')} 应为 {nbytes}")
    # 2) 开跑前实查自己的对象存储为空
    code, raw = _http("GET", svc["storage"] + "/objects")
    if code != 200:
        raise CaseError(f"存储 /objects 返回 {code}")
    existing = [o.get("name") for o in _json(raw).get("objects", [])]
    if existing:
        raise CaseError(f"开跑前自己的对象存储应为空，实际已有: {existing}")
    # 3) 原流程：源站取对象 -> 写入存储 -> 读回逐字节校验
    code, content = _http("GET", svc["source"] + f"/objects/{name}")
    if code != 200:
        raise CaseError(f"源站取对象 {name} 返回 {code}")
    src_sha = hashlib.sha256(content).hexdigest()
    if src_sha != sha256:
        raise CaseError(f"源站对象 {name} 内容校验不符（sha256 {src_sha[:12]}… != {sha256[:12]}…）")
    source_read = {"name": name, "bytes": len(content), "sha256": src_sha}
    target = f"backup-{name}"
    code, _ = _http("PUT", svc["storage"] + f"/objects/{target}", body=content)
    if code != 201:
        raise CaseError(f"写入存储返回 {code}")
    code, back = _http("GET", svc["storage"] + f"/objects/{target}")
    if code != 200 or back != content:
        raise CaseError("备份读回校验不一致")
    storage_read = {"name": target, "bytes": len(back), "sha256": hashlib.sha256(back).hexdigest()}
    detail = f"样例 {name} 已从源站备份到存储并读回校验一致（{len(content)} 字节，sha256 {src_sha[:12]}…）"
    return detail, {"source_read": source_read, "storage_read": storage_read}


def case_receipt_post(svc):
    code, raw = _http("POST", svc["receipt"] + "/receipts",
                      body={"object": "alpha.txt", "bytes": 70, "batch": "smoke"})
    if code != 201:
        raise CaseError(f"投递回执返回 {code}")
    rid = _json(raw).get("id")
    code, raw = _http("GET", svc["receipt"] + "/receipts")
    if code != 200 or rid not in [r.get("id") for r in _json(raw).get("receipts", [])]:
        raise CaseError("回执查询不到刚投递的记录")
    return f"回执 #{rid} 投递并确认"


def case_backup_with_receipt(svc):
    name = f"reported-{os.getpid()}.bin"
    payload = b"reported-object-" + str(os.getpid()).encode()
    code, _ = _http("PUT", svc["storage"] + f"/objects/{name}", body=payload)
    if code != 201:
        raise CaseError(f"写入存储返回 {code}")
    code, raw = _http("POST", svc["receipt"] + "/receipts",
                      body={"object": name, "bytes": len(payload)})
    if code != 201:
        raise CaseError(f"投递回执返回 {code}")
    rid = _json(raw).get("id")
    code, raw = _http("GET", svc["receipt"] + "/receipts")
    if code != 200 or rid not in [r.get("id") for r in _json(raw).get("receipts", [])]:
        raise CaseError("回执查询不到报备记录")
    return f"对象 {name} 已写入存储并拿到回执 #{rid}"


def case_manifest_forward(svc):
    code, raw = _http("GET", svc["source"] + "/objects")
    if code != 200:
        raise CaseError(f"源站 /objects 返回 {code}")
    names = [o["name"] for o in _json(raw).get("objects", [])]
    if not names:
        raise CaseError("源站清单为空")
    code, raw = _http("POST", svc["receipt"] + "/receipts",
                      body={"manifest": names, "count": len(names)})
    if code != 201:
        raise CaseError(f"转发清单返回 {code}")
    rid = _json(raw).get("id")
    return f"清单（{len(names)} 个对象）已作为回执 #{rid} 转发"


def case_slow_sync(svc):
    code, raw = _http("GET", svc["source"] + "/objects")
    if code != 200:
        raise CaseError(f"源站 /objects 返回 {code}")
    objs = _json(raw).get("objects", [])
    if not objs:
        raise CaseError("源站没有可同步对象")
    name = objs[-1]["name"]
    code, content = _http("GET", svc["source"] + f"/objects/{name}")
    if code != 200:
        raise CaseError(f"源站取对象 {name} 返回 {code}")
    time.sleep(1.5)  # 模拟大对象传输，驻留进程位
    code, _ = _http("PUT", svc["storage"] + f"/objects/slow-{name}", body=content)
    if code != 201:
        raise CaseError(f"写入存储返回 {code}")
    return f"大对象 {name} 慢速同步完成（{len(content)} 字节）"


CASE_FUNCS = {
    "source_listing": case_source_listing,
    "storage_roundtrip": case_storage_roundtrip,
    "backup_object": case_backup_object,
    "receipt_post": case_receipt_post,
    "backup_with_receipt": case_backup_with_receipt,
    "manifest_forward": case_manifest_forward,
    "slow_sync": case_slow_sync,
}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="app.case_worker")
    parser.add_argument("case", choices=sorted(CASE_FUNCS))
    parser.add_argument("--svc", action="append", default=[], metavar="NAME=URL")
    parser.add_argument("--sample-name", help="样例文件名（仅 backup_object）")
    parser.add_argument("--sample-sha256", help="样例内容应有的 SHA-256（hex）")
    parser.add_argument("--sample-bytes", type=int, help="样例内容字节数")
    args = parser.parse_args(argv)

    svc = {}
    for item in args.svc:
        name, _, url = item.partition("=")
        svc[name] = url

    deps = BUILTIN_CASES[args.case]["deps"]
    missing = [d for d in deps if d not in svc]
    if missing:
        print(f"RESULT {json.dumps({'status': 'failed', 'detail': f'缺少依赖地址: {missing}'})}",
              flush=True)
        return 2

    is_sample = args.sample_name is not None
    if is_sample and (args.case != "backup_object"
                      or not args.sample_sha256 or args.sample_bytes is None):
        print(f"RESULT {json.dumps({'status': 'failed', 'detail': '样例参数不完整或挂错了用例'})}",
              flush=True)
        return 2

    try:
        if is_sample:
            detail, sample_fact = case_backup_object_sample(
                svc, args.sample_name, args.sample_sha256, args.sample_bytes)
            result = {"status": "passed", "detail": detail, "sample": sample_fact}
        else:
            result = {"status": "passed", "detail": CASE_FUNCS[args.case](svc)}
    except CaseError as e:
        print(f"RESULT {json.dumps({'status': 'failed', 'detail': str(e)}, ensure_ascii=False)}",
              flush=True)
        return 1
    except Exception as e:  # 未预期异常也算失败
        print(f"RESULT {json.dumps({'status': 'failed', 'detail': f'未预期异常: {e!r}'}, ensure_ascii=False)}",
              flush=True)
        return 1
    print(f"RESULT {json.dumps(result, ensure_ascii=False)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
