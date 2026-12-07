"""本地替身服务进程：源站 / 对象存储 / 回执端。

以子进程方式运行：

    python -m app.standins <kind> [--startup-delay-ms N] [--shutdown-delay-ms N]
                                  [--never-ready] [--crash-after-ms N]
                                  [--object NAME=BASE64 ...]

行为约定（与调度器的进程位模型对应）：
- 启动后先向 stdout 打印一行 ``PORT <port>`` 告知实际监听端口；
- 随后进入启动延迟（此期间进程已占位但 /health 尚不可用）；
- 收到 SIGTERM 后延迟 shutdown-delay 毫秒再退出（退出期间仍占位）；
- --never-ready：/health 永远返回 503，用于演示“就绪超时”；
- --crash-after-ms：运行 N 毫秒后自杀，用于演示“意外退出”；
- --object NAME=BASE64（仅 source，可重复）：用给定对象集替代内置数据集，
  用于样例用例的专属源站——清单里只能看到这些对象；回收后重起时调度器
  会带上同样的参数，待跑用例始终取得原样例。
"""
from __future__ import annotations

import argparse
import base64
import binascii
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# 源站替身的固定数据集
SOURCE_OBJECTS: dict[str, bytes] = {
    "alpha.txt": b"alpha-" + b"x" * 64,
    "beta.bin": bytes(range(256)),
    "gamma.log": b"gamma-log-line\n" * 8,
}


class _State:
    def __init__(self, kind: str, never_ready: bool, objects: dict[str, bytes] | None = None) -> None:
        self.kind = kind
        self.never_ready = never_ready
        # 源站数据集：默认内置；样例源站用 --object 指定的专属集合
        self.objects = SOURCE_OBJECTS if objects is None else objects
        self.lock = threading.Lock()
        self.storage: dict[str, bytes] = {}
        self.receipts: list[dict] = []
        self.next_receipt_id = 1


class _Handler(BaseHTTPRequestHandler):
    server_version = "StandIn/1.0"

    def log_message(self, fmt, *args):  # 保持安静，日志由调度器侧输出
        pass

    @property
    def state(self) -> _State:
        return self.server.state  # type: ignore[attr-defined]

    # ---- 基础工具 ----
    def _send(self, code: int, body: bytes = b"", ctype: str = "application/octet-stream"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _json(self, code: int, obj):
        self._send(code, json.dumps(obj).encode(), "application/json")

    def _body(self) -> bytes:
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    # ---- 路由 ----
    def do_GET(self):
        st = self.state
        path = self.path.split("?", 1)[0]
        if path == "/health":
            if st.never_ready:
                return self._json(503, {"status": "not-ready", "kind": st.kind})
            return self._json(200, {"status": "ok", "kind": st.kind})
        if st.kind == "source":
            if path == "/objects":
                return self._json(200, {
                    "objects": [{"name": k, "size": len(v)} for k, v in sorted(st.objects.items())]
                })
            if path.startswith("/objects/"):
                name = path[len("/objects/"):]
                if name in st.objects:
                    return self._send(200, st.objects[name])
                return self._json(404, {"error": "not-found"})
        elif st.kind == "storage":
            with st.lock:
                if path == "/objects":
                    return self._json(200, {
                        "objects": [{"name": k, "size": len(v)} for k, v in sorted(st.storage.items())]
                    })
                if path.startswith("/objects/"):
                    name = path[len("/objects/"):]
                    if name in st.storage:
                        return self._send(200, st.storage[name])
                    return self._json(404, {"error": "not-found"})
        elif st.kind == "receipt":
            if path == "/receipts":
                with st.lock:
                    return self._json(200, {"receipts": list(st.receipts)})
        return self._json(404, {"error": "no-route"})

    def do_PUT(self):
        st = self.state
        path = self.path.split("?", 1)[0]
        if st.kind == "storage" and path.startswith("/objects/"):
            name = path[len("/objects/"):]
            data = self._body()
            with st.lock:
                st.storage[name] = data
            return self._json(201, {"name": name, "size": len(data)})
        return self._json(404, {"error": "no-route"})

    def do_POST(self):
        st = self.state
        path = self.path.split("?", 1)[0]
        if st.kind == "receipt" and path == "/receipts":
            try:
                payload = json.loads(self._body() or b"{}")
            except json.JSONDecodeError:
                return self._json(400, {"error": "bad-json"})
            with st.lock:
                rid = st.next_receipt_id
                st.next_receipt_id += 1
                st.receipts.append({"id": rid, "payload": payload})
            return self._json(201, {"id": rid})
        return self._json(404, {"error": "no-route"})


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="app.standins")
    parser.add_argument("kind", choices=["source", "storage", "receipt"])
    parser.add_argument("--startup-delay-ms", type=int, default=300)
    parser.add_argument("--shutdown-delay-ms", type=int, default=150)
    parser.add_argument("--never-ready", action="store_true")
    parser.add_argument("--crash-after-ms", type=int, default=0)
    parser.add_argument("--object", action="append", default=[], metavar="NAME=BASE64",
                        help="源站专属对象（可重复）；给定后替代内置数据集")
    args = parser.parse_args(argv)

    objects = None
    if args.object:
        if args.kind != "source":
            parser.error("--object 仅适用于 source 替身")
        objects = {}
        for item in args.object:
            name, sep, b64 = item.partition("=")
            if not sep:
                parser.error(f"--object 参数须为 NAME=BASE64: {item!r}")
            try:
                objects[name] = base64.b64decode(b64, validate=True)
            except (binascii.Error, ValueError):
                parser.error(f"--object 内容不是合法 Base64: {name!r}")

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    httpd.state = _State(args.kind, args.never_ready, objects)  # type: ignore[attr-defined]
    port = httpd.server_address[1]
    # 先上报端口，再进入启动延迟：占位但尚未就绪
    print(f"PORT {port}", flush=True)

    if args.crash_after_ms > 0:
        def _crash():
            time.sleep(args.crash_after_ms / 1000)
            os._exit(2)  # 模拟进程崩溃（不经过优雅退出）

        threading.Thread(target=_crash, daemon=True).start()

    def _on_term(signum, frame):
        # 优雅退出耗时：退出期间进程位仍被占用
        time.sleep(args.shutdown_delay_ms / 1000)
        os._exit(0)

    signal.signal(signal.SIGTERM, _on_term)

    time.sleep(args.startup_delay_ms / 1000)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
