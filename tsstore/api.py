"""基于 stdlib ``http.server`` 的 JSON API（线程化，无第三方依赖）。

端点一览（前缀 /api/v1）:
  GET    /healthz                 健康检查
  GET    /api/v1/stats           盘面与引擎统计
  POST   /api/v1/write           单批原子写多条样本
  POST   /api/v1/tombstones      写带序号的标签/闭区间墓碑
  POST   /api/v1/query           按标签条件+闭区间查有序样本与存活序列
  GET    /api/v1/series          同上（查询参数形式，labels/matchers 为 JSON）
  POST   /api/v1/snapshots       开只读快照（硬链接钉住当前不可变段）
  GET    /api/v1/snapshots       快照列表
  GET    /api/v1/snapshots/{id}  快照详情
  DELETE /api/v1/snapshots/{id}  关快照
  POST   /api/v1/compact         刷盘压实（闸门式物理清理+退位段删除）
  POST   /api/v1/flush           WAL 轮转成不可变段
  GET    /api/v1/recovery-report  最近一次恢复报告
"""
from __future__ import annotations

import json
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from .errors import StoreError
from .engine import Engine

MAX_BODY = 64 * 1024 * 1024
API_PREFIX = "/api/v1"


def make_handler(engine: Engine):
    class Handler(BaseHTTPRequestHandler):
        server_version = "TSStore/1.0"
        protocol_version = "HTTP/1.1"

        # 静默默认访问日志（需要时由 CLI 打开）
        def log_message(self, fmt, *args):  # noqa: A003
            if getattr(self.server, "access_log", False):
                super().log_message(fmt, *args)

        # ----------------------------------------------------------- helpers
        def _send_json(self, obj: dict, status: int = 200) -> None:
            data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            try:
                self.wfile.write(data)
            except BrokenPipeError:
                pass

        def _read_json_body(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length > MAX_BODY:
                raise StoreError(f"请求体超过上限 {MAX_BODY} 字节", status=413,
                                  code="payload_too_large")
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            if not raw:
                return {}
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as e:
                raise StoreError(f"请求体不是合法 JSON: {e}", status=400,
                                  code="bad_json")
            if not isinstance(data, dict):
                raise StoreError("JSON 顶层必须是对象", status=400,
                                  code="bad_request")
            return data

        def _query_dict(self) -> dict:
            q = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            out: dict = {}
            for k, v in q.items():
                val = v[-1]
                if k in ("labels", "labels_ne", "matchers"):
                    try:
                        out[k] = json.loads(val)
                    except json.JSONDecodeError:
                        raise StoreError(f"查询参数 {k} 必须是 JSON", status=400,
                                          code="bad_request")
                elif k in ("from", "to", "limit") and val != "":
                    try:
                        out[k] = int(val)
                    except ValueError:
                        out[k] = val
                else:
                    out[k] = val
            return out

        def _error(self, exc: Exception) -> None:
            if isinstance(exc, StoreError):
                self._send_json(exc.to_dict(), exc.status)
                return
            traceback.print_exc()
            self._send_json({"error": "internal",
                             "message": f"服务器内部错误: {exc}"}, 500)

        # ------------------------------------------------------------- routes
        def do_GET(self):  # noqa: N802
            try:
                path = urlsplit(self.path).path.rstrip("/") or "/"
                if path == "/healthz":
                    self._send_json({"ok": True, "service": "tsstore",
                                     "head_seq": engine.stats()["head_seq"]})
                elif path == "/":
                    self._send_json({"service": "tsstore", "version": "1.0.0",
                                      "endpoints": [
                                          f"{API_PREFIX}/write",
                                          f"{API_PREFIX}/tombstones",
                                          f"{API_PREFIX}/query",
                                          f"{API_PREFIX}/series",
                                          f"{API_PREFIX}/snapshots",
                                          f"{API_PREFIX}/compact",
                                          f"{API_PREFIX}/stats",
                                      ]})
                elif path == f"{API_PREFIX}/stats":
                    self._send_json(engine.stats())
                elif path == f"{API_PREFIX}/recovery-report":
                    rep = engine.recovery_report or {}
                    self._send_json({"ok": True, "report": rep})
                elif path == f"{API_PREFIX}/series":
                    self._send_json(engine.query(self._query_dict()))
                elif path == f"{API_PREFIX}/snapshots":
                    self._send_json({"ok": True, "snapshots": engine.list_snapshots()})
                elif path.startswith(f"{API_PREFIX}/snapshots/"):
                    sid = path[len(f"{API_PREFIX}/snapshots/"):]
                    if "/" in sid:
                        self._send_json({"error": "not_found", "message": "路径不存在"}, 404)
                    else:
                        self._send_json({"ok": True, "snapshot": engine.get_snapshot(sid)})
                else:
                    self._send_json({"error": "not_found",
                                     "message": f"未知路径: {path}"}, 404)
            except Exception as e:  # noqa: BLE001
                self._error(e)

        def do_POST(self):  # noqa: N802
            try:
                path = urlsplit(self.path).path.rstrip("/")
                body = self._read_json_body()
                if path == f"{API_PREFIX}/write":
                    samples = body.get("samples")
                    if samples is None:
                        # 允许单样本直写: {metric,labels,ts,value}
                        if "metric" in body and "ts" in body and "value" in body:
                            samples = [body]
                        else:
                            raise StoreError("请求体需要 samples 数组（或单样本字段）",
                                             status=400, code="bad_request")
                    self._send_json(engine.write_samples(samples), 200)
                elif path == f"{API_PREFIX}/tombstones":
                    self._send_json(engine.write_tombstone(body), 201)
                elif path == f"{API_PREFIX}/query":
                    self._send_json(engine.query(body))
                elif path == f"{API_PREFIX}/snapshots":
                    self._send_json(engine.create_snapshot(body.get("name")), 201)
                elif path == f"{API_PREFIX}/compact":
                    self._send_json(engine.compact(prune=bool(body.get("prune", True))))
                elif path == f"{API_PREFIX}/flush":
                    self._send_json(engine.flush())
                else:
                    self._send_json({"error": "not_found",
                                     "message": f"未知路径: {path}"}, 404)
            except Exception as e:  # noqa: BLE001
                self._error(e)

        def do_DELETE(self):  # noqa: N802
            try:
                path = urlsplit(self.path).path.rstrip("/")
                prefix = f"{API_PREFIX}/snapshots/"
                if path.startswith(prefix):
                    sid = path[len(prefix):]
                    if "/" in sid or not sid:
                        self._send_json({"error": "not_found", "message": "路径不存在"}, 404)
                    else:
                        self._send_json(engine.close_snapshot(sid))
                else:
                    self._send_json({"error": "not_found",
                                     "message": f"未知路径: {path}"}, 404)
            except Exception as e:  # noqa: BLE001
                self._error(e)

        def do_PUT(self):  # noqa: N802
            # PUT /api/v1/write 作为写别名
            try:
                path = urlsplit(self.path).path.rstrip("/")
                body = self._read_json_body()
                if path == f"{API_PREFIX}/write":
                    samples = body.get("samples", [body if "metric" in body else None])
                    samples = [s for s in samples if s is not None]
                    self._send_json(engine.write_samples(samples), 200)
                else:
                    self._send_json({"error": "not_found", "message": f"未知路径: {path}"}, 404)
            except Exception as e:  # noqa: BLE001
                self._error(e)
    return Handler


def build_server(engine: Engine, host: str = "0.0.0.0", port: int = 8080,
                  access_log: bool = False) -> ThreadingHTTPServer:
    handler = make_handler(engine)
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    httpd.access_log = access_log
    return httpd


def serve_forever(engine: Engine, host: str, port: int,
                   access_log: bool = False) -> None:
    httpd = build_server(engine, host, port, access_log)
    actual_port = httpd.server_address[1]
    print(f"[tsstore] listening on http://{host}:{actual_port} "
          f"(data={engine.layout.root})", flush=True)
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        print("\n[tsstore] shutting down ...", flush=True)
    finally:
        httpd.server_close()
        engine.close()
