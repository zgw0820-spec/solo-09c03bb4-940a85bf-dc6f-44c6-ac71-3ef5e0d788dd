#!/usr/bin/env python3
"""复现题目场景的限界区间查询基准（开发用，不参与 unittest）。

场景:
  4 台网关同一时段每毫秒 1 点 -> 每台 N 点（N=5000 / 50000）。
  逐个校正 32 个点：每点先建校正前快照，再写精确毫秒墓碑，再同毫秒补写。
  查询区间覆盖整段 3/4、起点各不相同，取最早/最晚 10 条；
  分别测 head 与 32 份快照的中位耗时，并报告进程 RSS 增量。

用法:
  python3 scripts/bench_limit.py --n 50000 --http
  python3 scripts/bench_limit.py --n 5000 --json
"""
from __future__ import annotations

import argparse
import json
import os
import resource
import statistics
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tsstore.api import build_server  # noqa: E402
from tsstore.engine import Engine  # noqa: E402

GATEWAYS = ["g1", "g2", "g3", "g4"]
METRIC = "gw.latency"
CORRECTIONS = 32
LIMIT = 10
WINDOW_FRAC = 0.75
BASE_TS = 1_700_000_000_000  # 任意固定毫秒起点


def rss_kib() -> int:
    # Linux: /proc/self/status VmRSS
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def wait_http(base: str, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("server not ready")


def http_post(base: str, path: str, body: dict, timeout=60) -> dict:
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        base + path, data=data, method="POST",
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def run(n_per_gw: int, use_http: bool, port: int | None, keep_dir: bool,
        head_reps: int = 15, snap_reps: int = 15):
    tmp = Path(tempfile.mkdtemp(prefix=f"ts-bench-{n_per_gw}-"))
    data_dir = tmp / "data"
    engine = Engine.open(data_dir)
    httpd = None
    thread = None
    base = None
    if use_http:
        httpd = build_server(engine, "127.0.0.1", port or 0)
        port = httpd.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        wait_http(base)

    def q(body: dict) -> dict:
        if use_http:
            return http_post(base, "/api/v1/query", body)
        return engine.query(body)

    def write(samples: list[dict]) -> dict:
        if use_http:
            return http_post(base, "/api/v1/write", {"samples": samples})
        return engine.write_samples(samples)

    def snap() -> dict:
        if use_http:
            return http_post(base, "/api/v1/snapshots", {})
        return engine.create_snapshot()

    def tomb(body: dict) -> dict:
        if use_http:
            return http_post(base, "/api/v1/tombstones", body)
        return engine.write_tombstone(body)

    # ---- 装载 4*N 点（分批，每批 2000）----
    t0 = time.perf_counter()
    batch = 2000
    all_points = [(g, i) for g in GATEWAYS for i in range(n_per_gw)]
    for start in range(0, len(all_points), batch):
        chunk = all_points[start:start + batch]
        write([{
            "metric": METRIC,
            "labels": {"gateway": g},
            "ts": BASE_TS + i,
            "value": 100.0 + (i % 100) / 10.0 + len(g) * 0.01,
        } for g, i in chunk])
    load_s = time.perf_counter() - t0
    period = n_per_gw  # 毫秒跨度 [BASE, BASE+n-1]
    window = int(period * WINDOW_FRAC)  # 3/4 长度

    # 32 个校正点：均匀分布在各网关/时间上
    targets = []
    for k in range(CORRECTIONS):
        g = GATEWAYS[k % 4]
        # 落在覆盖窗口内/附近，分散
        i = int((k + 0.5) * n_per_gw / CORRECTIONS)
        targets.append((g, min(i, n_per_gw - 1)))

    rss_before_snaps = rss_kib()
    snaps = []
    t0 = time.perf_counter()
    for k, (g, i) in enumerate(targets):
        sid = snap()["id"]
        snaps.append(sid)
        ts = BASE_TS + i
        tomb({
            "metric": METRIC,
            "matchers": [{"key": "gateway", "op": "=", "value": g}],
            "from": ts, "to": ts,
        })
        write([{
            "metric": METRIC,
            "labels": {"gateway": g},
            "ts": ts,
            "value": 200.0 + k,  # 校正后值
        }])
    correct_s = time.perf_counter() - t0
    rss_after_phase = rss_kib()

    # ---- 构造查询：起点各不相同，窗口 = 3/4 整段 ----
    # 起点在 [0, period-window] 内取 33 个不同位置（head + 32 snaps）
    max_start = period - window
    starts = [int(k * max_start / (CORRECTIONS - 1)) for k in range(CORRECTIONS + 1)]
    orders = ["asc", "desc"]

    def time_queries(label: str, sid: str | None, reps: int = 15):
        lat = []
        # 预热 2 次
        for rep in range(2):
            f = BASE_TS + starts[rep % len(starts)]
            body = {"metric": METRIC, "from": f, "to": f + window - 1,
                    "order": orders[rep % 2], "limit": LIMIT}
            if sid:
                body["snapshot_id"] = sid
            r = q(body)
            assert r["count"] == LIMIT, (label, sid, r["count"])
        for rep in range(reps):
            k = rep % (CORRECTIONS + 1)
            f = BASE_TS + starts[k]
            body = {"metric": METRIC, "from": f, "to": f + window - 1,
                    "order": orders[k % 2], "limit": LIMIT}
            if sid:
                body["snapshot_id"] = sid
            t1 = time.perf_counter()
            r = q(body)
            dt = (time.perf_counter() - t1) * 1000
            lat.append(dt)
            if rep == 0:
                # 正确性抽查：跨网关顺序
                ts_seq = [(s["ts"], s["labels"]["gateway"]) for s in r["samples"]]
                if body["order"] == "asc":
                    assert ts_seq == sorted(ts_seq, key=lambda x: (x[0], x[1])), ts_seq
                assert len(r["series"]) == 4, r["series"]
                for s in r["series"]:
                    assert s["visible_samples"] > 0
        return lat

    head_lat = time_queries("head", None, head_reps)
    snap_lats = []
    for idx, sid in enumerate(snaps):
        snap_lats.extend(time_queries(f"snap-{idx}", sid, snap_reps))
    rss_after_queries = rss_kib()

    if httpd is not None:
        httpd.shutdown()
        httpd.server_close()
    engine.close()

    def pct(xs, p):
        xs = sorted(xs)
        return xs[min(len(xs) - 1, int(len(xs) * p))]

    result = {
        "n_per_gateway": n_per_gw,
        "total_points": n_per_gw * 4,
        "http": use_http,
        "load_s": round(load_s, 3),
        "correction_phase_s": round(correct_s, 3),
        "head_ms": {"median": round(statistics.median(head_lat), 3),
                    "p90": round(pct(head_lat, 0.9), 3), "min": round(min(head_lat), 3)},
        "snapshot_ms": {"median": round(statistics.median(snap_lats), 3),
                        "p90": round(pct(snap_lats, 0.9), 3), "min": round(min(snap_lats), 3),
                        "n": len(snap_lats)},
        "rss_kib": {"before_snap": rss_before_snaps,
                    "after_corrections": rss_after_phase,
                    "after_queries": rss_after_queries,
                    "delta_peak_kib": max(rss_after_phase, rss_after_queries) - rss_before_snaps},
        "data_dir": str(data_dir),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not keep_dir:
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--http", action="store_true")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--keep-dir", action="store_true")
    ap.add_argument("--head-reps", type=int, default=15)
    ap.add_argument("--snap-reps", type=int, default=15)
    args = ap.parse_args()
    run(args.n, args.http, args.port or None, args.keep_dir,
        args.head_reps, args.snap_reps)


if __name__ == "__main__":
    main()
