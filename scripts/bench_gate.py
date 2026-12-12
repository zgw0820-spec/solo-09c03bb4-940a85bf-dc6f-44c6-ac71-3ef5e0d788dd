#!/usr/bin/env python3
"""题目性能/内存/正确性闸门的端到端校验（真实子进程 + HTTP）。

复现值班场景:
  4 网关 × N 点/台（N=5000 或 50000），同一毫秒网格；
  32 个点逐个“建校正前快照 -> 精确毫秒墓碑 -> 同毫秒补写”；
  33 个起点各异、覆盖整段 3/4 的闭区间查询（asc/desc 交替, limit=10）。

校验:
  * 50k/台 的 head 与 snapshot 查询中位耗时 <= 5k/台 的 3 倍（需 --all）；
  * 首次建快照 -> 查遍 32 快照期间，服务进程峰值 RSS 增量 <= 8 MiB；
  * 明细全局跨网关有序、limit=10；series 计数/首末与同一 boundary 一致；
  * 每份快照在其自身校正点上读到原值，head 读到校正值；
  * --restart-check: 压实后 SIGKILL 强停再启动，33 组查询结果逐字节一致。

用法:
  python3 scripts/bench_gate.py --all
  python3 scripts/bench_gate.py --n 50000 --port 18091
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
GATEWAYS = ["g1", "g2", "g3", "g4"]
METRIC = "gw.latency"
CORRECTIONS = 32
LIMIT = 10
WINDOW_FRAC = 0.75
BASE_TS = 1_700_000_000_000
RSS_LIMIT_KIB = 8 * 1024
RATIO_LIMIT = 3.0


class RssSampler:
    def __init__(self, pid: int, interval: float = 0.01):
        self.pid = pid
        self.interval = interval
        self._stop = threading.Event()
        self.peak_kib = 0
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _read_rss(self) -> int:
        try:
            for line in Path(f"/proc/{self.pid}/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
        except OSError:
            return 0
        return 0

    def _run(self) -> None:
        while not self._stop.is_set():
            rss = self._read_rss()
            if rss > self.peak_kib:
                self.peak_kib = rss
            self._stop.wait(self.interval)

    def start(self) -> None:
        self.peak_kib = self._read_rss()
        self._thread.start()

    def mark_baseline(self) -> int:
        base = self._read_rss()
        self.peak_kib = max(self.peak_kib, base)
        return base

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)


def http_call(base: str, method: str, path: str, body=None, timeout=60):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode()
            status = r.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        status = e.code
    dt = (time.perf_counter() - t0) * 1000
    return status, (json.loads(raw) if raw else {}), dt


def wait_health(base: str, timeout: float = 40) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            st, b, _ = http_call(base, "GET", "/healthz", timeout=3)
            if st == 200 and b.get("ok"):
                return
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(0.15)
    raise RuntimeError(f"server not ready: {last}")


def start_server(data_dir: Path, port: int, logf):
    proc = subprocess.Popen(
        [PY, "-m", "tsstore.cli", "serve", "--data-dir", str(data_dir),
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), stdout=logf, stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHONPATH": str(ROOT), "PYTHONUNBUFFERED": "1"},
        preexec_fn=os.setsid if os.name == "posix" else None,
    )
    base = f"http://127.0.0.1:{port}"
    wait_health(base)
    return proc, base


def stop_server(proc, hard: bool = False) -> None:
    if proc.poll() is not None:
        return
    try:
        if hard:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        else:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        proc.wait(timeout=15)
    except Exception:  # noqa: BLE001
        try:
            proc.kill()
            proc.wait(timeout=15)
        except Exception:
            pass


def expected_original(gi: int, i: int) -> float:
    return 100.0 + (i % 100) / 10.0 + (gi + 1) * 0.01


def run_scale(n: int, port: int, reps: int, keep_dir: bool,
              restart_check: bool, work_root: Path | None = None) -> dict:
    work = work_root or Path(tempfile.mkdtemp(prefix=f"ts-gate-{n}-"))
    work.mkdir(parents=True, exist_ok=True)
    data_dir = work / "data"
    log_path = work / "server.log"
    logf = open(log_path, "wb")
    errors: list[str] = []
    proc = None
    sampler = None
    try:
        proc, base = start_server(data_dir, port, logf)
        sampler = RssSampler(proc.pid)
        sampler.start()

        def call(path, body=None, method="POST"):
            st, b, dt = http_call(base, method, path, body)
            if st != 200 and st != 201:
                raise AssertionError(f"{method} {path} status={st} body={b}")
            return b, dt

        # ---- 装载 4*N 点（每批 10000）----
        t0 = time.perf_counter()
        batch = 10000
        all_idx = [(gi, g, i) for gi, g in enumerate(GATEWAYS) for i in range(n)]
        for s in range(0, len(all_idx), batch):
            chunk = all_idx[s:s + batch]
            call("/api/v1/write", {"samples": [
                {"metric": METRIC, "labels": {"gateway": g},
                 "ts": BASE_TS + i, "value": expected_original(gi, i)}
                for gi, g, i in chunk]})
        load_s = time.perf_counter() - t0

        period = n
        window = int(period * WINDOW_FRAC)
        max_start = period - window
        targets = []
        for k in range(CORRECTIONS):
            gi = k % 4
            g = GATEWAYS[gi]
            i = min(int((k + 0.5) * n / CORRECTIONS), n - 1)
            targets.append((gi, g, i))

        # 33 个查询计划：k=0 -> head；k>=1 -> 第 k-1 份快照；起点各异
        plans = []
        for k in range(CORRECTIONS + 1):
            off = round(k * max_start / CORRECTIONS)
            plans.append({
                "k": k,
                "offset": off,
                "from": BASE_TS + off,
                "to": BASE_TS + off + window - 1,
                "order": "asc" if k % 2 == 0 else "desc",
                "snap_index": None if k == 0 else k - 1,
            })

        # ---- 32 轮校正：先快照（RSS 基线就在首个快照前）----
        rss_base = None
        snaps = []
        correction_s = 0.0
        for k, (gi, g, i) in enumerate(targets):
            if k == 0:
                rss_base = sampler.mark_baseline()
            t1 = time.perf_counter()
            s = call("/api/v1/snapshots", {"name": f"fix-{k}"})[0]
            sid = s["id"]
            snaps.append({"id": sid, "seq": s["seq"], "target": (gi, g, i)})
            ts = BASE_TS + i
            call("/api/v1/tombstones", {
                "metric": METRIC,
                "matchers": [{"key": "gateway", "op": "=", "value": g}],
                "from": ts, "to": ts})
            call("/api/v1/write", {"samples": [
                {"metric": METRIC, "labels": {"gateway": g},
                 "ts": ts, "value": 200.0 + k}]})
            correction_s += time.perf_counter() - t1
        rss_after_phase = sampler.peak_kib

        # ---- 语义校验：每份快照在自己的校正点读原值；head 读校正值 ----
        for k, (gi, g, i) in enumerate(targets):
            ts = BASE_TS + i
            qs = call("/api/v1/query", {
                "metric": METRIC, "labels": {"gateway": g},
                "from": ts, "to": ts, "snapshot_id": snaps[k]["id"],
                "order": "asc", "limit": 10})[0]
            if len(qs["samples"]) != 1 or abs(qs["samples"][0]["value"] - expected_original(gi, i)) > 1e-9:
                errors.append(f"快照 {k}({g}@{i}) 应读原值 {expected_original(gi,i)}，"
                              f"实际 {qs['samples']}")
            qh = call("/api/v1/query", {
                "metric": METRIC, "labels": {"gateway": g},
                "from": ts, "to": ts})[0]
            if len(qh["samples"]) != 1 or abs(qh["samples"][0]["value"] - (200.0 + k)) > 1e-9:
                errors.append(f"head 校正点 {k}({g}@{i}) 应读 {200.0+k}，"
                              f"实际 {qh['samples']}")

        # ---- 计时：先一轮完整预热（触发 head 掩码惰性构建）----
        def run_plan(p, sid=None):
            body = {"metric": METRIC, "from": p["from"], "to": p["to"],
                    "order": p["order"], "limit": LIMIT}
            if sid:
                body["snapshot_id"] = sid
            q, dt = call("/api/v1/query", body)
            return q, dt

        for p in plans:
            sid = snaps[p["snap_index"]]["id"] if p["snap_index"] is not None else None
            run_plan(p, sid)

        head_lat: list[float] = []
        snap_lat: list[float] = []
        saved_before: dict[str, dict] = {}
        for r in range(reps):
            for p in plans:
                sid = snaps[p["snap_index"]]["id"] if p["snap_index"] is not None else None
                q, dt = run_plan(p, sid)
                # 正确性：条数 / 全局顺序 / series 全区间统计
                if q["count"] != LIMIT:
                    errors.append(f"n={n} plan k={p['k']} rep={r} count={q['count']}")
                keys = [(s["ts"], s["metric"],
                         json.dumps(s["labels"], sort_keys=True, separators=(",", ":")))
                        for s in q["samples"]]
                expected_keys = sorted(keys, reverse=(p["order"] == "desc"))
                if keys != expected_keys:
                    errors.append(f"n={n} plan k={p['k']} order={p['order']} 明细未按全局序: {keys}")
                if len(q["series"]) != 4:
                    errors.append(f"n={n} plan k={p['k']} series 数={len(q['series'])}")
                for ss in q["series"]:
                    if ss["visible_samples"] != window or ss["first_ts"] != p["from"] \
                            or ss["last_ts"] != p["to"]:
                        errors.append(
                            f"n={n} plan k={p['k']} series {ss['labels']} 统计不符: "
                            f"cnt={ss['visible_samples']} first={ss['first_ts']} "
                            f"last={ss['last_ts']} expected cnt={window} "
                            f"[{p['from']},{p['to']}] boundary={q['boundary_seq']}")
                bseq = snaps[p["snap_index"]]["seq"] if sid else q["head_seq"]
                if q["boundary_seq"] != bseq:
                    errors.append(f"boundary_seq={q['boundary_seq']} expected {bseq}")
                if r == 0:
                    saved_before[f"k{p['k']}"] = q
                if p["snap_index"] is None:
                    head_lat.append(dt)
                else:
                    snap_lat.append(dt)

        rss_after_queries = sampler.peak_kib
        rss_delta_kib = max(rss_after_phase, rss_after_queries) - rss_base
        # 闸门 RSS 只统计“首个快照前 -> 查遍快照”这一窗口（重启后的新进程
        # 另算，不能混入）。
        rss_info = {"baseline_kib": rss_base,
                    "window_peak_kib": max(rss_after_phase, rss_after_queries),
                    "delta_kib": rss_delta_kib, "limit_kib": RSS_LIMIT_KIB}

        # ---- 压实 + SIGKILL + 重启一致性 ----
        restart_info = None
        if restart_check:
            c, _ = call("/api/v1/compact", {})
            restart_info = {"checkpoint": c.get("checkpoint"),
                            "pruned": c.get("pruned_versions"),
                            "kept_pinned": len(c.get("kept_pinned_segments", []))}
            stop_server(proc, hard=True)
            proc = None
            sampler.stop()
            logf.flush()
            logf.close()
            logf = open(log_path, "ab")
            proc, base = start_server(data_dir, port, logf)
            sampler = RssSampler(proc.pid)
            sampler.start()
            mismatch = 0
            for p in plans:
                sid = snaps[p["snap_index"]]["id"] if p["snap_index"] is not None else None
                q, _ = run_plan(p, sid)
                before = saved_before[f"k{p['k']}"]
                if json.dumps(q, sort_keys=True, ensure_ascii=False) != \
                        json.dumps(before, sort_keys=True, ensure_ascii=False):
                    mismatch += 1
                    if mismatch <= 2:
                        errors.append(f"重启后 plan k={p['k']} 结果与压实前不一致")
            restart_info["mismatched_plans"] = mismatch
            restart_info["restart_rss_peak_kib"] = sampler.peak_kib

        result = {
            "n_per_gateway": n,
            "total_points": n * 4,
            "load_s": round(load_s, 2),
            "correction_phase_s": round(correction_s, 2),
            "window_ms": window,
            "head_ms": {"median": round(statistics.median(head_lat), 3),
                        "p90": round(sorted(head_lat)[max(0, int(len(head_lat) * 0.9) - 1)], 3),
                        "n": len(head_lat)},
            "snapshot_ms": {"median": round(statistics.median(snap_lat), 3),
                           "p90": round(sorted(snap_lat)[max(0, int(len(snap_lat) * 0.9) - 1)], 3),
                           "n": len(snap_lat)},
            "rss": rss_info,
            "restart": restart_info,
            "errors": errors[:20],
            "error_count": len(errors),
            "data_dir": str(data_dir),
        }
        return result
    finally:
        if sampler is not None:
            sampler.stop()
        if proc is not None:
            stop_server(proc)
        try:
            logf.close()
        except Exception:  # noqa: BLE001
            pass
        if not keep_dir:
            import shutil
            shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=0, help="单规模运行（每台点数）")
    ap.add_argument("--all", action="store_true", help="依次跑 5000 与 50000 并判定倍率")
    ap.add_argument("--port-small", type=int, default=18095)
    ap.add_argument("--port-large", type=int, default=18096)
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--keep-dir", action="store_true")
    ap.add_argument("--restart-check", action="store_true", default=True)
    ap.add_argument("--no-restart-check", dest="restart_check", action="store_false")
    args = ap.parse_args()

    if args.all:
        work_root = Path(tempfile.mkdtemp(prefix="ts-gate-all-"))
        r_small = run_scale(5000, args.port_small, args.reps, args.keep_dir,
                            args.restart_check, work_root / "small")
        r_large = run_scale(50000, args.port_large, args.reps, args.keep_dir,
                             args.restart_check, work_root / "large")
        ratio_head = r_large["head_ms"]["median"] / max(r_small["head_ms"]["median"], 1e-9)
        ratio_snap = r_large["snapshot_ms"]["median"] / max(r_small["snapshot_ms"]["median"], 1e-9)
        gate = {
            "small_5k": r_small,
            "large_50k": r_large,
            "ratios": {"head_50k_over_5k": round(ratio_head, 2),
                        "snapshot_50k_over_5k": round(ratio_snap, 2),
                        "limit": RATIO_LIMIT},
            "rss_gate": {
                "large_delta_kib": r_large["rss"]["delta_kib"],
                "limit_kib": RSS_LIMIT_KIB,
                "pass": r_large["rss"]["delta_kib"] <= RSS_LIMIT_KIB},
            "latency_gate_pass": ratio_head <= RATIO_LIMIT and ratio_snap <= RATIO_LIMIT,
            "correctness_pass": r_small["error_count"] == 0 and r_large["error_count"] == 0,
            "restart_pass": (r_small.get("restart") or {}).get("mismatched_plans", 0) == 0
                             and (r_large.get("restart") or {}).get("mismatched_plans", 0) == 0,
        }
        gate["overall_pass"] = (gate["latency_gate_pass"] and gate["rss_gate"]["pass"]
                                and gate["correctness_pass"] and gate["restart_pass"])
        print(json.dumps(gate, ensure_ascii=False, indent=2))
        return 0 if gate["overall_pass"] else 1
    if not args.n:
        ap.error("需要 --n N 或 --all")
    r = run_scale(args.n, args.port_small if args.n <= 5000 else args.port_large,
                  args.reps, args.keep_dir, args.restart_check)
    print(json.dumps(r, ensure_ascii=False, indent=2))
    return 0 if r["error_count"] == 0 and r["rss"]["delta_kib"] <= RSS_LIMIT_KIB else 1


if __name__ == "__main__":
    raise SystemExit(main())
