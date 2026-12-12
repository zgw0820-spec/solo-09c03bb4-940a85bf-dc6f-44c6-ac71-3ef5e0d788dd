#!/usr/bin/env python3
"""端到端冒烟：以子进程启动 ``python -m tsstore.cli serve``，
通过 HTTP 走通题目描述的核心场景，并对内置异常盘面做恢复后起服务校验。

仅用标准库。运行: python3 scripts/e2e_smoke.py
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable


def call(base: str, method: str, path: str, body=None, expect=None):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            raw = r.read().decode()
            status = r.status
            payload = json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        status = e.code
        payload = json.loads(e.read().decode())
    if expect is not None and status != expect:
        raise AssertionError(f"{method} {path} 期望 {expect} 实际 {status}: {payload}")
    return status, payload


def wait_health(base: str, timeout: float = 30) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            _, b = call(base, "GET", "/healthz")
            if b.get("ok"):
                return
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(0.25)
    raise RuntimeError(f"服务未就绪: {last}")


def start_server(data_dir: Path, port: int, log) -> subprocess.Popen:
    proc = subprocess.Popen(
        [PY, "-m", "tsstore.cli", "serve", "--data-dir", str(data_dir),
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), stdout=log, stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHONPATH": str(ROOT), "PYTHONUNBUFFERED": "1"},
        preexec_fn=os.setsid if os.name == "posix" else None,
    )
    base = f"http://127.0.0.1:{port}"
    wait_health(base)
    return proc


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        proc.wait(timeout=10)
    except Exception:
        proc.kill()
        proc.wait(timeout=10)


def headline_scenario(base: str) -> None:
    # 1) 单批原子写多条（含空标签归一）
    _, w = call(base, "POST", "/api/v1/write", {"samples": [
        {"metric": "gw.latency", "labels": {"gateway": "g1", "env": "prod", "x": ""},
         "ts": 1000, "value": 10.0},
        {"metric": "gw.latency", "labels": {"gateway": "g1", "env": "prod"},
         "ts": 2000, "value": 20.0},
        {"metric": "gw.latency", "labels": {"gateway": "g2", "env": "prod"},
         "ts": 1000, "value": 1.0},
    ]}, expect=200)
    assert w["accepted"] == 3 and w["seq"] == 1, w

    # 2) 同毫秒异值整批拒收且不升序号
    st, e = call(base, "POST", "/api/v1/write", {"samples": [
        {"metric": "gw.latency", "labels": {"gateway": "g1", "env": "prod"},
         "ts": 1000, "value": 99.0},
        {"metric": "should.not.exist", "labels": {}, "ts": 1, "value": 1.0},
    ]}, expect=409)
    assert e["error"] == "value_conflict" and e["details"]["seq_bumped"] is False

    # 3) 开旧快照（在墓碑之前）
    _, s = call(base, "POST", "/api/v1/snapshots", {"name": "old-view"}, expect=201)
    sid = s["id"]
    assert s["seq"] == 1 and len(s["pinned_files"]) >= 1

    # 4) != 条件 + 闭区间墓碑：屏蔽 g1 的 [1000,2000]
    _, t = call(base, "POST", "/api/v1/tombstones", {
        "metric": "gw.latency",
        "matchers": [{"key": "gateway", "op": "=", "value": "g1"}],
        "from": 1000, "to": 2000,
    }, expect=201)
    assert t["tombstone"]["seq"] == 2 and t["visible_hidden"] == 2, t

    # 5) 头视图：g1 两点全被闭区间墓碑屏蔽，只剩 g2
    _, q = call(base, "POST", "/api/v1/query",
                {"metric": "gw.latency", "from": 0, "to": 10**12, "order": "asc"})
    assert [x["labels"]["gateway"] for x in q["samples"]] == ["g2"], q
    assert q["alive_series"] == 1

    # 6) 旧快照仍读原值（两条 g1）
    _, qold = call(base, "POST", "/api/v1/query",
                    {"metric": "gw.latency", "snapshot_id": sid})
    g1 = [x for x in qold["samples"] if x["labels"]["gateway"] == "g1"]
    assert sorted((x["ts"], x["value"]) for x in g1) == [(1000, 10.0), (2000, 20.0)], qold

    # 7) 墓碑后同毫秒补写异值：可见且不冲突
    _, w2 = call(base, "POST", "/api/v1/write", {"samples": [
        {"metric": "gw.latency", "labels": {"gateway": "g1", "env": "prod"},
         "ts": 1000, "value": 11.0},
    ]}, expect=200)
    assert w2["seq"] == 3, w2
    _, q2 = call(base, "POST", "/api/v1/query",
                 {"metric": "gw.latency", "labels": {"gateway": "g1"},
                  "from": 1000, "to": 1000})
    assert len(q2["samples"]) == 1 and q2["samples"][0]["value"] == 11.0, q2

    # 8) 快照在用时压实：不物理清旧点、保留 pin 段
    _, c1 = call(base, "POST", "/api/v1/compact", {}, expect=200)
    assert c1["pruned_versions"] == 0 and c1["kept_pinned_segments"], c1

    # 9) 关快照 -> 再压实 -> 退位段删除、空序列剔除
    _, cl = call(base, "DELETE", f"/api/v1/snapshots/{sid}", expect=200)
    assert cl["closed"] == sid
    _, c2 = call(base, "POST", "/api/v1/compact", {}, expect=200)
    assert c2["pruned_versions"] >= 2 and c2["deleted_segments"], c2
    print(f"  压实#2 删除退位段: {c2['deleted_segments']}")

    # 10) 有序样本 + 存活序列端点
    _, qs = call(base, "GET", "/api/v1/series?metric=gw.latency&from=0&to=100000")
    assert qs["alive_series"] >= 2, qs  # g1 新值 + g2

    print("[e2e] 核心场景全部通过")


def fixture_recovery_scenario(work: Path) -> None:
    fixture_dir = work / "fixture-disk"
    r = subprocess.run([PY, "-m", "tsstore.cli", "fixture", "--out", str(fixture_dir),
                         "--force"], cwd=str(ROOT), capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    manifest = json.loads((fixture_dir / "FIXTURE.json").read_text())
    r = subprocess.run([PY, "-m", "tsstore.cli", "recover", "--data-dir",
                        str(fixture_dir), "--json"], cwd=str(ROOT),
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    rep = json.loads(r.stdout)
    assert rep["wal"]["truncate_offset"] == manifest["wal"]["torn_frame_offset"]
    assert {d["tx_id"] for d in rep["discarded_transactions"]} == {10, 20, 21}
    assert {c["tx_id"] for c in rep["committed_transactions"]} == {1, 2, 11, 12, 13, 30, 31}
    assert not (fixture_dir / "segments" / "tmp" / "compact-deadbeef.dat.tmp").exists()

    log = open(work / "fixture-server.log", "wb")
    proc = start_server(fixture_dir, 18081, log)
    try:
        base = "http://127.0.0.1:18081"
        _, q = call(base, "POST", "/api/v1/query",
                    {"from": -10**12, "to": 10**12, "limit": 10000})
        got = {(s["metric"], tuple(sorted(s["labels"].items())), s["ts"]): s["value"]
               for s in q["samples"]}
        expected = {
            ("cpu.usage", (("env", "prod"), ("host", "h1")), 1000): 11.0,
            ("cpu.usage", (("env", "prod"), ("host", "h1")), 3000): 30.0,
            ("cpu.usage", (("env", "prod"), ("host", "h2")), 1000): 1.0,
            ("cpu.usage", (("env", "prod"), ("host", "h2")), 2000): 2.0,
            ("cpu.usage", (("env", "prod"), ("host", "h2")), 4000): 40.0,
            ("net.rx", (("host", "h1"), ("iface", "eth0")), 500): 123.45,
        }
        assert got == expected, f"恢复后数据不符:\n got={got}\n exp={expected}"
        assert q["alive_series"] == 3, q["series"]
        print("[e2e] 异常盘面恢复 + 服务读取校验通过（6 条样本 / 3 存活序列）")
    finally:
        stop(proc)
        log.close()


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="ts-e2e-"))
    log = open(work / "main-server.log", "wb")
    proc = None
    try:
        proc = start_server(work / "data", 18080, log)
        headline_scenario("http://127.0.0.1:18080")
        stop(proc)
        proc = None
        fixture_recovery_scenario(work)
        print(f"[e2e] 全部通过，工作目录保留于 {work}")
        return 0
    except AssertionError as e:
        print(f"[e2e] 失败: {e}", file=sys.stderr)
        print("---- server log ----", file=sys.stderr)
        try:
            print((work / "main-server.log").read_text(errors="replace")[-4000:],
                  file=sys.stderr)
        except OSError:
            pass
        return 1
    finally:
        if proc is not None:
            stop(proc)
        log.close()


if __name__ == "__main__":
    raise SystemExit(main())
