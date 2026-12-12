"""带 limit 的区间查询加速回归测试。

覆盖题目场景的小规模确定性版本:
  * 4 网关 × N 点/台、32 次“快照 -> 精确墓碑 -> 同毫秒补写”;
  * 3/4 闭区间、起点各异、asc/desc、limit=10 的跨网关全局次序;
  * series 在同一 boundary_seq 下返回整区间点数与首末时间;
  * 快照在自身校正点读到原值、head 读到校正值;
  * 掩码位置索引在“旧快照建掩码后时间轴中部插入新毫秒”时仍然正确;
  * 随机 MVCC 场景下新查询路径与暴力参考实现逐字段一致;
  * 并发区间删除/补写/限界查询下响应始终有序、自洽。

运行: python3 -m unittest tests.test_limit_query -v
"""
from __future__ import annotations

import random
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tsstore.engine import Engine
from tsstore.model import Matcher, canonical_labels_json

GATEWAYS = ["g1", "g2", "g3", "g4"]
METRIC = "gw.latency"
BASE_TS = 1_700_000_000_000
CORRECTIONS = 32
LIMIT = 10


def original_value(gi: int, i: int) -> float:
    return 100.0 + (i % 100) / 10.0 + (gi + 1) * 0.01


def build_correction_scenario(eng: Engine, n: int):
    """装载 4*N 点并完成 32 轮校正，返回 (targets, snapshots)。"""
    batch = 2000
    all_idx = [(gi, g, i) for gi, g in enumerate(GATEWAYS) for i in range(n)]
    for s in range(0, len(all_idx), batch):
        chunk = all_idx[s:s + batch]
        eng.write_samples([
            {"metric": METRIC, "labels": {"gateway": g},
             "ts": BASE_TS + i, "value": original_value(gi, i)}
            for gi, g, i in chunk])

    targets = []
    snaps = []
    for k in range(CORRECTIONS):
        gi = k % 4
        g = GATEWAYS[gi]
        i = min(int((k + 0.5) * n / CORRECTIONS), n - 1)
        targets.append((gi, g, i))
        snap = eng.create_snapshot(name=f"fix-{k}")
        snaps.append(snap)
        ts = BASE_TS + i
        eng.write_tombstone({
            "metric": METRIC,
            "matchers": [{"key": "gateway", "op": "=", "value": g}],
            "from": ts, "to": ts})
        eng.write_samples([{
            "metric": METRIC, "labels": {"gateway": g},
            "ts": ts, "value": 200.0 + k}])
    return targets, snaps


def plan_queries(n: int):
    window = int(n * 0.75)
    max_start = n - window
    plans = []
    for k in range(CORRECTIONS + 1):
        off = round(k * max_start / CORRECTIONS)
        plans.append({
            "k": k,
            "from": BASE_TS + off,
            "to": BASE_TS + off + window - 1,
            "order": "asc" if k % 2 == 0 else "desc",
            "snap_index": None if k == 0 else k - 1,
            "window": window,
        })
    return plans


class LimitScenarioTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-limit-test-")
        self.dir = Path(self.tmp) / "data"
        self.engine = Engine.open(self.dir)

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_correction_scenario_limit_order_and_series(self):
        n = 400  # 4*400 = 1600 点；32 个校正点均匀分散
        targets, snaps = build_correction_scenario(self.engine, n)
        plans = plan_queries(n)

        for p in plans:
            sid = snaps[p["snap_index"]]["id"] if p["snap_index"] is not None else None
            q = self.engine.query({
                "metric": METRIC, "from": p["from"], "to": p["to"],
                "order": p["order"], "limit": LIMIT,
                **({"snapshot_id": sid} if sid else {})})
            self.assertEqual(q["count"], LIMIT, (p, q["count"]))
            keys = [(s["ts"], s["metric"],
                     canonical_labels_json(s["labels"])) for s in q["samples"]]
            self.assertEqual(
                keys, sorted(keys, reverse=(p["order"] == "desc")),
                f"全局顺序错误 plan={p['k']} order={p['order']}")
            # 跨网关：同一毫秒的并列次序必须是 g1..g4 的 canonical 次序
            tie_pairs = [(a[2], b[2]) for a, b in zip(keys, keys[1:]) if a[0] == b[0]]
            if p["order"] == "asc":
                self.assertTrue(all(a < b for a, b in tie_pairs), tie_pairs)
            else:
                self.assertTrue(all(a > b for a, b in tie_pairs), tie_pairs)
            # series：窗口内 4 条序列每台每个毫秒都有一个可见版本
            self.assertEqual(len(q["series"]), 4)
            for s in q["series"]:
                self.assertEqual(s["visible_samples"], p["window"],
                                 (p["k"], s))
                self.assertEqual(s["first_ts"], p["from"])
                self.assertEqual(s["last_ts"], p["to"])
            expected_boundary = snaps[p["snap_index"]]["seq"] if sid else q["head_seq"]
            self.assertEqual(q["boundary_seq"], expected_boundary)

        # 每份快照在“自己的”校正毫秒上必须读到校正前原值
        for k, (gi, g, i) in enumerate(targets):
            ts = BASE_TS + i
            qold = self.engine.query({
                "metric": METRIC, "labels": {"gateway": g},
                "from": ts, "to": ts, "snapshot_id": snaps[k]["id"]})
            self.assertEqual(len(qold["samples"]), 1)
            self.assertAlmostEqual(qold["samples"][0]["value"],
                                   original_value(gi, i), places=9)
            qhead = self.engine.query({
                "metric": METRIC, "labels": {"gateway": g},
                "from": ts, "to": ts})
            self.assertEqual(len(qhead["samples"]), 1)
            self.assertAlmostEqual(qhead["samples"][0]["value"], 200.0 + k, places=9)

    def test_mask_alignment_after_mid_axis_insert(self):
        """旧快照掩码建好后，再向时间轴中部插入新毫秒，旧快照视图仍正确。

        回归：缓存的边界位掩码按 ts_sorted 下标取位，中部 insort 会平移
        后续下标；修复方式是结构变化时作废全部边界掩码并按当前轴重建。
        """
        self.engine.write_samples([
            {"metric": "sparse", "labels": {"gw": "g1"}, "ts": 1000, "value": 1.0},
            {"metric": "sparse", "labels": {"gw": "g1"}, "ts": 3000, "value": 3.0},
            {"metric": "sparse", "labels": {"gw": "g1"}, "ts": 5000, "value": 5.0},
        ])  # seq 1
        snap = self.engine.create_snapshot()  # seq 1，掩码覆盖下标 [0,1,2]
        sid, old_seq = snap["id"], snap["seq"]
        # 在时间轴中部插入全新毫秒 2000（原轴上不存在，无冲突）
        self.engine.write_samples([
            {"metric": "sparse", "labels": {"gw": "g1"}, "ts": 2000, "value": 2.0},
        ])  # seq 2
        qold = self.engine.query({"metric": "sparse", "snapshot_id": sid,
                                  "order": "asc", "limit": 100})
        self.assertEqual(qold["boundary_seq"], old_seq)
        self.assertEqual([(s["ts"], s["value"]) for s in qold["samples"]],
                         [(1000, 1.0), (3000, 3.0), (5000, 5.0)])
        self.assertEqual(qold["series"][0]["visible_samples"], 3)
        self.assertEqual((qold["series"][0]["first_ts"], qold["series"][0]["last_ts"]),
                         (1000, 5000))
        # head 视图包含中部新点且顺序正确
        qhead = self.engine.query({"metric": "sparse", "order": "asc", "limit": 100})
        self.assertEqual([(s["ts"], s["value"]) for s in qhead["samples"]],
                         [(1000, 1.0), (2000, 2.0), (3000, 3.0), (5000, 5.0)])
        # 再开一份新快照（边界 seq=2）应看到 4 个点，且其掩码与新轴对齐
        snap2 = self.engine.create_snapshot()
        q2 = self.engine.query({"metric": "sparse", "snapshot_id": snap2["id"],
                                "order": "desc", "limit": 2})
        self.assertEqual([s["ts"] for s in q2["samples"]], [5000, 3000])

    def test_limit_desc_returns_latest_across_gateways(self):
        n = 120
        build_correction_scenario(self.engine, n)
        p = plan_queries(n)[-1]  # k=32 -> head, desc
        q = self.engine.query({
            "metric": METRIC, "from": p["from"], "to": p["to"],
            "order": "desc", "limit": LIMIT})
        self.assertEqual(q["count"], LIMIT)
        ts = [s["ts"] for s in q["samples"]]
        self.assertEqual(ts, sorted(ts, reverse=True))
        # 最晚 10 条落在窗口最后约 3 个毫秒（每毫秒 4 网关）
        self.assertGreaterEqual(ts[0], p["to"] - 2)


class DifferentialQueryTests(unittest.TestCase):
    """随机 MVCC 操作序列下，新查询路径必须等于暴力参考实现。"""

    def test_random_queries_match_brute_force(self):
        rng = random.Random(20261212)
        tmp = Path(tempfile.mkdtemp(prefix="ts-diff-test-"))
        eng = Engine.open(tmp / "data")
        try:
            metrics = ["m.a", "m.b"]
            label_sets = [{"gw": "g1"}, {"gw": "g2"}, {"gw": "g1", "env": "p"}]
            ts_pool = [100, 200, 300, 500, 1000, 1001, 1500, 2000, 2001, 3000]
            snap_seqs = []
            for _ in range(90):
                kind = rng.choices(["write", "tomb", "snap"], weights=[7, 2, 1])[0]
                if kind == "write":
                    try:
                        eng.write_samples([{
                            "metric": rng.choice(metrics),
                            "labels": rng.choice(label_sets),
                            "ts": rng.choice(ts_pool),
                            "value": round(rng.uniform(0, 100), 2)}])
                    except Exception:
                        pass
                elif kind == "tomb":
                    body = {"metric": rng.choice([None] + metrics)}
                    if rng.random() < 0.5:
                        body["matchers"] = [{"key": "gw",
                                             "op": rng.choice(["=", "!="]),
                                             "value": rng.choice(["g1", "g2", "x"])}]
                    else:
                        body["labels"] = {"gw": rng.choice(["g1", "g2"])}
                    f = rng.choice([None, 100, 200, 500, 1000, 1500])
                    t = rng.choice([None, 300, 1000, 2000, 3000])
                    if f is not None and t is not None and f > t:
                        f, t = t, f
                    body["from"], body["to"] = f, t
                    eng.write_tombstone(body)
                else:
                    snap_seqs.append(eng.create_snapshot()["seq"])

            for qi in range(250):
                use_snap = snap_seqs and rng.random() < 0.5
                if use_snap:
                    boundary = rng.choice(snap_seqs)
                    sid = next(s.id for s in eng.snapshots.values()
                               if s.seq == boundary)
                else:
                    boundary = None
                    sid = None
                metric = rng.choice([None] + metrics)
                matchers = []
                if rng.random() < 0.6:
                    matchers = [Matcher("gw", rng.choice(["=", "!="]),
                                        rng.choice(["g1", "g2", "g3"]))]
                f = rng.choice([None, 0, 100, 150, 200, 250, 500, 999, 1000, 1500])
                t = rng.choice([None, 200, 300, 500, 1000, 1001, 2000, 2001, 3000, 9999])
                if f is not None and t is not None and f > t:
                    f, t = t, f
                order = rng.choice(["asc", "desc"])
                limit = rng.choice([None, 1, 2, 5, 10, 100])

                body = {"order": order, "limit": limit}
                if metric is not None:
                    body["metric"] = metric
                if matchers:
                    body["matchers"] = [m.to_dict() for m in matchers]
                if f is not None:
                    body["from"] = f
                if t is not None:
                    body["to"] = t
                if sid:
                    body["snapshot_id"] = sid
                got = eng.query(body)

                exp_samples, exp_stats = _brute_force(
                    eng, metric, matchers, f, t, boundary, order, limit)
                got_keys = [(s["ts"], s["metric"],
                             canonical_labels_json(s["labels"]),
                             s["value"], s["seq"], s["series_id"])
                            for s in got["samples"]]
                exp_keys = [(s["ts"], s["metric"],
                             canonical_labels_json(s["labels"]),
                             s["value"], s["seq"], s["series_id"])
                            for s in exp_samples]
                self.assertEqual(got_keys, exp_keys, f"q{qi} body={body}")
                got_stats = {s["series_id"]: (s["visible_samples"],
                                              s["first_ts"], s["last_ts"])
                             for s in got["series"]}
                self.assertEqual(got_stats, exp_stats, f"stats q{qi} body={body}")
        finally:
            eng.close()
            shutil.rmtree(tmp, ignore_errors=True)


def _brute_force(eng: Engine, metric, matchers, f, t, boundary, order, limit):
    """旧语义的直接参考实现。"""
    samples = []
    stats = {}
    for uid, sr in eng.series.items():
        if metric is not None and sr.metric != metric:
            continue
        if not all(m.matches(sr.labels) for m in matchers):
            continue
        count = 0
        first_ts = None
        last_ts = None
        for ts in sorted(eng.points.get(uid, {}).keys()):
            if f is not None and ts < f:
                continue
            if t is not None and ts > t:
                continue
            vis = None
            for p in sorted(eng.points[uid][ts], key=lambda x: x.seq, reverse=True):
                if boundary is not None and p.seq > boundary:
                    continue
                masked = False
                for tb in eng.tombs:
                    if boundary is not None and tb.seq > boundary:
                        continue
                    if p.seq >= tb.seq:
                        continue
                    if tb.hits(sr.metric, sr.labels, ts):
                        masked = True
                        break
                if not masked:
                    vis = p
                    break
            if vis is None:
                continue
            count += 1
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)
            samples.append({"metric": sr.metric, "labels": dict(sr.labels),
                            "series_id": uid.hex(), "ts": ts,
                            "value": vis.value, "seq": vis.seq})
        if count:
            stats[uid.hex()] = (count, first_ts, last_ts)
    samples.sort(key=lambda s: (s["ts"], s["metric"],
                               canonical_labels_json(s["labels"])),
                 reverse=(order == "desc"))
    if limit is not None:
        samples = samples[:limit]
    return samples, stats


class ConcurrentDeleteRewriteQueryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-conc-limit-")
        self.engine = Engine.open(Path(self.tmp) / "data")
        # 4 网关 × 120 点打底
        for gi, g in enumerate(GATEWAYS):
            self.engine.write_samples([
                {"metric": METRIC, "labels": {"gateway": g},
                 "ts": BASE_TS + i, "value": float(gi * 100 + i)}
                for i in range(120)])

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_concurrent_interval_delete_rewrite_and_limit_queries(self):
        errors = []
        stop = threading.Event()

        write_conflicts = []

        def deleter():
            try:
                for k in range(60):
                    g = GATEWAYS[k % 4]
                    lo = 10 + (k % 20)
                    hi = lo + 5
                    self.engine.write_tombstone({
                        "metric": METRIC,
                        "matchers": [{"key": "gateway", "op": "=", "value": g}],
                        "from": BASE_TS + lo, "to": BASE_TS + hi})
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        def rewriter():
            try:
                for k in range(60):
                    g = GATEWAYS[k % 4]
                    ts = BASE_TS + 10 + (k % 20) + (k % 6)
                    try:
                        self.engine.write_samples([{
                            "metric": METRIC, "labels": {"gateway": g},
                            "ts": ts, "value": 9000.0 + k}])
                    except Exception as e:  # noqa: BLE001
                        # 并发补写与区间删除/彼此撞车时 409 是设计内的拒收路径
                        if getattr(e, "status", None) == 409:
                            write_conflicts.append(e)
                        else:
                            errors.append(e)
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        def reader():
            try:
                while not stop.is_set():
                    order = "asc" if (time.time_ns() % 2) == 0 else "desc"
                    q = self.engine.query({
                        "metric": METRIC,
                        "from": BASE_TS, "to": BASE_TS + 119,
                        "order": order, "limit": LIMIT})
                    if q["count"] > LIMIT:
                        errors.append(AssertionError("limit 未生效"))
                    keys = [(s["ts"], s["metric"],
                             canonical_labels_json(s["labels"]))
                            for s in q["samples"]]
                    if keys != sorted(keys, reverse=(order == "desc")):
                        errors.append(AssertionError("并发下全局顺序错乱"))
                    # series 统计内部自洽：首末时间应来自所查闭区间
                    for s in q["series"]:
                        if s["visible_samples"] < 1:
                            errors.append(AssertionError("存活序列计数为 0"))
                        if not (s["first_ts"] <= s["last_ts"]):
                            errors.append(AssertionError("series 首末时间颠倒"))
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=deleter), threading.Thread(target=rewriter)]
        threads += [threading.Thread(target=reader) for _ in range(4)]
        for t in threads[:2]:
            t.start()
        readers = threads[2:]
        for t in readers:
            t.start()
        for t in threads[:2]:
            t.join(timeout=60)
        stop.set()
        for t in readers:
            t.join(timeout=60)
        self.assertEqual(errors, [], errors[:5])

        # 结束后全量查询仍有序、可查
        q = self.engine.query({"metric": METRIC, "from": BASE_TS,
                               "to": BASE_TS + 119, "limit": 10000})
        ts = [s["ts"] for s in q["samples"]]
        self.assertEqual(ts, sorted(ts))


if __name__ == "__main__":
    unittest.main(verbosity=2)
