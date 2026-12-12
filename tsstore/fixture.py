"""内置、可重复的异常盘面生成器。

生成的 ``--out`` 目录是一份“掉电后”的本地盘面，包含题目要求的四类异常:

* 交错未提交: tx=10/11/21 的记录在 WAL 中交错出现，其中 10/21 没有 COMMIT；
* 乱序提交: WAL 内 COMMIT 的 seq 文件顺序为 1,2,4,3（tx=12 的 seq=3 晚于 tx=11 的 seq=4）；
* WAL 尾截断: 末尾一个 SAMPLE 帧只写了一半（外加垃圾字节），恢复应报截断偏移；
* 压实残件: ``segments/tmp/*.dat.tmp`` 与 ``segments/*.tmp``、``meta/*.tmp``。

同时放入一个合法的已封段 ``segments/seg-000001-fixture.dat``（含 seq=6/7 的
已提交样本与墓碑），用于证明恢复会合并保留段数据。

固定内容 + 固定偏移，因此任何机器上重复生成的盘面语义与字节布局一致。
"""
from __future__ import annotations

import json
import os
from pathlib import Path

from . import codec as C
from .model import canonical_labels_json, normalize_labels, normalize_metric, series_uid

SEED = 20261210


def _sample_frame(tx: int, metric: str, labels: dict, ts: int, value: float) -> bytes:
    m = normalize_metric(metric)
    lab = normalize_labels(labels)
    uid = series_uid(m, lab)
    return C.encode_frame(
        C.F_SAMPLE,
        C.sample_payload(tx, uid, ts, float(value), m, canonical_labels_json(lab)),
    )


def _tomb_frame(tx: int, spec: dict) -> bytes:
    return C.encode_frame(C.F_TOMBSTONE, C.tombstone_payload(tx, spec))


def _begin(tx: int) -> bytes:
    return C.encode_frame(C.F_BEGIN, C.begin_payload(tx))


def _commit(tx: int, seq: int, kind: int = C.KIND_WRITE) -> bytes:
    return C.encode_frame(C.F_COMMIT, C.commit_payload(tx, seq, kind))


def build_fixture(out: str | os.PathLike, *, seed: int = SEED, force: bool = False) -> dict:
    out = Path(out)
    if out.exists() and any(out.iterdir()) and not force:
        raise FileExistsError(f"fixture 目录非空（加 --force 覆盖）: {out}")
    layout_dirs = {
        "wal": out / "wal",
        "segments": out / "segments",
        "tmpseg": out / "segments" / "tmp",
        "meta": out / "meta",
        "snapshots": out / "snapshots",
    }
    for d in layout_dirs.values():
        d.mkdir(parents=True, exist_ok=True)

    wal = bytearray()
    offsets: dict[str, int] = {}

    def emit(b: bytes, tag: str | None = None) -> int:
        off = len(wal)
        wal.extend(b)
        if tag:
            offsets[tag] = off
        return off

    # ---- tx=1 seq=1: 三条已提交样本 -------------------------------------
    emit(_begin(1))
    emit(_sample_frame(1, "cpu.usage", {"host": "h1", "env": "prod"}, 1000, 10.0))
    emit(_sample_frame(1, "cpu.usage", {"host": "h1", "env": "prod"}, 2000, 20.0))
    emit(_sample_frame(1, "cpu.usage", {"host": "h2", "env": "prod"}, 1000, 1.0))
    emit(_commit(1, 1), "commit_tx1")

    # ---- tx=2 seq=2 ------------------------------------------------------
    emit(_begin(2))
    emit(_sample_frame(2, "mem.used", {"host": "h1", "env": "dev"}, 1000, 5.0))
    emit(_sample_frame(2, "cpu.usage", {"host": "h1", "env": "prod"}, 3000, 30.0))
    emit(_commit(2, 2), "commit_tx2")

    # ---- 交错未提交区: tx=10 与 tx=11 的记录穿插 -------------------------
    emit(_begin(10), "begin_tx10")
    emit(_sample_frame(10, "cpu.usage", {"host": "h1", "env": "prod"}, 4000, 999.0),
         "sample_tx10_a")
    emit(_begin(11), "begin_tx11")
    emit(_sample_frame(11, "cpu.usage", {"host": "h2", "env": "prod"}, 2000, 2.0),
         "sample_tx11")
    emit(_sample_frame(10, "mem.used", {"host": "h1", "env": "dev"}, 5000, 888.0),
         "sample_tx10_b")
    # tx=11 先提交，占用 seq=4（文件顺序上早于 seq=3 的墓碑）
    emit(_commit(11, 4), "commit_tx11_seq4")

    # ---- tx=12 seq=3: h1 的 cpu 闭区间 [1000,2000] 墓碑（乱序提交） ------
    tomb_h1_cpu = {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h1"}],
        "from": 1000, "to": 2000,
    }
    emit(_begin(12), "begin_tx12")
    emit(_tomb_frame(12, tomb_h1_cpu), "tomb_tx12")
    emit(_commit(12, 3, C.KIND_TOMBSTONE), "commit_tx12_seq3")

    # ---- tx=13 seq=5: 墓碑后同毫秒补写 h1@1000=11（应可见、不冲突） -----
    emit(_begin(13), "begin_tx13")
    emit(_sample_frame(13, "cpu.usage", {"host": "h1", "env": "prod"}, 1000, 11.0),
         "sample_tx13_rewrite")
    emit(_commit(13, 5), "commit_tx13_seq5")

    # ---- tx=21: 完整但永远不会提交的事务（与尾部分开） --------------------
    emit(_begin(21), "begin_tx21")
    emit(_sample_frame(21, "cpu.usage", {"host": "h2", "env": "prod"}, 9999, 777.0),
         "sample_tx21")

    # ---- WAL 尾截断: tx=20 的 SAMPLE 只写了一半 + 少量垃圾字节 -----------
    emit(_begin(20), "begin_tx20")
    torn_full = _sample_frame(20, "disk.io", {"host": "h1", "dev": "sda"},
                               777, 42.0)
    torn_offset = len(wal)
    partial = torn_full[: max(12, len(torn_full) // 2)]
    wal += partial
    wal += b"\xde\xad\xbe\xef\x00"  # 掉电时的尾部杂散字节

    wal_path = layout_dirs["wal"] / "wal.log"
    with open(wal_path, "wb") as f:
        f.write(bytes(wal))
        f.flush()
        os.fsync(f.fileno())

    # ---- 合法已封段: seq=6 写样本, seq=7 写 dev/mem 墓碑 -----------------
    seg = bytearray()
    seg += _begin(30)
    seg += _sample_frame(30, "net.rx", {"host": "h1", "iface": "eth0"}, 500, 123.45)
    seg += _sample_frame(30, "cpu.usage", {"host": "h2", "env": "prod"}, 4000, 40.0)
    seg += _commit(30, 6)
    seg += _begin(31)
    seg_tomb_dev_mem = {
        "metric": "mem.used",
        "matchers": [{"key": "env", "op": "=", "value": "dev"}],
        "from": 1000, "to": 1000,
    }
    seg += _tomb_frame(31, seg_tomb_dev_mem)
    seg += _commit(31, 7, C.KIND_TOMBSTONE)
    seg_path = layout_dirs["segments"] / "seg-000001-fixture.dat"
    with open(seg_path, "wb") as f:
        f.write(bytes(seg))
        f.flush()
        os.fsync(f.fileno())

    # ---- 压实残件（恢复应清除） ------------------------------------------
    residual1 = layout_dirs["tmpseg"] / "compact-deadbeef.dat.tmp"
    residual1.write_bytes(b"TS1F\x00\x00\x00\x05\x10junk-not-a-real-frame")
    residual2 = layout_dirs["segments"] / "compact-residual-000002.tmp"
    residual2.write_bytes(bytes(range(256)) * 4)
    residual3 = layout_dirs["meta"] / "state.json.tmp"
    residual3.write_text('{"next_seq": 50, "next_tx_id": 999, "half":', encoding="utf-8")

    # ---- 一份与日志不符的陈旧 state（恢复应以日志为准对账） --------------
    (layout_dirs["meta"] / "state.json").write_text(
        json.dumps({"schema_version": 1, "next_seq": 50, "next_tx_id": 999,
                    "compact_gen": 0}),
        encoding="utf-8",
    )

    manifest = {
        "seed": seed,
        "wal": {
            "path": "wal/wal.log",
            "size": len(wal),
            "torn_frame_offset": torn_offset,
            "offsets": offsets,
        },
        "segment": "segments/seg-000001-fixture.dat",
        "residuals": [
            "segments/tmp/compact-deadbeef.dat.tmp",
            "segments/compact-residual-000002.tmp",
            "meta/state.json.tmp",
        ],
        "expected": {
            "committed_tx_ids": [1, 2, 11, 12, 13, 30, 31],
            "discarded_tx_ids": [10, 20, 21],
            "out_of_order": [{"tx_id": 12, "seq": 3, "after_seq": 4}],
            "max_seq": 7,
            "next_seq_after_recovery": 8,
            "visible_samples": [
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 1000, "value": 11.0},
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 3000, "value": 30.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 1000, "value": 1.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 2000, "value": 2.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 4000, "value": 40.0},
                {"metric": "net.rx", "labels": {"host": "h1", "iface": "eth0"},
                 "ts": 500, "value": 123.45},
            ],
            "hidden_after_recovery": [
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 1000, "value": 10.0, "reason": "tombstone seq=3 masks seq=1"},
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 2000, "value": 20.0, "reason": "closed interval includes 2000"},
                {"metric": "mem.used", "labels": {"host": "h1", "env": "dev"},
                 "ts": 1000, "value": 5.0, "reason": "tombstone seq=7 masks seq=2"},
            ],
            "discarded_sample_values": [999.0, 888.0, 777.0, 42.0],
        },
    }
    (out / "FIXTURE.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest
