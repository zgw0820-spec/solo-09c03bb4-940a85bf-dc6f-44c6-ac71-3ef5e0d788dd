"""异常盘面恢复。

职责:
1. 扫描 ``wal/wal.log`` 的帧流，在首个坏帧/半写帧处定位截断偏移并截断；
2. 清理压实临时段、半写 meta 等残件；
3. 按事务号重组交错写入，只接受带 COMMIT 的事务；
4. 识别乱序提交（文件内 commit seq 非单调），重放时由 Engine 按 seq 排序；
5. 扫描 segments 下的不可变段与检查点；
6. 写出 ``meta/recovery-report.json``，重复执行结果一致。

恢复过程不做业务冲突校验——盘面上已提交的历史是权威事实。
"""
from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import codec as C
from .codec import (
    F_ABORT, F_BEGIN, F_COMMIT, F_CP_BEGIN, F_CP_END, F_CP_POINT, F_CP_SERIES,
    F_CP_TOMB, F_SAMPLE, F_TOMBSTONE, FrameHit, scan_file,
)

TEMP_SUFFIXES = (".tmp", ".part")
TEMP_PREFIXES = ("tmp-", "compact-tmp-")


@dataclass
class Layout:
    root: Path
    lock_path: Path
    meta_dir: Path
    state_path: Path
    report_path: Path
    wal_dir: Path
    wal_path: Path
    segments_dir: Path
    tmp_segments_dir: Path
    snapshots_dir: Path

    @classmethod
    def for_root(cls, root: str | os.PathLike) -> "Layout":
        r = Path(root)
        return cls(
            root=r,
            lock_path=r / "lock",
            meta_dir=r / "meta",
            state_path=r / "meta" / "state.json",
            report_path=r / "meta" / "recovery-report.json",
            wal_dir=r / "wal",
            wal_path=r / "wal" / "wal.log",
            segments_dir=r / "segments",
            tmp_segments_dir=r / "segments" / "tmp",
            snapshots_dir=r / "snapshots",
        )

    def ensure_dirs(self) -> None:
        for p in (self.root, self.meta_dir, self.wal_dir,
                  self.segments_dir, self.tmp_segments_dir, self.snapshots_dir):
            p.mkdir(parents=True, exist_ok=True)


def atomic_write_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    data = json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=False).encode("utf-8")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _fsync_dir(d: Path) -> None:
    try:
        fd = os.open(str(d), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class DiskLock:
    """对数据目录加排他文件锁，避免两个进程同时恢复/服务同一盘面。"""

    def __init__(self, layout: Layout):
        self.layout = layout
        self._fh = None

    def acquire(self, blocking: bool = True):
        self.layout.root.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.layout.lock_path, "a+")
        import fcntl
        flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
        try:
            fcntl.flock(self._fh.fileno(), flags)
        except BlockingIOError:
            self._fh.close()
            self._fh = None
            raise RuntimeError(f"数据目录已被其他进程锁定: {self.layout.root}")
        self._fh.seek(0)
        self._fh.truncate()
        self._fh.write(f"{os.getpid()}\n")
        self._fh.flush()
        return self

    def release(self) -> None:
        if self._fh is not None:
            try:
                import fcntl
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            finally:
                self._fh.close()
                self._fh = None

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *exc):
        self.release()


def is_temp_residual(path: Path) -> bool:
    name = path.name
    if name.endswith(TEMP_SUFFIXES):
        return True
    return any(name.startswith(pref) for pref in TEMP_PREFIXES)


def clean_residuals(layout: Layout) -> list[str]:
    """删除压实临时段与半写 meta/WAL 临时文件，返回被清相对路径列表。"""
    removed: list[str] = []
    scan_roots = [layout.segments_dir, layout.wal_dir, layout.meta_dir]
    for base in scan_roots:
        if not base.exists():
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            dp = Path(dirpath)
            # segments/tmp 整个目录是压实暂存区：其中所有文件都可清
            in_tmp_area = layout.tmp_segments_dir in dp.parents or dp == layout.tmp_segments_dir
            for name in filenames:
                p = dp / name
                if in_tmp_area or is_temp_residual(p):
                    rel = p.relative_to(layout.root)
                    try:
                        p.unlink()
                        removed.append(str(rel))
                    except FileNotFoundError:
                        pass
    # 清理空的临时目录（保留 segments/tmp 本身以便运行时写入）
    try:
        if layout.tmp_segments_dir.exists():
            for child in sorted(layout.tmp_segments_dir.rglob("*"), reverse=True):
                if child.is_dir():
                    try:
                        child.rmdir()
                    except OSError:
                        pass
    except OSError:
        pass
    return sorted(removed)


@dataclass
class TxnInfo:
    tx_id: int
    source: str
    records: list[dict] = field(default_factory=list)
    committed: bool = False
    aborted: bool = False
    seq: int | None = None
    kind: int | None = None
    commit_offset: int | None = None

    @property
    def n_samples(self) -> int:
        return sum(1 for r in self.records if r.get("_kind") == "sample")

    @property
    def n_tombstones(self) -> int:
        return sum(1 for r in self.records if r.get("_kind") == "tombstone")


@dataclass
class CheckpointInfo:
    path: str
    seq: int
    created_ms: int
    series: list[dict]
    points: list[dict]
    tombs: list[dict]
    complete: bool


def _assemble(frames: list[FrameHit], source: str) -> tuple[dict[int, TxnInfo], list[dict], CheckpointInfo | None, list[dict]]:
    txns: dict[int, TxnInfo] = {}
    cp_series: list[dict] = []
    cp_points: list[dict] = []
    cp_tombs: list[dict] = []
    cp_begin: dict | None = None
    cp_end_seq: int | None = None
    decode_errors: list[dict] = []

    def tx(tx_id: int) -> TxnInfo:
        if tx_id not in txns:
            txns[tx_id] = TxnInfo(tx_id=tx_id, source=source)
        return txns[tx_id]

    for fr in frames:
        t, p = fr.ftype, fr.payload
        try:
            if t == F_BEGIN:
                tx(C.BinReader(p).u64())
            elif t == F_ABORT:
                info = tx(C.BinReader(p).u64())
                info.aborted = True
            elif t == F_COMMIT:
                tx_id, seq, kind = C.parse_commit(p)
                info = tx(tx_id)
                info.committed = True
                info.seq = seq
                info.kind = kind
                info.commit_offset = fr.offset
            elif t == F_SAMPLE:
                rec = C.parse_sample(p)
                rec["_kind"] = "sample"
                tx(rec["tx_id"]).records.append(rec)
            elif t == F_TOMBSTONE:
                rec = C.parse_tombstone(p, with_tx=True)
                rec["_kind"] = "tombstone"
                tx(rec["tx_id"]).records.append(rec)
            elif t == F_CP_BEGIN:
                r = C.BinReader(p)
                cp_begin = {"seq": r.u64(), "created_ms": r.u64()}
            elif t == F_CP_SERIES:
                r = C.BinReader(p)
                uid = r.blob()
                metric = r.s()
                labels_json = r.s()
                cp_series.append({"uid": uid, "metric": metric,
                                  "labels_json": labels_json})
            elif t == F_CP_POINT:
                r = C.BinReader(p)
                uid = r.blob()
                ts = r.i64()
                value = r.f64()
                seq = r.u64()
                cp_points.append({"uid": uid, "ts": ts, "value": value, "seq": seq})
            elif t == F_CP_TOMB:
                r = C.BinReader(p)
                seq = r.u64()
                spec = _parse_tomb_body(p[r.pos:])
                cp_tombs.append({"seq": seq, "spec": spec})
            elif t == F_CP_END:
                r = C.BinReader(p)
                cp_end_seq = r.u64()
                r.u64()  # record count
        except Exception as e:  # 单帧解码失败不应拖垮恢复
            decode_errors.append({"offset": fr.offset, "type": t, "error": repr(e)})

    cp = None
    if cp_begin is not None:
        seq = cp_end_seq if cp_end_seq is not None else cp_begin["seq"]
        cp = CheckpointInfo(
            path=source, seq=seq, created_ms=cp_begin["created_ms"],
            series=cp_series, points=cp_points, tombs=cp_tombs,
            complete=cp_end_seq is not None,
        )
    return txns, decode_errors, cp, []


def _parse_tomb_body(body: bytes) -> dict:
    r = C.BinReader(body)
    has_metric = r.u8()
    metric = r.s() if has_metric else None
    n = r.u16()
    matchers = []
    for _ in range(n):
        key = r.s()
        op_code = r.u8()
        value = r.s()
        matchers.append({"key": key,
                         "op": "!=" if op_code == C.OP_NE else "=",
                         "value": value})
    flags = r.u8()
    t_from = r.i64() if flags & C.BOUND_FROM else None
    t_to = r.i64() if flags & C.BOUND_TO else None
    return {"metric": metric, "matchers": matchers, "from": t_from, "to": t_to}


def _commit_order_anomalies(frames: list[FrameHit], source: str) -> list[dict]:
    anomalies = []
    max_seq = None
    for fr in frames:
        if fr.ftype != F_COMMIT:
            continue
        tx_id, seq, _kind = C.parse_commit(fr.payload)
        if max_seq is not None and seq < max_seq:
            anomalies.append({"source": source, "offset": fr.offset,
                              "tx_id": tx_id, "seq": seq,
                              "previous_max_seq": max_seq})
        max_seq = seq if max_seq is None else max(max_seq, seq)
    return anomalies


def repair_disk(root: str | os.PathLike, *, write_report: bool = True) -> dict:
    """执行完整恢复并返回报告 dict（同时把解析结果挂在 report['_bundle']）。"""
    layout = Layout.for_root(root)
    layout.ensure_dirs()
    started = time.time()

    # 1) 清残件（先清，避免把临时段当数据段扫描）
    removed = clean_residuals(layout)

    # 2) 扫描并必要时截断 WAL
    wal_info: dict = {"present": layout.wal_path.exists(),
                      "path": "wal/wal.log"}
    wal_frames: list[FrameHit] = []
    wal_txns: dict[int, TxnInfo] = {}
    wal_anomalies: list[dict] = []
    wal_decode_errors: list[dict] = []
    if layout.wal_path.exists():
        size_before = layout.wal_path.stat().st_size
        scan = scan_file(str(layout.wal_path))
        wal_frames = scan.frames
        wal_info.update({
            "size_before": size_before,
            "frame_count": len(scan.frames),
            "truncate_offset": scan.problem_offset,
            "reason": scan.reason,
            "truncated": not scan.clean,
        })
        if not scan.clean:
            # problem_offset 即良好前缀长度：把半写/坏尾截掉
            with open(layout.wal_path, "r+b") as f:
                f.truncate(scan.problem_offset)
                f.flush()
                os.fsync(f.fileno())
            _fsync_dir(layout.wal_dir)
            wal_info["bytes_removed"] = size_before - scan.problem_offset
        else:
            wal_info["bytes_removed"] = 0
        wal_txns, wal_decode_errors, _cp, _ = _assemble(scan.frames, "wal/wal.log")
        wal_anomalies = _commit_order_anomalies(scan.frames, "wal/wal.log")

    # 3) 扫描 segments 顶层不可变段（检查点 / 轮转的事务段）
    segment_reports = []
    all_txns: dict[int, TxnInfo] = dict(wal_txns)
    all_anomalies = list(wal_anomalies)
    all_decode_errors = list(wal_decode_errors)
    checkpoints: list[CheckpointInfo] = []
    if layout.segments_dir.exists():
        for seg_path in sorted(layout.segments_dir.glob("*.dat")):
            if not seg_path.is_file():
                continue
            rel = str(seg_path.relative_to(layout.root))
            try:
                scan = scan_file(str(seg_path))
            except OSError as e:
                segment_reports.append({"path": rel, "error": repr(e)})
                continue
            seg_report = {"path": rel, "size": seg_path.stat().st_size,
                          "frames": len(scan.frames), "reason": scan.reason}
            if not scan.clean:
                seg_report["problem_offset"] = scan.problem_offset
            segment_reports.append(seg_report)
            txns, derrs, cp, _ = _assemble(scan.frames, rel)
            for tid, info in txns.items():
                # 同一 tx 不应跨文件；若出现则合并记录
                if tid in all_txns:
                    old = all_txns[tid]
                    old.records.extend(info.records)
                    old.committed = old.committed or info.committed
                    old.aborted = old.aborted or info.aborted
                    if info.seq is not None:
                        old.seq = info.seq
                        old.kind = info.kind
                        old.commit_offset = info.commit_offset
                else:
                    all_txns[tid] = info
            all_decode_errors.extend(derrs)
            all_anomalies.extend(_commit_order_anomalies(scan.frames, rel))
            if cp is not None:
                checkpoints.append(cp)

    # 4) 汇总事务
    committed = []
    discarded = []
    for tid, info in sorted(all_txns.items()):
        base = {"tx_id": tid, "source": info.source,
                "sample_records": info.n_samples,
                "tombstone_records": info.n_tombstones}
        if info.committed:
            committed.append({**base, "seq": info.seq, "kind": info.kind,
                              "commit_offset": info.commit_offset})
        else:
            reason = "aborted" if info.aborted else "missing_commit"
            discarded.append({**base, "reason": reason})

    committed.sort(key=lambda x: (x["seq"] is None, x["seq"] or 0))
    max_seq = max((c["seq"] or 0) for c in committed) if committed else 0
    max_tx = max(all_txns.keys(), default=0)

    best_cp = None
    if checkpoints:
        complete = [c for c in checkpoints if c.complete]
        pool = complete or checkpoints
        best_cp = max(pool, key=lambda c: (c.seq, c.created_ms))

    retained_samples = sum(c["sample_records"] for c in committed)
    retained_tombs = sum(c["tombstone_records"] for c in committed)
    if best_cp is not None:
        retained_samples += len(best_cp.points)
        retained_tombs += len(best_cp.tombs)

    report = {
        "schema_version": 1,
        "recovered_at_ms": int(time.time() * 1000),
        "duration_ms": int((time.time() - started) * 1000),
        "root": str(layout.root),
        "wal": wal_info,
        "removed_residuals": removed,
        "segments_scanned": segment_reports,
        "checkpoint": ({"path": best_cp.path, "seq": best_cp.seq,
                        "complete": best_cp.complete,
                        "series": len(best_cp.series),
                        "points": len(best_cp.points),
                        "tombstones": len(best_cp.tombs)}
                       if best_cp is not None else None),
        "transactions": {
            "seen": len(all_txns),
            "committed": len(committed),
            "discarded": len(discarded),
            "out_of_order_commits": all_anomalies,
        },
        "committed_transactions": committed,
        "discarded_transactions": discarded,
        "decode_errors": all_decode_errors,
        "retained": {
            "sample_records": retained_samples,
            "tombstone_records": retained_tombs,
            "max_seq": max_seq,
            "max_tx_id": max_tx,
        },
    }
    # 附带解析束，供 Engine 直接装载（不写入 JSON）
    report["_bundle"] = {
        "txns": list(all_txns.values()),
        "checkpoint": best_cp,
    }
    if write_report:
        persist_report(layout, report)
    return report


def persist_report(layout: Layout, report: dict) -> None:
    public = {k: v for k, v in report.items() if not k.startswith("_")}
    atomic_write_json(layout.report_path, public)


def load_last_report(root: str | os.PathLike) -> dict | None:
    p = Layout.for_root(root).report_path
    if not p.exists():
        return None
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)
