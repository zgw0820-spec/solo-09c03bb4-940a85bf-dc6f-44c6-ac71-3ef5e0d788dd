"""时序存储引擎：归一身份、原子批写、序号墓碑、只读快照、压实与恢复装载。

可见性模型（MVCC + 序号守卫）
----------------------------
* 每个被接受的写批/墓碑事务获得全局单调递增 ``seq``；被整批拒收的冲突
  不分配 seq、不写 WAL，因此序号不上升。
* 同一 ``(series_uid, ts_ms)`` 保留全部版本 ``PointVersion(seq)``。
* 墓碑 ``T(seq=t)`` 只屏蔽满足标签/闭区间且 ``point.seq < t`` 的点；
  ``seq >= t`` 的点（例如墓碑之后同毫秒补写的新值）不受影响。
* 快照固定边界 ``snapshot.seq``：查询只看 ``seq <= s`` 的点与墓碑，
  所以墓碑之后才打开... 更准确地说，创建于墓碑之前的旧快照永远读原值。
* 压实写出检查点时，只有当墓碑 ``t <= 最早在用快照 seq`` 才物理丢弃其
  屏蔽的旧版本并剔除空序列；旧段仅在没有快照 pin（硬链接/清单）时删除，
  关闭快照并再次压实后才真正删掉退位段。
"""
from __future__ import annotations

import json
import os
import shutil
import threading
import time
import uuid
from bisect import bisect_left, bisect_right, insort
from dataclasses import dataclass
from heapq import heappop, heappush
from pathlib import Path

from . import codec as C
from .errors import BadRequest, ConflictError, NotFound
from .model import (
    Matcher, canonical_labels_json, matchers_from_request, metric_from_request,
    normalize_labels, normalize_metric, normalize_range, normalize_value,
    point_matches, series_uid, ts_in_closed_range, uid_hex,
)
from .recovery import DiskLock, Layout, atomic_write_json, repair_disk


@dataclass
class PointVersion:
    uid: bytes
    ts: int
    value: float
    seq: int
    tx_id: int


@dataclass
class TombRecord:
    seq: int
    tx_id: int
    metric: str | None
    matchers: list[Matcher]
    t_from: int | None
    t_to: int | None

    def spec(self) -> dict:
        return {
            "metric": self.metric,
            "matchers": [m.to_dict() for m in self.matchers],
            "from": self.t_from,
            "to": self.t_to,
        }

    def hits(self, metric: str, labels: dict[str, str], ts: int) -> bool:
        if self.metric is not None and metric != self.metric:
            return False
        for m in self.matchers:
            if not m.matches(labels):
                return False
        return ts_in_closed_range(ts, self.t_from, self.t_to)


@dataclass
class SeriesRecord:
    uid: bytes
    metric: str
    labels: dict[str, str]


@dataclass
class Snapshot:
    id: str
    seq: int
    created_ms: int
    dir: Path
    pin_dir: Path
    files: list[str]
    name: str | None = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "seq": self.seq,
            "created_at_ms": self.created_ms,
            "pinned_files": list(self.files),
            "pin_file_count": len(self.files),
        }


class _QueryStream:
    """一次查询中某条匹配序列在闭区间内的升序时间轴切片 + 归并游标。"""

    __slots__ = ("rank", "sr", "uid", "ts_list", "lo", "hi", "pos")

    def __init__(self, *, rank: int, sr: SeriesRecord, ts_list: list[int],
                 lo: int, hi: int):
        self.rank = rank
        self.sr = sr
        self.uid = sr.uid
        self.ts_list = ts_list
        self.lo = lo
        self.hi = hi
        self.pos = lo


class Engine:
    def __init__(self, root: str | os.PathLike):
        self.layout = Layout.for_root(root)
        self.layout.ensure_dirs()
        self._mu = threading.RLock()
        self._compact_lock = threading.Lock()
        self._lock: DiskLock | None = None

        self.series: dict[bytes, SeriesRecord] = {}
        self.key_index: dict[tuple[str, tuple[tuple[str, str], ...]], bytes] = {}
        self.points: dict[bytes, dict[int, list[PointVersion]]] = {}
        # 查询索引：每个序列按毫秒升序的去重时间戳（与 points[uid] 的键一致），
        # 以及“身份命中该序列”的墓碑（按 seq 升序）。所有索引只在 _mu 内维护。
        self.ts_sorted: dict[bytes, list[int]] = {}
        self.tomb_by_series: dict[bytes, list[TombRecord]] = {}
        # boundary_seq -> {uid: 可见性位掩码}：位 j 对应 ts_sorted[uid][j]
        # 在该边界视图下是否可见。紧凑 bigint（5 万位≈6.7KiB/序列），
        # 区间计数/首末用位运算在 C 层完成，避免 limit 查询仍全量 Python 扫描。
        self._view_masks: dict[int, dict[bytes, int]] = {}
        self.tombs: list[TombRecord] = []
        self.snapshots: dict[str, Snapshot] = {}

        self.next_seq = 1
        self.next_tx = 1
        self.file_gen = 0
        self.recovery_report: dict | None = None
        self._closed = False

    # ------------------------------------------------------------------ open
    @classmethod
    def open(cls, root: str | os.PathLike) -> "Engine":
        eng = cls(root)
        eng._lock = DiskLock(eng.layout).acquire(blocking=True)
        try:
            report = repair_disk(root)
        except Exception:
            eng._lock.release()
            eng._lock = None
            raise
        eng.recovery_report = {k: v for k, v in report.items() if not k.startswith("_")}
        bundle = report["_bundle"]

        state = eng._read_state_json()
        eng.file_gen = int(state.get("file_gen", 0) or 0)
        eng.file_gen = max(eng.file_gen, eng._max_file_gen_on_disk())

        # 1) 最新完整检查点作为基底（可能已按压实闸门裁剪）
        base_seq = 0
        cp = bundle.get("checkpoint")
        if cp is not None and getattr(cp, "complete", False):
            eng._load_checkpoint(cp)
            base_seq = cp.seq

        # 2) 重放 WAL/段中 seq 晚于检查点的已提交事务；按 seq 排序以纠正乱序提交
        txns = [t for t in bundle["txns"]
                if t.committed and t.seq is not None and t.seq > base_seq]
        txns.sort(key=lambda t: t.seq)
        max_seq = base_seq
        max_tx = max((t.tx_id for t in bundle["txns"]), default=0)
        for tx in txns:
            max_seq = max(max_seq, tx.seq)
            for rec in tx.records:
                if rec.get("_kind") == "sample":
                    eng._apply_sample(rec["metric"], json.loads(rec["labels_json"]),
                                      rec["ts"], rec["value"], tx.seq, tx.tx_id)
                elif rec.get("_kind") == "tombstone":
                    eng._apply_tomb_spec(rec, tx.seq, tx.tx_id)

        eng.tombs.sort(key=lambda t: t.seq)
        eng.next_seq = max_seq + 1
        eng.next_tx = max(max_tx + 1, 1)
        eng._persist_state()

        # 3) 恢复持久化的只读快照（清单 + pin 硬链接）
        eng._load_snapshot_manifests()
        # 4) 依据装载完成的状态重建查询索引（排序时间轴 / 按序列归组墓碑）
        eng._rebuild_query_indexes_locked()
        return eng

    def close(self) -> None:
        with self._mu:
            if self._closed:
                return
            self._closed = True
        if self._lock is not None:
            self._lock.release()
            self._lock = None

    def __enter__(self) -> "Engine":
        return self

    def __exit__(self, *exc):
        self.close()

    def _read_state_json(self) -> dict:
        try:
            with open(self.layout.state_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    def _persist_state(self) -> None:
        atomic_write_json(self.layout.state_path, {
            "schema_version": 1,
            "next_seq": self.next_seq,
            "next_tx_id": self.next_tx,
            "file_gen": self.file_gen,
        })

    def _max_file_gen_on_disk(self) -> int:
        mx = 0
        if not self.layout.segments_dir.exists():
            return 0
        for p in self.layout.segments_dir.glob("*.dat"):
            stem = p.name.split("-", 1)
            if p.name.startswith(("seg-", "cp-")) and len(stem) == 2:
                num = stem[1].split("-", 1)[0]
                if num.isdigit():
                    mx = max(mx, int(num))
        return mx

    def _next_file_gen(self) -> int:
        self.file_gen += 1
        return self.file_gen

    def _load_checkpoint(self, cp) -> None:
        for sr in cp.series:
            labels = normalize_labels(json.loads(sr["labels_json"]))
            uid = series_uid(sr["metric"], labels)  # 以归一身份为准
            rec = SeriesRecord(uid=uid, metric=sr["metric"], labels=labels)
            self.series[uid] = rec
            self.key_index[(sr["metric"], tuple(sorted(labels.items())))] = uid
        for p in cp.points:
            uid = p["uid"]
            # 检查点 UID 与重算不一致时以身份重算结果兜底（通常一致）
            sr = self.series.get(uid)
            if sr is None:
                continue
            self.points.setdefault(uid, {}).setdefault(p["ts"], []).append(
                PointVersion(uid=uid, ts=p["ts"], value=float(p["value"]),
                             seq=p["seq"], tx_id=0))
        for t in cp.tombs:
            spec = t["spec"]
            matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                        for m in spec.get("matchers", [])]
            self.tombs.append(TombRecord(
                seq=t["seq"], tx_id=0, metric=spec.get("metric"),
                matchers=matchers, t_from=spec.get("from"), t_to=spec.get("to")))

    def _load_snapshot_manifests(self) -> None:
        if not self.layout.snapshots_dir.exists():
            return
        for mf in sorted(self.layout.snapshots_dir.glob("*/snapshot.json")):
            try:
                data = json.loads(mf.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            sid = data["id"]
            sdir = mf.parent
            self.snapshots[sid] = Snapshot(
                id=sid, seq=int(data["seq"]), created_ms=int(data.get("created_ms", 0)),
                dir=sdir, pin_dir=sdir / "pin", files=list(data.get("files", [])),
                name=data.get("name"),
            )

    # ------------------------------------------------------------- state ops
    def _register_series_locked(self, metric: str, labels: dict[str, str]) -> bytes:
        key = (metric, tuple(sorted(labels.items())))
        uid = self.key_index.get(key)
        if uid is None:
            uid = series_uid(metric, labels)
            self.key_index[key] = uid
            self.series[uid] = SeriesRecord(uid=uid, metric=metric, labels=dict(labels))
            self.points.setdefault(uid, {})
            self.ts_sorted[uid] = []
            # 晚到的序列也要能看到此前已写入、身份命中它的墓碑
            self.tomb_by_series[uid] = [
                t for t in self.tombs
                if point_matches(metric, labels, t.spec())
            ]
            self._invalidate_view_masks_locked()
        return uid

    def _invalidate_view_masks_locked(self) -> None:
        """时间轴插入新毫秒/新序列会改变位掩码与时间轴下标的对齐，
        旧边界掩码全部失效（下次查询按当前时间轴惰性重建）。"""
        if self._view_masks:
            self._view_masks.clear()

    def _append_version_locked(self, uid: bytes, ts: int, pv: PointVersion) -> None:
        """追加一个版本并维护按 ts 升序的时间轴索引；版本按 seq 升序排列。"""
        by_ts = self.points.setdefault(uid, {})
        versions = by_ts.get(ts)
        if versions is None:
            by_ts[ts] = [pv]
            ts_list = self.ts_sorted.get(uid)
            if ts_list is None:
                self.ts_sorted[uid] = [ts]
            else:
                insort(ts_list, ts)
            # 新毫秒槽位改变时间轴下标布局：缓存的位置掩码必须作废
            self._invalidate_view_masks_locked()
        else:
            # 正常路径 seq 单调递增；线性插入保证恢复/乱序装载后版本仍按 seq 有序
            if versions and pv.seq < versions[-1].seq:
                pos = 0
                while pos < len(versions) and versions[pos].seq <= pv.seq:
                    pos += 1
                versions.insert(pos, pv)
            else:
                versions.append(pv)

    def _index_tomb_locked(self, rec: TombRecord) -> None:
        """新墓碑归组到所有身份命中的已注册序列（调用时 self.tombs 已含 rec）。"""
        spec = rec.spec()
        for uid, sr in self.series.items():
            if point_matches(sr.metric, sr.labels, spec):
                self.tomb_by_series.setdefault(uid, []).append(rec)

    def _rebuild_query_indexes_locked(self) -> None:
        """从 points/tombs 全量重建查询索引（打开盘面/恢复后调用一次）。"""
        self.ts_sorted = {}
        for uid, by_ts in self.points.items():
            self.ts_sorted[uid] = sorted(by_ts.keys())
            for versions in by_ts.values():
                if len(versions) > 1:
                    versions.sort(key=lambda p: p.seq)
        self.tomb_by_series = {uid: [] for uid in self.series}
        for t in self.tombs:  # open 中已按 seq 排序
            spec = t.spec()
            for uid, sr in self.series.items():
                if point_matches(sr.metric, sr.labels, spec):
                    self.tomb_by_series.setdefault(uid, []).append(t)

    def _head_seq_locked(self) -> int:
        return self.next_seq - 1

    def _visible_point_locked(self, uid: bytes, ts: int,
                              boundary: int | None) -> PointVersion | None:
        """返回某 (序列,毫秒) 在边界视图下当前可见的最新版本。

        等价于旧的“新版本优先 + 逐墓碑序号守卫”判定，但利用时间轴/按序列
        墓碑索引把每次裁决降到 O(命中墓碑数)，且不做任何排序/字典分配。

        关键归约：对同一槽位，版本与命中墓碑按全局 seq 交错后，边界 b 下
        可见 iff seq<=b 的最后一个影响事件是“样本版本”。因此只需取
        seq<=b 的最高版本 p，再检查是否存在 ``p.seq < t.seq <= b`` 且
        时间闭区间命中的墓碑；若存在则所有更旧版本也被同一墓碑屏蔽。
        """
        versions = self.points.get(uid, {}).get(ts)
        if not versions:
            return None
        p: PointVersion | None = None
        if boundary is None:
            p = versions[-1]
        else:
            for cand in reversed(versions):
                if cand.seq <= boundary:
                    p = cand
                    break
        if p is None:
            return None
        tombs = self.tomb_by_series.get(uid)
        if tombs is None:
            # 不变量兜底：索引缺失时走全局墓碑完整判定
            sr = self.series.get(uid)
            metric = sr.metric if sr else None
            labels = sr.labels if sr else {}
            for t in self.tombs:
                if boundary is not None and t.seq > boundary:
                    continue
                if p.seq >= t.seq:
                    continue
                if t.hits(metric or "", labels, ts):
                    return None
            return p
        for t in tombs:  # 按 seq 升序
            if boundary is not None and t.seq > boundary:
                break
            if t.seq <= p.seq:
                continue  # 序号守卫：墓碑只屏蔽更早序号的命中点
            if ts_in_closed_range(ts, t.t_from, t.t_to):
                return None
        return p

    # ------------------------------------------------- boundary view bitmasks
    def _view_masks_for_locked(self, boundary: int) -> dict[bytes, int]:
        """返回（必要时构建并缓存）某边界 seq 下各序列的可见性位掩码。

        掩码是不可变边界视图的纯函数：同一 ``boundary`` 的结果永远一致，
        因此快照边界在创建时预建后，后续所有查询共享；进程重启后缓存为空，
        查询时按磁盘装载的版本链惰性重建（语义不变）。
        """
        masks = self._view_masks.get(boundary)
        if masks is None:
            masks = self._build_view_masks_locked(boundary)
            self._view_masks[boundary] = masks
        return masks

    def _build_view_masks_locked(self, boundary: int) -> dict[bytes, int]:
        """构建边界掩码。

        沿时间轴升序做墓碑闭区间扫描：把每个在 ``boundary`` 内的本序列墓碑
        按 from 激活、按 to 过期，用最大堆维护当前覆盖该毫秒的最大墓碑 seq；
        槽位可见 iff 存在 ``seq<=boundary`` 的版本 p 且
        ``p.seq >= max(覆盖墓碑 seq)``（与 ``_visible_point_locked`` 同归约）。
        复杂度 O(n + t log t)，t 为命中本序列的墓碑数。
        """
        neg_inf = -(1 << 63)
        pos_inf = (1 << 63) - 1
        masks: dict[bytes, int] = {}
        for uid, sr in self.series.items():
            ts_list = self.ts_sorted.get(uid)
            if ts_list is None:  # 不变量兜底
                ts_list = sorted(self.points.get(uid, {}).keys())
            n = len(ts_list)
            if n == 0:
                masks[uid] = 0
                continue
            tombs = [t for t in self.tomb_by_series.get(uid, ())
                     if t.seq <= boundary]
            starts = sorted(
                tombs,
                key=lambda t: neg_inf if t.t_from is None else t.t_from)
            heap: list[tuple[int, int, int]] = []
            sp = 0
            buf = bytearray((n + 7) >> 3)
            by_ts = self.points.get(uid, {})
            for j, ts in enumerate(ts_list):
                while sp < len(starts):
                    t = starts[sp]
                    if t.t_from is not None and t.t_from > ts:
                        break
                    heappush(heap, (-t.seq,
                                    t.t_to if t.t_to is not None else pos_inf,
                                    sp))
                    sp += 1
                while heap and heap[0][1] < ts:  # 闭区间：to 仍命中 to 本身
                    heappop(heap)
                max_tomb_seq = -heap[0][0] if heap else None
                pseq: int | None = None
                versions = by_ts.get(ts)
                if versions:
                    for cand in reversed(versions):
                        if cand.seq <= boundary:
                            pseq = cand.seq
                            break
                if pseq is not None and (
                        max_tomb_seq is None or pseq >= max_tomb_seq):
                    buf[j >> 3] |= 1 << (j & 7)
            masks[uid] = int.from_bytes(buf, "little")
        return masks

    @staticmethod
    def _mask_range_stats(mask: int, lo: int, hi: int,
                          ts_list: list[int]) -> tuple[int, int | None, int | None]:
        """位掩码上的闭索引区间 [lo,hi) 统计：可见点数 / 首个 ts / 末个 ts。"""
        width = hi - lo
        if width <= 0:
            return 0, None, None
        seg = (mask >> lo) & ((1 << width) - 1)
        count = seg.bit_count()
        if count == 0:
            return 0, None, None
        first_rel = (seg & -seg).bit_length() - 1
        last_rel = seg.bit_length() - 1
        return count, ts_list[lo + first_rel], ts_list[lo + last_rel]

    @staticmethod
    def _mask_bit(mask: int, pos: int) -> bool:
        return ((mask >> pos) & 1) != 0

    def _append_wal(self, blob: bytes) -> None:
        self.layout.wal_dir.mkdir(parents=True, exist_ok=True)
        with open(self.layout.wal_path, "ab") as f:
            f.write(blob)
            f.flush()
            os.fsync(f.fileno())

    # --------------------------------------------------------------- writes
    def parse_sample_input(self, raw: dict) -> dict:
        if not isinstance(raw, dict):
            raise BadRequest("每个样本必须是对象")
        metric = normalize_metric(raw.get("metric"))
        labels = normalize_labels(raw.get("labels"))
        ts = self._parse_ts_required(raw.get("ts"), raw.get("timestamp"))
        value = normalize_value(raw.get("value"))
        return {"metric": metric, "labels": labels, "ts": ts, "value": value}

    @staticmethod
    def _parse_ts_required(v, alt=None) -> int:
        if v is None:
            v = alt
        if v is None:
            raise BadRequest("样本缺少 ts（毫秒时间戳）")
        if isinstance(v, bool):
            raise BadRequest("ts 必须是毫秒整数")
        if isinstance(v, int):
            return v
        if isinstance(v, float) and v.is_integer():
            return int(v)
        s = str(v).strip()
        try:
            return int(s)
        except ValueError:
            try:
                return int(float(s))
            except ValueError:
                raise BadRequest(f"ts 必须是毫秒整数，收到 {v!r}")

    def write_samples(self, raw_samples: list) -> dict:
        if not isinstance(raw_samples, list) or not raw_samples:
            raise BadRequest("samples 必须是非空数组")
        parsed = [self.parse_sample_input(s) for s in raw_samples]

        with self._mu:
            # 批内同键去重/自相矛盾检查（不产生任何副作用）
            unique: dict[tuple[bytes, int], dict] = {}
            batch_dupes = 0
            for s in parsed:
                uid = series_uid(s["metric"], s["labels"])
                key = (uid, s["ts"])
                if key in unique:
                    prev = unique[key]
                    if prev["value"] != s["value"]:
                        raise ConflictError(
                            f"同一批内 {s['metric']} {s['labels']}@{s['ts']} 出现不同值",
                            details={"conflicts": [{
                                "metric": s["metric"], "labels": s["labels"],
                                "ts": s["ts"], "incoming": s["value"],
                                "existing_in_batch": prev["value"]}],
                                "seq_bumped": False},
                        )
                    batch_dupes += 1
                    continue
                s["uid"] = uid
                unique[key] = s

            # 与“当前可见值”裁决：异值整批拒收，不分配 seq
            conflicts: list[dict] = []
            new_records: list[dict] = []
            idempotent_dupes = 0
            for s in unique.values():
                vis = self._visible_point_locked(s["uid"], s["ts"], None)
                if vis is not None:
                    if vis.value == s["value"]:
                        idempotent_dupes += 1
                        continue
                    sr = self.series.get(s["uid"])
                    conflicts.append({
                        "metric": s["metric"],
                        "labels": s["labels"],
                        "ts": s["ts"],
                        "current_value": vis.value,
                        "current_seq": vis.seq,
                        "incoming_value": s["value"],
                    })
                    continue
                new_records.append(s)

            if conflicts:
                raise ConflictError(
                    f"同序列同毫秒存在与当前可见值不同的样本（{len(conflicts)} 处冲突），"
                    "整批拒收且未分配序号",
                    details={"conflicts": conflicts, "seq_bumped": False,
                             "note": "若旧值已被序号墓碑屏蔽，同毫秒补写新值不受此限"},
                )

            total_dupes = batch_dupes + idempotent_dupes
            if not new_records:
                return {"ok": True, "accepted": 0, "duplicates": len(parsed),
                        "batch_duplicates": batch_dupes,
                        "idempotent_duplicates": idempotent_dupes,
                        "idempotent": True, "tx_id": None, "seq": None,
                        "head_seq": self._head_seq_locked()}

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id))]
            for s in new_records:
                frames.append(C.encode_frame(
                    C.F_SAMPLE,
                    C.sample_payload(tx_id, s["uid"], s["ts"], s["value"],
                                      s["metric"], canonical_labels_json(s["labels"]))))
            frames.append(C.encode_frame(C.F_COMMIT,
                                          C.commit_payload(tx_id, seq, C.KIND_WRITE)))
            # 先落 WAL（提交点），再改内存
            self._append_wal(b"".join(frames))

            for s in new_records:
                uid = self._register_series_locked(s["metric"], s["labels"])
                self._append_version_locked(uid, s["ts"], PointVersion(
                    uid=uid, ts=s["ts"], value=s["value"], seq=seq, tx_id=tx_id))
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()
            return {"ok": True, "accepted": len(new_records),
                    "duplicates": total_dupes,
                    "batch_duplicates": batch_dupes,
                    "idempotent_duplicates": idempotent_dupes,
                    "idempotent": False, "tx_id": tx_id, "seq": seq,
                    "head_seq": self._head_seq_locked()}

    def write_tombstone(self, body: dict) -> dict:
        if not isinstance(body, dict):
            raise BadRequest("墓碑请求必须是对象")
        metric = metric_from_request(body)
        matchers = matchers_from_request(body)
        t_from, t_to = normalize_range(body)
        spec = {"metric": metric,
                "matchers": [m.to_dict() for m in matchers],
                "from": t_from, "to": t_to}

        with self._mu:
            # 命中统计（提交前的可见性）
            matched_versions = 0
            visible_hidden = 0
            for uid, sr in self.series.items():
                if not point_matches(sr.metric, sr.labels, spec):
                    continue
                for ts, vers in self.points.get(uid, {}).items():
                    if not ts_in_closed_range(ts, t_from, t_to):
                        continue
                    for p in vers:
                        matched_versions += 1
                    vis = self._visible_point_locked(uid, ts, None)
                    if vis is not None and vis.seq < self.next_seq:
                        visible_hidden += 1

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id)),
                      C.encode_frame(C.F_TOMBSTONE, C.tombstone_payload(tx_id, spec)),
                      C.encode_frame(C.F_COMMIT,
                                     C.commit_payload(tx_id, seq, C.KIND_TOMBSTONE))]
            self._append_wal(b"".join(frames))

            rec = TombRecord(seq=seq, tx_id=tx_id, metric=metric,
                              matchers=matchers, t_from=t_from, t_to=t_to)
            self.tombs.append(rec)
            self._index_tomb_locked(rec)
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()
            return {"ok": True,
                    "tombstone": {"id": f"T{seq}", "seq": seq, "tx_id": tx_id,
                                  "metric": metric,
                                  "matchers": [m.to_dict() for m in matchers],
                                  "from": t_from, "to": t_to,
                                  "closed_interval": True},
                    "matched_versions": matched_versions,
                    "visible_hidden": visible_hidden,
                    "head_seq": self._head_seq_locked()}

    def _apply_sample(self, metric: str, labels: dict, ts: int, value: float,
                      seq: int, tx_id: int) -> None:
        metric = normalize_metric(metric)
        labels = normalize_labels(labels)
        uid = self._register_series_locked(metric, labels)
        self._append_version_locked(uid, ts, PointVersion(
            uid=uid, ts=ts, value=float(value), seq=seq, tx_id=tx_id))

    def _apply_tomb_spec(self, rec: dict, seq: int, tx_id: int) -> None:
        matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                    for m in rec.get("matchers", [])]
        tomb = TombRecord(
            seq=seq, tx_id=tx_id, metric=rec.get("metric"),
            matchers=matchers, t_from=rec.get("from"), t_to=rec.get("to"))
        self.tombs.append(tomb)
        self._index_tomb_locked(tomb)

    # ---------------------------------------------------------------- query
    def query(self, body: dict) -> dict:
        metric = metric_from_request(body)
        matchers = matchers_from_request(body)
        t_from, t_to = normalize_range(body)
        snap_id = body.get("snapshot_id") or body.get("snapshot")
        order = str(body.get("order", "asc")).lower()
        if order not in ("asc", "desc"):
            raise BadRequest("order 仅支持 asc / desc")
        limit = body.get("limit")
        if limit is not None:
            try:
                limit = int(limit)
                if limit <= 0:
                    raise ValueError
            except (TypeError, ValueError):
                raise BadRequest("limit 必须是正整数")

        with self._mu:
            boundary = None
            snap_info = None
            if snap_id:
                snap = self.snapshots.get(str(snap_id))
                if snap is None:
                    raise NotFound(f"快照不存在或已关闭: {snap_id}")
                boundary = snap.seq
                snap_info = snap.to_dict()
            head_seq = self._head_seq_locked()
            eff_boundary = boundary if boundary is not None else head_seq
            view_masks = self._view_masks_for_locked(eff_boundary)

            # 候选序列按全局次序键 (metric, 归一标签 canonical JSON) 升序排列；
            # rank 即同一毫秒跨网关/序列的并列次序，与旧全量排序的 sort_key 一致。
            candidates: list[tuple[tuple[str, str], SeriesRecord]] = []
            for sr in self.series.values():
                if metric is not None and sr.metric != metric:
                    continue
                if not all(m.matches(sr.labels) for m in matchers):
                    continue
                tie = (sr.metric, canonical_labels_json(sr.labels))
                candidates.append((tie, sr))
            candidates.sort(key=lambda c: c[0])

            streams: list[_QueryStream] = []
            for rank, (_tie, sr) in enumerate(candidates):
                ts_list = self.ts_sorted.get(sr.uid)
                if ts_list is None:  # 不变量兜底
                    ts_list = sorted(self.points.get(sr.uid, {}).keys())
                lo = bisect_left(ts_list, t_from) if t_from is not None else 0
                hi = bisect_right(ts_list, t_to) if t_to is not None else len(ts_list)
                if lo < hi:
                    streams.append(_QueryStream(rank=rank, sr=sr, ts_list=ts_list,
                                                lo=lo, hi=hi))

            # ---- series 聚合：同一 boundary 的位掩码上做区间位统计，
            #      只返回整个闭区间内各存活序列的点数与首末时间。 ----
            series_out: list[dict] = []
            for st in streams:
                count, first_ts, last_ts = self._mask_range_stats(
                    view_masks.get(st.uid, 0), st.lo, st.hi, st.ts_list)
                if count > 0:
                    sr = st.sr
                    series_out.append({
                        "series_id": uid_hex(sr.uid),
                        "metric": sr.metric,
                        "labels": dict(sr.labels),
                        "visible_samples": count,
                        "first_ts": first_ts,
                        "last_ts": last_ts,
                    })
            series_out.sort(key=lambda s: (s["metric"],
                                           canonical_labels_json(s["labels"])))

            # ---- 明细：按 (ts, rank) 的 k 路归并直接取前 limit 条，
            #      可见性由同一 boundary 掩码判定，不再物化/排序整个区间。 ----
            samples = self._merge_top_samples_locked(
                streams, view_masks, eff_boundary, order, limit)

            return {
                "ok": True,
                "head_seq": head_seq,
                "snapshot": snap_info,
                "boundary_seq": eff_boundary,
                "range": {"from": t_from, "to": t_to, "closed": True},
                "count": len(samples),
                "samples": samples,
                "series": series_out,
                "alive_series": len(series_out),
            }

    def _merge_top_samples_locked(self, streams: list["_QueryStream"],
                                  view_masks: dict[bytes, int],
                                  boundary: int, order: str,
                                  limit: int | None) -> list[dict]:
        """跨序列按全局键归并取前 N 条可见样本（asc/desc）。

        每路是一条按毫秒升序的时间轴切片；堆顶即全局下一条候选。
        可见性以边界位掩码 O(1) 判定，被墓碑/边界隐藏的槽位直接跳过，
        输出严格按原全局顺序 ``(ts, metric, canonical_labels)``（desc 逆序）。
        """
        if not streams:
            return []
        desc = order == "desc"
        step = -1 if desc else 1
        heap: list[tuple[tuple[int, int], int]] = []
        for sid, st in enumerate(streams):
            st.pos = st.hi - 1 if desc else st.lo
            ts = st.ts_list[st.pos]
            key = (-ts, -st.rank) if desc else (ts, st.rank)
            heappush(heap, (key, sid))

        out: list[dict] = []
        while heap:
            _key, sid = heappop(heap)
            st = streams[sid]
            pos = st.pos
            ts = st.ts_list[pos]
            st.pos += step
            mask = view_masks.get(st.uid, 0)
            if self._mask_bit(mask, pos):
                p = self._visible_point_locked(st.uid, ts, boundary)
                if p is not None:
                    sr = st.sr
                    out.append({
                        "metric": sr.metric,
                        "labels": dict(sr.labels),
                        "series_id": uid_hex(sr.uid),
                        "ts": ts,
                        "value": p.value,
                        "seq": p.seq,
                    })
                    if limit is not None and len(out) >= limit:
                        break
            if st.lo <= st.pos < st.hi:
                nts = st.ts_list[st.pos]
                nkey = (-nts, -st.rank) if desc else (nts, st.rank)
                heappush(heap, (nkey, sid))
        return out

    def list_series(self, body: dict | None = None) -> dict:
        body = body or {}
        body.setdefault("order", "asc")
        body["_samples_only"] = False
        return self.query(body)

    # ------------------------------------------------------------ snapshots
    def create_snapshot(self, name: str | None = None) -> dict:
        snap_id = "snap-" + uuid.uuid4().hex[:12]
        with self._mu:
            seq = self._head_seq_locked()
            rotated = self._rotate_wal_locked()
            files = sorted(p.name for p in self.layout.segments_dir.glob("*.dat")
                           if p.is_file())
            snap_dir = self.layout.snapshots_dir / snap_id
            pin_dir = snap_dir / "pin"
            pin_dir.mkdir(parents=True, exist_ok=True)
            pinned: list[str] = []
            for fname in files:
                src = self.layout.segments_dir / fname
                dst = pin_dir / fname
                if not dst.exists():
                    try:
                        os.link(src, dst)  # 同盘硬链接：建快照只占目录项/inode 引用
                    except OSError:
                        # 跨设备等极端情况下退化为复制（本布局同 root，不会发生）
                        shutil.copy2(src, dst)
                pinned.append(fname)
            created_ms = int(time.time() * 1000)
            manifest = {"id": snap_id, "name": name, "seq": seq,
                        "created_ms": created_ms, "files": pinned,
                        "rotated_wal_segment": rotated}
            atomic_write_json(snap_dir / "snapshot.json", manifest)
            snap = Snapshot(id=snap_id, seq=seq, created_ms=created_ms,
                             dir=snap_dir, pin_dir=pin_dir, files=pinned, name=name)
            self.snapshots[snap_id] = snap
            # 预建该边界的可见性位掩码：之后对该快照的 limit 查询走 O(C 位运算)
            # 聚合与 O(limit) 归并；全部快照掩码仅约数 MiB 内。
            self._view_masks_for_locked(seq)
            return snap.to_dict()

    def list_snapshots(self) -> list[dict]:
        with self._mu:
            return [s.to_dict() for s in sorted(
                self.snapshots.values(), key=lambda s: s.created_ms)]

    def get_snapshot(self, snap_id: str) -> dict:
        with self._mu:
            snap = self.snapshots.get(snap_id)
            if snap is None:
                raise NotFound(f"快照不存在或已关闭: {snap_id}")
            return snap.to_dict()

    def close_snapshot(self, snap_id: str) -> dict:
        with self._mu:
            snap = self.snapshots.pop(snap_id, None)
            if snap is None:
                raise NotFound(f"快照不存在或已关闭: {snap_id}")
            self._view_masks.pop(snap.seq, None)
            shutil.rmtree(snap.dir, ignore_errors=True)
            return {"ok": True, "closed": snap_id, "seq": snap.seq}

    def _rotate_wal_locked(self) -> str | None:
        """把活动 WAL 原子改名为不可变段（移动而非复制），并新建空 WAL。"""
        wal = self.layout.wal_path
        if not wal.exists() or wal.stat().st_size == 0:
            return None
        gen = self._next_file_gen()
        name = f"seg-{gen:06d}-{uuid.uuid4().hex[:8]}.dat"
        dst = self.layout.segments_dir / name
        self.layout.segments_dir.mkdir(parents=True, exist_ok=True)
        os.replace(wal, dst)
        self._fsync_dir(self.layout.wal_dir)
        self._fsync_dir(self.layout.segments_dir)
        with open(wal, "wb"):
            pass
        self._persist_state()
        return name

    @staticmethod
    def _fsync_dir(d: Path) -> None:
        try:
            fd = os.open(str(d), os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    # ----------------------------------------------------------- compaction
    def compact(self, *, prune: bool = True) -> dict:
        """刷盘压实：生成新检查点（临时段→原子改名），按闸门物理清旧点，
        并删除无快照 pin 的退位段。文件 IO 不持有状态锁，不挡并发读写。"""
        with self._compact_lock:
            with self._mu:
                base_seq = self._head_seq_locked()
                oldest_snap_seq = min((s.seq for s in self.snapshots.values()),
                                      default=None)
                pinned_registry = {f for s in self.snapshots.values()
                                   for f in s.files}
                series_out, points_out, tombs_out, stats = \
                    self._build_checkpoint_state_locked(prune, oldest_snap_seq)
                gen = self._next_file_gen()
                cp_name = f"cp-{gen:06d}-{uuid.uuid4().hex[:8]}.dat"
                tmp_name = f"compact-{uuid.uuid4().hex[:12]}.dat.tmp"
                tmp_path = self.layout.tmp_segments_dir / tmp_name
                final_path = self.layout.segments_dir / cp_name
                created_ms = int(time.time() * 1000)

            # 锁外做文件 IO：并发写/读继续进行
            self._write_checkpoint(tmp_path, final_path, base_seq, created_ms,
                                   series_out, points_out, tombs_out)

            with self._mu:
                head_now = self._head_seq_locked()
                pinned_disk = self._disk_pinned_names_locked()
                pinned = pinned_registry | pinned_disk
                deleted: list[str] = []
                kept_pinned: list[str] = []
                for p in sorted(self.layout.segments_dir.glob("*.dat")):
                    if p.name == cp_name:
                        continue
                    if p.name in pinned:
                        kept_pinned.append(p.name)
                        continue
                    try:
                        p.unlink()
                        deleted.append(p.name)
                    except FileNotFoundError:
                        pass
                wal_truncated = False
                if head_now == base_seq:
                    wal = self.layout.wal_path
                    if wal.exists() and wal.stat().st_size > 0:
                        with open(wal, "r+b") as f:
                            f.truncate(0)
                            f.flush()
                            os.fsync(f.fileno())
                        wal_truncated = True
                self._persist_state()
                self._fsync_dir(self.layout.segments_dir)

            return {
                "ok": True,
                "checkpoint": cp_name,
                "seq": base_seq,
                "prune_enabled": prune,
                "oldest_snapshot_seq": oldest_snap_seq,
                "pruned_versions": stats["pruned_versions"],
                "removed_empty_series": stats["removed_series"],
                "checkpoint_series": len(series_out),
                "checkpoint_points": len(points_out),
                "checkpoint_tombstones": len(tombs_out),
                "deleted_segments": deleted,
                "kept_pinned_segments": kept_pinned,
                "wal_truncated": wal_truncated,
                "concurrent_commit_during_compaction": head_now > base_seq,
            }

    def _build_checkpoint_state_locked(self, prune: bool, oldest_snap_seq: int | None):
        """按压实闸门决定哪些旧版本可物理丢弃。"""
        safe_tombs = []
        for t in self.tombs:
            if not prune:
                continue
            # 墓碑不晚于最早在用快照 => 所有在用快照的边界都包含该墓碑
            if oldest_snap_seq is None or t.seq <= oldest_snap_seq:
                safe_tombs.append(t)

        retained_points: list[PointVersion] = []
        pruned = 0
        for uid, sr in self.series.items():
            for ts, vers in self.points.get(uid, {}).items():
                for p in vers:
                    drop = False
                    for t in safe_tombs:
                        if p.seq < t.seq and t.hits(sr.metric, sr.labels, ts):
                            drop = True
                            break
                    if drop:
                        pruned += 1
                    else:
                        retained_points.append(p)
        live_uids = {p.uid for p in retained_points}
        series_out = [sr for uid, sr in self.series.items() if uid in live_uids]
        removed_series = len(self.series) - len(series_out)
        return series_out, retained_points, list(self.tombs), {
            "pruned_versions": pruned, "removed_series": removed_series}

    def _write_checkpoint(self, tmp_path: Path, final_path: Path, seq: int,
                          created_ms: int, series_out, points_out, tombs_out) -> None:
        frames = [C.encode_frame(C.F_CP_BEGIN, C.cp_begin_payload(seq, created_ms))]
        for sr in series_out:
            frames.append(C.encode_frame(
                C.F_CP_SERIES,
                C.cp_series_payload(sr.uid, sr.metric,
                                     canonical_labels_json(sr.labels))))
        for p in points_out:
            frames.append(C.encode_frame(
                C.F_CP_POINT, C.cp_point_payload(p.uid, p.ts, p.value, p.seq)))
        for t in tombs_out:
            frames.append(C.encode_frame(C.F_CP_TOMB, C.cp_tomb_payload(t.seq, t.spec())))
        record_count = len(series_out) + len(points_out) + len(tombs_out)
        frames.append(C.encode_frame(C.F_CP_END, C.cp_end_payload(seq, record_count)))
        tmp_path.parent.mkdir(parents=True, exist_ok=True)
        data = b"".join(frames)
        with open(tmp_path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, final_path)
        self._fsync_dir(final_path.parent)

    def _disk_pinned_names_locked(self) -> set[str]:
        names: set[str] = set()
        if self.layout.snapshots_dir.exists():
            for pin in self.layout.snapshots_dir.glob("*/pin/*"):
                if pin.is_file():
                    names.add(pin.name)
        return names

    def flush(self) -> dict:
        """显式刷盘：把活动 WAL 轮转成不可变段（不做裁剪）。"""
        with self._mu:
            name = self._rotate_wal_locked()
            return {"ok": True, "rotated_segment": name,
                    "head_seq": self._head_seq_locked()}

    # ---------------------------------------------------------------- stats
    def stats(self) -> dict:
        with self._mu:
            def dir_size(p: Path) -> int:
                total = 0
                if not p.exists():
                    return 0
                for f in p.rglob("*"):
                    if f.is_file():
                        try:
                            total += f.stat().st_size
                        except OSError:
                            pass
                return total

            seg_files = sorted(p.name for p in self.layout.segments_dir.glob("*.dat")
                               if p.is_file()) if self.layout.segments_dir.exists() else []
            return {
                "ok": True,
                "root": str(self.layout.root),
                "head_seq": self._head_seq_locked(),
                "next_seq": self.next_seq,
                "series_count": len(self.series),
                "point_versions": sum(len(v) for byts in self.points.values()
                                      for v in byts.values()),
                "tomestones": len(self.tombs),
                "snapshot_count": len(self.snapshots),
                "snapshots": self.list_snapshots(),
                "segment_files": seg_files,
                "wal_bytes": self.layout.wal_path.stat().st_size
                if self.layout.wal_path.exists() else 0,
                "segments_bytes": dir_size(self.layout.segments_dir),
                "snapshots_bytes": dir_size(self.layout.snapshots_dir),
                "recovery_report": self.recovery_report,
            }
