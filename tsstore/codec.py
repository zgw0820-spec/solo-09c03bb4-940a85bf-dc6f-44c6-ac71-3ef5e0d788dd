"""二进制帧编解码。

磁盘上的 WAL / 不可变段 / 压实检查点都使用同一套帧:

    MAGIC(4) = b"TS1F"
    LEN(4, BE u32) = 1(类型) + len(payload)
    TYPE(1)
    PAYLOAD(LEN-1)
    CRC32(4, BE) = crc32(TYPE + PAYLOAD)

帧自描述、带 CRC，扫描器可在首个坏帧处定位截断偏移。
"""
from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

MAGIC = b"TS1F"
MAX_FRAME_BODY = 64 * 1024 * 1024  # 单帧上限 64MiB，防止畸形长度耗尽内存

# 事务日志帧
F_BEGIN = 0x01
F_SAMPLE = 0x02
F_TOMBSTONE = 0x03
F_COMMIT = 0x04
F_ABORT = 0x05

# 压实检查点帧
F_CP_BEGIN = 0x10
F_CP_SERIES = 0x11
F_CP_POINT = 0x12
F_CP_TOMB = 0x13
F_CP_END = 0x14

KIND_WRITE = 1
KIND_TOMBSTONE = 2

OP_EQ = 1
OP_NE = 2

BOUND_FROM = 0x01
BOUND_TO = 0x02


class CodecError(ValueError):
    pass


class BinWriter:
    def __init__(self) -> None:
        self.b = bytearray()

    def u8(self, x: int) -> "BinWriter":
        self.b.append(int(x) & 0xFF)
        return self

    def u16(self, x: int) -> "BinWriter":
        self.b += struct.pack(">H", int(x) & 0xFFFF)
        return self

    def u32(self, x: int) -> "BinWriter":
        self.b += struct.pack(">I", int(x) & 0xFFFFFFFF)
        return self

    def u64(self, x: int) -> "BinWriter":
        self.b += struct.pack(">Q", int(x) & 0xFFFFFFFFFFFFFFFF)
        return self

    def i64(self, x: int) -> "BinWriter":
        self.b += struct.pack(">q", int(x))
        return self

    def f64(self, x: float) -> "BinWriter":
        self.b += struct.pack(">d", float(x))
        return self

    def raw(self, data: bytes) -> "BinWriter":
        self.b += bytes(data)
        return self

    def blob(self, data: bytes) -> "BinWriter":
        self.u32(len(data))
        self.b += bytes(data)
        return self

    def s(self, text: str) -> "BinWriter":
        data = str(text).encode("utf-8")
        if len(data) > 0xFFFF:
            raise CodecError("string too long for u16 length")
        self.u16(len(data))
        self.b += data
        return self

    def bytes(self) -> bytes:
        return bytes(self.b)


class BinReader:
    def __init__(self, data: bytes, pos: int = 0):
        self.data = data
        self.pos = pos

    def remaining(self) -> int:
        return len(self.data) - self.pos

    def need(self, n: int) -> None:
        if self.pos + n > len(self.data):
            raise CodecError(f"need {n} bytes at {self.pos}, remaining {self.remaining()}")

    def u8(self) -> int:
        self.need(1)
        v = self.data[self.pos]
        self.pos += 1
        return v

    def u16(self) -> int:
        self.need(2)
        v = struct.unpack_from(">H", self.data, self.pos)[0]
        self.pos += 2
        return v

    def u32(self) -> int:
        self.need(4)
        v = struct.unpack_from(">I", self.data, self.pos)[0]
        self.pos += 4
        return v

    def u64(self) -> int:
        self.need(8)
        v = struct.unpack_from(">Q", self.data, self.pos)[0]
        self.pos += 8
        return v

    def i64(self) -> int:
        self.need(8)
        v = struct.unpack_from(">q", self.data, self.pos)[0]
        self.pos += 8
        return v

    def f64(self) -> float:
        self.need(8)
        v = struct.unpack_from(">d", self.data, self.pos)[0]
        self.pos += 8
        return v

    def raw(self, n: int) -> bytes:
        self.need(n)
        v = self.data[self.pos:self.pos + n]
        self.pos += n
        return v

    def blob(self) -> bytes:
        n = self.u32()
        return self.raw(n)

    def s(self) -> str:
        n = self.u16()
        return self.raw(n).decode("utf-8")


def encode_frame(ftype: int, payload: bytes = b"") -> bytes:
    body = bytes([ftype]) + payload
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return MAGIC + struct.pack(">I", len(body)) + body + struct.pack(">I", crc)


@dataclass
class FrameHit:
    offset: int       # 帧在文件中的起始偏移
    end: int          # 帧结束偏移（下一帧起点）
    ftype: int
    payload: bytes


@dataclass
class ScanResult:
    frames: list[FrameHit]
    problem_offset: int          # 首个结构/CRC 问题帧的起始偏移；干净时等于文件长度
    reason: str | None           # None 表示完整扫描
    size: int

    @property
    def clean(self) -> bool:
        return self.reason is None


def scan_bytes(data: bytes) -> ScanResult:
    """扫描整段字节，返回所有完整且 CRC 正确的帧与首个坏点偏移。"""
    frames: list[FrameHit] = []
    off = 0
    n = len(data)
    while off < n:
        header_start = off
        if n - off < 8:
            return ScanResult(frames, header_start, "short_header", n)
        if data[off:off + 4] != MAGIC:
            return ScanResult(frames, header_start, "bad_magic", n)
        body_len = struct.unpack_from(">I", data, off + 4)[0]
        if body_len < 1 or body_len > MAX_FRAME_BODY:
            return ScanResult(frames, header_start, "bad_length", n)
        frame_total = 8 + body_len + 4
        if n - off < frame_total:
            return ScanResult(frames, header_start, "truncated_frame", n)
        body = data[off + 8:off + 8 + body_len]
        (crc_stored,) = struct.unpack_from(">I", data, off + 8 + body_len)
        crc_calc = zlib.crc32(body) & 0xFFFFFFFF
        if crc_stored != crc_calc:
            return ScanResult(frames, header_start, "crc_mismatch", n)
        ftype = body[0]
        payload = body[1:]
        frames.append(FrameHit(offset=off, end=off + frame_total,
                               ftype=ftype, payload=payload))
        off += frame_total
    return ScanResult(frames, off, None, n)


def scan_file(path: str) -> ScanResult:
    with open(path, "rb") as f:
        return scan_bytes(f.read())


# ---- 业务记录载荷 -------------------------------------------------------

def begin_payload(tx_id: int) -> bytes:
    return BinWriter().u64(tx_id).bytes()


def abort_payload(tx_id: int) -> bytes:
    return BinWriter().u64(tx_id).bytes()


def commit_payload(tx_id: int, seq: int, kind: int) -> bytes:
    return BinWriter().u64(tx_id).u64(seq).u8(kind).bytes()


def parse_commit(payload: bytes) -> tuple[int, int, int]:
    r = BinReader(payload)
    return r.u64(), r.u64(), r.u8()


def sample_payload(tx_id: int, uid: bytes, ts_ms: int, value: float,
                   metric: str, labels_json: str) -> bytes:
    return (BinWriter()
            .u64(tx_id)
            .blob(uid)
            .i64(ts_ms)
            .f64(value)
            .s(metric)
            .s(labels_json)
            .bytes())


def parse_sample(payload: bytes) -> dict:
    r = BinReader(payload)
    tx_id = r.u64()
    uid = r.blob()
    ts = r.i64()
    value = r.f64()
    metric = r.s()
    labels_json = r.s()
    return {"tx_id": tx_id, "uid": uid, "ts": ts, "value": value,
            "metric": metric, "labels_json": labels_json}


def tomb_body(spec: dict) -> bytes:
    """墓碑主体（不含 tx_id），spec: metric/matchers/from/to。"""
    w = BinWriter()
    metric = spec.get("metric")
    if metric:
        w.u8(1).s(str(metric))
    else:
        w.u8(0)
    matchers = spec.get("matchers") or []
    w.u16(len(matchers))
    for m in matchers:
        op = m.get("op", "=")
        op_code = OP_NE if op in ("!=", "ne", "!") else OP_EQ
        w.s(str(m["key"])).u8(op_code).s(str(m["value"]))
    flags = 0
    if spec.get("from") is not None:
        flags |= BOUND_FROM
    if spec.get("to") is not None:
        flags |= BOUND_TO
    w.u8(flags)
    if flags & BOUND_FROM:
        w.i64(int(spec["from"]))
    if flags & BOUND_TO:
        w.i64(int(spec["to"]))
    return w.bytes()


def tombstone_payload(tx_id: int, spec: dict) -> bytes:
    return BinWriter().u64(tx_id).raw(tomb_body(spec)).bytes()


def parse_tombstone(payload: bytes, with_tx: bool = True) -> dict:
    r = BinReader(payload)
    tx_id = r.u64() if with_tx else None
    has_metric = r.u8()
    metric = r.s() if has_metric else None
    n = r.u16()
    matchers = []
    for _ in range(n):
        key = r.s()
        op_code = r.u8()
        value = r.s()
        matchers.append({"key": key,
                         "op": "!=" if op_code == OP_NE else "=",
                         "value": value})
    flags = r.u8()
    t_from = r.i64() if flags & BOUND_FROM else None
    t_to = r.i64() if flags & BOUND_TO else None
    return {"tx_id": tx_id, "metric": metric, "matchers": matchers,
            "from": t_from, "to": t_to}


def cp_begin_payload(seq: int, created_ms: int) -> bytes:
    return BinWriter().u64(seq).u64(created_ms).bytes()


def cp_series_payload(uid: bytes, metric: str, labels_json: str) -> bytes:
    return BinWriter().blob(uid).s(metric).s(labels_json).bytes()


def cp_point_payload(uid: bytes, ts_ms: int, value: float, seq: int) -> bytes:
    return BinWriter().blob(uid).i64(ts_ms).f64(value).u64(seq).bytes()


def cp_tomb_payload(seq: int, spec: dict) -> bytes:
    return BinWriter().u64(seq).raw(tomb_body(spec)).bytes()


def cp_end_payload(seq: int, record_count: int) -> bytes:
    return BinWriter().u64(seq).u64(record_count).bytes()
