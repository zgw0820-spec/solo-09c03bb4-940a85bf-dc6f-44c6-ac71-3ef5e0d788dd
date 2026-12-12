"""序列身份与标签条件。

序列由 ``(指标名, 去空值归一后的标签集)`` 唯一标识:

* 标签键/值做字符串化与首尾空白裁剪；
* 值为 None / 空串（含纯空白）的标签对直接丢弃；
* 标签按 key 排序后参与身份与 UID 计算，与 JSON 键顺序无关。
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .errors import BadRequest

UID_LEN = 16  # sha1 前 16 字节，足够本地规模且定长


def normalize_label_value(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, bool):
        s = "true" if v else "false"
    elif isinstance(v, float):
        # 指标标签不接受 NaN/Inf；普通浮点保持最短往返表示
        if v != v or v in (float("inf"), float("-inf")):
            raise BadRequest("标签值不能是 NaN/Infinity")
        s = repr(v)
    else:
        s = str(v)
    s = s.strip()
    return s or None


def normalize_labels(labels) -> dict[str, str]:
    """返回去空值、去空白、按 key 排序的普通 dict。"""
    if labels is None:
        return {}
    if not isinstance(labels, dict):
        raise BadRequest("labels 必须是对象 {key: value}")
    out: dict[str, str] = {}
    for raw_key, raw_val in labels.items():
        key = str(raw_key).strip()
        if not key:
            continue
        val = normalize_label_value(raw_val)
        if val is None:
            continue  # 去空值归一
        out[key] = val
    return dict(sorted(out.items()))


def normalize_metric(metric) -> str:
    if metric is None:
        raise BadRequest("缺少 metric（指标名）")
    m = str(metric).strip()
    if not m:
        raise BadRequest("metric 不能为空")
    if len(m) > 512:
        raise BadRequest("metric 过长（>512）")
    return m


def canonical_labels_json(labels: dict[str, str]) -> str:
    return json.dumps(labels, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def series_uid(metric: str, labels: dict[str, str]) -> bytes:
    """由归一身份确定性派生 16 字节 UID。"""
    canon = json.dumps(
        {"m": metric, "l": labels}, ensure_ascii=False,
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha1(canon).digest()[:UID_LEN]


def uid_hex(uid: bytes) -> str:
    return uid.hex()


@dataclass(frozen=True)
class Matcher:
    key: str
    op: str        # "=" 或 "!="
    value: str

    def matches(self, labels: dict[str, str]) -> bool:
        cur = labels.get(self.key)
        if self.op == "!=":
            # 缺失标签等价于空串：!= 选择器命中“不存在或不相等”
            return (cur if cur is not None else "") != self.value
        return cur == self.value

    def to_dict(self) -> dict:
        return {"key": self.key, "op": self.op, "value": self.value}


def normalize_matchers(raw) -> list[Matcher]:
    """把 API 传入的 matchers / labels / labels_ne 统一成 Matcher 列表。"""
    matchers: list[Matcher] = []
    if raw is None:
        return matchers
    if not isinstance(raw, list):
        raise BadRequest("matchers 必须是数组")
    for i, m in enumerate(raw):
        if not isinstance(m, dict):
            raise BadRequest(f"matchers[{i}] 必须是对象")
        key = str(m.get("key", "")).strip()
        if not key:
            raise BadRequest(f"matchers[{i}].key 不能为空")
        op = str(m.get("op", "=")).strip()
        if op in ("==", "eq", "="):
            op = "="
        elif op in ("!=", "ne", "!"):
            op = "!="
        else:
            raise BadRequest(f"不支持的标签操作符: {op!r}（仅支持 = 与 !=）")
        val = normalize_label_value(m.get("value"))
        if val is None:
            # 空值条件没有意义；= 空值等价于标签缺失，!= 空值等价于标签存在
            val = ""
        matchers.append(Matcher(key=key, op=op, value=val))
    return matchers


def matchers_from_request(body: dict) -> list[Matcher]:
    """合并 matchers 数组、labels（全部 =）、labels_ne（全部 !=）。"""
    matchers = normalize_matchers(body.get("matchers"))
    labels = normalize_labels(body.get("labels"))
    for k, v in labels.items():
        matchers.append(Matcher(key=k, op="=", value=v))
    labels_ne = normalize_labels(body.get("labels_ne"))
    for k, v in labels_ne.items():
        matchers.append(Matcher(key=k, op="!=", value=v))
    return matchers


def metric_from_request(body: dict) -> str | None:
    m = body.get("metric")
    if m is None or str(m).strip() == "":
        return None
    return normalize_metric(m)


def normalize_range(body: dict) -> tuple[int | None, int | None]:
    t_from = body.get("from", body.get("start", body.get("from_ms")))
    t_to = body.get("to", body.get("end", body.get("to_ms")))
    f = _norm_ts(t_from, "from")
    t = _norm_ts(t_to, "to")
    if f is not None and t is not None and f > t:
        raise BadRequest(f"区间非法: from({f}) > to({t})；区间为闭区间")
    return f, t


def _norm_ts(v, name: str) -> int | None:
    if v is None:
        return None
    if isinstance(v, bool):
        raise BadRequest(f"{name} 必须是毫秒整数")
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        if v != v or v in (float("inf"), float("-inf")):
            raise BadRequest(f"{name} 必须是有限毫秒整数")
        if float(v).is_integer():
            return int(v)
        raise BadRequest(f"{name} 必须是毫秒整数")
    s = str(v).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        try:
            f = float(s)
            if f.is_integer():
                return int(f)
        except ValueError:
            pass
        raise BadRequest(f"{name} 必须是毫秒整数，收到 {v!r}")


def normalize_value(v) -> float:
    if isinstance(v, bool):
        raise BadRequest("样本 value 必须是数值，不能是布尔")
    if isinstance(v, (int, float)):
        f = float(v)
    elif isinstance(v, str):
        try:
            f = float(v.strip())
        except ValueError:
            raise BadRequest(f"样本 value 不是数值: {v!r}")
    else:
        raise BadRequest(f"样本 value 类型不支持: {type(v).__name__}")
    if f != f or f in (float("inf"), float("-inf")):
        raise BadRequest("样本 value 必须是有限数值")
    return f


def point_matches(metric: str, labels: dict[str, str], spec: dict) -> bool:
    """墓碑/查询条件是否命中某条序列。spec: metric/matchers/from/to。"""
    want_metric = spec.get("metric")
    if want_metric is not None and metric != want_metric:
        return False
    for m in spec.get("matchers", []):
        if isinstance(m, dict):
            m = Matcher(m["key"], m.get("op", "="), str(m["value"]))
        if not m.matches(labels):
            return False
    return True


def ts_in_closed_range(ts: int, t_from: int | None, t_to: int | None) -> bool:
    if t_from is not None and ts < t_from:
        return False
    if t_to is not None and ts > t_to:
        return False
    return True
