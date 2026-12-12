"""TSStore 命令行入口。

用法:
  python -m tsstore.cli serve   --data-dir ./data [--host 0.0.0.0] [--port 8080]
  python -m tsstore.cli init    --data-dir ./data
  python -m tsstore.cli fixture --out ./fixture-disk [--force]
  python -m tsstore.cli recover --data-dir ./fixture-disk [--json]
  python -m tsstore.cli state   --data-dir ./data
"""
from __future__ import annotations

import argparse
import json
import os
import sys

from . import __version__
from .engine import Engine
from .fixture import build_fixture
from .recovery import DiskLock, Layout, repair_disk


def _default_data_dir() -> str:
    return os.environ.get("TSSTORE_DATA_DIR", "./data")


def _cmd_serve(args) -> int:
    from .api import serve_forever
    data_dir = args.data_dir or _default_data_dir()
    engine = Engine.open(data_dir)
    rep = engine.recovery_report or {}
    wal = rep.get("wal", {})
    if wal.get("truncated"):
        print(f"[tsstore] 启动恢复: WAL 截断偏移={wal.get('truncate_offset')} "
              f"移除 {wal.get('bytes_removed')} 字节, "
              f"丢弃事务 {len(rep.get('transactions', {}).get('discarded', []))} 个",
              flush=True)
    if rep.get("removed_residuals"):
        print(f"[tsstore] 清理残件 {len(rep['removed_residuals'])} 个: "
              f"{', '.join(rep['removed_residuals'])}", flush=True)
    serve_forever(engine, args.host, args.port, access_log=args.access_log)
    return 0


def _cmd_init(args) -> int:
    layout = Layout.for_root(args.data_dir)
    layout.ensure_dirs()
    print(f"[tsstore] 已初始化盘面目录: {layout.root}")
    print("  wal/wal.log  segments/  segments/tmp/  meta/  snapshots/")
    return 0


def _cmd_fixture(args) -> int:
    manifest = build_fixture(args.out, seed=args.seed, force=args.force)
    exp = manifest["expected"]
    print(f"[tsstore] 异常盘面已生成: {args.out} (seed={args.seed})")
    print(f"  WAL 半写截断偏移 = {manifest['wal']['torn_frame_offset']}")
    print(f"  应提交事务: {exp['committed_tx_ids']}")
    print(f"  应丢弃事务: {exp['discarded_tx_ids']}")
    print(f"  乱序提交:   {exp['out_of_order']}")
    print(f"  压实残件:   {len(manifest['residuals'])} 个")
    print(f"  期望可见样本 {len(exp['visible_samples'])} 条；清单: "
          f"{os.path.join(args.out, 'FIXTURE.json')}")
    return 0


def _cmd_recover(args) -> int:
    layout = Layout.for_root(args.data_dir)
    layout.ensure_dirs()
    with DiskLock(layout):
        report = repair_disk(args.data_dir)
    public = {k: v for k, v in report.items() if not k.startswith("_")}
    if args.json:
        print(json.dumps(public, ensure_ascii=False, indent=2))
    else:
        wal = public["wal"]
        tx = public["transactions"]
        print("=" * 64)
        print(f"恢复报告: {args.data_dir}")
        print("=" * 64)
        print(f"WAL: {wal.get('path')}  大小={wal.get('size_before', wal.get('size', 0))}")
        print(f"  扫描帧={wal.get('frame_count', 0)}  问题={wal.get('reason')}")
        print(f"  截断偏移 truncate_offset = {wal.get('truncate_offset')}")
        print(f"  截除字节 bytes_removed   = {wal.get('bytes_removed', 0)}")
        print(f"清理残件 ({len(public['removed_residuals'])}):")
        for p in public["removed_residuals"]:
            print(f"  - {p}")
        print(f"事务: 见到 {tx['seen']}，已提交 {tx['committed']}，"
              f"丢弃 {tx['discarded']}")
        for d in public["discarded_transactions"]:
            print(f"  [丢弃] tx={d['tx_id']} 原因={d['reason']} "
                  f"样本记录={d['sample_records']} 墓碑={d['tombstone_records']} "
                  f"来源={d['source']}")
        for c in public["committed_transactions"]:
            print(f"  [保留] tx={c['tx_id']} seq={c['seq']} kind={c['kind']} "
                  f"样本={c['sample_records']} 墓碑={c['tombstone_records']} "
                  f"来源={c['source']}")
        if tx["out_of_order_commits"]:
            print("乱序提交（重放按 seq 排序）:")
            for o in tx["out_of_order_commits"]:
                print(f"  - {o}")
        cp = public.get("checkpoint")
        if cp:
            print(f"检查点: {cp['path']} seq={cp['seq']} "
                  f"series={cp['series']} points={cp['points']} tombs={cp['tombstones']}")
        r = public["retained"]
        print(f"保留合计: 样本记录={r['sample_records']} 墓碑={r['tombstone_records']} "
              f"max_seq={r['max_seq']} max_tx_id={r['max_tx_id']}")
        print(f"报告已写入: {layout.report_path}")
    return 0


def _cmd_state(args) -> int:
    with Engine.open(args.data_dir) as eng:
        stats = eng.stats()
        q = eng.query({"order": "asc", "limit": args.limit})
        out = {"stats": {k: v for k, v in stats.items()
                         if k not in ("snapshots", "recovery_report")},
               "samples": q["samples"], "series": q["series"],
               "snapshots": stats["snapshots"]}
        print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="tsstore",
                                 description="无外部数据库的本地时序存储 API")
    p.add_argument("--version", action="version", version=f"tsstore {__version__}")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("serve", help="启动 HTTP 服务")
    s.add_argument("--data-dir", default=os.environ.get("TSSTORE_DATA_DIR", "./data"))
    s.add_argument("--host", default=os.environ.get("TSSTORE_HOST", "0.0.0.0"))
    s.add_argument("--port", type=int,
                   default=int(os.environ.get("TSSTORE_PORT", "8080")))
    s.add_argument("--access-log", action="store_true")
    s.set_defaults(func=_cmd_serve)

    i = sub.add_parser("init", help="初始化空盘面目录")
    i.add_argument("--data-dir", default=_default_data_dir())
    i.set_defaults(func=_cmd_init)

    f = sub.add_parser("fixture", help="生成可重复异常盘面")
    f.add_argument("--out", required=True)
    f.add_argument("--seed", type=int, default=20261210)
    f.add_argument("--force", action="store_true")
    f.set_defaults(func=_cmd_fixture)

    r = sub.add_parser("recover", help="恢复异常盘面并输出报告")
    r.add_argument("--data-dir", required=True)
    r.add_argument("--json", action="store_true")
    r.set_defaults(func=_cmd_recover)

    st = sub.add_parser("state", help="打开盘面并打印当前状态 JSON")
    st.add_argument("--data-dir", required=True)
    st.add_argument("--limit", type=int, default=200)
    st.set_defaults(func=_cmd_state)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (FileExistsError, FileNotFoundError, RuntimeError) as e:
        print(f"[tsstore] 错误: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
