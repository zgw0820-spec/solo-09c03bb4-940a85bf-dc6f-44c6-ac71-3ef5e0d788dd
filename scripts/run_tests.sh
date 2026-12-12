#!/usr/bin/env bash
# 运行全部单元测试 + 子进程级端到端冒烟。
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1/2 单元测试 =="
python3 -m unittest discover -s tests -v

echo "== 2/2 端到端冒烟（真实 CLI 子进程 + HTTP + 夹具恢复） =="
python3 scripts/e2e_smoke.py

echo "ALL CHECKS PASSED"
