#!/usr/bin/env bash
# 在 stockdata 后端 venv 里跑拥挤度周期研究（需要本机 ClickHouse）。
#
# 用法：
#   research/run_congestion_cycle_study.sh                 # 生产口径，2022 至今
#   research/run_congestion_cycle_study.sh --source csv     # 无 ClickHouse 时代理口径
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BACKEND_DIR="$(dirname "$SCRIPT_DIR")/backend"

cd "$BACKEND_DIR"
# shellcheck disable=SC1091
source venv/bin/activate

exec python "$SCRIPT_DIR/congestion_cycle_study.py" "$@"
