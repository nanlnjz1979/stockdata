#!/usr/bin/env bash
# ETF 数据链路一键初始化：建表 → 首次回填 → 发布数据集 Manifest。
#
# 用法：
#   bash shell/setup_etf.sh                  # 回填 2015-01-01 至今，自动取最新数据日发布
#   bash shell/setup_etf.sh 2018-01-01       # 指定回填起点
#   SKIP_BACKFILL=1 bash shell/setup_etf.sh  # 只建表 + 发布（数据已回填过）
#
# 环境变量：
#   CLICKHOUSE_CLIENT  自定义客户端命令（默认 clickhouse-client），
#                      需要账号时可写 "clickhouse-client --user default --password xxx"
#   PYTHON             指定 Python 解释器（默认优先 backend/venv/bin/python）
#
# 说明：回填是「每只 ETF 从指定起点全量重抓」，先写 CSV 再同步装载进 ClickHouse，
#      命令结束时数据已入库；只用于首次接入或补历史；
# 日常增量由配置型计划 CFG_ETF_Update（每日 18:30）负责。

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BACKEND="$REPO_ROOT/backend"
DB_SCRIPT="$BACKEND/db/sql"
START="${1:-2015-01-01}"

if [[ -x "$BACKEND/venv/bin/python" ]]; then
  PYTHON="${PYTHON:-$BACKEND/venv/bin/python}"
else
  PYTHON="${PYTHON:-python3}"
fi

read -r -a CLIENT <<< "${CLICKHOUSE_CLIENT:-clickhouse-client}"

if ! command -v "${CLIENT[0]}" >/dev/null 2>&1; then
  echo "找不到 ${CLIENT[0]}。请先安装 ClickHouse 客户端，或用 CLICKHOUSE_CLIENT 指定路径。" >&2
  exit 1
fi
if ! command -v "$PYTHON" >/dev/null 2>&1; then
  echo "找不到 Python 解释器：$PYTHON" >&2
  exit 1
fi

echo "== 1/3 建表（4 个 SQL + 旧列迁移）=="
for file in etf_info.sql etf_info_v.sql etf_daily.sql etf_daily_v.sql; do
  echo "-- $file"
  "${CLIENT[@]}" -n < "$DB_SCRIPT/$file"
done
# 2026-10-24：主源换新浪后 etf_daily 去掉 change/turnover，并重建引用它们的视图
echo "-- etf_daily_drop_legacy_columns.sql"
"${CLIENT[@]}" -n < "$DB_SCRIPT/etf_daily_drop_legacy_columns.sql"
for file in etf_daily_v.sql etf_daily_qfq_v.sql etf_daily_hfq_v.sql; do
  echo "-- $file"
  "${CLIENT[@]}" -n < "$DB_SCRIPT/$file"
done

echo "== 2/3 回填 ETF 日线（起点 $START）=="
if [[ "${SKIP_BACKFILL:-0}" == "1" ]]; then
  echo "已跳过（SKIP_BACKFILL=1）"
else
  (cd "$BACKEND" && "$PYTHON" manage.py backfill_etf --start "$START")
fi

echo "== 3/3 发布 ETF 数据集 cn-etf-daily =="
LATEST="$("${CLIENT[@]}" --query "SELECT toString(max(date)) FROM default.etf_daily" | tr -d '[:space:]')"
if [[ -z "$LATEST" || "$LATEST" == "1970-01-01" ]]; then
  echo "etf_daily 还没有数据，跳过发布；先完成回填再重跑本步骤。" >&2
  exit 1
fi
echo "最新数据日：$LATEST"

(cd "$BACKEND" && "$PYTHON" manage.py publish_dataset \
  --dataset-id cn-etf-daily \
  --dataset-version "$LATEST" \
  --coverage-start "$START" \
  --coverage-end "$LATEST" \
  --none-table etf_daily_v \
  --qfq-table etf_daily_v \
  --hfq-table etf_daily_v)

echo
echo "完成。下一步：在 Helix 管理后台登记 cn-etf-daily 数据集，然后新建回测时选择它。"
