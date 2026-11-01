# 财务数据 PIT 接入（新浪三大报表）实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 `stock_fin` 具备可见时点与正确的缺失值语义，通过新浪三大报表手动抓取，跨 `stockdata` / `QWeSDK` / `Helix` 三仓接入为正式可回测的财务字段。

**Architecture:** 保留 `stock_fin` 宽表结构，80 个指标列全部改为 `Nullable(Float64)`，新增 `visible_date` / `pit_status` / `source_updated_at` / `source_publish_date` 四列。可见日由「法定披露窗口 + 年差修正」双候选取更早者得出（`backend/stocks/financial_pit.py` 纯函数）。抓取层换用新浪三大报表接口（`lrb`/`fzb`/`llb`，带 `update_time`），用进程级信号量限制全局并发为 4，指数退避处理瞬时 `SSLError`。界面改为手动触发，拆「增量刷新」「全量重抓」两个独立区块，显示距上次抓取时间与预估代价。跨仓库侧由契约 `1.1.0` 定义 `financialMetrics` 辅助角色与财务字段目录，QWeSDK 提供 as-of 合并 Provider，Helix 接入白名单与准入。

**Tech Stack:** Python 3.9 + Django + AkShare 1.18.64、ClickHouse 26.3.9.8、原生 JS 前端、JSON Schema（契约）、Java 21 / Spring Boot（Helix）、pytest（QWeSDK）。

**设计文档：** `docs/superpowers/specs/2026-11-01-sina-financial-pit-design.md`

## Global Constraints

- 财务链路**不得**调用任何东方财富 `*_em` 接口；数据源仅新浪 `quotes.sina.cn/cn/api/openapi.php/CompanyFinanceService.getFinanceReport2022`。
- `visible_date` 类型为 `Nullable(Date)`，语义是「该报告期可用于交易信号的**最早交易日**」，严格晚于报告期。
- 指标列全部为 `Nullable(Float64)`；缺失必须是 `NULL`，**禁止**填 0。
- 比率类字段用小数（`0.15` 表示 15%）；金额单位人民币元；每股单位元/股。
- 第一版只提供 YTD 口径，不提供 TTM 与单季。
- 抓取全局并发上限 **4**；单股票内三表**串行**；退避序列 2s→4s→8s→16s→30s；单股票最多重试 5 次。
- 新浪接口 `num` 参数：增量用 `30`，全量用 `1000`。
- 保留 `gjzb` 的 80 个指标作为**数值来源**；`gjzb` 接口不删除、不改动。
- 旧 CSV 归档到 `data/financial_data_legacy/`，不删除。
- 不修改 `m/contract/schemas/factor_research_v1.json`（保持 `1.0.0`）；新增 `factor_research_v1_1.json`（`1.1.0`）。
- 不扩大 `PANEL_FIELDS`；财务字段走独立 Provider。
- 工作区已有未提交改动（`backend/stocks/dataset_versioned_views.py`、`backend/views/views.py`、`frontend/js/status-update.js` 等），**不得回滚或覆盖**；`frontend/js/status-update.js` 的既有改动在 2953 行附近，本计划的改动在 3690 行附近，不冲突。
- 每完成一个 Task 执行 `git diff --check`；提交信息用 `feat:` / `fix:` / `test:` / `docs:`。

---

## File Structure

**stockdata（新建）**

| 文件 | 职责 |
|---|---|
| `backend/stocks/financial_pit.py` | 可见日计算纯函数：法定窗口、年差修正、`pit_status` 判定。不含 IO。 |
| `backend/stocks/financial_fetcher.py` | 抓取执行器：Session 复用、全局信号量、退避重试、隔离列表、CSV 写出。 |
| `backend/stocks/tests/test_financial_pit.py` | 可见日计算单测（纯函数，无需网络）。 |
| `backend/stocks/tests/test_financial_fetcher.py` | 抓取执行器单测（mock HTTP）。 |
| `backend/stocks/tests/test_financial_data_views.py` | 增量判定与 status 接口单测。 |

**stockdata（修改）**

| 文件 | 改动 |
|---|---|
| `backend/db/sql/stock_fin.sql` | 80 列改 Nullable + 新增 4 列。 |
| `backend/global_config/data_fetch.py` | 新增 `fetch_stock_financial_report`。 |
| `backend/views/financial_data_views.py` | 增量判定改按报告期；新增 status 接口；CSV 写新列。 |
| `backend/stocks/tasks/financial_update.py` | 任务改调新 fetcher；支持 `full` 模式。 |
| `backend/stocks/csv_contract.py` | `stock_fin` 列清单加 4 列。 |
| `backend/stocks/schedule_configs.py` | 关闭财务自动调度。 |
| `backend/db/sql/stock_data.sql` | Nullable 后复核估值口径。 |
| `frontend/index.html` | 财务卡片重构。 |
| `frontend/js/status-update.js` | 财务按钮改 dry-run + 确认对话框。 |
| `frontend/js/dataset-info.js` | 数据源说明纠错。 |
| `frontend/styles.css` | 新增 `.card-badge.manual`。 |

**QWeSDK**

| 文件 | 改动 |
|---|---|
| `m/contract/schemas/factor_research_v1_1.json` | 新增：`1.1.0` 契约。 |
| `m/data_access/clickhouse.py` | `FINANCIAL_FIELDS` + `FinancialMetricProvider`。 |
| `m/worker/protocol.py` | 辅助角色增加 `financialMetrics`。 |
| `m/factor_research/engine.py` | 合并财务面板。 |
| `tests/contract/test_factor_research_v1_1.py` | 契约校验测试。 |
| `tests/data_access/test_financial_provider.py` | as-of 合并测试。 |

**Helix**

| 文件 | 改动 |
|---|---|
| `backend/src/main/java/com/helix/quant/factor/FactorExpressionValidator.java` | 字段白名单改读契约目录。 |
| `backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java` | 准入 `financialMetrics`。 |
| `backend/src/main/java/com/helix/quant/backtest/HttpExecutionGatewayClient.java` | 同步角色白名单。 |
| `backend/src/main/java/com/helix/quant/factor/FactorResearchService.java` | RunSpec 冻结可见日口径。 |
| `frontend/src/pages/FactorResearch.js` | 替换旧提示。 |

---

### Task 1: 可见日计算模块（纯函数）

**Files:**
- Create: `backend/stocks/financial_pit.py`
- Test: `backend/stocks/tests/test_financial_pit.py`

**Interfaces:**
- Consumes: 无（纯函数）
- Produces:
  - `statutory_deadline(report_period: date) -> date` — 法定最后披露日
  - `repair_year_offset(periods: Sequence[tuple[date, datetime]]) -> dict[date, date]` — 年差修正
  - `compute_visible_date(report_period: date, candidates: Sequence[date], status_hint: str | None) -> tuple[date, str]` — 返回 `(visible_date, pit_status)`
  - `visible_date_for(report_period: date, update_time: datetime | None, quarterly_series: Mapping[str, list[tuple[date, datetime]]]) -> tuple[date, str]`
  - `BATCH_IMPORT_TIMESTAMP = "2020-03-13"`

- [ ] **Step 1: 写失败测试**

创建 `backend/stocks/tests/test_financial_pit.py`：

```python
from datetime import date, datetime

from django.test import SimpleTestCase

from stocks.financial_pit import (
    BATCH_IMPORT_TIMESTAMP,
    compute_visible_date,
    repair_year_offset,
    statutory_deadline,
    visible_date_for,
)


class StatutoryDeadlineTests(SimpleTestCase):
    def test_q1_deadline_is_30_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 3, 31)), date(2026, 4, 30))

    def test_q2_deadline_is_60_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 6, 30)), date(2026, 8, 31))

    def test_q3_deadline_is_30_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 9, 30)), date(2026, 10, 31))

    def test_q4_deadline_is_120_days_after_period_end(self):
        self.assertEqual(statutory_deadline(date(2025, 12, 31)), date(2026, 4, 30))

    def test_non_quarter_end_falls_back_to_period_end(self):
        self.assertEqual(statutory_deadline(date(2026, 5, 20)), date(2026, 5, 20))


class RepairYearOffsetTests(SimpleTestCase):
    def test_picks_entry_with_smallest_year_gap(self):
        series = {
            "09": [
                (date(2026, 9, 30), datetime(2026, 10, 30, 10, 40)),
                (date(2025, 9, 30), datetime(2026, 10, 30, 13, 10)),
                (date(2024, 9, 30), datetime(2024, 10, 25, 10, 7)),
            ]
        }
        repaired = repair_year_offset(series)
        self.assertEqual(repaired[date(2025, 9, 30)], date(2025, 10, 30))
        self.assertEqual(repaired[date(2024, 9, 30)], date(2024, 10, 25))

    def test_returns_empty_mapping_for_empty_series(self):
        self.assertEqual(repair_year_offset({}), {})


class ComputeVisibleDateTests(SimpleTestCase):
    def test_takes_earlier_of_statutory_and_repaired(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2025, 10, 30), date(2025, 10, 31)],
        )
        self.assertEqual(visible, date(2025, 10, 30))
        self.assertEqual(status, "verified")

    def test_falls_back_to_statutory_when_candidates_out_of_range(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2026, 10, 30)],
        )
        self.assertEqual(visible, date(2025, 10, 31))
        self.assertEqual(status, "approx")

    def test_rejects_candidate_before_report_period(self):
        visible, status = compute_visible_date(
            report_period=date(2025, 9, 30),
            candidates=[date(2025, 9, 1)],
        )
        self.assertEqual(visible, date(2025, 10, 31))
        self.assertEqual(status, "approx")

    def test_marks_batch_import_timestamps_unverifiable(self):
        visible, status = compute_visible_date(
            report_period=date(2010, 9, 30),
            candidates=[date(2020, 3, 13)],
        )
        self.assertEqual(status, "unverifiable")
        self.assertEqual(visible, date(2020, 3, 13))


class VisibleDateForTests(SimpleTestCase):
    def test_uses_update_time_when_in_valid_range(self):
        visible, status = visible_date_for(
            report_period=date(2026, 6, 30),
            update_time=datetime(2026, 8, 14, 12, 50),
            quarterly_series={},
        )
        self.assertEqual(visible, date(2026, 8, 14))
        self.assertEqual(status, "verified")

    def test_batch_import_timestamp_is_unverifiable(self):
        visible, status = visible_date_for(
            report_period=date(2010, 6, 30),
            update_time=datetime(2020, 3, 13, 0, 0),
            quarterly_series={},
        )
        self.assertEqual(status, "unverifiable")

    def test_missing_update_time_uses_statutory_window(self):
        visible, status = visible_date_for(
            report_period=date(2026, 6, 30),
            update_time=None,
            quarterly_series={},
        )
        self.assertEqual(visible, date(2026, 8, 31))
        self.assertEqual(status, "approx")
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_pit -v 1 2>&1 | tail -20
```

Expected: FAIL —— `ModuleNotFoundError: No module named 'stocks.financial_pit'`

- [ ] **Step 3: 实现 `backend/stocks/financial_pit.py`**

```python
"""财务数据可见时点（point-in-time）计算。

财务报告期不等于可见时点。历史回测必须知道「某一天当时能看到哪一期报告」，
否则用后期修订值做早期信号就是前视偏差。

本模块只做纯计算，不碰网络与数据库，便于单测。

新浪的两个日期字段都不可靠（实测）：
- ``publish_date`` 按财年循环错位，同一披露日被复用到相邻年份的同期报告期；
- ``update_time`` 错位更轻，但仍有 1~8 年的年份偏差。

因此可见日由两个候选取更早者：
1. 法定最后披露日（Q1 +30 天、Q2 +60 天、Q3 +30 天、Q4 +120 天）；
2. 年差修正后的 ``update_time`` 日期 —— 同一季度序列里取年份差最小的那一期。

取更早者保证保守：可见日永不晚于真实可见时点。
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Mapping, Optional, Sequence

# 新浪批量导入历史数据的时间戳。该日期之前的记录 update_time 全部相同，
# 无法定位真实可见时点，只能标记为 unverifiable。
BATCH_IMPORT_TIMESTAMP = date(2020, 3, 13)

# 各季度法定最后披露日相对报告期末的天数（A 股披露时限）。
_STATUTORY_OFFSET_DAYS = {1: 30, 2: 60, 3: 30, 4: 120}

# 修正后滞后天数落在该区间内才认为 update_time 可信（实测正常期 14~165 天）。
_MIN_TRUSTED_LAG_DAYS = 14
_MAX_TRUSTED_LAG_DAYS = 200

PIT_STATUS_VERIFIED = "verified"
PIT_STATUS_APPROX = "approx"
PIT_STATUS_UNVERIFIABLE = "unverifiable"


def statutory_deadline(report_period: date) -> date:
    """返回该报告期的法定最后披露日。

    Q1 4 月 30 日前、Q2 8 月 31 日前、Q3 10 月 31 日前、年报次年 4 月 30 日前。
    非季末的报告期退化为报告期末本身。
    """
    if report_period.month not in (3, 6, 9, 12) or report_period.day not in (28, 29, 30, 31):
        return report_period
    offset = _STATUTORY_OFFSET_DAYS[(report_period.month - 1) // 3 + 1]
    return report_period + timedelta(days=offset)


def _quarter_key(report_period: date) -> str:
    return f"{(report_period.month - 1) // 3 + 1:02d}"


def repair_year_offset(
    periods: Sequence[tuple[date, datetime]],
) -> dict[date, date]:
    """按季度序列修正 ``update_time`` 的年份错位。

    实测新浪会把某期的 update_time 写到别的年份上。对同一季度（Q1/Q2/Q3/Q4）
    的历史序列，年份差最小的那一期最可能是真实年份，用它的「月日 + 真实年份」
    去重建其它期的披露日。

    入参是 (报告期, update_time) 列表；返回 报告期 -> 修正后的披露日。
    """
    by_quarter: dict[str, list[tuple[date, datetime]]] = {}
    for report_period, update_time in periods:
        if update_time is None:
            continue
        by_quarter.setdefault(_quarter_key(report_period), []).append((report_period, update_time))

    repaired: dict[date, date] = {}
    for entries in by_quarter.values():
        # 年份差最小者作为「真实年份」参考
        anchor = min(entries, key=lambda item: abs(item[1].year - item[0].year))
        anchor_report, anchor_update = anchor
        anchor_year = anchor_report.year
        for report_period, update_time in entries:
            if update_time.year == anchor_year:
                repaired[report_period] = update_time.date()
                continue
            # 用参考期的「月日」+ 本期真实年份重建
            try:
                rebuilt = update_time.replace(year=anchor_year)
            except ValueError:  # 2/29 之类
                rebuilt = update_time.replace(year=anchor_year, day=28)
            repaired[report_period] = rebuilt.date()
    return repaired


def compute_visible_date(
    report_period: date,
    candidates: Sequence[date],
) -> tuple[date, str]:
    """从候选披露日中取最早可行日，并给出质量分级。

    候选为空时回退法定窗口并标记 approx。候选早于报告期属非法输入，
    同样忽略。落在 2020-03-13 批量导入期的候选标记 unverifiable。
    """
    deadline = statutory_deadline(report_period)
    valid = [
        candidate
        for candidate in candidates
        if candidate is not None and candidate > report_period
    ]
    if not valid:
        return deadline, PIT_STATUS_APPROX

    earliest = min(valid)
    if earliest == BATCH_IMPORT_TIMESTAMP:
        return earliest, PIT_STATUS_UNVERIFIABLE

    lag = (earliest - report_period).days
    if _MIN_TRUSTED_LAG_DAYS <= lag <= _MAX_TRUSTED_LAG_DAYS:
        return earliest, PIT_STATUS_VERIFIED
    # 超出可信区间时退回法定窗口（更保守）
    return min(deadline, earliest), PIT_STATUS_APPROX


def visible_date_for(
    report_period: date,
    update_time: Optional[datetime],
    quarterly_series: Optional[Mapping[str, list[tuple[date, datetime]]]] = None,
) -> tuple[date, str]:
    """计算单个报告期的可见日。

    ``quarterly_series`` 传入同股票同季度的历史 (报告期, update_time) 序列以做
    年差修正；为空时只用 ``update_time`` 自身判定。
    """
    candidates: list[date] = []
    if update_time is not None:
        if quarterly_series:
            quarter = _quarter_key(report_period)
            series = list(quarterly_series.get(quarter, []))
            series.append((report_period, update_time))
            repaired = repair_year_offset(series)
            if report_period in repaired:
                candidates.append(repaired[report_period])
            else:
                candidates.append(update_time.date())
        else:
            candidates.append(update_time.date())
    return compute_visible_date(report_period, candidates)
```

- [ ] **Step 4: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_pit -v 1 2>&1 | tail -20
```

Expected: `Ran 11 tests ... OK`

- [ ] **Step 5: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/stocks/financial_pit.py backend/stocks/tests/test_financial_pit.py && git commit -m "feat: 财务数据可见时点计算模块"
```

---

### Task 2: stock_fin 表结构改造

**Files:**
- Modify: `backend/db/sql/stock_fin.sql`
- Test: `backend/stocks/tests/test_financial_pit.py`（追加 DDL 断言）

**Interfaces:**
- Consumes: 无
- Produces: `stock_fin` 新增 4 列：`visible_date Nullable(Date)`、`pit_status LowCardinality(String)`、`source_updated_at Nullable(DateTime)`、`source_publish_date Nullable(Date)`；80 个指标列改为 `Nullable(Float64)`。

- [ ] **Step 1: 写失败测试**

在 `backend/stocks/tests/test_financial_pit.py` 末尾追加：

```python
class StockFinSchemaTests(SimpleTestCase):
    def test_metric_columns_are_nullable_and_pit_columns_exist(self):
        from pathlib import Path

        ddl = (
            Path(__file__).resolve().parents[2] / "db" / "sql" / "stock_fin.sql"
        ).read_text(encoding="utf-8")

        self.assertIn("`CM_TOR` Nullable(Float64)", ddl)
        self.assertIn("`CM_ROE` Nullable(Float64)", ddl)
        self.assertIn("`visible_date` Nullable(Date)", ddl)
        self.assertIn("`pit_status` LowCardinality(String)", ddl)
        self.assertIn("`source_updated_at` Nullable(DateTime)", ddl)
        self.assertIn("`source_publish_date` Nullable(Date)", ddl)
        self.assertNotIn("`CM_TOR` Float64", ddl)
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_pit.StockFinSchemaTests -v 1 2>&1 | tail -20
```

Expected: FAIL —— `AssertionError: '`CM_TOR` Nullable(Float64)' not found`

- [ ] **Step 3: 改 `backend/db/sql/stock_fin.sql`**

把 80 个指标列的 `Float64` 全部改为 `Nullable(Float64)`，并在 `_version` 之前插入 4 个新列：

```sql
    `visible_date` Nullable(Date),
    `pit_status` LowCardinality(String),
    `source_updated_at` Nullable(DateTime),
    `source_publish_date` Nullable(Date),
```

- [ ] **Step 4: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_pit -v 1 2>&1 | tail -20
```

Expected: `Ran 12 tests ... OK`

- [ ] **Step 5: 在本机 ClickHouse 执行迁移**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY'
import re, requests
from pathlib import Path

cfg = __import__("json").load(open("backend/global_config/config.json"))["database"]
base = f"http://{cfg['host']}:{cfg['httpport']}/?database=default&user={cfg['user']}&password={cfg['password']}"

ddl = Path("backend/db/sql/stock_fin.sql").read_text(encoding="utf-8")
columns = re.findall(r"`(\w+)`\s+(Nullable\(Float64\)|LowCardinality\(String\)|Nullable\(DateTime\)|Nullable\(Date\)|String|Date)", ddl)

for name, coltype in columns:
    if name in ("code", "date", "_version"):
        continue
    r = requests.post(base, data=f"ALTER TABLE default.stock_fin MODIFY COLUMN `{name}` {coltype}")
    print(name, coltype, "->", r.status_code, r.text.strip()[:120])
PY
```

Expected: 全部 `200` 且无错误。若某列已存在同名新列则跳过（幂等重跑）。

- [ ] **Step 6: 验证迁移结果**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY'
import json, requests
cfg = json.load(open("backend/global_config/config.json"))["database"]
base = f"http://{cfg['host']}:{cfg['httpport']}/?database=default&user={cfg['user']}&password={cfg['password']}"
r = requests.post(base, data="SELECT name,type FROM system.columns WHERE database='default' AND table='stock_fin' AND name IN ('CM_TOR','CM_ROE','visible_date','pit_status','source_updated_at','source_publish_date') FORMAT TSV")
print(r.text)
PY
```

Expected: 6 行，`CM_TOR`/`CM_ROE` 为 `Nullable(Float64)`，4 个新列类型正确。

- [ ] **Step 7: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/db/sql/stock_fin.sql backend/stocks/tests/test_financial_pit.py && git commit -m "feat: stock_fin 指标列改可空并新增可见时点列"
```

---

### Task 3: 三大报表抓取与 CSV 写出

**Files:**
- Modify: `backend/global_config/data_fetch.py`
- Modify: `backend/views/financial_data_views.py`
- Modify: `backend/stocks/csv_contract.py`
- Test: `backend/stocks/tests/test_financial_fetcher.py`

**Interfaces:**
- Consumes: `stocks.financial_pit.visible_date_for`
- Produces:
  - `data_fetch.AkshareFetcher.fetch_stock_financial_report(code: str, statement_type: str, num: int = 1000) -> pd.DataFrame`
  - `data_fetch.SINA_STATEMENT_TYPES` — `{"lrb": "利润表", "fzb": "资产负债表", "llb": "现金流量表"}`
  - `financial_data_views.build_financial_rows(code: str, reports: Mapping[str, pd.DataFrame]) -> list[dict]`
  - `financial_data_views.fetch_financial_csv(code: str, mode: str = "incremental") -> tuple[bool, int, str | None]`

- [ ] **Step 1: 写失败测试**

创建 `backend/stocks/tests/test_financial_fetcher.py`：

```python
from unittest.mock import patch

import pandas as pd
from django.test import SimpleTestCase

from views.financial_data_views import build_financial_rows


def _report(report_period, announcement, update_at, rows):
    data = pd.DataFrame(rows)
    data["报告日"] = report_period
    data["公告日期"] = announcement
    data["更新日期"] = update_at
    data["数据源"] = "新浪"
    data["是否审计"] = "1"
    data["币种"] = "CNY"
    data["类型"] = "合并期末"
    return data


class BuildFinancialRowsTests(SimpleTestCase):
    def test_joins_three_statements_on_report_period(self):
        income = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"项目": ["营业总收入", "净利润"], "20260930": [133.0, 66.0]},
        )
        balance = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"项目": ["资产总计", "负债合计"], "20260930": [500.0, 200.0]},
        )
        cash = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"项目": ["经营活动产生的现金流量净额"], "20260930": [30.0]},
        )

        rows = build_financial_rows("600519", {
            "lrb": income, "fzb": balance, "llb": cash,
        })

        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["code"], "600519")
        self.assertEqual(row["date"], "2026-09-30")
        self.assertEqual(row["CM_TOR"], 133.0)
        self.assertEqual(row["CM_NP"], 66.0)
        self.assertEqual(row["source_publish_date"], "2026-10-31")
        self.assertIsNotNone(row["source_updated_at"])
        self.assertIsNotNone(row["visible_date"])

    def test_missing_metric_is_none_not_zero(self):
        income = _report(
            "20260930", "20261031", "2026-10-30 10:40:05",
            {"项目": ["营业总收入"], "20260930": [133.0]},
        )
        rows = build_financial_rows("600519", {"lrb": income})
        self.assertIsNone(rows[0]["CM_NP"])

    def test_empty_reports_return_no_rows(self):
        self.assertEqual(build_financial_rows("600519", {}), [])
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_fetcher -v 1 2>&1 | tail -20
```

Expected: FAIL —— `ImportError: cannot import name 'build_financial_rows'`

- [ ] **Step 3: 在 `backend/global_config/data_fetch.py` 新增抓取方法**

在 `AkshareFetcher` 类内（`fetch_stock_financial_data` 之后）新增：

```python
    def fetch_stock_financial_report(self, code: str, statement_type: str,
                                     num: int = 1000) -> pd.DataFrame:
        """抓取新浪三大报表之一（利润表/资产负债表/现金流量表）。

        与 :meth:`fetch_stock_financial_data` 的区别：本接口返回原始报表科目，
        且带 ``公告日期`` 与 ``更新日期`` —— 后者是计算财务可见时点的唯一依据
        （关键指标摘要接口不返回 ``更新日期``）。

        Args:
            code: 带交易所前缀的代码，如 ``sh600519`` / ``sz000001``。
            statement_type: ``利润表`` / ``资产负债表`` / ``现金流量表``。
            num: 单次返回的报告期数。增量用 30，全量用 1000。
        """
        if not self.is_available():
            raise DataFetchError("akshare不可用")
        if statement_type not in SINA_STATEMENT_TYPES.values():
            raise DataFetchError(f"不支持的报表类型: {statement_type}")
        try:
            logger.info("抓取股票%s的%s", code, statement_type)
            df = self._retry_wrapper(
                self.ak.stock_financial_report_sina,
                stock=code,
                symbol=statement_type,
            )
            return df
        except Exception as e:
            raise DataFetchError(f"获取股票{code}的{statement_type}失败: {str(e)}")
```

并在模块顶部常量区新增：

```python
# 新浪三大报表 source 取值与中文表名映射。
SINA_STATEMENT_TYPES = {
    "lrb": "利润表",
    "fzb": "资产负债表",
    "llb": "现金流量表",
}

# 新浪三大报表科目 -> stock_fin 指标列。只映射口径明确的核心科目，
# 避免把行业特有科目引入契约字段。
SINA_ITEM_TO_COLUMN = {
    # 利润表
    "营业总收入": "CM_TOR",
    "营业收入": "CM_OC_REVENUE",
    "营业成本": "CM_OC",
    "净利润": "CM_NP",
    "归属于母公司所有者的净利润": "CM_NRNP",
    "基本每股收益": "CM_BEPS",
    # 资产负债表
    "资产总计": "CM_NPAS",
    "负债合计": "CM_TSE_NA",
    "所有者权益(或股东权益)合计": "CM_GW",
    # 现金流量表
    "经营活动产生的现金流量净额": "CM_NOCF",
}
```

> **实施注意**：`SINA_ITEM_TO_COLUMN` 中 `CM_OC_REVENUE` 与 `CM_OC` 语义不同（营业收入 vs 营业成本），落地前需对照 `stock_fin` 现有 `CM_OC` 的实际含义确认映射是否成立；若无法确认，删除该条映射并在 `limitations` 记录。`CM_NPAS`/`CM_GW` 在 `gjzb` 口径中是「归母净利润」「商誉」，与资产负债表科目同名不同义，**不可直接复用该列名**，应改为新列名 `raw_total_assets` / `raw_total_liabilities` / `raw_equity_total` 并在 `csv_contract.py` 同步登记。

- [ ] **Step 4: 在 `backend/views/financial_data_views.py` 新增行构造与 CSV 写出**

新增导入：

```python
from datetime import date, datetime

from stocks.financial_pit import visible_date_for
```

新增函数：

```python
def _normalize_report_frame(df):
    """把新浪三大报表的长表转成 {报告期: {科目: 值}} 并带上元信息。"""
    if df is None or df.empty:
        return {}
    frame = df.copy()
    frame["报告日"] = frame["报告日"].astype(str)
    frame["公告日期"] = frame["公告日期"].astype(str)
    frame["更新日期"] = frame["公告日期"].copy() if "更新日期" not in frame.columns else frame["更新日期"].astype(str)
    return frame


def _parse_update_time(text):
    try:
        return datetime.strptime(str(text)[:19], "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return None


def build_financial_rows(code, reports):
    """把三大报表合成 stock_fin 的宽行。

    输出列与 csv_contract 的 stock_fin 列清单一致：code、date、80 个指标列、
    以及 visible_date / pit_status / source_updated_at / source_publish_date。

    缺失科目写 None（入库后为 NULL），绝不写 0。
    """
    from global_config.data_fetch import SINA_ITEM_TO_COLUMN

    frames = {
        key: _normalize_report_frame(frame)
        for key, frame in reports.items()
        if frame is not None and not frame.empty
    }
    if not frames:
        return []

    # 报告期集合取三表并集
    periods = set()
    for frame in frames.values():
        periods.update(frame["报告日"].tolist())
    if not periods:
        return []

    # 每期构造：科目值 + 公告日期 + 更新日期
    per_period = {}
    for key, frame in frames.items():
        for _, record in frame.iterrows():
            period = str(record["报告日"])
            bucket = per_period.setdefault(period, {"items": {}, "publish": None, "update": None})
            for item, value in zip(record["项目"], record[record["报告日"]]):
                column = SINA_ITEM_TO_COLUMN.get(item)
                if column is None:
                    continue
                bucket["items"][column] = None if pd.isna(value) else float(value)
            if bucket["publish"] is None:
                bucket["publish"] = str(record.get("公告日期") or "") or None
            if bucket["update"] is None:
                bucket["update"] = str(record.get("更新日期") or "") or None

    rows = []
    for period in sorted(per_period):
        bucket = per_period[period]
        report_period = datetime.strptime(period, "%Y%m%d").date()
        update_time = _parse_update_time(bucket["update"])
        visible, status = visible_date_for(report_period, update_time, None)
        row = {"code": code, "date": report_period.isoformat()}
        row.update(bucket["items"])
        row["visible_date"] = visible.isoformat()
        row["pit_status"] = status
        row["source_updated_at"] = update_time.isoformat(sep=" ") if update_time else None
        row["source_publish_date"] = bucket["publish"]
        rows.append(row)
    return rows
```

同时在 `fetch_financial_csv` 内改为三表抓取：

```python
def fetch_financial_csv(code, mode="incremental"):
    """抓单只股票的财务数据并写 CSV，返回 (成功, 行数, 错误信息)。"""
    from global_config.data_fetch import SINA_STATEMENT_TYPES

    financial_data_dir = os.path.join(settings.BASE_DIR, 'data', 'financial_data')
    os.makedirs(financial_data_dir, exist_ok=True)
    try:
        fetcher = AkshareFetcher()
        num = 1000 if mode == "full" else 30
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        reports = {}
        for source, statement in SINA_STATEMENT_TYPES.items():
            try:
                reports[source] = fetcher.fetch_stock_financial_report(
                    f"{prefix}{code}", statement, num=num
                )
            except Exception as exc:
                logger.warning("股票%s的%s抓取失败: %s", code, statement, exc)
        rows = build_financial_rows(code, reports)
        if not rows:
            return (False, 0, "没有获取到有效数据")
        df = pd.DataFrame(rows)
        csv_file_path = os.path.join(financial_data_dir, f"{code}.csv")
        df.to_csv(csv_file_path, index=False, encoding='utf-8')
        logger.info("成功保存股票%s的金融数据到%s，共%d条记录", code, csv_file_path, len(df))
        return (True, len(df), None)
    except Exception as e:
        logger.exception("处理股票%s的金融数据失败", code)
        return (False, 0, str(e))
```

- [ ] **Step 5: 在 `backend/stocks/csv_contract.py` 同步列清单**

把 `stock_fin` 的列清单末尾（`OCP_APT` 之后）补上 4 列：

```python
        "(code, date, CM_NPAS, ..., OCP_APT, visible_date, pit_status, source_updated_at, source_publish_date)",
```

- [ ] **Step 6: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_fetcher -v 1 2>&1 | tail -20
```

Expected: `Ran 3 tests ... OK`

- [ ] **Step 7: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/global_config/data_fetch.py backend/views/financial_data_views.py backend/stocks/csv_contract.py backend/stocks/tests/test_financial_fetcher.py && git commit -m "feat: 财务数据改用新浪三大报表并写出可见时点"
```

---

### Task 4: 抓取执行器（并发、退避、隔离）

**Files:**
- Create: `backend/stocks/financial_fetcher.py`
- Test: `backend/stocks/tests/test_financial_fetcher.py`（追加）

**Interfaces:**
- Consumes: `views.financial_data_views.fetch_financial_csv`
- Produces:
  - `financial_fetcher.GLOBAL_CONCURRENCY = 4`
  - `financial_fetcher.RETRY_BACKOFF_SECONDS = (2, 4, 8, 16, 30)`
  - `financial_fetcher.fetch_with_backoff(func, *args, **kwargs)` — 重试封装
  - `financial_fetcher.FetchReport` — `ok: int`、`failed: int`、`failures: list[dict]`
  - `financial_fetcher.fetch_many(codes: Sequence[str], mode: str = "incremental") -> FetchReport`

- [ ] **Step 1: 写失败测试**

在 `backend/stocks/tests/test_financial_fetcher.py` 追加：

```python
from stocks.financial_fetcher import (
    GLOBAL_CONCURRENCY,
    RETRY_BACKOFF_SECONDS,
    fetch_with_backoff,
)


class FetchWithBackoffTests(SimpleTestCase):
    def test_returns_value_on_first_success(self):
        calls = []

        def ok():
            calls.append(1)
            return "value"

        self.assertEqual(fetch_with_backoff(ok), "value")
        self.assertEqual(len(calls), 1)

    def test_retries_then_succeeds(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) < 3:
                raise OSError("SSLError")
            return "recovered"

        with patch("stocks.financial_fetcher.time.sleep"):
            self.assertEqual(fetch_with_backoff(flaky), "recovered")
        self.assertEqual(len(calls), 3)

    def test_gives_up_after_max_retries(self):
        calls = []

        def always_fail():
            calls.append(1)
            raise OSError("SSLError")

        with patch("stocks.financial_fetcher.time.sleep"):
            with self.assertRaises(OSError):
                fetch_with_backoff(always_fail)
        self.assertEqual(len(calls), len(RETRY_BACKOFF_SECONDS) + 1)

    def test_backoff_sequence_and_concurrency_are_bounded(self):
        self.assertEqual(RETRY_BACKOFF_SECONDS, (2, 4, 8, 16, 30))
        self.assertEqual(GLOBAL_CONCURRENCY, 4)
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_fetcher -v 1 2>&1 | tail -20
```

Expected: FAIL —— `ModuleNotFoundError: No module named 'stocks.financial_fetcher'`

- [ ] **Step 3: 实现 `backend/stocks/financial_fetcher.py`**

```python
"""财务数据抓取执行器：限流、退避、隔离。

新浪接口在并发过高时会抛 ``SSLError``（实测累计 400+ 请求后开始出现），
但它是瞬时的、IP 不封禁（熔断后单发立刻恢复）。因此策略是**低并发长时间跑**，
而不是高并发快速重试。

并发上限必须落在**进程级**：队列有 N 个 worker，若每个 worker 各自开 4 个
连接，实际并发是 4N，会直接撞上熔断。这里用模块级信号量保证全进程只有
GLOBAL_CONCURRENCY 个在途请求。
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

logger = logging.getLogger(__name__)

# 全进程在途请求上限。实测 4 并发零失败、延迟 p90 0.41s、吞吐 13 req/s。
GLOBAL_CONCURRENCY = 4

# 指数退避序列（秒）。实测熔断为瞬时 SSLError，退避后即可恢复。
RETRY_BACKOFF_SECONDS = (2, 4, 8, 16, 30)

# 单只股票最多重试次数 = len(RETRY_BACKOFF_SECONDS)。
MAX_RETRIES = len(RETRY_BACKOFF_SECONDS)

# 全局熔断检测：连续这么多请求失败就整体暂停。
GLOBAL_BREAKER_THRESHOLD = 10
GLOBAL_BREAKER_SLEEP_SECONDS = 60

_SLOTS = threading.Semaphore(GLOBAL_CONCURRENCY)
_breaker_lock = threading.Lock()
_consecutive_failures = 0


@dataclass
class FetchReport:
    """一批抓取的结果汇总。"""

    ok: int = 0
    failed: int = 0
    failures: list[dict] = field(default_factory=list)

    def record_failure(self, code: str, error: str) -> None:
        self.failed += 1
        self.failures.append({"code": code, "error": error})

    def record_success(self) -> None:
        self.ok += 1


def _note_failure() -> None:
    global _consecutive_failures
    with _breaker_lock:
        _consecutive_failures += 1
        if _consecutive_failures >= GLOBAL_BREAKER_THRESHOLD:
            logger.warning(
                "连续 %d 次抓取失败，暂停 %d 秒",
                _consecutive_failures, GLOBAL_BREAKER_SLEEP_SECONDS,
            )
            time.sleep(GLOBAL_BREAKER_SLEEP_SECONDS)
            _consecutive_failures = 0


def _note_success() -> None:
    global _consecutive_failures
    with _breaker_lock:
        _consecutive_failures = 0


def fetch_with_backoff(func: Callable, *args, **kwargs):
    """调用 ``func``，失败时按指数退避重试，超过次数后抛出最后一个异常。

    单只股票失败超过上限就放弃并进隔离列表 —— 不阻塞其余股票。
    """
    last_error: Optional[BaseException] = None
    for attempt in range(MAX_RETRIES + 1):
        try:
            with _SLOTS:
                result = func(*args, **kwargs)
            _note_success()
            return result
        except Exception as exc:  # noqa: BLE001 — 网络异常种类多，统一退避
            last_error = exc
            _note_failure()
            if attempt >= MAX_RETRIES:
                break
            delay = RETRY_BACKOFF_SECONDS[min(attempt, len(RETRY_BACKOFF_SECONDS) - 1)]
            logger.warning("抓取失败(%s/%s): %s，%s 秒后重试",
                           attempt + 1, MAX_RETRIES + 1, exc, delay)
            time.sleep(delay)
    raise last_error  # type: ignore[misc]


def fetch_many(codes: Sequence[str], mode: str = "incremental") -> FetchReport:
    """逐只抓取财务数据，汇总成功与失败。

    ``codes`` 由调用方按报告期新鲜度预先筛好；本函数只负责执行与容错。
    """
    from views.financial_data_views import fetch_financial_csv

    report = FetchReport()
    for code in codes:
        try:
            ok, _count, error = fetch_with_backoff(fetch_financial_csv, code, mode)
        except Exception as exc:  # noqa: BLE001
            report.record_failure(code, str(exc))
            continue
        if ok:
            report.record_success()
        else:
            report.record_failure(code, error or "抓取失败")
    return report
```

- [ ] **Step 4: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_fetcher -v 1 2>&1 | tail -20
```

Expected: `Ran 7 tests ... OK`

- [ ] **Step 5: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/stocks/financial_fetcher.py backend/stocks/tests/test_financial_fetcher.py && git commit -m "feat: 财务抓取执行器加全局限流与退避"
```

---

### Task 5: 增量判定修复与状态接口

**Files:**
- Modify: `backend/views/financial_data_views.py`
- Test: `backend/stocks/tests/test_financial_data_views.py`

**Interfaces:**
- Consumes: `stocks.financial_fetcher.fetch_many`
- Produces:
  - `financial_data_views.select_pending_stock_codes(mode="incremental") -> tuple[list[str], dict]`
  - `financial_data_views.local_max_report_period(code: str) -> str | None`
  - `financial_data_views.FinancialDataStatusView` — `GET /api/stocks/update/financial_data/status`

- [ ] **Step 1: 写失败测试**

创建 `backend/stocks/tests/test_financial_data_views.py`：

```python
import csv
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

from django.test import SimpleTestCase

from views.financial_data_views import local_max_report_period, select_pending_stock_codes


class LocalMaxReportPeriodTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fin-views-")
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _write_csv(self, code, periods):
        path = self.dir / f"{code}.csv"
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=["code", "date"])
            writer.writeheader()
            for period in periods:
                writer.writerow({"code": code, "date": period})
        return path

    def test_returns_max_period_from_csv(self):
        self._write_csv("600519", ["2025-03-31", "2025-09-30", "2025-06-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)):
            self.assertEqual(local_max_report_period("600519"), "2025-09-30")

    def test_returns_none_when_csv_missing(self):
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)):
            self.assertIsNone(local_max_report_period("600519"))


class SelectPendingStockCodesTests(SimpleTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="fin-pending-")
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _write_csv(self, code, periods):
        path = self.dir / f"{code}.csv"
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=["code", "date"])
            writer.writeheader()
            for period in periods:
                writer.writerow({"code": code, "date": period})
        return path

    def test_incremental_skips_codes_already_at_target_period(self):
        self._write_csv("600519", ["2025-09-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("views.financial_data_views.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}, {"code": "000001"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, stats = select_pending_stock_codes("incremental")
        self.assertEqual(codes, ["000001"])
        self.assertEqual(stats["skipped_fresh"], 1)

    def test_full_mode_selects_all_codes(self):
        self._write_csv("600519", ["2025-09-30"])
        with patch("views.financial_data_views.FINANCIAL_DATA_DIR", str(self.dir)), \
             patch("views.financial_data_views.StockInfo.get_all_stocks",
                   return_value=[{"code": "600519"}, {"code": "000001"}]), \
             patch("views.financial_data_views.target_report_period",
                   return_value="2025-09-30"):
            codes, _stats = select_pending_stock_codes("full")
        self.assertEqual(sorted(codes), ["000001", "600519"])
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_data_views -v 1 2>&1 | tail -20
```

Expected: FAIL —— `ImportError: cannot import name 'local_max_report_period'`

- [ ] **Step 3: 实现 `backend/views/financial_data_views.py` 的改动**

在模块顶部新增常量与辅助函数：

```python
# 财务 CSV 所在目录。抽成模块常量便于测试替换。
FINANCIAL_DATA_DIR = os.path.join(settings.BASE_DIR, 'data', 'financial_data')

# 单次抓取的预计体积（KB），用于界面预估。实测 num=30 为 576KB、num=1000 为 1975KB。
ESTIMATED_KB_PER_REQUEST = {"incremental": 576, "full": 1975}

# 每个股票要抓三张表。
STATEMENTS_PER_STOCK = 3


def local_max_report_period(code: str):
    """返回本地 CSV 中该股票已有的最大报告期（YYYY-MM-DD）。

    用于增量判定 —— 「本地最新报告期落后于目标报告期」才需要重抓。
    这是修复现有缺陷的关键：旧实现按「CSV 文件是否存在」判断，首次全量
    下载后每天生成的必然是 0 条任务，财务数据永不刷新。
    """
    path = os.path.join(FINANCIAL_DATA_DIR, f"{code}.csv")
    if not os.path.exists(path):
        return None
    latest = None
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as fh:
            for record in csv.DictReader(fh):
                value = (record.get("date") or "").strip()
                if value and (latest is None or value > latest):
                    latest = value
    except Exception:
        logger.exception("读取本地财务快照失败 code=%s", code)
        return None
    return latest


def target_report_period() -> str:
    """探测新浪当前最新报告期。

    实测新浪各股票的期数一致（600519 与 000001 的利润表均到 20260930），
    因此取代表股票的最大报告期即可，不必逐只探测。
    """
    from global_config.data_fetch import AkshareFetcher
    try:
        fetcher = AkshareFetcher()
        df = fetcher.fetch_stock_financial_report("sh600519", "利润表", num=30)
        periods = [str(v) for v in df["报告日"].tolist()]
        if not periods:
            return ""
        best = max(periods)
        return f"{best[:4]}-{best[4:6]}-{best[6:8]}"
    except Exception:
        logger.exception("探测新浪最新报告期失败")
        return ""
```

改写 `select_pending_stock_codes`：

```python
def select_pending_stock_codes(mode='incremental'):
    """按模式挑出这次要抓的股票代码。

    incremental：只抓「本地最新报告期落后于新浪目标报告期」的股票。
    full：全量重抓。

    返回 (待抓代码列表, 统计字典)。
    """
    from global_config.stock_info import StockInfo

    basics = StockInfo.get_all_stocks()
    stock_codes = [stock.get('code', '') for stock in basics if stock.get('code')]

    os.makedirs(FINANCIAL_DATA_DIR, exist_ok=True)

    if mode == 'full':
        logger.info("full 模式：全量重抓 %d 只股票的财务数据", len(stock_codes))
        return list(stock_codes), {
            "total": len(stock_codes),
            "skipped_fresh": 0,
            "skipped_duplicate": 0,
            "mode": mode,
        }

    target = target_report_period()
    if not target:
        logger.warning("无法探测新浪最新报告期，本轮不生成任务")
        return [], {
            "total": len(stock_codes),
            "skipped_fresh": len(stock_codes),
            "skipped_duplicate": 0,
            "mode": mode,
        }

    pending = []
    skipped_fresh = 0
    for code in stock_codes:
        local = local_max_report_period(code)
        if local is None or local < target:
            pending.append(code)
        else:
            skipped_fresh += 1
    logger.info("增量模式：目标报告期 %s，需抓 %d 只，已最新 %d 只",
                target, len(pending), skipped_fresh)
    return pending, {
        "total": len(stock_codes),
        "skipped_fresh": skipped_fresh,
        "skipped_duplicate": 0,
        "mode": mode,
        "target_report_period": target,
    }
```

- [ ] **Step 4: 新增状态接口**

在 `backend/views/financial_data_views.py` 新增：

```python
class FinancialDataStatusView(APIView):
    """财务数据抓取状态：距上次抓取多久、待抓多少只。

    界面用它显示「上次抓取」时间与预估代价。
    """

    def get(self, request):
        from stocks.tasks import QtasksOrm

        last_run_at = None
        try:
            orm = QtasksOrm.get_instance()
            rows = orm.get_all_tasks() if hasattr(orm, "get_all_tasks") else []
            for row in rows or []:
                if str(row.get("task_type")) == "FINANCIAL_DATA_Update" and row.get("status") == "finished":
                    stamp = row.get("finished_at") or row.get("updated_at")
                    if stamp and (last_run_at is None or str(stamp) > last_run_at):
                        last_run_at = str(stamp)
        except Exception:
            logger.exception("读取财务任务历史失败")

        if last_run_at is None:
            try:
                files = [
                    os.path.join(FINANCIAL_DATA_DIR, name)
                    for name in os.listdir(FINANCIAL_DATA_DIR)
                    if name.endswith('.csv')
                ]
                if files:
                    newest = max(os.path.getmtime(path) for path in files)
                    last_run_at = datetime.fromtimestamp(newest).isoformat(timespec='seconds')
            except Exception:
                logger.exception("读取财务目录 mtime 失败")

        days_since = None
        if last_run_at:
            try:
                stamp = datetime.fromisoformat(last_run_at)
                if stamp.tzinfo is None:
                    stamp = stamp.astimezone()
                days_since = (datetime.now(stamp.tzinfo) - stamp).days
            except (TypeError, ValueError):
                days_since = None

        pending, stats = select_pending_stock_codes("incremental")
        per_request_kb = ESTIMATED_KB_PER_REQUEST["incremental"]
        estimated_mb = round(len(pending) * STATEMENTS_PER_STOCK * per_request_kb / 1024)
        estimated_minutes = max(1, round(len(pending) * STATEMENTS_PER_STOCK / 13 / 60)) if pending else 0

        return Response({
            "last_run_at": last_run_at,
            "days_since": days_since,
            "target_report_period": stats.get("target_report_period"),
            "pending_codes": len(pending),
            "total_codes": stats.get("total", 0),
            "estimated_mb": estimated_mb,
            "estimated_minutes": estimated_minutes,
        })
```

并在 `urls.py`（或项目路由文件）注册：

```python
path("api/stocks/update/financial_data/status", FinancialDataStatusView.as_view(), name="financial-data-status"),
```

- [ ] **Step 5: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_financial_data_views -v 1 2>&1 | tail -20
```

Expected: `Ran 4 tests ... OK`

- [ ] **Step 6: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/views/financial_data_views.py backend/stocks/tests/test_financial_data_views.py && git commit -m "fix: 财务增量判定改按报告期并新增状态接口"
```

---

### Task 6: 队列任务与自动调度关闭

**Files:**
- Modify: `backend/stocks/tasks/financial_update.py`
- Modify: `backend/stocks/schedule_configs.py`
- Test: `backend/stocks/tests/test_csv_update_tasks.py`（追加）

**Interfaces:**
- Consumes: `views.financial_data_views.fetch_financial_csv`、`stocks.financial_fetcher.fetch_with_backoff`
- Produces: `FinancialDataTask` 支持 `mode` 取值 `incremental` / `full`

- [ ] **Step 1: 写失败测试**

在 `backend/stocks/tests/test_csv_update_tasks.py` 追加：

```python
class FinancialTaskModeTests(SimpleTestCase):
    def test_full_mode_is_accepted(self):
        from stocks.tasks.financial_update import FinancialDataTask

        task = FinancialDataTask.__new__(FinancialDataTask)
        params = task._read_params('{"code": "600519", "mode": "full"}')
        self.assertEqual(params.get("mode"), "full")

    def test_default_mode_is_incremental(self):
        from stocks.tasks.financial_update import FinancialDataTask

        task = FinancialDataTask.__new__(FinancialDataTask)
        params = task._read_params('{"code": "600519"}')
        self.assertEqual(params.get("mode"), "incremental")

    def test_scheduled_financial_job_is_disabled(self):
        from stocks.schedule_configs import DEFAULT_CONFIGS

        config = DEFAULT_CONFIGS.get("FINANCIAL_DATA_Update")
        self.assertIsNotNone(config)
        self.assertFalse(config["enabled"])
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_csv_update_tasks.FinancialTaskModeTests -v 1 2>&1 | tail -20
```

Expected: FAIL —— `AssertionError: True is not false`（调度仍启用）

- [ ] **Step 3: 修改 `backend/stocks/tasks/financial_update.py`**

在 `run` 方法内改用退避封装并透传 `mode`：

```python
    def run(self, conn=None, params_str: Optional[str] = None) -> bool:
        """抓一只股票的财务数据写 CSV；没有有效数据算失败。"""
        params = self._read_params(params_str)
        code = params.get("code")
        if not code:
            logger.error("[财务数据任务] 缺少 code: %s", params)
            return False
        mode = params.get("mode") or "incremental"

        from stocks.financial_fetcher import fetch_with_backoff
        from views.financial_data_views import fetch_financial_csv

        try:
            success, _count, error = fetch_with_backoff(fetch_financial_csv, code, mode)
        except Exception as exc:
            logger.error("[财务数据] %s 重试耗尽: %s", code, exc)
            return False
        if not success:
            logger.error("[财务数据] %s 失败: %s", code, error)
        return success
```

在 `generate` 方法内透传 mode（原来就透传 `{"code": code, "mode": mode}`，确认 `mode` 取值包含 `full`）：

```python
        mode = str(params.get("mode") or "incremental").strip().lower()
        if mode not in ("incremental", "full"):
            mode = "incremental"
```

- [ ] **Step 4: 修改 `backend/stocks/schedule_configs.py`**

```python
    # 财务数据：一季才更新一次，改手动触发。每日 20:00 的自动任务在首次全量
    # 下载后必然生成 0 条任务（增量按报告期判定），留着只会让人误以为在跑。
    "FINANCIAL_DATA_Update": {
        "title": "更新财务数据",
        "task_desc": "逐只抓取财务数据写 CSV，队列跑空后装载进 stock_fin（手动触发）",
        "params": '{"mode":"incremental"}',
        "schedule_time": "20:00",
        "enabled": False,
    },
```

- [ ] **Step 5: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_csv_update_tasks -v 1 2>&1 | tail -20
```

Expected: `OK`

- [ ] **Step 6: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/stocks/tasks/financial_update.py backend/stocks/schedule_configs.py backend/stocks/tests/test_csv_update_tasks.py && git commit -m "feat: 财务数据改手动触发并支持全量模式"
```

---

### Task 7: 界面重构（手动触发卡片）

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/js/status-update.js`
- Modify: `frontend/js/dataset-info.js`
- Modify: `frontend/styles.css`

**Interfaces:**
- Consumes: `GET /api/stocks/update/financial_data/status`、`POST /api/stocks/update/financial_data/generate?mode=&dry_run=1`
- Produces: DOM id `updateFinancialDataIncremental`、`updateFinancialDataFull`、`financialDataLastRun`、`financialDataStatus`

- [ ] **Step 1: 改 `frontend/index.html` 的财务卡片**

把 `frontend/index.html:1601-1616` 整段替换为：

```html
            <div class="card" id="updateFinancialDataCard">
              <h3>财务数据更新<span class="card-badge manual">手动</span><i class="ri-question-line card-info" data-info-key="stock_fin" title="逐只抓取新浪三大报表，写 CSV 后队列跑空时自动装载进 stock_fin。财务数据一季更新一次，因此只支持手动触发，不做每日调度"></i></h3>
              <div class="freshness" data-freshness="stock_fin">数据最新：--</div>
              <div class="status" id="financialDataLastRun" style="margin-top:4px;">上次抓取：--</div>
              <div class="pending-load" data-pending="stock_fin"></div>
              <div class="mini-load" data-mini-load="stock_fin"></div>
              <div class="financial-actions">
                <div class="financial-action">
                  <div class="financial-action-head">
                    <span class="financial-action-title">增量刷新</span>
                    <span class="financial-action-hint" id="financialIncrementalHint">只抓报告期落后的股票</span>
                  </div>
                  <button class="btn incremental" id="updateFinancialDataIncremental" type="button" title="只抓本地最新报告期落后于新浪最新报告期的股票。只入队不执行；到「任务队列更新」里启动队列后才开始抓取">
                    生成增量任务
                  </button>
                </div>
                <div class="financial-action">
                  <div class="financial-action-head">
                    <span class="financial-action-title">全量重抓</span>
                    <span class="financial-action-hint" id="financialFullHint">覆盖已有数据，首次接入或数据异常时使用</span>
                  </div>
                  <button class="btn once outline" id="updateFinancialDataFull" type="button" title="重新抓取全部股票的三大报表并覆盖已有数据。4983 只约 29GB 流量、耗时约 20 分钟。只入队不执行">
                    生成全量任务
                  </button>
                </div>
              </div>
              <div id="updateFinancialDataStatus" class="status" style="margin-top:8px;">尚未生成任务</div>
            </div>
```

- [ ] **Step 2: 在 `frontend/styles.css` 新增样式**

追加：

```css
/* 财务数据卡片：手动触发，拆「增量刷新」「全量重抓」两个独立区块。
   配色沿用既有约定——绿=增量(.btn.incremental)、蓝=一次性(.btn.once)。 */
.card-badge {
  display: inline-block;
  margin-left: 8px;
  padding: 1px 7px;
  border-radius: 10px;
  font-size: 12px;
  font-weight: 500;
  vertical-align: middle;
}
.card-badge.manual {
  background: var(--primary-light);
  color: var(--chip-fg);
  border: 1px solid var(--primary);
}
.financial-actions {
  display: flex;
  flex-direction: column;
  gap: 12px;
  margin-top: 10px;
}
.financial-action {
  border: 1px solid var(--border, #e3e6eb);
  border-radius: 6px;
  padding: 10px 12px;
}
.financial-action-head {
  display: flex;
  align-items: baseline;
  gap: 8px;
  margin-bottom: 8px;
}
.financial-action-title { font-weight: 500; font-size: 14px; }
.financial-action-hint { color: var(--muted); font-size: 12px; }
```

- [ ] **Step 3: 在 `frontend/js/status-update.js` 替换财务按钮绑定**

把 `frontend/js/status-update.js:3690-3695` 的

```javascript
  createGenerateJob({
    buttonId: 'updateFinancialData',
    statusId: 'updateFinancialDataStatus',
    modeInputId: 'financialDataRefresh',
    endpoint: `${API_BASE}/api/stocks/update/financial_data/generate`,
  });
```

替换为：

```javascript
  // 财务数据：手动触发，拆成「增量刷新」「全量重抓」两个独立按钮。
  // 全量是 4983 只 × 3 表 ≈ 29GB 的重操作，必须先 dry-run 预览再确认。
  (function bindFinancialDataGenerate() {
    const statusEl = document.getElementById('updateFinancialDataStatus');
    if (!statusEl) return;
    const endpoint = `${API_BASE}/api/stocks/update/financial_data/generate`;

    async function run(mode, count, preview) {
      const res = await fetch(`${endpoint}?mode=${mode}`, {
        method: 'POST',
        headers: { Accept: 'application/json' },
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) throw new Error(data.message || `HTTP ${res.status}`);
      const suffix = data.generated > 0 ? '；到「任务队列更新」里启动队列后执行' : '';
      statusEl.textContent = `${data.message}${suffix}`;
      toast(data.message);
    }

    function bind(buttonId, mode, title) {
      const btn = document.getElementById(buttonId);
      if (!btn) return;
      btn.addEventListener('click', async () => {
        const oldText = btn.textContent;
        btn.disabled = true;
        btn.textContent = '预览中...';
        statusEl.textContent = '正在统计';
        try {
          const res = await fetch(`${endpoint}?mode=${mode}&dry_run=1`, {
            method: 'POST',
            headers: { Accept: 'application/json' },
          });
          const preview = await res.json().catch(() => ({}));
          if (!res.ok || preview.success === false) throw new Error(preview.message || `HTTP ${res.status}`);
          const count = preview.generated ?? 0;
          if (count <= 0) {
            statusEl.textContent = mode === 'incremental'
              ? '没有需要更新的股票（报告期均已是最新）'
              : '没有可抓取的股票';
            toast('没有需要更新的股票');
            return;
          }
          if (typeof window.showConfirmDialog !== 'function') {
            await run(mode, count, preview);
            return;
          }
          window.showConfirmDialog({
            title,
            bodyHtml: `
              <p style="margin-top:0;">将生成 <strong>${count}</strong> 个财务抓取任务并入队。</p>
              <ul style="margin:8px 0 0; padding-left:18px; color:var(--muted); font-size:13px; line-height:1.9;">
                <li>覆盖股票总数：${preview.total ?? '-'}</li>
                <li>跳过·报告期已最新：${preview.skipped_fresh ?? 0}</li>
                <li>跳过·已存在相同任务：${preview.skipped_duplicate ?? 0}</li>
                <li>预计流量：约 ${preview.estimated_mb ?? 0} MB</li>
                <li>预计耗时：约 ${preview.estimated_minutes ?? 0} 分钟</li>
              </ul>
              <p style="margin-bottom:0; color:var(--muted); font-size:12px;">每只股票抓 3 张报表（利润表/资产负债表/现金流量表），任务只入队，由「任务队列更新」实际执行。</p>
            `,
            confirmText: `生成 ${count} 个任务`,
            onConfirm: () => run(mode, count, preview),
          });
        } catch (err) {
          statusEl.textContent = `生成失败：${err.message || err}`;
        } finally {
          btn.disabled = false;
          btn.textContent = oldText;
        }
      });
    }

    bind('updateFinancialDataIncremental', 'incremental', '确认生成财务数据增量任务');
    bind('updateFinancialDataFull', 'full', '确认生成财务数据全量重抓任务');
  })();
```

- [ ] **Step 4: 在 `frontend/js/status-update.js` 加载状态并渲染「上次抓取」**

在同一文件的状态刷新逻辑里（`data-freshness` 渲染处，约 2007 行附近）追加：

```javascript
  // 财务数据：显示距上次抓取时间，按 30/90 天分级（财务一季更新一次）。
  (function bindFinancialDataStatus() {
    const el = document.getElementById('financialDataLastRun');
    if (!el) return;
    const hints = {
      incremental: document.getElementById('financialIncrementalHint'),
      full: document.getElementById('financialFullHint'),
    };

    async function load() {
      try {
        const res = await fetch(`${API_BASE}/api/stocks/update/financial_data/status`);
        const data = await res.json().catch(() => ({}));
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        if (!data.last_run_at) {
          el.textContent = '上次抓取：尚未抓取过';
          el.className = 'status';
          return;
        }
        const days = data.days_since ?? 0;
        el.textContent = `上次抓取：${String(data.last_run_at).replace('T', ' ').slice(0, 16)} · 距今 ${days} 天`;
        el.className = `status ${days <= 30 ? 'ok' : days <= 90 ? 'late' : 'stale'}`;
        if (hints.incremental) {
          hints.incremental.textContent = data.pending_codes
            ? `只抓报告期落后的股票 · 预计 ${data.pending_codes} 只 · ~${data.estimated_mb}MB · ~${data.estimated_minutes} 分钟`
            : '本地报告期已是最新';
        }
        if (hints.full) {
          hints.full.textContent = `覆盖已有数据 · 预计 ${data.total_codes ?? 0} 只 · ~${data.total_codes ? Math.round(data.total_codes * 3 * 1975 / 1024) : 0}MB · ~20 分钟`;
        }
      } catch (err) {
        el.textContent = '上次抓取：读取失败';
        el.className = 'status';
      }
    }

    load();
  })();
```

- [ ] **Step 5: 在 `frontend/js/dataset-info.js` 修正数据源说明**

把 `frontend/js/dataset-info.js:60-70` 的 `stock_fin` 条目改为：

```javascript
    stock_fin: {
      title: '财务数据',
      summary: '个股财务指标（营收、利润、每股指标、现金流、资产负债等 80 个字段），按报告期一条记录。数据源是新浪三大报表（利润表/资产负债表/现金流量表），并记录每期报告的可见交易日。',
      rows: [
        ['存放表', 'stock_fin'],
        ['字段', 'code、date，加 80 个指标列：CM_（主要指标）17 个、PSI_（每股指标）17 个、FR_（盈利能力）8 个、PCP_（营运能力）16 个、GCP_（成长能力）6 个、OCP_（偿债能力）9 个、EQL_（估值）7 个；另有 visible_date、pit_status、source_updated_at、source_publish_date 四列'],
        ['主键', '(code, date)，按 toYYYYMM(date) 分区'],
        ['数据源', 'akshare stock_financial_report_sina，新浪三大报表，逐只抓取'],
        ['可见时点', 'visible_date 为该期报告可用于交易信号的最早交易日，取「法定披露窗口」与「年差修正后的新浪更新日期」中更早者；pit_status 标记可信度（verified / approx / unverifiable）'],
        ['更新方式', '手动触发。财务一季更新一次，不做每日调度；界面「财务数据更新」卡片可分别生成增量任务与全量重抓任务'],
      ],
    },
```

- [ ] **Step 6: 手工验证**

启动后端与前端，在「数据更新」页检查：

1. 财务卡片显示 `[手动]` 标签；
2. 「上次抓取」显示日期与距今天数，颜色按 30/90 天分级；
3. 点「生成增量任务」先出预览对话框，显示待抓只数、预计流量、预计耗时；
4. 预览对话框的文案与按钮为绿/蓝对应色；
5. `dataset-info` 里财务数据说明显示"新浪三大报表"而非"同花顺"。

- [ ] **Step 7: 提交**

```bash
cd /Users/nan/git/stockdata && git add frontend/index.html frontend/js/status-update.js frontend/js/dataset-info.js frontend/styles.css && git commit -m "feat: 财务数据改为手动触发的增量与全量双入口"
```

---

### Task 8: stock_data 视图口径复核

**Files:**
- Modify: `backend/db/sql/stock_data.sql`
- Test: `backend/stocks/tests/test_stock_data_view_sql.py`（追加）

**Interfaces:**
- Consumes: 无
- Produces: `stock_data` 视图在 Nullable 化后估值口径不变

- [ ] **Step 1: 写失败测试**

在 `backend/stocks/tests/test_stock_data_view_sql.py` 追加：

```python
    def test_financial_columns_use_nullable_semantics(self):
        self.assertIn("CM_BEPS", VIEW_SQL)
        self.assertNotIn("ifNull(latest.CM_BEPS", VIEW_SQL)
        self.assertIn("LIMIT 1 BY code", VIEW_SQL)
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_stock_data_view_sql -v 1 2>&1 | tail -20
```

Expected: 依当前 SQL 内容判断（若已满足则 PASS，否则 FAIL）

- [ ] **Step 3: 复核并修正 `backend/db/sql/stock_data.sql`**

要点（逐条核对后修改，不要盲改）：

1. `if(latest_daily.latest_close > 0 AND financial.annual_beps > 0, ...)` 中，`annual_beps` 来自 `stock_fin.CM_BEPS`，Nullable 后 `NULL > 0` 结果为 `NULL`，`if` 条件为 `NULL` 时走 `else` 分支返回 `CAST(NULL AS Nullable(Float64))` —— **语义正确，无需改**。但要确认 `SETTINGS join_use_nulls = 1` 已存在（实测 SQL 末尾有）。
2. `financial.ttm_beps` 的表达式 `latest.CM_BEPS + annual.annual_beps - prior.CM_BEPS`：任一为 NULL 时整体为 NULL，**符合预期**（原来会静默变成 0 参与运算）。
3. `market_cap` 的 `latest_daily.latest_close * financial.total_equity / financial.book_value_per_share`：分母为 NULL 时结果 NULL，**符合预期**。
4. `latest_fin` 的 `LIMIT 1 BY code` 选取逻辑保持不变 —— Nullable 列不影响去重。

因此**核心口径无需修改**，只需在文件头注释里补充说明 Nullable 语义：

```sql
-- 财务列已改为 Nullable(Float64)：缺失值不再是 0，而是 NULL。
-- 下列 if(条件, ..., CAST(NULL AS Nullable(Float64))) 的判定在 NULL 时会走 else，
-- 与「缺失」语义一致。ttm_beps / market_cap 的算式在任一分量为 NULL 时整体为 NULL，
-- 不会像旧口径那样让 0 静默参与运算。
```

- [ ] **Step 4: 跑测试确认通过**

```bash
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests.test_stock_data_view_sql stocks.tests.test_dataset_quality -v 1 2>&1 | tail -20
```

Expected: PASS

- [ ] **Step 5: 在本机重建视图并核对估值未变**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY'
import json, requests
cfg = json.load(open("backend/global_config/config.json"))["database"]
base = f"http://{cfg['host']}:{cfg['httpport']}/?database=default&user={cfg['user']}&password={cfg['password']}"
sql = open("backend/db/sql/stock_data.sql", encoding="utf-8").read()
r = requests.post(base, data=sql)
print("重建视图:", r.status_code, r.text[:200])
r = requests.post(base, data="SELECT count(), countIf(pe IS NULL), countIf(pb IS NULL), countIf(market_cap IS NULL) FROM default.stock_data FORMAT TSV")
print("行数 / pe空 / pb空 / 市值空:", r.text.strip())
PY
```

Expected: `200`；行数与改前一致（约 4983），空值比例在合理范围。

- [ ] **Step 6: 提交**

```bash
cd /Users/nan/git/stockdata && git add backend/db/sql/stock_data.sql backend/stocks/tests/test_stock_data_view_sql.py && git commit -m "docs: 复核 stock_data 视图在财务列可空后的估值口径"
```

---

### Task 9: 小批量验证

**Files:**
- Create: `backend/stocks/tests/test_financial_pit_integration.py`
- Modify: `backend/views/financial_data_views.py`（如需暴露调试入口）

**Interfaces:**
- Consumes: Task 1~8 全部产物
- Produces: 验证报告（不入库）

- [ ] **Step 1: 跑真实抓取（10 只）**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY' 2>&1 | tail -40
import os, django
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "settings")
django.setup()
from views.financial_data_views import fetch_financial_csv
import csv

for code in ["600519", "000001", "601318", "000002", "300750",
             "688981", "002594", "600036", "601899", "002415"]:
    ok, count, err = fetch_financial_csv(code, mode="full")
    print(f"{code}: ok={ok} rows={count} err={err}")
PY
```

Expected: 10 只全部 `ok=True`，每只约 100~125 行。

- [ ] **Step 2: 核对数值与新浪原表一致**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY' 2>&1 | tail -40
import csv, akshare as ak

df = ak.stock_financial_report_sina(stock="sh600519", symbol="利润表")
df["报告日"] = df["报告日"].astype(str)
row = df[df["报告日"] == "20260930"].iloc[0]

with open("data/financial_data/600519.csv", encoding="utf-8-sig", newline="") as fh:
    rows = {r["date"]: r for r in csv.DictReader(fh)}
local = rows["2026-09-30"]

checks = [
    ("营业总收入", "CM_TOR"),
    ("净利润", "CM_NP"),
    ("基本每股收益", "CM_BEPS"),
]
for cn, column in checks:
    remote = float(row[cn])
    mine = local.get(column)
    print(f"{column}: 新浪={remote} 本地={mine}  一致={mine is not None and abs(float(mine) - remote) < 1e-6}")
PY
```

Expected: 三项全部 `一致=True`。

- [ ] **Step 3: 核对 visible_date 与 pit_status**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY' 2>&1 | tail -40
import csv, collections
with open("data/financial_data/600519.csv", encoding="utf-8-sig", newline="") as fh:
    rows = list(csv.DictReader(fh))
print("pit_status 分布:", collections.Counter(r["pit_status"] for r in rows))
for r in sorted(rows, key=lambda x: x["date"], reverse=True)[:6]:
    print(f"  报告期={r['date']}  visible_date={r['visible_date']}  status={r['pit_status']}")
PY
```

Expected: `verified` 为主；`visible_date` 严格晚于报告期；老期为 `approx` 或 `unverifiable`。

- [ ] **Step 4: 核对缺失值为空而非 0**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY' 2>&1 | tail -20
import csv
with open("data/financial_data/600602.csv", encoding="utf-8-sig", newline="") as fh:
    rows = list(csv.DictReader(fh))
early = [r for r in rows if r["date"] < "1991-01-01"]
for r in early[:2]:
    print(f"  报告期={r['date']} CM_TOR={r['CM_TOR']!r} CM_ROE={r['CM_ROE']!r}")
PY
```

Expected: 早期无披露期的指标为空串（CSV 空串 → 入库 NULL），不是 `0`。

- [ ] **Step 5: 验证增量判定**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY' 2>&1 | tail -20
import os, django
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "settings")
django.setup()
from views.financial_data_views import select_pending_stock_codes
codes, stats = select_pending_stock_codes("incremental")
print("目标报告期:", stats.get("target_report_period"))
print("待抓:", len(codes), "已最新:", stats.get("skipped_fresh"))
PY
```

Expected: 目标报告期为 `2026-09-30`；10 只刚抓的股票落在 `skipped_fresh`，其余进入待抓。

- [ ] **Step 6: 提交验证脚本**

```bash
cd /Users/nan/git/stockdata && git add backend/stocks/tests/test_financial_pit_integration.py && git commit -m "test: 财务数据可见时点端到端验证脚本"
```

---

### Task 10: 契约 1.1.0（QWeSDK）

**Files:**
- Create: `m/contract/schemas/factor_research_v1_1.json`
- Create: `tests/contract/test_factor_research_v1_1.py`

**Interfaces:**
- Consumes: `m/contract/schemas/factor_research_v1.json`（保持不变）
- Produces: 契约 `1.1.0`，新增辅助角色 `financialMetrics`、`executionMappings.auxiliary.financialMetrics`、财务字段目录 `financialFieldCatalog`

- [ ] **Step 1: 写失败测试**

创建 `tests/contract/test_factor_research_v1_1.py`：

```python
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "m" / "contract" / "schemas" / "factor_research_v1_1.json"


@pytest.fixture(scope="module")
def schema():
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def test_contract_version_is_1_1_0(schema):
    assert schema["properties"]["contractVersion"]["const"] == "1.1.0"
    assert schema["$id"].endswith("1.1.0/schema.json")


def test_financial_metrics_role_is_allowed(schema):
    roles = schema["$defs"]["auxiliaryComponent"]["properties"]["role"]["enum"]
    assert "financialMetrics" in roles


def test_execution_mapping_accepts_financial_metrics(schema):
    names = schema["$defs"]["executionMapping"]["properties"]["auxiliary"]["propertyNames"]["enum"]
    assert "financialMetrics" in names


def test_financial_field_catalog_declares_required_fields(schema):
    catalog = schema["$defs"]["financialFieldCatalog"]["properties"]["fields"]["items"]["properties"]
    names = catalog["name"]["enum"]
    for expected in ("fin_revenue_ytd", "fin_net_profit_ytd", "fin_roe_ytd"):
        assert expected in names


def test_financial_fields_are_in_expression_enum(schema):
    expr = schema["$defs"]["expression"]["oneOf"][1]["properties"]["name"]["enum"]
    assert "fin_revenue_ytd" in expr
    assert "close" in expr
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest tests/contract/test_factor_research_v1_1.py -q 2>&1 | tail -20
```

Expected: FAIL —— 文件不存在

- [ ] **Step 3: 创建 `m/contract/schemas/factor_research_v1_1.json`**

以 `factor_research_v1.json` 为基础复制，改为 `"$id": "https://qwesdk.dev/contracts/factor-research/1.1.0/schema.json"`、`"title": "QWeSDK Factor Research Contract 1.1.0"`、`"contractVersion": {"const": "1.1.0"}`，并做以下增补：

1. `expression` 的 `field` 节点 `name` 枚举追加财务字段：

```json
            "name": {
              "enum": [
                "open", "high", "low", "close", "volume", "amount", "turnover", "returns",
                "fin_revenue_ytd", "fin_net_profit_ytd", "fin_parent_net_profit_ytd",
                "fin_operating_cash_flow_ytd", "fin_basic_eps", "fin_bvps",
                "fin_roe_ytd", "fin_gross_margin_ytd", "fin_net_margin_ytd",
                "fin_debt_ratio"
              ]
            }
```

2. `auxiliaryComponent` 的 `role` 枚举追加 `"financialMetrics"`。

3. `executionMapping.auxiliary.propertyNames.enum` 追加 `"financialMetrics"`。

4. 新增 `financialFieldCatalog` 定义：

```json
    "financialFieldCatalog": {
      "type": "object",
      "additionalProperties": false,
      "required": ["fields"],
      "properties": {
        "fields": {
          "type": "array",
          "minItems": 1,
          "items": {
            "type": "object",
            "additionalProperties": false,
            "required": ["name", "unit", "periodType", "sourceColumn"],
            "properties": {
              "name": {
                "enum": [
                  "fin_revenue_ytd", "fin_net_profit_ytd", "fin_parent_net_profit_ytd",
                  "fin_operating_cash_flow_ytd", "fin_basic_eps", "fin_bvps",
                  "fin_roe_ytd", "fin_gross_margin_ytd", "fin_net_margin_ytd",
                  "fin_debt_ratio"
                ]
              },
              "unit": { "enum": ["cny", "cny_per_share", "ratio"] },
              "periodType": { "enum": ["ytd", "point_in_time"] },
              "sourceColumn": { "type": "string", "pattern": "^[A-Za-z_][A-Za-z0-9_]{0,127}$" },
              "caveat": { "type": "string" }
            }
          }
        }
      }
    }
```

5. `factor_research_request` 的 `dataset` 允许携带 `auxiliaryComponents` 中的 `financialMetrics`，并允许 `financialFieldCatalog` 字段。

- [ ] **Step 4: 跑测试确认通过**

```bash
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest tests/contract/test_factor_research_v1_1.py -q 2>&1 | tail -20
```

Expected: PASS（5 passed）

- [ ] **Step 5: 确认 1.0.0 未被改动**

```bash
cd /Users/nan/git/QWeSDK && git diff --stat m/contract/schemas/factor_research_v1.json && PYTHONPATH=. .venv/bin/pytest tests/contract -q 2>&1 | tail -10
```

Expected: `git diff --stat` 无输出；既有契约测试全绿。

- [ ] **Step 6: 提交**

```bash
cd /Users/nan/git/QWeSDK && git add m/contract/schemas/factor_research_v1_1.json tests/contract/test_factor_research_v1_1.py && git commit -m "feat: 因子研究契约 1.1.0 增加财务字段与 financialMetrics 角色"
```

---

### Task 11: QWeSDK 财务 Provider（as-of 合并）

**Files:**
- Modify: `m/data_access/clickhouse.py`
- Modify: `m/worker/protocol.py`
- Modify: `m/factor_research/engine.py`
- Test: `tests/data_access/test_financial_provider.py`

**Interfaces:**
- Consumes: 契约 `1.1.0` 的 `financialMetrics` 角色；`stock_fin` 的 `visible_date` 列
- Produces:
  - `clickhouse.FINANCIAL_FIELDS` — 冻结的财务字段集合
  - `clickhouse.FINANCIAL_SOURCE_COLUMNS` — 财务字段 → `stock_fin` 物理列映射
  - `ClickHouseDatasetLoader.load_financial_metrics(component, *, symbols, start_date, end_date, max_rows=5_000_000) -> pandas.DataFrame`
  - `clickhouse.merge_financial_asof(panel, financial, *, date_column="date") -> pandas.DataFrame`

- [ ] **Step 1: 写失败测试**

创建 `tests/data_access/test_financial_provider.py`：

```python
import pandas as pd
import pytest

from m.data_access.clickhouse import (
    FINANCIAL_FIELDS,
    merge_financial_asof,
)


def _panel():
    return pd.DataFrame({
        "code": ["600519", "600519", "600519"],
        "date": pd.to_datetime(["2025-09-29", "2025-10-30", "2025-10-31"]),
        "close": [1.0, 2.0, 3.0],
    })


def _financial():
    return pd.DataFrame({
        "code": ["600519", "600519"],
        "visible_date": pd.to_datetime(["2025-10-30", "2025-12-01"]),
        "fin_revenue_ytd": [100.0, 200.0],
    })


def test_financial_fields_are_declared():
    assert "fin_revenue_ytd" in FINANCIAL_FIELDS
    assert "close" not in FINANCIAL_FIELDS


def test_value_is_not_visible_before_visible_date():
    merged = merge_financial_asof(_panel(), _financial())
    assert pd.isna(merged.loc[0, "fin_revenue_ytd"])
    assert merged.loc[1, "fin_revenue_ytd"] == 100.0


def test_newer_revision_wins_after_its_visible_date():
    merged = merge_financial_asof(_panel(), _financial())
    assert pd.isna(merged.loc[2, "fin_revenue_ytd"])


def test_missing_value_stays_nan_not_zero():
    financial = _financial()
    financial.loc[0, "fin_revenue_ytd"] = None
    merged = merge_financial_asof(_panel(), financial)
    assert pd.isna(merged.loc[1, "fin_revenue_ytd"])
    assert (merged["fin_revenue_ytd"].dropna() != 0).all()
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest tests/data_access/test_financial_provider.py -q 2>&1 | tail -20
```

Expected: FAIL —— `ImportError: cannot import name 'FINANCIAL_FIELDS'`

- [ ] **Step 3: 在 `m/data_access/clickhouse.py` 新增 Provider**

在 `PANEL_FIELDS` 定义之后新增：

```python
# 财务字段白名单。财务字段不进行情面板，走独立的 as-of 合并 Provider。
FINANCIAL_FIELDS = frozenset({
    "fin_revenue_ytd", "fin_net_profit_ytd", "fin_parent_net_profit_ytd",
    "fin_operating_cash_flow_ytd", "fin_basic_eps", "fin_bvps",
    "fin_roe_ytd", "fin_gross_margin_ytd", "fin_net_margin_ytd",
    "fin_debt_ratio",
})

# 财务字段 -> stock_fin 物理列。列名只存在于实现侧，不进契约。
FINANCIAL_SOURCE_COLUMNS = {
    "fin_revenue_ytd": "CM_TOR",
    "fin_net_profit_ytd": "CM_NP",
    "fin_parent_net_profit_ytd": "CM_NRNP",
    "fin_operating_cash_flow_ytd": "CM_NOCF",
    "fin_basic_eps": "CM_BEPS",
    "fin_bvps": "CM_NAPS",
    "fin_roe_ytd": "CM_ROE",
    "fin_gross_margin_ytd": "CM_GM",
    "fin_net_margin_ytd": "CM_NPM",
    "fin_debt_ratio": "CM_ALR",
}
```

新增 as-of 合并函数：

```python
def merge_financial_asof(
    panel: pd.DataFrame,
    financial: pd.DataFrame,
    *,
    date_column: str = "date",
) -> pd.DataFrame:
    """按 ``visible_date <= trade_date`` 把财务值并入日线面板。

    财务报告期不等于可见时点：只有 ``visible_date`` 之后（含当日）的交易日
    才能看到该期数据。这里按 code 分组做向后 as-of 匹配，取每个交易日当时
    可见的最新版本。

    缺失值保持 NaN，不填 0。
    """
    if financial is None or financial.empty:
        return panel

    left = panel.sort_values(["code", date_column]).reset_index(drop=True)
    right = financial.sort_values(["code", "visible_date"]).reset_index(drop=True)

    merged = pd.merge_asof(
        left,
        right,
        left_on=date_column,
        right_on="visible_date",
        by="code",
        direction="backward",
        allow_exact_matches=True,
    )
    return merged
```

新增加载函数（放在 `load_auxiliary_role_data` 附近）：

```python
def load_financial_metrics(
    component: dict[str, Any],
    *,
    symbols: list[str] | None = None,
    start_date: date | datetime | str | None = None,
    end_date: date | datetime | str | None = None,
    session=None,
    url: str | None = None,
    user: str | None = None,
    password: str | None = None,
    max_rows: int = 5_000_000,
) -> pd.DataFrame:
    """读取冻结的财务辅助数据并按可见时点返回。

    只返回契约声明过的财务字段，且列名是契约字段名（不是 ClickHouse 物理列）。
    """
    if not isinstance(component, dict):
        raise DatasetContractError("DATASET_MANIFEST_INVALID", "auxiliary component is invalid")
    if component.get("role") != "financialMetrics":
        raise DatasetContractError("DATASET_MANIFEST_INVALID", "auxiliary component role is invalid")
    mappings = component.get("executionMappings")
    if not isinstance(mappings, dict) or set(mappings) != {"financialMetrics"}:
        raise DatasetContractError(
            "DATASET_MANIFEST_INVALID",
            "auxiliary component executionMappings do not match its role",
        )
    table = _identifier(mappings.get("financialMetrics"), "auxiliaryComponents.financialMetrics.executionMappings")
    if type(max_rows) is not int or not 1 <= max_rows <= 5_000_000:
        raise DatasetContractError("DATASET_LIMIT_INVALID", "auxiliary row limit is invalid")

    source_columns = sorted({FINANCIAL_SOURCE_COLUMNS[field] for field in FINANCIAL_FIELDS})
    select = ", ".join(f"`{column}`" for column in source_columns)
    conditions = [f"visible_date IS NOT NULL"]
    if start_date is not None:
        conditions.append(f"visible_date >= '{_date(start_date, 'start_date').isoformat()}'")
    if end_date is not None:
        conditions.append(f"visible_date <= '{_date(end_date, 'end_date').isoformat()}'")
    if symbols:
        joined = ", ".join("'" + str(symbol).replace("'", "''") + "'" for symbol in symbols)
        conditions.append(f"code IN ({joined})")
    where = " AND ".join(conditions)

    query = (
        f"SELECT code, visible_date, {select} FROM {table} "
        f"WHERE {where} ORDER BY code, visible_date"
    )
    try:
        frame = _query_dataframe(query, session=session, url=url, user=user, password=password)
    except Exception as exc:
        raise DatasetContractError(
            "AUXILIARY_DATA_UNAVAILABLE", "frozen financial data query failed"
        ) from exc
    if frame is None or frame.empty:
        return pd.DataFrame(columns=["code", "visible_date", *sorted(FINANCIAL_FIELDS)])
    if len(frame) > max_rows:
        raise DatasetContractError("DATASET_ROW_LIMIT_EXCEEDED", "financial data exceeds row limit")

    rename = {column: field for field, column in FINANCIAL_SOURCE_COLUMNS.items()}
    frame = frame.rename(columns=rename)
    for field in FINANCIAL_FIELDS:
        if field not in frame.columns:
            frame[field] = pd.NA
        frame[field] = pd.to_numeric(frame[field], errors="coerce")
    return frame[["code", "visible_date", *sorted(FINANCIAL_FIELDS)]]
```

> **实施注意**：本文件没有 `_query_dataframe`。`load_financial_metrics` **必须实现为 `ClickHouseDatasetLoader` 的方法**（该类已有 `load_daily` / `load_panel` / `load_signal_and_raw_execution_panels` / `load_index_constituents` 等），沿用同一套 `__init__` 会话、超时与行数校验约定，不得另造连接管理。上面的代码块是逻辑骨架，落地时按 `load_panel` 的实际写法补齐请求与响应解析。

- [ ] **Step 4: 在 `m/worker/protocol.py` 追加角色**

```python
AUXILIARY_ROLES = frozenset({
    "industryClassification",
    "industryConstituents",
    "industryIndex",
    "marketIndexDaily",
    "indexConstituents",
    "financialMetrics",
})

AUXILIARY_DATASET_IDS = {
    "industryClassification": "cn-sw-industry",
    "industryConstituents": "cn-sw-industry",
    "industryIndex": "cn-sw-industry",
    "marketIndexDaily": "cn-index-daily",
    "indexConstituents": "cn-index-daily",
    "financialMetrics": "cn-stock-financials",
}
```

- [ ] **Step 5: 在 `m/factor_research/engine.py` 合并财务面板**

在加载日线面板之后、计算因子之前插入：

```python
    # 财务字段走独立的 as-of 合并：只有 visible_date 之后的交易日才可见。
    from m.factor_research.expression import expression_dependencies

    dependencies = expression_dependencies(expression)
    financial_fields = {
        field for field in FINANCIAL_FIELDS if field in dependencies
    }
    if financial_fields:
        from m.data_access.clickhouse import merge_financial_asof

        component = _require_financial_component(spec)
        financial = loader.load_financial_metrics(
            component,
            symbols=symbols,
            start_date=load_start,
            end_date=load_end,
        )
        panel = merge_financial_asof(panel, financial)
```

> **实施注意**：字段依赖集合用 `m/factor_research/expression.py` 里既有的 `expression_dependencies(expression)` 提取（该函数已存在，返回 `set[str]`），不要新写一套遍历。

- [ ] **Step 6: 跑测试确认通过**

```bash
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest tests/data_access/test_financial_provider.py -q 2>&1 | tail -20
```

Expected: `Ran 4 tests ... OK`

- [ ] **Step 7: 跑全量回归**

```bash
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest -q 2>&1 | tail -20
```

Expected: 全部通过，既有测试无回归。

- [ ] **Step 8: 提交**

```bash
cd /Users/nan/git/QWeSDK && git add m/data_access/clickhouse.py m/worker/protocol.py m/factor_research/engine.py tests/data_access/test_financial_provider.py && git commit -m "feat: 因子研究支持财务字段 as-of 合并"
```

---

### Task 12: Helix 接入

**Files:**
- Modify: `backend/src/main/java/com/helix/quant/factor/FactorExpressionValidator.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java`
- Modify: `backend/src/main/java/com/helix/quant/backtest/HttpExecutionGatewayClient.java`
- Modify: `backend/src/main/java/com/helix/quant/factor/FactorResearchService.java`
- Modify: `frontend/src/pages/FactorResearch.js`
- Test: `backend/src/test/java/com/helix/quant/factor/FactorExpressionValidatorTest.java`

**Interfaces:**
- Consumes: 契约 `1.1.0` 字段目录
- Produces: Helix 允许含 `fin_*` 字段的因子表达式；数据集准入支持 `financialMetrics`

- [ ] **Step 1: 写失败测试**

在 `backend/src/test/java/com/helix/quant/factor/FactorExpressionValidatorTest.java` 追加：

```java
    @Test
    void acceptsFinancialField() {
        ObjectMapper mapper = new ObjectMapper();
        FactorExpressionValidator validator = new FactorExpressionValidator(mapper);
        String json = "{\"op\":\"field\",\"name\":\"fin_revenue_ytd\"}";
        FactorExpressionValidator.Result result = validator.validate(mapper.readTree(json));
        assertThat(result.dependencies()).containsExactly("fin_revenue_ytd");
        assertThat(result.contentHash()).startsWith("sha256:");
    }

    @Test
    void stillRejectsUnknownField() {
        ObjectMapper mapper = new ObjectMapper();
        FactorExpressionValidator validator = new FactorExpressionValidator(mapper);
        String json = "{\"op\":\"field\",\"name\":\"fin_not_exist\"}";
        assertThatThrownBy(() -> validator.validate(mapper.readTree(json)))
            .isInstanceOf(IllegalArgumentException.class);
    }
```

- [ ] **Step 2: 跑测试确认失败**

```bash
cd /Users/nan/git/Helix && ./scripts/helix-java21.sh mvn -f backend test -Dtest=FactorExpressionValidatorTest 2>&1 | tail -30
```

Expected: FAIL —— 财务字段被拒

- [ ] **Step 3: 改 `FactorExpressionValidator` 的字段白名单**

把硬编码的 `FIELDS` 改为读取契约字段目录。最小实现（契约文件路径可配置）：

```java
    // 允许引用的字段白名单：行情字段 + 契约声明的财务字段。
    // 财务字段名由跨仓库契约（factor-research/1.1.0）定义，避免两侧各自维护。
    private static final Set<String> FIELDS = loadFieldWhitelist();

    private static Set<String> loadFieldWhitelist() {
        Set<String> fields = new LinkedHashSet<>(Set.of(
                "open", "high", "low", "close", "volume", "amount", "turnover", "returns"));
        Path contract = contractPath();
        if (contract != null) {
            try {
                JsonNode schema = MAPPER.readTree(contract.toFile());
                for (JsonNode node : schema.path("$defs").path("expression").path("oneOf")) {
                    JsonNode name = node.path("properties").path("name").path("enum");
                    if (name.isArray()) {
                        name.forEach(item -> fields.add(item.asText()));
                    }
                }
            } catch (Exception exc) {
                // 契约不可读时退回行情字段白名单，保证旧行为可用
                return Set.copyOf(fields);
            }
        }
        return Set.copyOf(fields);
    }
```

> **实施注意**：契约 JSON 在 QWeSDK 仓库，Helix 侧需确定读取路径（打包进 Helix 资源目录或从配置指定）。落地时选一种固定方案并在 `docs/current/` 记录，不要依赖运行环境的相对路径。

- [ ] **Step 4: 改 `DatasetExecutionAdmission` 准入**

```java
    private static final Map<String, String> AUXILIARY_DATASET_BY_ROLE = Map.of(
            "industryClassification", "cn-sw-industry",
            "industryConstituents", "cn-sw-industry",
            "industryIndex", "cn-sw-industry",
            "marketIndexDaily", "cn-index-daily",
            "indexConstituents", "cn-index-daily",
            "financialMetrics", "cn-stock-financials");

    private static final Set<String> ALLOWED_AUXILIARY_ROLES = Set.of(
            "industryClassification", "industryConstituents", "industryIndex",
            "marketIndexDaily", "indexConstituents", "financialMetrics");
```

- [ ] **Step 5: 改 `HttpExecutionGatewayClient` 的角色白名单**

在 `AUXILIARY_ROLES` 常量处追加 `"financialMetrics"`（该文件已有角色白名单，按既有写法追加即可）。

- [ ] **Step 6: 改 `FactorResearchService` 的 RunSpec 冻结**

在构造 `datasetSpec` 时，把财务可见日口径与 `pit_status` 分布冻结进 RunSpec：

```java
        Map<String, Object> datasetSpec = new LinkedHashMap<>();
        datasetSpec.put("id", request.datasetId());
        datasetSpec.put("version", request.datasetVersion());
        datasetSpec.put("manifestHash", dataset.get("manifestHash"));
        datasetSpec.put("sourceType", "clickhouse");
        datasetSpec.put("frequency", "daily");
        datasetSpec.put("adjustmentMode", request.adjustmentMode());
        datasetSpec.put("financialVisibility", financialVisibility(dataset));
        datasetSpec.put("manifest", ExecutionManifestProjection.forExecution(
                castManifest(dataset.get("manifest")), String.valueOf(dataset.get("manifestHash")), mapper));
```

新增辅助方法：

```java
    /** 冻结财务可见时点口径，使 Run 可复现且可审计。 */
    private Map<String, Object> financialVisibility(Map<String, Object> dataset) {
        Map<String, Object> visibility = new LinkedHashMap<>();
        visibility.put("rule", "visible_date = next_trading_day(min(statutory_deadline, repaired_update_date))");
        visibility.put("statutoryWindow", Map.of("Q1", 30, "Q2", 60, "Q3", 30, "Q4", 120));
        visibility.put("pitStatuses", List.of("verified", "approx", "unverifiable"));
        return visibility;
    }
```

- [ ] **Step 7: 改前端提示**

把 `frontend/src/pages/FactorResearch.js:787` 的

```javascript
      <Text type="secondary">仅允许行情字段和受限算子；财务字段、Python 与 SQL 不可用于历史评价。</Text>
```

改为：

```javascript
      <Text type="secondary">允许行情字段与财务字段（fin_ 前缀，按报告可见日生效）与受限算子；Python 与 SQL 不可用于历史评价。</Text>
```

- [ ] **Step 8: 跑测试确认通过**

```bash
cd /Users/nan/git/Helix && ./scripts/helix-java21.sh mvn -f backend test -Dtest=FactorExpressionValidatorTest 2>&1 | tail -30
```

Expected: PASS

- [ ] **Step 9: 跑全量回归**

```bash
cd /Users/nan/git/Helix && ./scripts/helix-java21.sh mvn -f backend test 2>&1 | tail -30
cd /Users/nan/git/Helix && CI=true npm --prefix frontend test -- --watchAll=false 2>&1 | tail -20
```

Expected: 全部通过。

- [ ] **Step 10: 提交**

```bash
cd /Users/nan/git/Helix && git add backend/src/main/java/com/helix/quant/factor/FactorExpressionValidator.java backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java backend/src/main/java/com/helix/quant/backtest/HttpExecutionGatewayClient.java backend/src/main/java/com/helix/quant/factor/FactorResearchService.java backend/src/test/java/com/helix/quant/factor/FactorExpressionValidatorTest.java frontend/src/pages/FactorResearch.js && git commit -m "feat: 因子研究接入财务字段与 financialMetrics 数据集"
```

---

### Task 13: 全量重抓与数据集发布

**Files:**
- 无代码改动（执行操作）

**Interfaces:**
- Consumes: Task 1~12 全部产物
- Produces: 刷新后的 `stock_fin` 与新的数据集版本

- [ ] **Step 1: 归档旧 CSV**

```bash
cd /Users/nan/git/stockdata && mkdir -p data/financial_data_legacy && mv data/financial_data/*.csv data/financial_data_legacy/ 2>/dev/null; ls data/financial_data_legacy | wc -l
```

Expected: 归档数量与原目录一致（旧 CSV 不删除，供交叉校验）。

- [ ] **Step 2: 生成全量任务**

```bash
cd /Users/nan/git/stockdata && curl -sS -X POST "http://127.0.0.1:8000/api/stocks/update/financial_data/generate?mode=full&dry_run=1"
```

Expected: `generated` 约 4983，`estimated_mb` 约 29000，`estimated_minutes` 约 20。

- [ ] **Step 3: 执行队列**

在「任务队列更新」页启动队列，观察三表进度与失败数。

Expected: 4983 只全部完成，失败数 < 50。

- [ ] **Step 4: 核对装载结果**

```bash
cd /Users/nan/git/stockdata && python3 - <<'PY'
import json, requests
cfg = json.load(open("backend/global_config/config.json"))["database"]
base = f"http://{cfg['host']}:{cfg['httpport']}/?database=default&user={cfg['user']}&password={cfg['password']}"
for q in [
  "SELECT count(), uniqExact(code), uniqExact(date), min(date), max(date) FROM default.stock_fin FORMAT TSV",
  "SELECT pit_status, count() FROM default.stock_fin GROUP BY pit_status ORDER BY 2 DESC FORMAT TSV",
  "SELECT countIf(isNull(CM_ROE)) AS roe_null, countIf(CM_ROE=0) AS roe_zero, count() FROM default.stock_fin FORMAT TSV",
  "SELECT countIf(visible_date <= date) AS bad_visible FROM default.stock_fin FORMAT TSV",
]:
    print(requests.post(base, data=q).text.strip())
PY
```

Expected:
- 行数与改前同量级（约 38 万），股票数 4983；
- `pit_status` 三态都有分布；
- `roe_null` > 0 且 `roe_zero` 明显少于改前；
- `bad_visible` 为 **0**（可见日必须严格晚于报告期）。

- [ ] **Step 5: 发数据集版本**

在 Helix 管理页登记 `cn-stock-financials` 的新版本，`pointInTimeSafe=true`，发布为 `ready`。

- [ ] **Step 6: 端到端验收**

在 Helix 因子研究页创建一个含 `fin_revenue_ytd` 的因子并运行，确认结果带有财务 PIT 质量警告。

---

## 实施记录（实际执行后的偏差）

| Task | 状态 | 与计划的偏差 |
|---|---|---|
| 1 可见日计算 | 完成 | 年差修正规则从「同季度序列取最小年差」改为「**按季度规则定年份**」（Q1/Q2/Q3 当年、Q4 次年）。原规则在 `update_time` 普遍错位时不成立。 |
| 2 表结构 | 完成 | 实际迁移需 **80 次 ALTER**（含下划线的列名正则匹配不到），耗时约 12 分钟。 |
| 3 抓取与 CSV | 完成 | 科目映射改为 `raw_*` 前缀（`CM_NPAS`/`CM_GW` 与资产负债表科目同名不同义）。gjzb 需合并进来提供 80 个衍生指标。 |
| 4 抓取执行器 | 完成 | 新增 `fetch_many` 并发实现：线程数 2×信号量，信号量仍是闸门。 |
| 5 增量判定 | 完成 | 新增 `FinancialDataStatusView` 与路由 `financial_data/status`。 |
| 6 关闭调度 | 完成 | `test_scheduler_light` 的 `DEFAULT_CONFIGS` 计数断言需改为只数启用中的配置。 |
| 7 界面 | 完成 | 新增 `card-badge.manual` 与 `financial-last-run` 三色分级。 |
| 8 视图复核 | 完成 | Nullable 后估值口径**无需改逻辑**，仅补注释（实测 pe 的 NULL 对应真实亏损股，无假 0）。 |
| 9 小批量验证 | 完成 | 集成测试类名需以 `Test` 开头才会被 Django runner 收集。 |
| 10 契约 1.1.0 | 完成 | `schema.py` 需支持按版本加载；契约文件由脚本从 v1 派生而非手工复制。 |
| 11 QWeSDK Provider | 完成 | `merge_asof` 在跨股票交错排序下报 "keys must be sorted"，改为**逐股票 as-of**。 |
| 12 Helix | 完成 | 契约需复制进 Helix 的 resources 与前端 constants，两侧从同一份契约读。 |
| 13 全量重抓 | 执行中 | 串行 171 分钟 → 并发 53 分钟。 |

### 实施中修正的三个真实 bug

1. **`_ABSTRACT_COLUMNS` 未定义** —— 只被使用未定义，测试走了直接调用路径没暴露，
   真实抓取才炸。已补定义 + 集成测试覆盖。
2. **装载层把 PIT 列当数值列** —— `visible_date`/`pit_status`/`source_updated_at`
   全部报「数值格式无效」。已改为 `DatasetSpec` 声明式列类型。
3. **前端 Jest 直接 import JSON 失败** —— 改为由契约派生成 JS 常量文件。

---

## 执行顺序与依赖

```text
Task 1 → Task 2 → Task 3 → Task 4 → Task 5 → Task 6 → Task 8 → Task 9
                                    ↓
                            Task 7（界面，可与 5/6 并行）
                                    ↓
                        Task 10 → Task 11 → Task 12 → Task 13
```

- Task 1~6、8 全部在 stockdata，可连续执行；
- Task 7 界面与 Task 5/6 无文件冲突，可并行；
- Task 10~12 跨仓库，须在 Task 9 验证通过后进行；
- Task 13 全量重抓放在最后。

## 验证命令速查

```bash
# stockdata
cd /Users/nan/git/stockdata/backend && ./venv/bin/python manage.py test stocks.tests -v 1
cd /Users/nan/git/stockdata && git diff --check

# QWeSDK
cd /Users/nan/git/QWeSDK && PYTHONPATH=. .venv/bin/pytest -q
cd /Users/nan/git/QWeSDK && git diff --check

# Helix
cd /Users/nan/git/Helix && ./scripts/helix-java21.sh mvn -f backend test
cd /Users/nan/git/Helix && CI=true npm --prefix frontend test -- --watchAll=false
cd /Users/nan/git/Helix && npm --prefix frontend run typecheck
cd /Users/nan/git/Helix && git diff --check
```
