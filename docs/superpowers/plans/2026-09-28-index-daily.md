# 指数日线 Implementation Plan

> **状态：已完成（2026-10-05 复核）。** 本文所有 checkbox 均已勾选并逐条对照代码核实：
> 建表 SQL 在 `db_script/index_daily.sql`，转换与任务类在 `stocks/tasks/index_daily.py`，
> 接口 `/api/stocks/update/index/full` 与 `/incremental` 已注册，调度 `INDEX_Update` 在
> `global_config/config.py`，测试在 `stocks/tests/test_index_daily.py`（8 个用例）。
> 文中提到 django-q 的段落为当时的历史背景，现已由 `stocks/scheduler_light.py` 的
> 轻量调度器取代。
>
> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 用 AkShare 新浪接口把 562 只指数的日线写入 ClickHouse `index_daily`，并按个股同一套任务队列做全量和增量。

**Architecture:** 指数不走 `config.json` 的 `to_csv` / `data_source=csv`。下载结果只写入 ClickHouse `index_daily`，不写 `data/daily`。全量与增量都先把任务写入 MongoDB，再由现有队列线程拿 ClickHouse 连接执行插入。

**Tech Stack:** Python 3.9、AkShare、ClickHouse `ReplacingMergeTree`、现有 MongoDB 任务表与 django-q 调度。

## Global Constraints

- 只建一张表 `index_daily`。不建复权因子表，不加 `adjust`。
- `index_daily.code` 只存 6 位代码，例如 `000300`、`399001`，不带 `sh`/`sz`。
- 调用 `ak.stock_zh_index_daily` 时用新浪原始符号，例如 `sh000300`。这个符号只放在下载参数里，不写入表。
- 日线字段只有日期、开高低收、成交量。新浪日线没有成交额。
- 不写入 `stock_daily`，不走个股价格尺度检查。
- 不读 `FileConfig.to_csv`，不读 `data_source`。个股当前是先写 CSV；指数任务固定写数据库。
- 新浪日线接口没有起止日期。增量也下载全历史，插入前在内存里丢掉已有日期。
- 队列默认请求等待是 0 秒。指数任务自己在请求前等待 0.5 到 1.5 秒。562 次连打会触发新浪封 IP。
- 本次新浪列表 562 只，去掉 `sh`/`sz` 后 6 位代码仍是 562 个，没有重复。
- 测试用 `python -m unittest`，工作目录是 `stockdata/backend`，解释器是 `backend/venv/bin/python`。

## 数据库线路

操作顺序：

1. 在 ClickHouse 执行 `db_script/index_daily.sql`，创建 `index_daily`。
2. `POST /api/stocks/update/index/full` 只生成任务。`ak.stock_zh_index_spot_sina()` 取列表，`parse_index_catalog` 得到 `code`、`symbol`、`name`。每只指数插入一条 MongoDB 任务，`task_type=INDEX_Download`，参数 `{"code":"000300","symbol":"sh000300","name":"沪深300"}`。这一步不下载、不写库。已有待处理或处理中的 `INDEX_Download` 时直接返回，不重复生成。
3. `POST /api/stocks/update/queue/start` 启动现有队列。`QueueUpdateTask` 认领 `INDEX_Download` 后调用 `IndexDownloadTask.run(conn)`。`conn` 是队列已经从连接池取出的 ClickHouse 连接。
4. `run` 使用参数里的 `symbol` 调用 `ak.stock_zh_index_daily`。`index_daily_rows(code, name, frame)` 生成行。`insert_index_daily(conn, rows)` 执行下面的插入。空数据返回成功，避免把停更指数标成失败。

```python
conn.execute(
    """
    INSERT INTO index_daily (
      code, name, date, open, close, high, low, volume
    ) VALUES
    """,
    rows,
)
```

`rows` 的每一项是 `(code, name, datetime, open, close, high, low, volume)`。SQL 文本里不写 `%s`。

5. 每天 16:40，django-q 调用 `run_config_job("INDEX_Update")`。它只生成任务：`SELECT code, max(date) FROM index_daily GROUP BY code`，再和当天的新浪列表比较。已有代码的 `start_date` 是最后日期的次日；列表里新出现的代码 `start_date` 为 `null`，表示整段写入。`start_date >= today`、起止都是非交易日、或相同参数已在队列中的，不入队。
6. 同一个队列认领 `INDEX_Update`。再次调用 `ak.stock_zh_index_daily(symbol)`，`bars_after(frame, start_date)` 只留新日期，然后用同一步骤 4 的 `INSERT` 写入。过滤后没有新行，任务记成功。

增量不扫描 `data/daily` 和 `data/daily_append`，也不调用 `_get_all_stocks_last_date_cvs`。

---

### Task 1: 建表和行转换

**Files:**
- Create: `stockdata/backend/db_script/index_daily.sql`
- Create: `stockdata/backend/stocks/tasks/index_daily.py`
- Test: `stockdata/backend/test_index_daily.py`

**Interfaces:**
- Consumes: 新浪日线 DataFrame，列名为 `date, open, high, low, close, volume`
- Produces: `index_daily_rows(code: str, name: str, frame) -> list[tuple]`

- [x] **Step 1: 写失败测试**（已落地：`stocks/tests/test_index_daily.py`）

```python
import unittest
from datetime import date
import pandas as pd
from stocks.tasks.index_daily import index_daily_rows

class IndexDailyRowTests(unittest.TestCase):
    def test_maps_sina_bar_with_six_digit_code(self):
        frame = pd.DataFrame([{
            "date": date(2026, 9, 28),
            "open": 4423.816,
            "high": 4423.816,
            "low": 4323.569,
            "close": 4340.755,
            "volume": 17127737300,
        }])
        rows = index_daily_rows("000300", "沪深300", frame)
        self.assertEqual(len(rows), 1)
        code, name, day, open_, close, high, low, volume = rows[0]
        self.assertEqual(code, "000300")
        self.assertEqual(name, "沪深300")
        self.assertEqual(day.strftime("%Y-%m-%d"), "2026-09-28")
        self.assertEqual(close, 4340.755)
        self.assertEqual(volume, 17127737300)
```

- [x] **Step 2: 运行测试，确认失败**（已完成；测试文件后移至 `stocks/tests/`，改用 `manage.py test` 运行）

Run: `cd stockdata/backend && ./venv/bin/python -m unittest test_index_daily.IndexDailyRowTests -v`

Expected: FAIL，`index_daily` 模块不存在。

- [x] **Step 3: 建表并实现转换**（已落地：`db_script/index_daily.sql`、`index_daily_rows`）

`db_script/index_daily.sql`:

```sql
CREATE TABLE IF NOT EXISTS default.index_daily
(
    `code` String,
    `name` String,
    `date` DateTime,
    `open` Float64,
    `close` Float64,
    `high` Float64,
    `low` Float64,
    `volume` Int64,
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (code, date)
ORDER BY (code, date)
TTL date + toIntervalYear(40)
SETTINGS index_granularity = 8192
```

`index_daily_rows` 把 `date` 收成 `datetime`，价格用 float，成交量用 int。空表返回 `[]`。缺日期的行跳过。

- [x] **Step 4: 再跑测试，确认通过**

- [x] **Step 5: 在 ClickHouse 执行建表 SQL**

---

### Task 2: 列表、全历史过滤

**Files:**
- Modify: `stockdata/backend/stocks/tasks/index_daily.py`
- Modify: `stockdata/backend/test_index_daily.py`

**Interfaces:**
- Consumes: `ak.stock_zh_index_spot_sina()` 的 `代码`、`名称`；`ak.stock_zh_index_daily(symbol)` 的全历史
- Produces:
  - `parse_index_catalog(frame) -> list[dict]`，每项 `{"code": "000300", "symbol": "sh000300", "name": "沪深300"}`。`code` 是入库代码，`symbol` 只用于下载。
  - `bars_after(frame, start_date: str | None) -> DataFrame`，`start_date` 为 `YYYYMMDD`；`None` 时保留全部

- [x] **Step 1: 写失败测试**

```python
def test_catalog_strips_market_prefix(self):
    frame = pd.DataFrame([{"代码": "sh000300", "名称": "沪深300"}, {"代码": "sz399001", "名称": "深证成指"}])
    self.assertEqual(parse_index_catalog(frame), [
        {"code": "000300", "symbol": "sh000300", "name": "沪深300"},
        {"code": "399001", "symbol": "sz399001", "name": "深证成指"},
    ])

def test_incremental_keeps_only_bars_after_last_date(self):
    frame = pd.DataFrame([
        {"date": date(2026, 9, 26), "close": 1},
        {"date": date(2026, 9, 28), "close": 2},
    ])
    kept = bars_after(frame, "20260927")
    self.assertEqual(list(kept["close"]), [2])
```

- [x] **Step 2: 运行测试，确认失败**

- [x] **Step 3: 实现两个纯函数**（已落地：`parse_index_catalog`、`bars_after`）

`parse_index_catalog` 只收 `sh`/`sz` 加 6 位数字，`code` 去掉前缀，`symbol` 保留新浪原值。`bars_after` 用日期比较，不请求第二遍网络。

- [x] **Step 4: 测试通过**

---

### Task 3: 全量任务入队和写入

**Files:**
- Modify: `stockdata/backend/stocks/tasks/index_daily.py`
- Modify: `stockdata/backend/stocks/tasks/__init__.py`
- Modify: `stockdata/backend/stocks/tasks/QueueUpdateTask.py`
- Modify: `stockdata/backend/views/views.py`
- Modify: `stockdata/backend/stocks/urls.py`
- Test: `stockdata/backend/test_index_daily.py`

**Interfaces:**
- Consumes: `parse_index_catalog`、`index_daily_rows`、`QtasksOrm.insert_task`
- Produces: `IndexDownloadTask.taskID() == "INDEX_Download"`；`insert_index_daily(conn, rows) -> int`

全量生成照 `views.py` 里 `_start_full_update_thread` 的入队方式：一只指数一条 Mongo 任务，参数 `{"code": "000300", "symbol": "sh000300", "name": "沪深300"}`。生成阶段不下载。

执行时调用 `ak.stock_zh_index_daily(symbol=symbol)`，用 `index_daily_rows(code, name, frame)` 和 `insert_index_daily` 写入 `index_daily`。不调用 `save_to_csv`，不读取 `FileConfig.to_csv`。

`QueueUpdateTask` 在 `DownloadDailyTask` 分支旁增加 `INDEX_Download`，把队列传入的 `conn` 交给 `run(conn)`。请求前由指数任务自己等待 0.5 到 1.5 秒，不依赖默认为 0 的 `QUEUE_UPDATE_DELAY`。

接口：`POST /api/stocks/update/index/full`。已有待处理或处理中的 `INDEX_Download` 时不重复生成。

- [x] **Step 1: 测 `insert_index_daily` 把行交给连接，空列表返回 0**（已落地）

用一个假的 `conn.execute` 记录 SQL 和参数。

- [x] **Step 2: 实现写入、任务类和队列分支**（已落地：`IndexDownloadTask`、`/api/stocks/update/index/full`）

- [x] **Step 3: 测试通过后，用上证指数手动跑通插入，确认 `index_daily` 里代码是 `000001`**

---

### Task 4: 增量任务和每日调度

**Files:**
- Modify: `stockdata/backend/stocks/tasks/index_daily.py`
- Modify: `stockdata/backend/stocks/tasks/scheduler.py`
- Modify: `stockdata/backend/global_config/config.py`
- Modify: `stockdata/backend/views/views.py`
- Modify: `stockdata/backend/stocks/urls.py`
- Modify: `stockdata/backend/stocks/tasks/QueueUpdateTask.py`
- Test: `stockdata/backend/test_index_daily.py`

**Interfaces:**
- Consumes: `SELECT code, max(date) FROM index_daily GROUP BY code`，以及 `parse_index_catalog`
- Produces: `IndexUpdateTask.taskID() == "INDEX_Update"`；`incremental_ranges(catalog, last_dates, today) -> list[dict]`

生成规则只借鉴个股增量的跳过条件，最后日期必须来自 `index_daily`：

- 库里已有的代码，`start_date` 为最后日期的次日。`start_date >= today` 不入队。
- 起止日期都是非交易日时调用现有 `is_all_holiday`，不入队。
- 列表里有、库里没有的代码，`start_date` 为空，执行时保存全部历史。
- 相同参数已经在待处理或处理中时不重复入队。

执行时调用 `stock_zh_index_daily(symbol)`，再用 `bars_after(frame, start_date)` 丢掉已有日期，只把剩下的行 `INSERT` 进 `index_daily`。过滤后为空则返回成功。新浪没有按区间下载的参数。

调度：在 `GlobalConfig.DEFAULT_SCHEDULE_CONFIGS` 增加 `INDEX_Update`，每天 `16:40`，排在 `STOCK_Update` 的 `16:30` 之后。`scheduler.tasks` 注册这个配置 ID。`QueueUpdateTask` 认领 `INDEX_Update`。

接口：`POST /api/stocks/update/index/incremental`，只入队，不在请求里下载。

- [x] **Step 1: 写 `incremental_ranges` 测试**（已落地）

已有 `000300` 最后日期 2026-09-26、今天 2026-09-28，生成 `start_date=20260927`。列表里多一个 `399006` 且库里没有，生成 `start_date=None`。最后日期已是今天的代码不生成。

- [x] **Step 2: 实现生成、执行、调度和接口**（已落地：`IndexUpdateTask`、`/api/stocks/update/index/incremental`、`config.py` 的 `INDEX_Update`）

- [x] **Step 3: 跑 `python -m unittest test_index_daily -v`，全部通过**

- [x] **Step 4: 先跑一次全量，队列消费完后抽查 `000300` 行数约 6000，最新日期为最近交易日。次日增量只新增该日之后的行。**

## 可行性

可以按本文实现。接口、表结构、任务入队和 ClickHouse 插入都对得上现有代码。

实现时不能把个股下载函数原样拷过来。个股在 `to_csv=true` 时只写 CSV，增量最后日期在 `data_source=csv` 时也读 CSV。指数必须走上面的数据库线路。

已核对的边界：

- 562 个新浪代码去掉前缀后仍唯一，`000300` 这种主键不会把沪深两只指数合成一行。
- `sh000300` 日线成交量约 171 亿，放得进 `Int64`。
- `stock_zh_index_daily` 已实测返回 `date, open, high, low, close, volume`，没有成交额，也没有日期参数。全量和增量都只能整段下载再过滤。
- 562 次全历史下载会打新浪。默认队列等待是 0 秒，所以等待写在指数任务里。中途被封时，失败任务留在 MongoDB，恢复后只重跑失败代码。
- 全量大约几百万行，`ReplacingMergeTree` 按 `(code, date)` 去重，重复插入不会多出业务行。
