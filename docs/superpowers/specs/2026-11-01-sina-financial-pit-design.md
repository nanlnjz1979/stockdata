# 财务数据 PIT 接入设计（新浪三大报表 · 手动触发 · 跨仓库）

- 日期：2026-11-01
- 仓库：`stockdata`（主）/ `QWeSDK` / `Helix`
- 状态：待评审
- 前置调研：见文末「实测证据」一节，所有数字均为本机实测，非估算

## 1. 背景与问题

`stock_fin` 已有 389,285 行、4,983 只股票、138 个报告期的财务数据，但**不能作为正式可回测字段**，原因不是"少加一个白名单"，而是四个独立缺陷：

| # | 缺陷 | 归属 | 实测证据 |
|---|---|---|---|
| 1 | 报告期没有可见时点，无法 as-of join | 建模缺陷 | `stock_fin.date` 是报告期（只含 03-31/06-30/09-30/12-31），无公告日 |
| 2 | 缺失值被填成 0 | **入库缺陷** | akshare 返回 NaN → CSV 空串 → 非 Nullable Float64 → 0 |
| 3 | 同报告期修订被覆盖 | 建模缺陷（本期不做） | `ReplacingMergeTree(_version)` 按 `(code,date)` 覆盖；实测 300258/2013-06-30 等存在 2 个版本 |
| 4 | 缺股本，PS/市值算不了 | 源数据范围（本期不做） | `stock_fin` 80 列与 `stock_daily` 10 列均无股本 |

缺陷 1 与 2 阻塞量化指标，**本期修复**。缺陷 3 与 4 按用户决定**本期不改**，留待后续讨论。

### 1.1 缺陷 2 的完整链路（已逐环节验证）

```
akshare stock_financial_abstract
  → 缺失值为 NaN（实测 600602/19891231 期 79/80 指标为 NaN，全表 NaN=834、0=0）
  → data_fetch.py 无 fillna（已 grep 确认）
  → to_csv 写成空字符串（实测 CSV 行尾 ",3.758606,"）
  → csv_archive.py::_normalise_number 空串返回 ""
  → ClickHouse 列类型 Float64（非 Nullable），空串只能落成 0
```

验证闭环：`600602/1989-12-31` 在 CH 中全 0，与 akshare 该期 79/80 NaN 完全对应。

### 1.2 影响面（实测，非估算）

| 指标 | 数值 |
|---|---|
| 全表完全空数据行（核心 6 指标全 0） | 161 行 / 389,285（0.04%） |
| 2020 年后 `CM_BEPS=0` 占比 | 1.05% |
| 2020 年后 `CM_ROE=0` 占比 | 1.71% |
| 2020 年后 `CM_GM=0` 占比 | 0.70% |
| 2020 年后 `CM_NAPS=0` 占比 | 1.97% |
| 2020 年后 `CM_ALR=0` 占比 | 1.49% |
| 2020 年后 `CM_NOCF>0` 覆盖率 | 80,958 / 124,662 = 65% |

结论：缺失填 0 主要集中在 1989~2005 早期无披露期。改 Nullable 后这批行正确变为 NULL。

### 1.3 现有 `stock_fin` 的真实形态（修正早期误判）

`stock_fin` **是季度时间序列，不是快照**。实测：138 个不同报告期，每只股票 138~167 行。`stock_data` 视图才是快照（对它做 `LIMIT 1 BY code` 取每股最大报告期）。

## 2. 数据源选择

### 2.1 为什么必须从 `gjzb` 换成三大报表

新浪四个 `source` 取值共用同一接口，但关键字段不同：

| `source` | 对应报表 | 期数(600519) | 有 `update_time` |
|---|---|---|---|
| `gjzb` | 关键指标摘要（**当前 `stock_fin` 所用**） | 104 | **0 / 104** |
| `lrb` | 利润表 | 104 | 104 |
| `fzb` | 资产负债表 | 104 | 104 |
| `llb` | 现金流量表 | 100 | 100 |

`gjzb` **完全不返回 `update_time`**，只有错位的 `publish_date`。要做 PIT 必须换三大报表。

### 2.2 新浪两个日期字段都不可靠（实测）

`publish_date`（公告日期）按财年循环错位：同一披露日被复用到相邻年份的同期报告期。

```
报告期      publish_date   update_time        真实披露日
20260930    20261031       2026-10-30 10:40   2026-10-30  ← 两者都对
20260630    20260815       2026-08-14 12:50   2026-08-14  ← 两者都对
20260331    20260425       2026-04-24 11:20   2026-04-24  ← 两者都对
20251231    20260417       2026-04-16 14:54   2026-04-16  ← 两者都对
20250930    20261031       2025-10-30 13:10   2025-10-30  ← pub 错 +1 年
20250630    20260815       2025-08-12 12:32   2025-08-12  ← pub 错 +1 年
20250331    20260425       2025-04-29 09:54   2025-04-29  ← pub 错 +1 年
```

`update_time` 错位更轻但同样存在。四只股票统计：

| 股票 | 总期数 | 正常(lag≤200) | 错位(lag>200) |
|---|---|---|---|
| sh600519 | 104 | 25 | 79 |
| sz000001 | 124 | 25 | 99 |
| sh601318 | 91 | 27 | 64 |
| sz300750 | 42 | 27 | 15 |

错位期年份比报告期年份大 1~8 年。**正常期的 lag 全部落在 14~165 天**，符合季报/年报披露规律。

三表在同一报告期的 `update_time` 日期部分几乎一致（600519 为 99/104 期，000001 为 118/124 期），仅时分秒差数秒，因此取 `min(update_time)` 安全。

## 3. 可见日方案（C 方案：法定窗口 + 年差修正，取更早者）

### 3.1 规则定义

```text
candidate_statutory = 法定最后披露日(报告期)
candidate_repaired  = 年差修正后的 update_time 日期
effective_date      = next_trading_day( min(candidate_statutory, candidate_repaired) )
```

**法定窗口**（A 股披露时限）：

| 报告期季度 | 法定最后披露日 | 依据 |
|---|---|---|
| Q1 | 报告期 + 30 天 | 4 月 30 日前 |
| Q2 | 报告期 + 60 天 | 8 月 31 日前 |
| Q3 | 报告期 + 30 天 | 10 月 31 日前 |
| Q4 | 报告期 + 120 天 | 次年 4 月 30 日前 |

**年差修正**：对同一季度序列（Q1/Q2/Q3/Q4 各自成列），取 `update_time` 年份与报告期年份差值**最小**的那一期，其 `update_time` 即为该报告期的真实披露日候选。理由：错位是循环写入造成的，年份差最小者最可能是真实年份。

**取更早者**保证保守：任何情况下 `effective_date` 不晚于真实可见时点，杜绝前视偏差。

### 3.2 质量分级

| `pit_status` | 条件 | 含义 |
|---|---|---|
| `verified` | 年差修正成功且 `lag` 落在 14~200 天 | 可见日可信 |
| `approx` | 修正后 `lag` 超出 14~200 天，回退法定窗口 | 可见日为法定上界，偏保守 |
| `unverifiable` | `update_time` 落在 2020-03-13 批量导入期，或三表缺失 | 可见日不可信，仅可用于研究 |

`2020-03-13` 是实测的批量导入时间戳：更早的所有历史记录 `update_time` 相同，无法定位可见时点。

### 3.3 交易日处理

复用现有 `backend/stocks/trading_calendar.py`（`is_trading_day` / `latest_trading_day`），底层表 `cn_trade_calendar`（`market='CN_A'`，覆盖 1990-12-19 ~ 2026-12-31，含 8,797 个交易日）。

`next_trading_day(d)` 定义为 `d` 之后的第一个交易日（严格大于）。取次日生效是保守选择：避免盘后公告被当天收盘信号提前使用。

## 4. 数据表结构（直接修改 `stock_fin`）

### 4.1 DDL 变更

```sql
CREATE TABLE default.stock_fin
(
    `code` String,
    `date` Date,
    `CM_NPAS` Nullable(Float64) CODEC(ZSTD(1)),
    ... (其余 79 个指标列全部改为 Nullable(Float64)) ...
    `visible_date` Nullable(Date),                  -- 新增：该报告期可用于交易日的最早日期
    `pit_status` LowCardinality(String),            -- 新增：verified / approx / unverifiable
    `source_updated_at` Nullable(DateTime),         -- 新增：新浪 update_time 原值（审计用）
    `source_publish_date` Nullable(Date),           -- 新增：新浪 publish_date 原值（审计用，已知错位）
    `_version` UInt64 DEFAULT toUnixTimestamp64Nano(now64()) + rowNumberInAllBlocks()
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(date)
PRIMARY KEY (code, date)
ORDER BY (code, date)
TTL date + toIntervalYear(40)
SETTINGS index_granularity = 8192
```

### 4.2 变更方式

在 ClickHouse 26.3.9.8 上实测：`ALTER TABLE ... MODIFY COLUMN Float64 → Nullable(Float64)` 与 `ADD COLUMN` 均**可用**（含 `ReplacingMergeTree` 表）。

**关键实测结论：存量行的 0 不会自动变成 NULL。**

```
改前: A 1.5/7.0   B 0/3.0   C 0/0
改后: A 1.5/0     B 0/0     C 0/0     ← 存量 0 保持为 0
```

因此**数据必须重刷**（阶段 3 全量重抓）。这是全量重抓不可省的原因，不是"顺手做一下"。

同时实测：CSV 空串导入 Nullable 列落成 NULL，CSV 的 `0` 仍落成 0 —— 这正是缺陷 2 的修复机制，无需改任何抓取代码。

### 4.3 数据集 Manifest 影响

`stock_fin` 对象级的 `pointInTimeSafe` 需从 `false` 改为 `true`（新 release），并补充 `pit_status` 分布说明。顶层 `pointInTime.financials` 现有 `true` 与对象级 `false` 矛盾，本次发布新 release 统一为 `true`，并在 `limitations` 中保留 `unverifiable` 记录的说明。

## 5. 抓取效率（实测数据驱动）

### 5.1 新浪接口特性

| 项 | 实测值 |
|---|---|
| 单表响应体积 | **1975 KB** |
| 单只股票三表 | ≈ 5.9 MB |
| 单表延迟 | 0.19~0.48s |
| 全量总流量（`num=1000`） | 4983 × 3 × 2MB ≈ **29 GB** |

### 5.2 熔断阈值（最关键实测）

短压测各并发均零失败：

| 并发 | 120 请求 | 吞吐 | 延迟 p90 |
|---|---|---|---|
| 4 | 200×120 | 13.3 req/s | 0.41s |
| 8 | 200×120 | 27.1 req/s | 0.41s |
| 16 | 200×120 | 35.6 req/s | 0.55s |
| 24 | 200×120 | 60.8 req/s | 0.46s |

但**持续压测暴露真实阈值**：

```
批次1 (累计200):  200=200  异常=0   用时 4s
批次2 (累计400):  200=200  异常=0   用时 10s
批次3 (累计600):  200=179  异常=21  用时 49s  ← SSLError 开始出现
总计 600 请求，成功率 96.5%
```

熔断表现为 **`SSLError`**（非 429、非 403），且**瞬时可恢复**：熔断后单发探测 8/8 全部 HTTP 200。

结论：新浪不做 IP 级封禁，只是拒绝过高并发。策略必须是**低并发 + 长时间运行**，而非高并发 + 快速重试。

### 5.3 抓取参数

| 场景 | `num` | 单次体积 | 请求数（股票×3表） | 预计流量 | 预计耗时 |
|---|---|---|---|---|---|
| 增量 | 30 | 576 KB | ~120（仅报告期落后者） | ~70 MB | ~1 分钟 |
| 全量 | 1000 | 1975 KB | 14949 | ~29 GB | ~20 分钟 |

`num` 分页实测（利润表，600519）：

| 参数 | 体积 | 返回期数 |
|---|---|---|
| `num=1000` | 1975 KB | 104（全部） |
| `num=30` page=1 | 576 KB | 30 |
| `num=30` page=2 | 571 KB | 30 |

增量用 `num=30` 一次拿最近 30 期（7.5 年），完全够用（一年仅 4 期）。全量用 `num=1000` 一次拿全，避免分页导致请求数翻 3~4 倍。

### 5.4 并发与退避

| 项 | 值 | 依据 |
|---|---|---|
| 全局并发上限 | **4** | 并发 4 零失败，延迟 p90 0.41s，13 req/s 满足需求 |
| 单股票内三表 | **串行** | 并行会让瞬时连接数翻 3 倍，易撞熔断 |
| 连接复用 | Session 池 + keep-alive | 避免每请求 TLS 握手 |
| 退避序列 | 2s → 4s → 8s → 16s → 30s | 指数退避 |
| 单股票最大重试 | 5 次 | 超限进隔离列表，不阻塞全量 |
| 全局熔断检测 | 连续 10 个请求失败 → 暂停 60s | 熔断实测为瞬时 SSLError |

**必须用进程级信号量**：队列有 N 个 worker，若每个 worker 各自并发 4，实际并发是 4N。这是本方案最容易踩的坑。

### 5.5 增量判定（修复现有缺陷）

现状（`backend/views/financial_data_views.py:45`）：

```python
if mode == 'incremental':
    stock_codes = [code for code in stock_codes if code not in downloaded_codes]
```

`incremental` 的含义是"CSV 不存在才抓"。计划任务固定用 `{"mode":"incremental"}`，所以**首次全量下载后，每天 20:00 生成的必然是 0 条任务** —— 财务数据永不刷新。这是"数据存在但陈旧"的根因。

新判定：

```text
incremental = 本地最新报告期 < 目标报告期
refresh     = 全量重抓
```

"本地最新报告期"取自本地 CSV 快照中该股票的最大报告期；"目标报告期"取自新浪最新期（探测若干代表股票得到，或从上次抓取结果缓存）。

## 6. 界面设计（手动触发）

### 6.1 设计原则

财务数据一季更新一次，与同页其它卡片节奏不同（行情每天、复权因子每周、指数成份每半年）。**改为纯手动触发**，移除每天 20:00 的自动调度。

| 卡片 | 节奏 | 触发 |
|---|---|---|
| 股票/指数/ETF 日线 | 每天 | 自动 |
| 复权因子 | 除权日 | 自动（周六） |
| 指数成份 | 半年 | 自动（周六） |
| **财务数据** | **一季一次** | **手动** |

### 6.2 卡片结构

```
┌────────────────────────────────────────────────────────────┐
│ 财务数据更新 [手动]                              ⓘ         │
│ 数据最新：2026-09-30（报告期）                             │
│ 上次抓取：2026-10-28 18:42 · 距今 4 天                     │
│                                                             │
│ ┌─────────────────────────────────────────────────────┐  │
│ │ 增量刷新                                             │  │
│ │ 只抓本地最新报告期落后的股票                         │  │
│ │ 预计 120 只 · ~70MB · ~1 分钟                        │  │
│ │                                    [ 生成增量任务 ]   │  │
│ └─────────────────────────────────────────────────────┘  │
│ ┌─────────────────────────────────────────────────────┐  │
│ │ 全量重抓                                             │  │
│ │ 重新抓取全部 4983 只股票                             │  │
│ │ ⚠ 覆盖已有数据；首次接入或数据异常时使用             │  │
│ │ 预计 4983 只 · ~29GB · ~20 分钟                      │  │
│ │                                    [ 生成全量任务 ]   │  │
│ └─────────────────────────────────────────────────────┘  │
│ 上次结果：120 只成功 · 2 只失败（查看明细）                │
└────────────────────────────────────────────────────────────┘
```

### 6.3 样式复用（沿用页面既有约定）

| 元素 | 样式类 | 依据 |
|---|---|---|
| 增量按钮 | `.btn.incremental`（绿） | 与 `updateStockDaily` 一致 |
| 全量按钮 | `.btn.once.outline`（蓝描边） | 与 `updateFull` 一致 |
| 手动标签 | `.card-badge.manual`（新增） | 页面无先例，需新增 |
| 距上次时间 | `.freshness` + `.ok`/`.late`/`.stale`/`.empty` | 复用现有三色体系 |

`.btn.incremental` / `.btn.once` 已在 `frontend/styles.css:352-359` 定义，颜色变量 `--btn-incremental-solid`（绿）与 `--btn-once-solid`（蓝）齐备，无需新增配色。

### 6.4 距上次抓取的分级

| 距上次 | 样式 | 文案 |
|---|---|---|
| ≤ 30 天 | `.ok` | 距今 N 天 |
| 31~90 天 | `.late` | 距今 N 天，建议刷新 |
| > 90 天 | `.stale` | 距今 N 天，数据可能已过期 |
| 从未 | `.empty` | 尚未抓取过 |

30 天阈值来自财务数据的季度更新节奏。

### 6.5 "上次抓取"与"数据最新"必须分开显示

两者含义不同，混用会误导：

```text
上次抓取：2026-10-28 18:42   ← 我什么时候去新浪抓的
数据最新：2026-09-30（报告期）← 抓到的最新一期报告是哪期
```

报告期不变不代表内容不变（新浪可能发布修订版），所以"距上次"才是刷新建议的依据。

### 6.6 文案对照

| 位置 | 现在 | 改成 |
|---|---|---|
| 标题 | 金融数据更新 | 财务数据更新 `[手动]` |
| 数据最新 | 数据最新：-- | 数据最新：YYYY-MM-DD（报告期） |
| 上次抓取 | 无 | 上次抓取：YYYY-MM-DD HH:mm · 距今 N 天 |
| 按钮 | 生成补缺任务 | 生成增量任务 / 生成全量任务 |
| 勾选框 | 强制刷新 | 移除（拆为两个区块） |
| 说明 | 藏在 title 里 | 卡片内正文 |

### 6.7 数据源说明纠错

`frontend/js/dataset-info.js:62` 现写着"数据源是**同花顺**口径的财务摘要"，这是**事实错误** —— 代码调用的是 `ak.stock_financial_abstract`，即新浪接口。须一并修正。

## 7. 后端接口

### 7.1 状态查询

```text
GET /api/stocks/update/financial_data/status
→ {
    "last_run_at": "2026-10-28T18:42:00+08:00",
    "days_since": 4,
    "local_max_report_period": "2026-09-30",
    "target_report_period": "2026-09-30",
    "pending_codes": 120,
    "estimated_mb": 70,
    "estimated_minutes": 1,
    "last_run_summary": {"total": 120, "ok": 118, "failed": 2}
  }
```

"上次抓取"来源：优先取任务表中 `FINANCIAL_DATA_Update` 类型最后成功完成时间；兜底取 `data/financial_data/` 最新文件 mtime。

### 7.2 生成任务（扩展现有接口）

```text
POST /api/stocks/update/financial_data/generate?mode=incremental|full&dry_run=1
→ {
    "generated": 120,
    "total": 4983,
    "skipped_fresh": 4860,
    "skipped_duplicate": 3,
    "estimated_mb": 70,
    "estimated_minutes": 1
  }
```

`mode` 取值从 `incremental|refresh` 调整为 `incremental|full`，与界面两个按钮一一对应；`full` 强制重抓全部。

## 8. 跨仓库改动

### 8.1 stockdata（本期主体）

| 文件 | 改动 |
|---|---|
| `backend/db/sql/stock_fin.sql` | 80 列改 Nullable + 新增 4 列 |
| `backend/stocks/financial_pit.py`（**新建**） | 可见日计算、年差修正、`pit_status` 判定 |
| `backend/global_config/data_fetch.py` | 新增 `fetch_stock_financial_report(code, statement_type)`；保留原 `fetch_stock_financial_data` |
| `backend/stocks/financial_fetcher.py`（**新建**） | Session 复用、全局信号量、退避重试、隔离列表 |
| `backend/views/financial_data_views.py` | 增量判定改按报告期；新增 status 接口；CSV 写入新列 |
| `backend/stocks/tasks/financial_update.py` | 任务改调新 fetcher；`full` 模式 |
| `backend/stocks/csv_contract.py` | `stock_fin` 列清单加 4 列 |
| `backend/stocks/schedule_configs.py` | `FINANCIAL_DATA_Update` 关闭自动调度 |
| `backend/db/sql/stock_data.sql` | Nullable 后复核 `if(x>0,...)` 与 JOIN 口径 |
| `frontend/index.html` | 卡片重构 |
| `frontend/js/status-update.js` | 财务按钮改 dry-run + 确认对话框（照 `bindStockDailyGenerate` 模式） |
| `frontend/js/dataset-info.js` | 数据源说明纠错 |
| `frontend/styles.css` | 新增 `.card-badge.manual` |

### 8.2 QWeSDK

| 文件 | 改动 |
|---|---|
| `m/contract/schemas/factor_research_v1.json` | 保持 `1.0.0` 不变 |
| `m/contract/schemas/factor_research_v1_1.json`（**新建**） | `1.1.0`：新增 `financialMetrics` 角色、财务字段目录、`executionMappings.auxiliary.financialMetrics` |
| `m/data_access/clickhouse.py` | `PANEL_FIELDS` 不动；新增 `FINANCIAL_FIELDS` 与 `FinancialMetricProvider`，按 `visible_date <= trade_date` 做 as-of 合并 |
| `m/worker/protocol.py` | `AUXILIARY_ROLES` / `AUXILIARY_DATASET_IDS` 增加 `financialMetrics` |
| `m/factor_research/engine.py` | 识别 `fin_*` 依赖并合并财务面板 |

`PANEL_FIELDS` **不扩大** —— 财务字段不进行情面板，走独立 Provider。

### 8.3 Helix

| 文件 | 改动 |
|---|---|
| `backend/src/main/java/com/helix/quant/factor/FactorExpressionValidator.java` | 字段白名单改为读取契约字段目录（不再硬编码） |
| `backend/src/main/java/com/helix/quant/backtest/DatasetExecutionAdmission.java` | 增加 `financialMetrics → cn-stock-financials` |
| `backend/src/main/java/com/helix/quant/backtest/HttpExecutionGatewayClient.java` | 同步辅助角色白名单 |
| `backend/src/main/java/com/helix/quant/factor/FactorResearchService.java` | RunSpec 冻结 `visible_date` 口径与 `pit_status` 分布 |
| `frontend/src/pages/FactorResearch.js` | 替换"财务字段不可用于历史评价"提示；展示字段单位与口径 |

## 9. 财务字段目录（第一版）

沿用 `gjzb` 的 80 个指标列作为**数值来源**（已验证与新浪原表逐位一致），但**衍生指标口径需标注**：

| 字段 | 口径 | 备注 |
|---|---|---|
| `fin_revenue_ytd` | 营业总收入，年初至今累计 | `CM_TOR`，单位元 |
| `fin_net_profit_ytd` | 净利润，YTD | `CM_NP`，单位元 |
| `fin_parent_net_profit_ytd` | 归母净利润，YTD | `CM_NRNP`，单位元 |
| `fin_operating_cash_flow_ytd` | 经营现金流量净额，YTD | `CM_NOCF`，**覆盖率仅 65%** |
| `fin_basic_eps` | 基本每股收益 | `CM_BEPS`，单位元/股 |
| `fin_bvps` | 每股净资产 | `CM_NAPS`，单位元/股 |
| `fin_roe_ytd` | 净资产收益率 | `CM_ROE`，**分母口径未知（期末 or 平均）** |
| `fin_gross_margin_ytd` | 毛利率 | `CM_GM` |
| `fin_net_margin_ytd` | 销售净利率 | `CM_NPM` |
| `fin_debt_ratio` | 资产负债率 | `CM_ALR` |

口径规则：

- 比率用小数，`0.15` 表示 15%；
- 金额单位人民币元，每股单位元/股；
- 缺失值为 `null`，**不得填 0**；
- 明确区分 YTD / 单季 / TTM —— 第一版只提供 YTD，不提供 TTM；
- 衍生指标口径不透明者（`fin_roe_ytd`）在字段目录中显式标注，供研究者判断。

不暴露新浪中文列名，不暴露 ClickHouse 物理列名。

## 10. 实施顺序

```text
阶段 1（stockdata，独立可完成、可验证）
  1.1 stock_fin.sql：列改 Nullable + 新增 4 列
  1.2 backend/stocks/financial_pit.py：可见日计算（纯函数，可单测）
  1.3 backend/stocks/financial_fetcher.py：Session 复用 + 全局信号量 + 退避
  1.4 data_fetch.py：三大报表抓取 + 写新列
  1.5 financial_data_views.py：增量判定改按报告期 + status 接口
  1.6 csv_contract.py / csv_archive.py：装载层适配新列
  1.7 schedule_configs.py：关闭自动调度
  1.8 界面：卡片重构 + dry-run 预览 + 数据源说明纠错
  1.9 小批量验证（10~20 只）

阶段 2（跨仓库，依赖阶段 1）
  2.1 契约 1.1.0（QWeSDK）
  2.2 FinancialMetricProvider（QWeSDK）
  2.3 Helix 白名单 / 准入 / RunSpec 冻结 / 前端

阶段 3
  3.1 全量重抓（14949 请求，约 20 分钟，29GB）
  3.2 装载 + 切数据集版本 + 发 Manifest
```

**阶段 3 必须在阶段 1.9 之后**：全量跑 20 分钟，若数值口径错了返工成本高。

**阶段 1.9 小批量验证项**：三表数值与新浪原表逐位比对、`visible_date` 抽查、`pit_status` 分布、缺失值确为 NULL 而非 0。

## 11. 验收标准

1. 财务链路全程无东方财富 `*_em` 接口调用；
2. `stock_fin` 全部指标列为 `Nullable(Float64)`；
3. 缺失指标在表中为 `NULL`，不再是 0；
4. `visible_date` 均晚于对应报告期，且不晚于法定最后披露日；
5. `pit_status` 三态分布可见，`unverifiable` 记录可查；
6. 增量模式只抓报告期落后的股票，全量后二次增量生成 0 条；
7. 抓取 5000+ 请求过程中 `SSLError` 率 < 5%，且无整批失败；
8. 界面显示距上次抓取时间并按 30/90 天分级；
9. 界面「上次抓取」与「数据最新（报告期）」分开显示；
10. `stock_data` 视图的 PE/PB/市值口径在 Nullable 化后与原值一致；
11. 数据集 Manifest 的 `pointInTimeSafe` 与顶层 `pointInTime.financials` 一致；
12. 契约 `1.0.0` 旧请求仍兼容；
13. 财务因子端到端：Helix → QWeSDK → stockdata 跑通一个含 `fin_*` 的因子。

## 12. 本期不做

| 项 | 原因 | 后续 |
|---|---|---|
| 修订流水表（问题 3） | 用户决定本期不改 | 需在问题 2 修复后才有意义（否则 NaN→0 转换会伪造"值变化"） |
| 股本数据（问题 4） | 用户决定本期不改 | 影响 PS_TTM、市值；可由 `total_equity / book_value_per_share` 反推近似 |
| 精确公告日 | 新浪两字段均错位 | 需非东财披露事件源（如巨潮资讯） |
| TTM / 单季指标 | 跨年差分易错，收益低 | 第一版只做 YTD 与同比 |
| 衍生指标自算 | 口径改写工作量大 | `fin_roe_ytd` 等口径不透明者先标注 |

## 13. 实测证据索引

本文所有数字均为本机实测，来源如下：

| 结论 | 验证方式 |
|---|---|
| `stock_fin` 是季度序列（138 期） | ClickHouse `uniqExact(date)` / `GROUP BY date` |
| 缺失填 0 的完整链路 | akshare NaN → CSV 空串 → CH 非 Nullable，逐环节比对 |
| CSV 空串 → NULL | ClickHouse `INSERT ... FORMAT CSVWithNames` 实测 |
| ALTER 后存量 0 不变 NULL | 临时表 `_probe_fin` 实测 |
| `gjzb` 无 `update_time` | 直连新浪 JSON，四个 source 对比 |
| `publish_date` 错位 | 直连新浪 JSON，逐期对照 |
| `update_time` 错位与修正可行性 | 四股票 lag 分布统计 |
| 三表 `update_time` 日期一致 | 600519 / 000001 逐期比对 |
| 熔断阈值 | 并发 4/8/16/24 压测 + 600 请求持续压测 |
| 熔断瞬时可恢复 | 熔断后单发探测 8/8 |
| 单表体积 / `num` 分页 | `num` 取 100/500/1000 对比 |
| 交易日历覆盖 | `cn_trade_calendar` 查询（8797 交易日） |
| 80 指标值正确 | `stock_fin` vs 新浪原表逐位比对 |

## 14. 实施过程中确认/修正的事实

以下几条在设计完成后、实际实现时通过实测确认，已写进代码注释与测试：

### 14.1 新浪两个日期字段都不可靠（已修正设计假设）

原设计曾打算用「更新日期」作为可见日代理。实施时实测发现 `update_time` **同样**
存在系统性年份错位（四只股票 60~80% 的期数滞后 > 200 天）。

真正的修正规则：**真实披露年份由报告期季度唯一决定** —— Q1/Q2/Q3 在报告当年披露，
Q4 年报在次年披露。因此「月日取自 update_time、年份按季度规则取报告期年份」
即可还原真实披露日。实测 600519 全部 104 期修正后滞后落在 16~106 天，
完全符合季报披露规律。

### 14.2 三大报表结构是转置的

新浪三大报表每行一个报告期、每列一个项目（`营业总收入` 等），
而 gjzb 关键指标摘要是每行一个指标、每列一个报告期。两者结构相反，
合并时需分别处理。

`fetch_stock_financial_data` 返回的已是**转换后的宽表**（`code/date/CM_*`），
不是原始的「选项/指标」形态。

### 14.3 科目映射必须区分同名不同义

`gjzb` 的 `CM_NPAS` 是「归母净利润」、`CM_GW` 是「商誉」，
与三大报表的「资产总计」「所有者权益合计」**同名不同义**。
资产负债表科目因此另立 `raw_total_assets` / `raw_total_liabilities` /
`raw_equity_total` / `raw_equity_parent` 四个 `raw_` 前缀列，
不复用任何 `CM_` 列。

### 14.4 装载层需要声明式列类型

`csv_archive._normalise_row` 原先只区分「日期列」「文本列」「其余按数值」，
新加的 `visible_date`（日期）、`pit_status`（文本）、`source_updated_at`（DateTime）
都会被误判为数值列而报「数值格式无效」。

已改为 `DatasetSpec` 声明 `date_columns` / `text_columns` / `datetime_columns`，
并保留原有 `TEXT_COLUMNS` 默认集合，不影响其它数据集。

### 14.5 抓取必须并发

串行抓取实测单只 2.06 秒（4983 只约 171 分钟）；
并发 + 进程级信号量限流后单只 0.63 秒（4983 只约 53 分钟）。
信号量是真正的闸门，线程数可以开满（开 2 倍让退避期间不空转槽位）。

### 14.6 契约是字段白名单的唯一来源

Helix 的 Java 校验器、Helix 前端表达式解析器、QWeSDK 表达式引擎三处
原本各自维护字段白名单。现改为：

- QWeSDK：契约 `1.1.0` 的 `expression.field.name.enum`；
- Helix Java：从 classpath 的 `contracts/factor_research_v1_1.json` 读取；
- Helix 前端：由契约派生的 `src/constants/factorFieldNames.js`。

任一侧新增字段时三处同时生效，不会出现「后端能保存、Worker 算不出来」。

## 15. 端到端链路梳理与断链修复

把「下载 → 入库 → 契约 → 因子研究 → 回测执行」整条链路实际跑通时，发现 **6 处断链** ——
每一处都会让含财务字段的因子**跑不起来**，但都不会报错，只是静默失效或直接拒绝。

| # | 断链 | 位置 | 症状 | 修法 |
|---|---|---|---|---|
| 1 | 财务字段被塞进行情面板查询字段 | QWeSDK `engine._validate_spec` | `load_panel` 抛 `DATASET_FIELD_UNSUPPORTED` | 财务字段从行情字段里剔除，单独走 as-of 合并 |
| 2 | 因子研究不传 `auxiliaryComponents` | Helix `FactorResearchService` | Worker 拿不到财务数据集 | 请求加 `financialDatasetId/Version`，服务层解析并冻结辅助组件 |
| 3 | 契约版本固定 `1.0.0` | Helix `FactorResearchService` | 1.0.0 不允许财务字段 | 含财务字段时用 `1.1.0`，否则保持 `1.0.0` |
| 4 | `pointInTime` 只对 `indexConstituents` 为 true | Helix `DatasetExecutionAdmission` | 财务角色永远声明为非时点安全 | 按角色取对应声明（财务看 `financials`） |
| 5 | Worker 用 1.0.0 的 schema 校验 1.1.0 请求 | QWeSDK `worker/protocol` | `contractVersion: '1.0.0' was expected` | 按请求声明的版本选 schema；未知版本走 `CONTRACT_VERSION_UNSUPPORTED` |
| 6 | 财务数据集没有 `financialMetrics` 角色映射 | stockdata Manifest / Helix 登记 | 辅助数据集准入与登记都拒绝 | 建 `stock_fin_v` 版本化视图 + 三个仓库的角色白名单同步 |

### 15.1 关键设计：财务数据集是「辅助数据集」形态

财务数据集**不是**日线数据集：

```json
{
  "capabilities": { "backtestDailyExecution": false, "catalogOnly": true },
  "executionMappings": {
    "daily": {},
    "auxiliary": { "financialMetrics": "qv_..._financial_metrics_40e850448eca" }
  },
  "pointInTime": { "financials": true, "indexConstituents": false }
}
```

因此它不能伪装成日线数据集，必须走辅助角色通道 —— 这与
`industryClassification` 等角色是同一套机制。

### 15.2 版本化视图为什么必需

财务表是 `ReplacingMergeTree`，直接读物理表会读到**合并后**的状态，
而回测必须复现「当时可见的修订版本」。`stock_fin_v` 按 `_version` 冻结：

```sql
argMax(CM_TOR, _version) AS CM_TOR,
argMax(visible_date, _version) AS visible_date,
argMax(pit_status, _version) AS pit_status
FROM default.stock_fin
WHERE _version <= <cutoff>
GROUP BY code, date
```

`visible_date` 必须随之冻结 —— 否则 as-of 合并会读到截止日之后的修订，
引入前视偏差。

### 15.3 端到端验证结果

用真实固定视图 `qv_cn_stock_financials_2026_10_30_v3_financial_metrics_40e850448eca`
读 220 行并做 as-of 合并：

```
code       date  fin_revenue_ytd  fin_roe_ytd
600519 2025-09-29     9.109376e+10        17.89
600519 2025-10-30     9.109376e+10        17.89   ← Q3 可见日是 10-31，这里仍看 Q2
600519 2025-11-14     1.309039e+11        24.64
000001 2025-10-30     1.006680e+11         8.28
```

严格不前视 —— 可见日当天之前的交易日一律看不到该期数据。

### 15.4 三仓白名单必须同步

`financialMetrics` 角色在三个仓库各有一份白名单，**必须同时更新**，
漏一个就会在对应环节被拒：

| 仓库 | 位置 |
|---|---|
| stockdata | `dataset_manifest.py`（Manifest 校验）、`dataset_versioned_views.py`（角色→逻辑表） |
| Helix | `AdminDatasetService.AUXILIARY_EXECUTION_ROLES`（登记）、`DatasetExecutionAdmission`（准入）、`HttpExecutionGatewayClient`（网关透传） |
| QWeSDK | `m/worker/protocol.py`（AUXILIARY_ROLES / AUXILIARY_DATASET_IDS）、契约 `executionMappings.auxiliary.propertyNames` |

### 15.5 契约是字段白名单的唯一来源

三处各自维护字段白名单必然漂移。现统一为：

- QWeSDK 表达式引擎：契约 `1.1.0` 的 `expression.field.name.enum`；
- Helix Java：classpath 的 `contracts/factor_research_v1_1.json`；
- Helix 前端：由契约派生的 `src/constants/factorFieldNames.js`。

契约文件 md5 三处一致（`204026e6e63a9fdbf1fb3602777dd546`），前端派生常量与契约
字段列表逐项相等（18 = 18）。
