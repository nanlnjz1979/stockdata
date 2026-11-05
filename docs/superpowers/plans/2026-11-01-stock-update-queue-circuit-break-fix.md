# 股票日线队列熔断排查与修复

日期：2026-11-01

## 现象

「数据更新」页显示：

```
队列已熔断停止：股票日线数据源异常
已熔断停止：STOCK_Update 连续失败 30 条且零成功
最近一次失败原因：code=002680 range=20200101~20261029 adjust=- error=接口返回空内容或非JSON
39 条失败 / 0 条成功 / 470 条待处理
```

## 排查结论

熔断表象是「数据源异常」，实际是**三类注定失败的任务**混在队列里反复重试：

| 类别 | 数量 | 特征 | 根因 |
|---|---|---|---|
| 已确认退市的股票 | 11 只 / 24 条 | `002680 长生退` 等，区间 `20200101~20261029` | 退市股不再交易，东财/腾讯/新浪都不返回行情 |
| 债券/基金代码 | 242 条 | `010706`、`019xxx`、`111xxx` | 走个股日线接口必然失败 |
| 正常在市股票 | 8 只 | `002827`、`601326` 等，区间正常 | 东财接口当前整体不可达（真实外部故障） |

### 关键证据

1. `002680 长生退` 在退市登记表里（`status=confirmed`，摘牌日 2019-11-27），
   但**既不在 `data/daily` 的 CSV 里，也不在 `stock_info` 股票池里**。
2. 生成阶段的退市过滤只覆盖「CSV 里有文件」和「在股票池里」的代码，
   这批退市股两边都不在，**过滤扫不到它们**。
3. 任务 `task_desc` 为「巡检修复补数」——来源是 `stocks/integrity_repair.build_repair_tasks`，
   该函数**当时完全没有退市过滤**，只查 `stock_info` 白名单。
4. 这批任务 2026-10-29 21:48 入队，此后一直失败重试，从未被清理。
5. 2026-10-29 16:37 那次增量生成是正常的（`skipped_delisted=25`），
   说明退市过滤在生成路径上有效，**漏洞在巡检修复路径与队列消费路径**。

### 为什么从 2020-01-01 开始抓

这批退市股在 `data/daily` 里没有 CSV 文件，`_include_listed_stocks_without_daily`
按上市日补入，缺失时用默认值 `20200101`，于是区间变成 `20200101~20261029`——
跨 6 年半，是「无历史数据」的表现，不是区间计算 bug。

## 修复

### 1. 巡检修复路径补退市过滤（`stocks/integrity_repair.py`）

新增 `_load_delisted_codes()`，`build_repair_tasks` 循环里跳过已确认退市的代码，
统计项新增 `skipped_delisted`（API 用 `**result` 自动透出）。

### 2. 队列认领时批量取消注定失败的任务（`stocks/tasks/tasksOrm.py`）

- 新增 `cancel_delisted_pending_tasks()`：把「待处理」与「失败」状态下
  属于退市股、或代码不是 A 股的任务标记为「已取消」。
- `next_pending_task()` 认领前先批量取消退市任务。
  **关键点**：逐条跳过只能清掉「正好排在最前面」的那条；退市任务散落在
  队列中间时要等轮到它们才被处理，那时队列早已被拖垮。
- 只作用于 `STOCK_Update`（个股行情）。ETF/指数任务的 code 是 ETF/指数代码，
  财务任务与退市无关，都不该被牵连。

### 3. 队列启动前清理存量（`stocks/tasks/QueueUpdateTask.py`）

`start_queue` 里先调 `cancel_delisted_pending_tasks()`，
让界面上的「待处理数」一开始就是真实值。

## 验证

- 存量清理：待处理 `345 → 70` 条，剩余 70 条全部是正常在市 A 股。
- 熔断原因变化：修复前失败原因清一色是退市股；修复后只剩 8 个正常股票，
  失败原因是东财接口 `Connection aborted`（真实外部故障）。
- 测试：新增 `stocks/tests/test_queue_skips_delisted.py`（7 例）、
  `stocks/tests/test_integrity_repair.py` 增补退市用例（3 例）。
- 全量 1509 个测试通过。

## 遗留：东财接口不可达

与本次修复无关，是独立的外部故障：

```
eastmoney kline: EXC ConnectionError: ('Connection aborted.', RemoteDisconnected(...))
sina hq:         HTTP 200  # 新浪正常
```

`push2his.eastmoney.com` 当前对所有请求直接关闭连接。表现为所有正常股票的
增量任务都失败 → 连续 30 条零成功 → 熔断。等接口恢复后重试即可，
必要时可调高 `QUEUE_CONSECUTIVE_FAILURE_LIMIT` 或临时切新浪源。
