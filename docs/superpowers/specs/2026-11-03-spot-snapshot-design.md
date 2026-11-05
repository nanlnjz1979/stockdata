# 全市场日终快照（SPOT_SNAPSHOT_Update）设计

| 项目 | 内容 |
|---|---|
| 日期 | 2026-11-03 |
| 仓库 | `stockdata` |
| 状态 | 已实现（2026-11-03）；接口日期证明已由 `f124` 覆盖率门槛 + `f18` 昨收对账双路径兜住 |
| 前序稿 | 用户提供的初稿 `design_spot_snapshot.md`（已由本修订稿取代） |
| 审核意见 | [`2026-11-03-spot-snapshot-design-review.md`](./2026-11-03-spot-snapshot-design-review.md) |

> 本稿在 2026-11-02 设计稿基础上，按 2026-11-03 审核意见重写关键数据路径。
> 方案骨架不变，但不再把“分页全部取完”误当作事务边界，也不再把装载挂在
> `finalize()` 或任务日期上。

## 0. 结论与实施门槛

保留以下方向：

- 用东财 `clist/get` 全市场分页快照替代约 5400 个逐股请求；
- 复用现有 CSV → ClickHouse `stock_daily` 装载链路；
- 保留 16:30 `STOCK_Update` 作为逐股兜底；
- 交易日历不可用时显式失败；
- 在任何生产实现前先完成接口实测。

本稿对审核意见的处置：

| 审核项 | 修订结果 |
|---|---|
| P0-1 调度注册漏项 | 补齐任务模块、包导出、`TASK_CLASSES`、`scheduler.tasks`、`DEFAULT_CONFIGS` 五处注册 |
| P0-2 目标交易日不可证明 | 把“行情日期/时间”设为硬门槛；没有可信证明时禁止写批次 |
| P0-3 多文件非原子 | 改为独立批次目录，最后原子写 `manifest.json` 标记 `ready` |
| P0-4 装载交接不可靠 | 任务内主动提交 LoadJob；成功任务必须能查到 `load_job_id`；增加启动与定时恢复 |
| P0-5 绕过价格尺度校验 | 每只股票与历史最近收盘价比对，复用 `is_amplified()`；异常比例过高整批失败 |
| P0-6 股票池完整性不足 | 校验 total、唯一代码、重复代码、股票池交集、缺失分类与阈值 |
| P1/P2 | 修正 `record_error()` 语义、状态口径、`LOAD_TASK_TYPES`、锁文件、时间/单位/请求数的待实测表述 |

### 0.1 必须始终成立的不变量

1. **没有可信目标交易日证明，不产生 `ready` 批次。**
2. **没有 `ready` manifest，装载链路不得看到该批次。**
3. **任务返回成功时，必须已经创建并持久化一个 LoadJob，且任务记录可查到 `load_job_id`。**
4. **快照任务失败时，不得在 `data/daily_append` 留下可被 16:30 误判为“已最新”的当天行。**
5. **任何快照异常都必须回落到 16:30 逐股增量，不能造成永久缺日。**
6. **接口实测数字未回填前，请求数、耗时、单位、北交所覆盖都只能写“预计/待实测”。**

### 0.2 本文不做的事

- 不重写 `QueueUpdateTask`、任务基类或现有 CSV → ClickHouse 装载器；
- 不在本期复用 ETF 路径；
- 不承诺消除东财单点故障；
- 不把现有 `save_to_csv()` 的覆盖写缺陷混入快照核心路径；批次目录由单任务独占写入，不与增量任务争写同一文件。

---

## 1. 背景与动机

### 1.1 现状

日终行情更新走 `STOCK_Update`（16:30 调度）：

```text
IncrementalUpdateTask.generate()
  → 以 StockInfo 为股票主目录，扫描 data/daily 与 data/daily_append 的最新日期
  → 对有缺口的股票逐只入队
  → worker 逐只调用行情源
  → save_to_csv() 写 data/daily_append/<code>.csv
  → 队列正常跑空后 finalize()
  → 合并 CSV 并装载进 ClickHouse stock_daily
```

主要问题：

- 每个交易日约 5400 个逐股请求，长期接近数据源限流边界；
- 新浪 V8 子进程池常驻，资源成本高；
- 单股失败分散，部分成功与静默缺失不容易从任务条数看出来；
- 逐股 CSV 覆盖写和并发写存在既有风险。

### 1.2 预计收益

以下数字是估算，必须由第 0 步实测回填：

| 指标 | 现状 | 快照方案预计 |
|---|---|---|
| 日终请求数 | 约 5400 | 约 27，取决于单页上限与实际股票池 |
| 新浪/V8 日常调用 | 每股 1 次 | 日常为 0；兜底/回补时仍可能调用 |
| 队列任务数 | 约 5400 | 1 个快照任务；兜底时可能增加 |

收益成立的前提是接口可达、分页完整、字段单位一致、返回数据属于目标交易日。

---

## 2. 数据源与第 0 步实测

### 2.1 候选接口

```text
GET http://82.push2.eastmoney.com/api/qt/clist/get

pn=<页码>
pz=200
po=1
np=1
fltt=2
invt=2
fid=f12
fs=m:0 t:6,m:0 t:80,m:1 t:2,m:1 t:23,m:0 t:81 s:2048
fields=f2,f3,f5,f6,f8,f12,f14,f15,f16,f17,f18
ut=bd1d9ddb04089700cf9c27f6f7426281
```

`fs`、单页上限、主机可用性、字段单位均来自二手经验，尚未在本仓库验证。
2026-11-02 曾实测多个东财主机不可达，因此本稿不把接口行为视为既成事实。

`f124` 等行情时间字段只作为第 0 步候选探测项，不能预先假定存在或语义正确。
接口请求字段最终必须与目标表字段一致；若不需要 `f3`，不保留该字段；没有请求
`f7` 就不能在映射表中使用 `f7`。

### 2.2 第 0 步必须回答的问题

| 编号 | 待验证项 | 验证方法 | 通过判据 |
|---|---|---|---|
| D1 | 主机可用性 | 依次请求候选主机，记录状态码、延迟、错误 | 至少一个稳定主机；失败率与重试策略可接受 |
| D2 | 单页真实上限 | `pz=200/500/1000` 对比返回条数与 `total` | 明确服务端上限，分页参数可保证无静默截断 |
| D3 | `total` 可信度 | 多轮分页累计条数 vs `total` | 明确何时可把 `total` 作为完整性门槛 |
| D4 | 唯一代码完整性 | 统计 `raw_rows`、`unique_codes`、重复代码 | 正常响应无重复代码；重复时有明确处理 |
| D5 | 行情日期 | 探测 `f124` 或其他候选字段，并与已知收盘数据比对 | 能找到可信 `quote_date`，且能区分当日与上一交易日 |
| D6 | 行情时间 | 对比 15:30、15:45、16:00 同一批股票的 `f2/f5/f6` | 确定字段稳定时刻；15:45 只是候选值 |
| D7 | 盘后固定价格交易 | 对比科创板/创业板盘后成交量是否计入 | 明确调度不得早于成交量稳定时刻 |
| D8 | `f5` 成交量单位 | 抽 20 只与已知历史接口比对 | 确定“手/股”及换算；未确认前不写死 `×100` |
| D9 | `f8` 换手率单位 | 与已知换手率比对 | 确定“% / 小数比”及换算；未确认前不写死 `÷100` |
| D10 | `f2 == "-"` 形态 | 抽样停牌、新股、退市、接口异常场景 | 能分类为无成交/未上市/退市/异常，不能一律丢弃 |
| D11 | `fs` 覆盖北交所 | 统计股票池中 BJ 代码出现率 | 覆盖可量化；未通过前不得称“沪深京全市场” |
| D12 | `fltt=2` 价格尺度 | 与当日已知 close/open/high/low 比对 | 确认价格缩放与不复权尺度 |
| D13 | 限流与重试 | 连续请求观察 429/空页/断连 | 页级重试、退避和总时限可配置 |

### 2.3 目标交易日证明

任务参数中的 `target_date` 只是“期望写入日期”，不是数据日期证明。

批次进入 `ready` 前必须同时满足：

1. 响应中存在可信行情日期，且 `quote_date == target_date`；
2. 响应中存在可信行情时间，且不早于实测确认的稳定时刻；
3. 沪深主板、创业板、科创板、北交所抽样股票与独立已知收盘数据一致；
4. 15:30、15:45、16:00 的稳定性测试已完成并回填本文档。

### 2.3.1 实现后的双路径日期证明（2026-11-03 补充）

实测 `f124` 是 unix 秒，可直接给出完整日期时间，但它**只在接口持续返回时**
才是可靠的证据。实现因此把日期证明拆成两条路径：

1. **主路径（`f124`）**：带 `f124` 的行必须覆盖 ≥90% 的有效行
   （`MIN_QUOTE_DATE_COVERAGE`），且这些行的日期必须全部属于目标日。
   覆盖不足时主路径**不成立**——这修掉了「5000 行只有 1 行带 `f124` 也能
   通过」的问题。
2. **兜底路径（`f18` 昨收对账）**：`f18` 是昨收，对目标交易日而言它就等于
   库里的上一交易日收盘价。于是 `f18 == 上一交易日收盘价` 且
   `f2 != 该收盘价` 就是「今天的收盘」的决定性判据；`f2 == 上一交易日收盘价`
   则说明取到旧快照，必须整批拒绝。这条路径不依赖对第三方时间字段语义的
   猜测，是 `f124` 失效时的独立证据。

两条路径都不成立时整批失败。若接口连 `f18` 也不再返回：

- 不允许仅凭任务日期写生产批次；
- 必须改用独立数据源确认目标日行情已发布，并重新评审方案；
- 在该设计变更完成前，快照路径保持不可实施。

### 2.4 字段映射候选

目标口径沿用 `normalize_daily_frame` / `stock_daily`：

| 东财字段 | 含义 | 目标列 | 候选转换 | 状态 |
|---|---|---|---|---|
| `f12` | 代码 | `code` | 保留 6 位代码 | 待实测 |
| `f14` | 名称 | 不入目标表 | 用于诊断 | 待实测 |
| `f17` | 今开 | `open` | 按 `fltt=2` 结果 | 待实测 |
| `f2` | 最新价；收盘后候选为 close | `close` | 正数才有效 | 待实测 |
| `f15` | 最高 | `high` | 按 `fltt=2` 结果 | 待实测 |
| `f16` | 最低 | `low` | 按 `fltt=2` 结果 | 待实测 |
| `f5` | 成交量 | `volume` | 候选 `×100` 转股，待确认 | 待实测 |
| `f6` | 成交额 | `amount` | 元 | 待实测 |
| `f8` | 换手率 | `turnover` | 候选 `÷100` 转小数比 | 待实测 |
| `f3` | 涨跌幅 | 若表需要再保留 | 候选 `÷100` | 非目标表必需 |

### 2.5 行分类

每行必须先分类，再决定是否写入：

| 类型 | 判据 | 行为 |
|---|---|---|
| `valid` | 代码在池内，价格/成交量/日期有效 | 进入价格尺度校验 |
| `candidate_no_trade` | `f2 == "-"` 或成交量/成交额为 0 | 保留原始行并分类，不直接等同停牌 |
| `not_listed` | 上市日晚于 `target_date` | 计为预期缺失 |
| `delisted` | 已确认退市 | 计为预期缺失 |
| `invalid` | 代码/OHLC/数值/日期异常 | 计入失败，不静默丢弃 |

`f2 == "-"` 至少与 `StockNoTradeDaily`、上市日、退市登记交叉判断；无法解释的
`"-"` 计入 `unexplained_missing`，触发整批失败或 16:30 兜底。

---

## 3. 批次事务设计

### 3.1 目录布局

```text
data/spot_snapshot_batches/
├── .staging/
│   └── <batch_id>/                  # 未完成批次，不在恢复扫描范围
│       ├── csv/
│       └── manifest.json
├── .locks/
│   └── <batch_id>.lock              # 持久锁文件，不随批次删除
└── <target_date>/
    └── <batch_id>/
        ├── csv/
        │   ├── 000001.csv
        │   └── ...
        └── manifest.json            # 最后原子发布
```

装载时：

- `main_path = data/daily`
- `append_path = data/spot_snapshot_batches/<target_date>/<batch_id>/csv`
- `table_name = stock_daily`

manifest 放在 `csv/` 之外，避免被装载器当作待装载 CSV 清理。

### 3.2 发布流程

1. 创建 `.staging/<batch_id>/`，只允许本任务写入。
2. 全部分页取完后，在内存中完成日期证明、股票池完整性、字段归一、价格尺度校验。
3. 为每个通过校验的代码写 `csv/<code>.csv`；写入函数失败必须抛异常。
4. 对 CSV 按文件名排序，计算文件级 SHA-256 与批次 `content_sha256`。
5. 写 `manifest.json.tmp`，`flush + fsync` 后原子替换为 `manifest.json`。
6. 在 manifest 中写 `state="ready"`。
7. 使用同文件系统原子目录替换，把 `.staging/<batch_id>` 发布到
   `<target_date>/<batch_id>`。
8. 只有最终目录中的 `ready` manifest 可被装载或恢复扫描。

任何一步失败都不能发布最终目录；`.staging` 下残留目录只用于排查，超过 24 小时
后清理。不能把“取数成功”当成“落盘成功”。

### 3.3 manifest 字段

| 字段 | 说明 |
|---|---|
| `schema_version` | manifest 版本 |
| `batch_id` | 批次唯一 ID |
| `task_id` | 产生批次的队列任务 ID |
| `target_date` | 期望写入日期，ISO 日期 |
| `quote_date` | 接口证明的行情日期 |
| `quote_time` | 接口证明的行情时间 |
| `source` | 主机、`fs`、字段列表、请求参数摘要 |
| `raw_rows` | 分页累计原始行数 |
| `total_reported` | 接口返回的 `total` |
| `unique_codes` | 去重代码数 |
| `duplicate_codes` | 重复代码列表 |
| `pool_codes` | 股票池代码数 |
| `returned_pool_codes` | 与股票池交集后的代码数 |
| `written_codes` | 实际写 CSV 的代码数 |
| `missing_codes` | 股票池中未得到有效行的代码 |
| `missing_classification` | 无成交、未上市、退市、无法解释等分类 |
| `price_scale_rejected` | 价格尺度异常代码及原因 |
| `content_sha256` | 所有 CSV 文件内容的批次摘要 |
| `load_job_id` | 已提交装载后写入 |
| `load_attempts` | 装载提交/恢复尝试次数 |
| `state` | 见状态机 |
| `created_at` / `updated_at` | 时间戳 |
| `error_message` | 失败原因摘要 |

### 3.4 状态机

```text
building -> ready -> loading -> completed
                    |            \
                    +-> load_failed -> needs_attention
building -> failed
ready/load_failed -> expired
```

- `building`：只在 staging 内，不可装载。
- `ready`：批次内容已发布，等待或准备提交 LoadJob。
- `loading`：已创建 LoadJob，记录 `load_job_id`。
- `completed`：对应 LoadJob 为 `completed`。
- `load_failed`：LoadJob 失败或启动失败，可重试。
- `needs_attention`：达到自动重试上限，必须人工处理；16:30 兜底仍继续。
- `failed`：数据校验/落盘失败，不产生可装载批次。

状态迁移必须通过 manifest 原子更新完成；不得只改内存状态。

### 3.5 写文件与锁契约

- 批次 CSV 由单个任务独占写入，不需要与 `data/daily_append` 共用逐股锁。
- 新写函数必须显式抛异常或返回可区分结果，不能复用 `save_to_csv()` 的
  “吞异常后返回 0”语义。
- 恢复器与任务执行器可能同时操作同一批次，必须用
  `.locks/<batch_id>.lock` 做跨进程互斥。
- 锁文件不能随意删除；删除 inode 会让另一个进程在新 inode 上获得锁，破坏互斥。
- 临时文件必须与目标文件同目录，写完 `flush + fsync` 后再 `os.replace`。
- 目录发布必须与批次目录位于同一文件系统。

---

## 4. 完整性与价格尺度校验

### 4.1 股票池口径

股票池与 `IncrementalUpdateTask.generate()` 保持一致：

1. 从 `StockInfo` 读取股票主目录；
2. 用 `is_a_share_code()` 过滤非 A 股代码；
3. 排除已确认退市代码，但保留 `pending` 退市状态；
4. 池为空时直接失败，禁止生成空快照。

### 4.2 硬门槛

默认阈值写成配置项，首轮实测后再定值；未配置时采用以下保守值：

| 条件 | 结果 |
|---|---|
| `pool_codes == 0` | 整批失败 |
| `quote_date != target_date` | 整批失败 |
| 无法证明行情时间已稳定 | 整批失败 |
| `raw_rows != total_reported` | 整批失败 |
| `duplicate_codes` 非空 | 整批失败 |
| `unexplained_missing > 0` | 整批失败 |
| `missing_ratio > 2%` | 整批失败 |
| `price_scale_rejected_ratio > 0.5%` 或异常数 > 20 | 整批失败 |
| 任一 CSV 写入失败 | 整批失败 |
| 无法读取历史收盘价且股票并非目标日或之后上市 | 整批失败 |

### 4.3 可告警但可继续的情况

- 已解释的无成交/停牌缺失比例不超过 2%；
- 未上市、已确认退市等预期缺失；
- 价格尺度异常不超过 0.5% 且不超过 20 只。

这些代码不写入快照批次，记录到 manifest，由 16:30 增量兜底。只要
`unexplained_missing > 0` 或比例超阈值，就不能把批次标为 `ready`。

### 4.4 价格尺度校验

对每只 `valid` 股票：

1. 查询 `target_date` 之前最近一条 `stock_daily.close`；
2. 复用 `stocks/price_scale.py` 的 `is_amplified()`；
3. `current_close / previous_close > 3` 或 `< 1/3` 时拒绝该股票；
4. 记录代码、前后收盘价、比例和拒绝原因；
5. 被拒绝代码不计入 `written_codes`，进入 manifest 和告警；
6. 异常比例达到整批失败阈值时，整批不发布。

若历史收盘价不可读，只有确认该股票在 `target_date` 当天或之后上市时，才允许
跳过尺度校验；否则整批失败，不能把“无法校验”当成“校验通过”。

### 4.5 OHLC 与数值校验

每行至少满足：

- `code` 为 6 位数字且在股票池内；
- `open/close/high/low` 为正数；
- `low <= min(open, close)` 且 `high >= max(open, close)`；
- `volume >= 0`、`amount >= 0`、`turnover >= 0`；
- `target_date` 与 `quote_date` 一致；
- 单批目标日期不得与同任务已有 `ready` 批次冲突。

单行异常先记录；异常比例超过 0.2% 时整批失败，低于阈值时只排除异常代码并
由 16:30 兜底。

---

## 5. 任务设计：SpotSnapshotTask

### 5.1 接口

```python
class SpotSnapshotTask(BaseTask):
    @classmethod
    def taskID(cls):
        return "SPOT_SNAPSHOT_Update"

    def generate(self, ...):
        # 确认交易日；不可判定时显式失败
        # 生成 1 条任务，params 至少包含 target_date

    def run(self, conn=None, params_str=None):
        # 读取 target_date -> 拉取 -> 校验 -> 写批次 -> 提交 LoadJob
        # 只有 LoadJob 已持久化时才返回 True

    @classmethod
    def finalize(cls, stats=None, task_ids=None):
        # 仅做幂等恢复；不是主装载路径
```

`params` 示例：

```json
{"target_date":"2026-11-03","mode":"scheduled"}
```

手工触发也必须显式传入 `target_date`。没有日期时拒绝执行，不能默认使用“今天”。

### 5.2 generate

1. 读取当前日期；
2. 调用 `is_trading_day()`；
3. 确认非交易日时返回 0 条；
4. 日历不可用、超覆盖范围或落在投影区时显式失败；
5. 交易日则生成恰好 1 条任务，`target_date` 固定写入 params；
6. 任务描述包含目标日期，但不提前伪造覆盖数。

### 5.3 run

1. 解析并校验 `target_date`；
2. 再次调用 `is_trading_day()`，防止历史任务在错误日期执行；
3. 检查是否已有同日 `completed` 批次；有则找到对应 LoadJob，把当前任务通过
   `source_task_ids` 绑定到该 job，再幂等成功；若找不到 LoadJob，则标记
   `needs_attention` 并失败；
4. 检查是否已有同日 `ready/loading/load_failed` 批次；有则走恢复，不重新抓取；
5. 拉取全部分页，按 2.3 证明行情日期与稳定时间；
6. 归一字段并分类原始行；
7. 与股票池核对完整性；
8. 逐股查询历史最近收盘价，执行价格尺度校验；
9. 在 staging 中写 CSV、manifest 和 SHA；
10. 原子发布 `ready` 批次；
11. 调用装载提交函数，使用 `source_task_ids=[task_id]`；
12. 将 `load_job_id` 写回 manifest，状态改为 `loading`；
13. 返回 `True`，任务记录应能查询到 `load_job_id`。

任何失败分支都必须：

```python
self.record_error("可定位的失败原因")
return False
```

`record_error()` 只写内存中的 `last_error`；只有队列在任务返回失败后才会把它
写入 `Task.error_message`。未捕获异常不会自动获得完整失败原因，因此每个失败
分支都必须显式记录后返回。

### 5.4 装载提交与成功语义

主路径在任务内主动调用 `start_load_pipeline()`，不依赖 `finalize()`：

- `main_path = data/daily`
- `append_path = <batch>/csv`
- `table_name = stock_daily`
- `source_task_ids = [task_id]`
- `trigger = "spot_snapshot"`

LoadJob 创建成功后，现有 `_update_task_load_state()` 会把 `load_job_id` 和
`load_status` 回填到任务。任务成功的含义是“批次已提交给装载链路”，不是
“ClickHouse 已完成导入”；后者通过 LoadJob 状态继续查询。重复任务命中已有
`completed` 批次时，也必须把当前任务绑定到该 LoadJob，不能只返回成功。

提交后必须回查 `Task.load_job_id == job['job_id']`。若任务状态回填失败，
即使 LoadJob 已创建，任务也不能返回成功：manifest 保留 `load_job_id`，
任务返回失败，恢复器负责重新绑定或重新提交。

若提交遇到 `PipelineBusy`、`LoadQueueFull` 或启动异常：

- 批次保持 `ready`；
- 在同一任务内按 1s/2s/4s 做有限重试；
- 仍失败则 `record_error()` 后返回 `False`；
- 队列重试或恢复器不得重新抓取，只能重新提交该批次。

### 5.5 恢复与重试

新增 `recover_spot_snapshot_batches()`：

1. 扫描 `ready` 批次；
2. 扫描 `loading` 且对应 LoadJob 已失败的批次；
3. 扫描 `load_failed` 且 `load_attempts < 3` 的批次；
4. 扫描 `loading` 但 LoadJob 为 `queued/running` 且已超过超时阈值、同时不在
   当前活动装载队列中的僵尸状态，先调用现有启动恢复语义标记失败；
5. 用 `.locks/<batch_id>.lock` 获取批次互斥；
6. 查询已有 LoadJob，避免同一批次重复提交；
7. 重新提交装载，不重新请求东财；
8. 超过 3 次后标记 `needs_attention` 并告警，16:30 兜底继续。

恢复入口至少包括：

- 服务启动完成、现有 `recover_load_jobs()` 之后；
- 每日 16:20 的轻量恢复作业；
- `SpotSnapshotTask.finalize()` 的幂等兜底。

`finalize()` 只在队列正常跑空时执行，不能作为唯一保证。即使队列被人工停止、
熔断或 finalize 异常，启动恢复和 16:20 恢复仍能处理 `ready/load_failed` 批次。

### 5.6 装载状态关联

- 快照任务没有单股 `code`，不能依赖 `_backfill_task_load_state_by_code()`；
- 通过 `source_task_ids` 精确回填任务装载状态；
- 不把 `LOAD_TASK_TYPES['stock_daily']` 从 `STOCK_Update` 改成快照任务，
  否则 `STOCK_Update` 历史回填失效；
- 快照批次状态单独展示，不伪装成逐股任务。

---

## 6. 任务注册

完整注册不能只改两处。

| 文件 | 必须改动 |
|---|---|
| `backend/stocks/tasks/spot_snapshot_update.py` | 新增 `SpotSnapshotTask` |
| `backend/stocks/tasks/__init__.py` | 导入、加入 `__all__`、登记 `TASK_CLASSES` |
| `backend/stocks/tasks/scheduler.py` | 导入并登记 `tasks['SPOT_SNAPSHOT_Update']` |
| `backend/stocks/schedule_configs.py` | 新增 `DEFAULT_CONFIGS['SPOT_SNAPSHOT_Update']` |
| `backend/stocks/tasks/scheduler.py` | 如使用 16:20 恢复作业，登记内置恢复函数 |

缺少 `scheduler.tasks` 映射时，`run_config_job()` 会直接返回“未知配置”，不会
产生任务；这是立即阻断项。

候选默认配置：

```python
"SPOT_SNAPSHOT_Update": {
    "title": "全市场日终快照",
    "task_desc": "全市场日终快照",
    "params": "{}",
    "schedule_time": "15:45",
    "enabled": True,
}
```

15:45 只是候选时间。第 0 步确认 15:30/15:45/16:00 的字段稳定性后，才能决定
是否后移。恢复作业可排在 16:20，位于快照与 16:30 兜底之间。

---

## 7. 调度、兜底与单点故障

### 7.1 时序

```text
15:10  SYNC_STOCK_NO_TRADE          现有，采集无成交名单
15:45  SPOT_SNAPSHOT_Update         候选时间；先写批次，再提交 LoadJob
16:20  SPOT_SNAPSHOT recovery       仅恢复 ready/load_failed 批次
16:30  STOCK_Update                 现有逐股兜底，保持开启
17:00  INTEGRITY_SCAN               现有完整性对账，权威口径
19:30  ADJUST_FACTOR 等             不受影响
```

### 7.2 16:30 兜底为何仍然成立

快照不直接写 `data/daily_append`，所以：

- 快照取数或校验失败：没有 live append 行，16:30 仍看到缺口，生成逐股任务；
- 快照批次 ready 但装载未完成：正式 `data/daily` 尚未更新，16:30 仍看到缺口；
- 快照装载完成：`data/daily` 已有目标日，16:30 预计生成 0 条；
- 装载排队导致 16:30 仍生成逐股任务：只增加工作量，不破坏正确性。

“16:30 任务数归零”是观察目标，不是保证。覆盖不足、装载未完成、价格尺度异常
时任务数大于零是正常兜底。

### 7.3 单点故障

改造后，日常主路径仍押在东财 clist 上。东财整体不可达时，快照和逐股兜底都
可能同时失效。

实施前必须明确选择：

| 方案 | 做法 | 代价 |
|---|---|---|
| A. 保留健康备源 | 快照失败后，16:30 至少有一个非东财源可用 | 继续维护新浪/腾讯链路 |
| B. 快照 + 抽查 | 快照成功后少量逐股交叉验证 | 增加少量请求 |
| C. 接受单点 | 东财不可用即当天停更，配告警 | 接受数据延迟风险 |

建议 A。方案不承诺“兜底一定生效”，只承诺“快照失败不会被伪装成成功”。

### 7.4 手动与乱序触发

- 手工触发必须提供目标日期；
- 目标日期不是交易日时，任务成功跳过；
- 目标日期已 `completed` 时，幂等成功；
- 已有 `ready/loading/load_failed` 批次时，优先恢复，不重复抓取；
- 旧日期批次与当天批次分开存放，不能覆盖；
- 同一批次通过锁和 LoadJob 查询避免重复提交。

---

## 8. 面板与可观测性

任务队列的 `processed` 会从约 5400 降到 1，不能把 1 误读成“几乎没更新”。

至少展示：

- 目标日期；
- 原始行数、股票池代码数、实际写入代码数；
- 预期缺失数、无法解释缺失数；
- 价格尺度拒绝数；
- 批次状态；
- `load_job_id`、`load_status`、`loaded_rows`；
- 最近一次错误。

实现口径：

- 新增快照批次状态卡片或 API 字段；
- 不把单任务快照强行塞进 `INCREMENTAL_TASK_DATASETS` 的逐股统计；
- 不修改 `LOAD_TASK_TYPES['stock_daily']`；
- 17:00 `INTEGRITY_SCAN` 仍是最终完整性权威口径。

---

## 9. 边界情况矩阵

| 情况 | 行为 |
|---|---|
| 非交易日 | 任务成功跳过，不产生批次 |
| 交易日历不可用/投影区 | 任务失败并记录明确原因 |
| 行情日期缺失或不等于目标日 | 整批失败，不写 ready 批次 |
| 分页中途失败 | 整批失败，staging 不可装载 |
| 返回条数少于 total | 整批失败 |
| 重复代码 | 整批失败 |
| 股票池为空 | 整批失败 |
| 少量停牌/未上市/已退市 | 记录预期缺失；不超过阈值时继续 |
| 无法解释的缺失 | 整批失败 |
| `f2 == "-"` | 分类后再决定；不直接等同停牌 |
| 价格尺度跳变 | 拒绝该股；超阈值整批失败 |
| 历史收盘价不可用 | 上市日可解释时跳过校验，否则整批失败 |
| CSV 写到一半失败 | staging 不发布；16:30 兜底 |
| manifest 写入失败 | staging 不发布 |
| 进程在发布后、提交前崩溃 | 启动/16:20 恢复提交 |
| LoadJob 创建失败/队列满 | 批次保持 ready，任务失败，恢复器重试 |
| LoadJob 创建后进程崩溃 | 通过 manifest 或 `source_task_ids` 找回 |
| LoadJob 失败 | 标记 load_failed，最多自动重试 3 次 |
| 队列被人工停止/熔断 | finalize 不保证执行；恢复器兜底 |
| 16:30 仍生成逐股任务 | 允许；核对是快照失败、装载未完成还是数据差异 |
| 东财整体不可达 | 快照和兜底可能同时失败；按单点故障方案告警 |
| 新股未入池 | 跳过，后续基础信息同步后由增量补 |
| 除权日 | 快照写不复权价；仍执行价格尺度校验 |

---

## 10. 验证计划

### 10.1 第 0 步接口探针

新增只读探针：

```text
scripts/probe_eastmoney_clist.py
```

要求：

- 不写生产目录；
- 输出主机、分页、total、唯一代码、日期/时间字段、单位、缺失分类、北交所覆盖；
- 记录 15:30、15:45、16:00 的稳定性；
- 与 20 只已知股票的历史收盘数据逐字段比对；
- 产出可回填本文档的 JSON/Markdown 记录；
- 接口不可达或无法证明日期时，停止实施。

### 10.2 单元测试

至少覆盖：

1. 分页 total 不一致；
2. 重复代码；
3. 股票池为空；
4. 行情日期不等于目标日；
5. `f2 == "-"` 分类；
6. 缺失代码分类与阈值；
7. 价格尺度上下跳变；
8. 历史收盘价缺失；
9. OHLC 非法；
10. staging 写入失败不发布；
11. manifest 原子发布；
12. `record_error()` 后返回 False；
13. LoadJob 创建失败重试；
14. manifest 状态迁移幂等。

### 10.3 集成与恢复测试

- 任务 → ready 批次 → LoadJob → 任务记录可查 `load_job_id`；
- LoadJob 失败 → manifest `load_failed` → 恢复器重试；
- 进程在 manifest 发布前退出 → staging 不可装载；
- 进程在 manifest 发布后、LoadJob 前退出 → 启动恢复可提交；
- 进程在 LoadJob 创建后退出 → 不重复抓取，能找回 job；
- 队列停止/熔断时，恢复器仍能处理 ready 批次；
- 同日重复任务不产生重复批次；
- 快照批次与 16:30 增量并行时，ClickHouse 和正式 CSV 最终一致；
- 恢复器只重试 LoadJob，不重新请求行情。

### 10.4 灰度验证

第 1～2 周：

- 快照按实测稳定时间运行；
- 16:30 `STOCK_Update` 保持开启；
- 每日对比快照写入数与股票池数；
- 每日检查 `load_job_id`、LoadJob 终态和 17:00 对账；
- 记录“快照失败但增量成功”“快照成功但装载失败”“两者同时失败”三类天数；
- 观察 16:30 任务数是否下降，但不能把归零作为验收唯一条件。

---

## 11. 回滚

- 将 `DEFAULT_CONFIGS['SPOT_SNAPSHOT_Update']['enabled']` 置为 `False`，或关闭调度面板；
- 停用 16:20 快照恢复作业；
- 保留 `data/spot_snapshot_batches` 供审计，不自动删除已完成批次；
- 系统退回纯 `STOCK_Update` 逐股路径；
- 快照未写 live append，回滚不需要清理 `data/daily_append` 中由快照产生的行。

若后续另行修复现有 `save_to_csv()` 覆盖写问题，应作为独立改造评审，不把它
作为本方案回滚的前置条件。

---

## 12. 实施顺序与改动清单

### 12.1 顺序

1. **第 0 步探针**：接口、日期、单位、北交所、稳定性全部通过；
2. 新增 `fetch_all_stock_spot()`：只取数，不落盘；
3. 新增批次模块：目录、manifest、原子发布、锁；
4. 新增完整性/价格尺度校验；
5. 新增 `SpotSnapshotTask`：写批次并主动提交 LoadJob；
6. 补齐五处任务注册；
7. 增加启动恢复与 16:20 恢复作业；
8. 增加状态 API/面板口径；
9. 单测、集成测试、20 只抽样对账；
10. 灰度 1～2 周后再考虑 ETF 复用。

### 12.2 预计改动文件

| 文件 | 改动 |
|---|---|
| `scripts/probe_eastmoney_clist.py` | 新增只读接口探针 |
| `backend/global_config/data_fetch.py` | 新增全市场分页取数函数 |
| `backend/stocks/spot_snapshot.py` | 新增批次、manifest、校验与恢复逻辑 |
| `backend/stocks/tasks/spot_snapshot_update.py` | 新增 `SpotSnapshotTask` |
| `backend/stocks/tasks/__init__.py` | 导入、`__all__`、`TASK_CLASSES` |
| `backend/stocks/tasks/scheduler.py` | 任务映射、16:20 恢复作业 |
| `backend/stocks/schedule_configs.py` | 默认调度配置 |
| `backend/stocks/apps.py` | 启动恢复入口 |
| `backend/views/restore_backup.py` | 快照批次提交/恢复所需的薄封装 |
| `backend/stocks/tests/` | 单元、集成、恢复测试 |
| 前端状态页（如启用） | 快照批次卡片与 LoadJob 状态 |

不改：

- `QueueUpdateTask` 的核心调度逻辑；
- `BaseTask.record_error()` 的既有语义；
- `LOAD_TASK_TYPES['stock_daily']`；
- 现有 16:30 `STOCK_Update` 配置；
- 现有 17:00 `INTEGRITY_SCAN` 口径。

---

## 13. ETF 后续复用（不阻塞股票版）

股票版稳定 1～2 周后再评估 ETF：

- 候选 `fs=b:MK0021,b:MK0022,b:MK0023,b:MK0024`；
- 约 1100 只、约 6 个请求均为估算，需实测；
- ETF 现有路径直写 ClickHouse，与股票 CSV 批次链路不同；
- 需核对 LOF、场内货币 ETF 等池口径；
- 复用分页、日期证明、单位校验和批次状态，不直接复用 `stock_daily` 装载路径。

---

## 14. 实施前检查清单

- [ ] 第 0 步记录已回填：主机、分页、total、日期、时间、单位、北交所、稳定性；
- [ ] 接口能证明 `quote_date == target_date`；
- [ ] 15:45 或替代时间已由实测确定；
- [ ] `f5`、`f8` 单位已确认，正文无未经验证的写死换算；
- [ ] 股票池完整性阈值已评审；
- [ ] 价格尺度异常阈值已评审；
- [ ] 批次目录、manifest 状态机和原子发布测试通过；
- [ ] 五处任务注册齐全；
- [ ] 启动恢复与 16:20 恢复作业测试通过；
- [ ] 任务成功后可通过任务记录查询 `load_job_id`；
- [ ] 16:30 兜底仍启用且未改变语义；
- [ ] 17:00 完整性对账通过率与改造前持平；
- [ ] 单点故障方案已由负责人确认。
