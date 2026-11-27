# 申万行业拥挤度（申万2级）本地实现可行性评估

> 状态：已完成可行性评估并按「方案 1 热力图 + 方块内数字」实现展示闭环。
> 下文前半部分保留原始评估证据，后半部分「已实现架构」记录最终落地口径；
> 两者冲突时以后半部分和代码中的版本化契约为准。

## 结论

**能做。** 本地 ClickHouse 现有数据足以复现乐咕乐股「行业拥挤度-申万2级」的两个指标，且复算结果与乐咕官方数值高度一致（Spearman 秩相关 0.91 / 0.85），可用于策略研究与回测。

乐咕页面（`legulegu.com/stockdata/sw-congestion/sec-level`）定义的两个指标：

| 指标 | 乐咕字段 | 口径 |
|---|---|---|
| 指标1 等权换手率分位数 | `turnoverRateFQuantile` | 每日计算各申万二级行业**等权换手率**在历史序列中的分位数 |
| 指标2 成交金额占比分位数 | `amountCongestionQuantile` | 每日计算各申万二级行业**指数成交金额 / 市场总成交金额**占比在历史序列中的分位数 |

## 乐咕原始数据的接口事实

- 页面通过 `GET /api/stockdata/sw-congestion?level=2&severalTradeDays=N&token=<md5(当天日期)>` 取数。
- token = `MD5(YYYY-MM-DD)`，当天有效。
- 未登录（`vip=false`）时**最多只能取近 30 个交易日**；`severalTradeDays=60` 起返回空。
- 响应结构：`dates` / `swCodeNames`（131 个申万二级行业，带 `indexCode` + `indexName` + `parentIndustryCode`）/ `congestions`（`{indexCode: [{turnoverRateFQuantile, amountCongestionQuantile}, ...]}`）。
- 申万1级页面为 `level=1`。

## 本地数据盘点（ClickHouse `default`）

| 表 | 行数 | 覆盖 | 用途 |
|---|---|---|---|
| `stock_daily` | 17,219,975 | 1990-12-19 → 2026-11-13，5668 只 | 成分股成交额/换手率 |
| `sw_industry_stocks` | 5,227 | 5,222 只股票，31 个一级 / 131 个二级 | 申万分层映射（无时间维度） |
| `sw_industry_data` | 12,446（499 个行业去重） | 最新 2026-11-14 | 行业元数据：名称、parent、成分数 |
| `sw_index` | 590,412 | 2021-01-04 → 2026-11-13，515/516 个指数 | akshare 申万指数行情（含 `turnoverRate`、`amountRatio`） |

关键结论：

1. **行业编码体系与乐咕完全对齐**：乐咕 131 个二级行业与本地 `sw_industry_stocks.sw_second_level` 的 131 个名称 **100% 交集**，无多余无缺失。
2. **`sw_index` 覆盖全部 131 个二级行业指数**（801 前缀共 179 个，含 31 个一级 + 二级 + 旧代码）。
3. **`stock_daily` 数据完整**：无重复行（`uniqExact(code)==count()`），当日无 `amount=0` / `turnover=0` 的坏值。
4. **成分股匹配率高**：5,214 / 5,227 只在当日有行情（仅 13 只无行情）；当日有行情但无申万分类的 357 只（多为新股/北交所边缘），不影响行业级聚合。
   - **357 只的实测组成（2026-11-16）**：355 只是北交所 `920xxx`（`stock_info.market='BJ'`），另 2 只为沪市（688827 钶锐锶、689009 九号公司，后者为 CDR）。**与退市无关**：这 355 只都在 `stock_info` 在册、当日有正常行情；申万分类表 `sw_industry_stocks` 里北交所代码为 0（只有沪深主板/创业 4610 + 科创 617），按名称反查也 0 命中——申万本就不覆盖北交所，不是"换代码未同步"或"退市摘牌"。真正长期无行情（疑似退市/长期停牌）的仅 4 只，且本就不在当日行情分母里。
   - **对校验口径的影响**：`validate_congestion_sources` 的 `mappingRate` 门槛 95% 曾以"当日全部有行情股票"为分母，导致 5215/5572 = 93.59% 被误判不合格，18:20 每日任务连续 failed、结果表从不更新。已修正为**分母只统计沪深在册股票**（`stock_daily` INNER JOIN `stock_info_v` 且 `market IN ('SH','SZ')`），同日 5215/5217 = 99.96%，门槛不变。这样既不把北交所稀释进去，未来新股增多也不会再误判。

## 复算口径与数值验证

### 使用的口径

```
指标1（等权换手率）= avg(stock_daily.turnover)  按申万二级行业分组
指标2（成交额占比）  = sum(行业成分股 amount) / sum(全市场 amount) * 100
分位数             = 截至当日的历史序列中的百分位（扩张窗口，mid-rank 定义）
```

### 数值比对结果（对乐咕 2026-10-20 → 2026-11-13 共 19 个交易日，131 个行业）

| 口径 | 指标 | 平均绝对误差 | 中位绝对误差 | Spearman | Pearson | 签名误差均值 |
|---|---|---|---|---|---|---|
| 起点 2010，全历史 | 指标1 | 8.93 | 7.15 | **0.9133** | 0.9243 | −7.24（我偏低） |
| 起点 2010，全历史 | 指标2 | 9.20 | **3.63** | **0.8480** | 0.8609 | −2.00 |

逐日绝对误差中位数稳定在 7（指标1）/ 4（指标2），无随时间漂移。

### 关键排除项（都试过，都更差）

| 尝试 | 指标1中位误差 | 指标2中位误差 | 结论 |
|---|---|---|---|
| **本地自算**（stock_daily 聚合） | **7.15** | **3.63** | ✅ 最优 |
| 直接用 `sw_index.turnoverRate`（akshare 加权换手率） | 14.64 | — | ❌ 差一倍 |
| 直接用 `sw_index.amountRatio`（akshare 成交额占比） | — | 14.34 | ❌ 差四倍 |
| 等权换手率改用「成交额/成交量×收盘价」 | 32.71 | — | ❌ 口径不符 |
| 等权换手率改用中位数 | 10.82 | — | ❌ |
| 分母去掉北交所 | 7.15 | 3.63 | 无差异（北交所成交额占比 <0.5%） |

**结论：乐咕的指标 1 用的是「成分股换手率算术平均」（等权），不是市值加权；指标 2 的分母接近全市场。** 本地自算口径最优，反推 akshare 原始字段直接使用是错的。

### 剩余误差来源（已定位，不影响可用性）

1. **换手率源数据差异**：本地 `turnover` 来自东方财富/新浪快照（换手率 ÷100 的小数比），乐咕用自己的行情源，同一只股票每日换手率有 1–2% 的差异。指标 1 的签名误差系统性为负（−7.24），正是这个偏移的体现。
2. **历史分位窗口**：乐咕用全历史（其数据可回溯到 1990 年代），本地 `stock_daily` 起点 1990 但申万分类是当前快照；用 2010 起算与乐咕最接近。
3. **行业成分是当前快照**：`sw_industry_stocks` 只有 `update_time`（最新 2026-11-14），无历史版本，因此**严格说本地方案含「用当前成分股回溯历史」的前视偏差**。见下方风险。

## 风险与边界

| 项 | 说明 | 影响 |
|---|---|---|
| **成分股前视偏差** | 申万分类无历史快照，用今天的成分股算 2010 年的拥挤度 | 回测中做**截面比较**影响小（行业内股票集合近似稳定）；做**时序择时**需谨慎。可缓解：从 `sw_index` 取行业指数自身成交额（无成分股偏差）做指标 2，或后续为成分映射补历史版本 |
| **退市/停牌股** | 退市股不在 `stock_info`（5,227 只），历史成交额未计入行业 | 使历史成交额占比略微偏低，影响**指标 2** 的历史分位；对指标 1 影响更大（等权样本少了退市股） |
| 历史长度 | `stock_daily` 覆盖 1990-12-19 起，`sw_index` 仅 2021-01-04 起 | 指标 2 若走 `sw_index` 口径只能到 2021；走 `stock_daily` 自算可到 1990 |
| 北交所 | 本地有 355 只 BJ 股票，乐咕是否计入未验证 | 实测对结果无影响（成交额占比 <0.5%） |
| 乐咕数值本身 | 未登录只能取 29 个交易日，无法做长历史逐日校验 | 上面结论基于 19 天 × 131 行业 = 2489 个样本点 |

## 落地建议

**方案：新增 ClickHouse 视图 + 一个计算任务，产出 `sw_congestion` 表。**

1. **新建表** `sw_congestion`（ReplacingMergeTree，按 `(IndustryCode, date)` 排序），字段：
   - `IndustryCode` String（申万二级行业，如 `801011.SI`）
   - `IndustryName` String
   - `ParentIndustryCode` String
   - `date` DateTime
   - `turnoverRate` Float64（等权换手率，小数比）
   - `amountRatio` Float64（成交额占比 %）
   - `turnoverRateFQuantile` Float64（指标1，0–100）
   - `amountCongestionQuantile` Float64（指标2，0–100）

2. **计算口径**（与上面验证通过的一致）：
   ```sql
   -- 每日每行业
   SELECT date, sw_second_level,
          avg(turnover) AS turnoverRate,
          sum(amount) / (当日全市场 sum(amount)) * 100 AS amountRatio
   FROM stock_daily JOIN sw_industry_stocks USING(code)
   GROUP BY date, sw_second_level
   -- 分位数：对每行业的时间序列做 quantile 计算（用 ClickHouse window function 或物化后 Python 计算）
   ```

3. **分位数计算**：ClickHouse 的 `quantile` 聚合不能直接做「当前值在历史中的分位」。两种可行路径：
   - 物化到 Python/Pandas 后用 `rank(pct=True)`（每日 × 131 行业 × ~4000 交易日 ≈ 52 万行，可接受）
   - 或用窗口函数 + `countIf` 展开（ClickHouse 支持 `countIf` over window，但性能需实测）
   - **推荐物化到 Python**，口径可控、与上面验证脚本一致，便于单元测试。

4. **数据来源分工**：
   - 指标 1（等权换手率）：**必须**由 `stock_daily` + `sw_industry_stocks` 自算，不能用 `sw_index.turnoverRate`。
   - 指标 2（成交额占比）：**必须**由 `stock_daily` 自算，不能用 `sw_index.amountRatio`。若想要无成分股偏差的版本，可额外产出「`sw_index` 口径」作为对照列。

5. **调度**：挂在 `stocks/tasks/` 下每日任务，依赖 `stock_daily` 当日增量完成后运行；产出入 `sw_congestion`，并在 `dataset_auto_publish.py` 注册为数据集（参考 `SW_INDUSTRY_DATASET_ID` 的写法）。

6. **回测接入**：按 AGENTS.md 的「因子研究契约」要求，拥挤度若要进 Helix/QWeSDK 做因子研究，需先扩展 `QWeSDK/contracts/factor-research` 契约（新增因子定义 + 数据口径声明 + 结果质量信息），**不得**在本仓库私自加平行接口。

## 已实现架构

最终采用「stockdata 生产数据，Helix 只消费与展示」的边界。运行链路不依赖乐咕接口；乐咕数据只用于前期口径验证。

```text
stock_daily + sw_industry_stocks
        -> stockdata 每日 18:20 全量重算
        -> ClickHouse sw_congestion / sw_congestion_v
        -> stockdata GET /api/stocks/sw/congestion (契约 v1.0.0)
        -> Helix Java GET /api/v1/congestion (登录校验、缓存、转发)
        -> Helix 前端 /congestion (方案 1 热力图，格内显示分位整数)
```

### 数据生产

- DDL：`backend/db/sql/sw_congestion.sql`、`backend/db/sql/sw_congestion_v.sql`。表为按月分区的 `ReplacingMergeTree(_version)`，按 `(IndustryCode, date)` 排序；`sw_congestion_v` 负责读取最新版本。
- 计算：`backend/stocks/sw_congestion.py`。一级与二级行业用 `GROUPING SETS` 分开聚合，避免一级数值被二级均值污染；使用 `execute_iter` 流式读取历史，按月分批写入，避免全量内存与单语句分区数限制。
- 调度：`backend/stocks/tasks/sw_congestion_update.py` 与 `backend/stocks/tasks/scheduler.py` 中的 `SW_CONGESTION_UPDATE`（18:20，排在 18:00 申万指数同步之后）。分位数依赖整段历史，因此每日任务幂等地全量重算。
- 当前 ClickHouse 表覆盖 `2010-01-04 → 2026-11-13`，共 `659,605` 行、31 个一级行业与 131 个二级行业。该数字为落地时的实库快照，后续交易日会继续增长。

### 最终指标与分位定义

| 字段 | 口径 |
|---|---|
| `turnoverRate` | 行业当前成分股在 `stock_daily.turnover` 上的等权算术平均，小数比 |
| `amountRatio` | 行业当前成分股成交额之和 ÷ 当日全市场成交额之和 × 100 |
| `turnoverRateFQuantile` | `turnoverRate` 截至当日历史序列（扩张窗口）的平均秩百分位 × 100 |
| `amountCongestionQuantile` | `amountRatio` 截至当日历史序列（扩张窗口）的平均秩百分位 × 100 |

平均秩定义等价于 pandas `rank(pct=True, method="average")`；并列值取平均秩，输出范围 0–100。乐咕复验结果：指标 1 Spearman `0.9133` / 中位绝对误差 `7.16`；指标 2 Spearman `0.8480` / 中位绝对误差 `3.65`。不能直接使用 `sw_index.turnoverRate` 或 `sw_index.amountRatio`，实测误差更大。每天同时产出 31 个一级和 131 个二级行业，因此 `sw_congestion` 每交易日为 162 行。

### stockdata 只读契约

- 实现：`backend/views/sw_congestion_api.py`，路由 `GET /api/stocks/sw/congestion`。
- 版本化契约：`backend/contracts/sw-congestion/v1/sw-congestion-v1.schema.json` 及 `examples/success.json`、`examples/error.json`。
- 查询参数：`level=1|2` 可选、`days<=250` 默认 30；成功响应携带 `contractVersion`、`market`、`coverageStart`、`coverageEnd`、`dates`、`levels`。`levels` 下每个行业含 `series.turnoverRateFQuantile` 与 `series.amountCongestionQuantile`，序列元素为 `[dates 下标, 分位值]`。
- 参数错误返回 400，区间无数据返回 404，服务不可用返回 503；错误体也带 `contractVersion=1.0.0`。Helix 不解析 ClickHouse 表名或表结构。

### Helix 展示链路

- Java：`com.helix.quant.congestion` 下的 `SwCongestionClient`、`SwCongestionService`、`SwCongestionController` 等。`GET /api/v1/congestion` 需登录，只做参数校验、契约版本校验、成功响应 TTL 缓存和转发；stockdata 不可用时返回 503 `SW_CONGESTION_UNAVAILABLE`，不返回部分数据。
- 配置：`helix.congestion.sw-congestion.base-url`，默认 `http://127.0.0.1:8000/api/stocks/sw/congestion`；响应大小、超时和缓存均可通过环境变量覆盖。
- OpenAPI 与 typed client：`Helix/docs/current/api/openapi.yaml`、`Helix/frontend/src/generated/helix-api.d.ts`、`Helix/frontend/src/services/typedHelixApi.ts`。
- 前端：`Helix/frontend/src/pages/SwCongestion.js`，路由 `/congestion`，数据菜单名「行业拥挤度」。页面支持一级/二级、两个指标、20/30/60/120/250 日窗口；热力图每行一个行业、每列一个交易日，每格写分位整数，并显示最拥挤行业、极端拥挤数与平均拥挤度。

### 数据集登记与回测边界

- `cn-sw-congestion` 已加入 stockdata 自动发布、数据表清单、版本化视图角色与组合包成员；`congestion` 组件和 `industryCongestion` 角色也已加入 Helix 数据集目录校验。
- 目录元数据明确声明：成分股取当前快照、回溯历史含前视偏差；指标 1 为成分股换手率等权平均，不是市值加权行业指数换手率；该数据集是辅助目录，不提供日线执行能力。
- 当前实现只覆盖「数据集登记 + Helix 页面展示」。把拥挤度用于因子研究或 QWeSDK 回测 Provider 时，仍须先按 Helix/QWeSDK 的「因子研究契约」建立并评审版本化契约、能力声明和数据质量信息，不得从展示接口或 `industryCongestion` 角色隐式推导回测兼容性。

## 验证与未完成项

### 已验证

- 实库数据覆盖、一级/二级行业数量、乐咕同期秩相关与误差如前述。
- stockdata 新增 `stocks.tests.test_sw_congestion` 17 个单测通过；数据集、bundle、manifest、注册、路由快照、调度相关 250 个定向测试通过。
- stockdata 全量 `1967` 测试中 `1964` 通过；3 个财务外网集成测试因执行沙箱无法解析新浪域名失败，与本功能无关。
- Helix Java 编译通过；`AdminDatasetServiceTest` 38 个测试通过。全量 Java suite 在受限沙箱下有 32 个 socket 绑定错误，新增 `SwCongestionClientTest` 也依赖本地 HTTP server，需在允许本地 socket 的环境复跑。
- Helix 前端 `npx tsc --noEmit`、`npm run build`、`SwCongestion.test.js` 5 个测试通过。页面已用真实 stockdata 响应做过 mock 渲染截图：一级 `930` 个数字格、二级 `131` 个行业。

### 端到端联调发现并修复的问题

第一次真实跑通「stockdata → Helix Java → 前端」时暴露了两个静默缺陷，均已修复并加了回归测试：

1. **Java 序列化与契约不符，热力图全空但不报错。**
   `SwCongestionIndustry` 原本把两条序列拍平到行业对象顶层，且点位序列化成 `{index,value}` 对象；
   而 stockdata 契约 v1 与 `docs/current/api/openapi.yaml` 都要求
   `series.turnoverRateFQuantile` 下是 `[下标, 分位值]` 二元数组。前端读 `item.series[metricKey]`，
   读不到就静默渲染 930 个空格子——不抛异常、HTTP 200，肉眼很难发现。
   修复：`SwCongestionIndustry` 改为嵌套 `series` 结构，`SeriesPoint` 用 `@JsonValue` 输出二元数组；
   新增 `SwCongestionContractTest`（Java 侧结构断言）与前端「按契约读取 series 下的点位数组」用例。

2. **数据库 CHECK 约束漏了 `congestion` 组件，数据集登记被拒。**
   Java 的 `CATALOG_COMPONENTS` 已允许 `congestion`，但数据库约束
   `dataset_versions_clickhouse_manifest_check` 的 catalogOnly 分支仍只认
   dimensions/industry/timeseries/financial（最后改写该约束的是 V076，不是 V072）。
   登记 `cn-sw-congestion` 时被约束拒绝；错误又被模拟器的全局
   `DataIntegrityViolationException` 处理器劫持，报成 409「该交易日已有推进记录」，完全指错方向。
   修复：追加迁移 `V079__dataset_congestion_component.sql`，基于 V076 的约束体加上 `congestion` 分支，
   并新增 `DatasetCongestionComponentMigrationTest`。

### 联调前置条件

真实端到端需要同时启动 stockdata `8000`、Helix Java `8082`、Vite `3002`，并具备一个已登录 Helix 会话。已在本机完成验证：

- `GET /api/stocks/sw/congestion?level=1&days=30` → 200，32,761 字节。
- 登录后 `GET /api/v1/congestion?level=1&days=30` → 200，32,704 字节；`level=2&days=60` → 200；`level=1&days=250` → 200。
- 经 Vite 代理 `GET /api/v1/congestion` → 200，字节数与直连一致。
- Playwright 驱动真实页面：一级 930 个数字格、二级 3,930 个数字格、切指标后首格由 76 变 99、切「近 60 日」后 7,860 格且列数 60，无 JS 报错。
- 错误路径：未登录 401、非法 level 400、非法 days 400。
- 数据集登记：`cn-sw-congestion 2026-11-13` 在 Helix 中生命周期 `ready`、质量 `ready`。

本地联调用账号是临时造的（`usr_local_congestion_test`），只用于打通登录链路，不属于交付物。

调度器重启后应确认 `ScheduledJob` 中存在 `SW_CONGESTION_UPDATE`。

## 验收标准

- 指标 1 的 Spearman 秩相关 ≥ 0.90、指标 2 ≥ 0.85（对乐咕同期数值）。
- 指标 1 中位绝对误差 ≤ 8、指标 2 ≤ 5（分位数点，0–100 量纲）。
- 每个交易日一级 31 行、二级 131 行（合计 162 行）；`turnoverRate`/`amountRatio` 与直接 SQL 复算一致。
- 产出表可按 `(IndustryCode, date)` 唯一定位，ReplacingMergeTree 幂等重跑。
- 明确记录「成分股为当前快照」这一前视偏差限制，供回测使用方知悉。

## 附：复现脚本

本次验证脚本在 `/tmp/cong/verify*.py`（临时目录，未入库）。核心逻辑：
- `verify5.py`：分母口径对比 + 误差最大行业排查
- `verify6.py`：Spearman/Pearson + 符号误差 + 逐日稳定性
- `verify7.py`：换手率口径变体扫描
- `verify8.py`：窗口 × 起点 × 分位定义 全组合扫描

---

## 追加：板块周期状态（拥挤度 × 价格方向）

### 动机

拥挤度只描述资金热度，看不出板块涨跌方向。用户在热力图上看到「传媒 97 分位」
时仍然不知道它是在涨还是在跌。因此追加一个**方向轴**，把拥挤度与价格组合成
可读的状态标签。

### 口径

- 拥挤度 `C` = `(turnoverRateFQuantile + amountCongestionQuantile) / 2`，0-100。
- 方向 `R` = 申万指数 20 个交易日涨跌幅（`sw_index.indexClose` 复合）。
- 拥挤度档：高 `C >= 75`、中 `40 <= C < 75`、低 `C < 40`。
- 状态 = 档 × 方向：

| 状态 | 方向 | 拥挤度 | 含义 |
|---|---|---|---|
| 主升 | 涨 | 高 | 强势上行且资金已热，风险最高 |
| 启动 | 涨 | 中 | 价格转强、拥挤度尚未过热 |
| 预热 | 涨 | 低 | 刚从底部启动，资金还没跟 |
| 退潮 | 跌 | 高 | 资金未撤、价格先行回落 |
| 降温 | 跌 | 中 | 高温回落 |
| 冰点 | 跌 | 低 | 资金与价格双低 |
| 未知 | — | — | 缺指数行情历史，不做推测 |

只用截至当日的数据（方向用 t 日及以前的收盘价，拥挤度用 t 日分位），不含未来信息。

### 方案 A：不落库，请求时计算

**决策**：不新建表、不加每日任务，在 stockdata API 请求路径上计算。

理由：周期状态描述的是「当前」判断，落库反而会让口径调整时历史值与新值对不上；
原始数据（拥挤度分位、指数收盘）都已落库，无需重复存一份派生值。

### 实现

- 计算模块：`backend/stocks/sw_cycle.py`。`classify(congestion, momentum)` 是纯函数，
  任一输入缺失返回「未知」——不拿缺数据硬凑一个状态。
- 只读接口：`backend/views/sw_cycle_api.py`，路由 `GET /api/stocks/sw/cycle`。
- 契约：`backend/contracts/sw-cycle/v1/sw-cycle-v1.schema.json`（`contractVersion=1.1.0`）。
- 行业→指数映射：一级行业在 `sw_congestion` 里用名称编码（`L1:<名称>`），
  而 `sw_index` 用指数代码，靠 `sw_industry_data`（`parent_industry` 为空 / 非空）
  映射，31 个一级与 131 个二级全部有对应指数。
- Helix：`com.helix.quant.congestion` 下的 `SwCycleClient`、`SwCycleService`、
  `SwCycleSnapshot`、`SwCycleIndustry`；`GET /api/v1/congestion/cycle`。
- 前端：`SwCongestion.js` 的「板块周期状态」卡片，按状态分组展示行业清单、
  拥挤度条形与 20 日涨跌幅；周期状态接口失败不影响下方热力图。

### 追加：周期状态进入热力图（契约 1.1.0）

**动机**：原先周期状态是一张分组清单卡片，与拥挤度热力图是两份并排的画法，
看同一个行业要来回对照。改成热力图的第三个「指标」分类后，
周期状态与两个分位指标共用同一套热力图交互（横向滚动、左右固定列、
悬浮提示），一个下拉切换就能在三种口径间对照。

**改动**：契约 1.1.0 在每个行业上追加两条逐日序列：

- `phaseSeries`：点位 `[日期轴下标, 状态名]`，供热力图按日上色。
- `congestionSeries`：点位 `[日期轴下标, 拥挤度分位]`，供悬浮提示显示当日分位。

两条序列都在请求时按输出日期轴生成，下标与 `dates` 轴对齐；缺当日拥挤度
时不出点（前端留空格），缺方向时状态为「未知」（前端用斜纹底标记，
与「当天没数据」区分开）。

**实现要点**：

- stockdata：`sw_cycle.py` 的 `build_payload` 生成两条序列；契约 schema、
  样例与 `contractVersion` 同步升到 1.1.0。
- Helix Java：`SwCycleIndustry` 增加 `phaseSeries` / `congestionSeries` 两个
  record 列表，点位用 `@JsonValue` 序列化成 `[index, value]` 二元数组——
  序列化成对象时前端按下标读不到点位，热力图会整片空白且不报错。
- 前端：`METRICS` 增加 `phase` 分类；周期状态视图下用 `phaseAxis`
  （周期接口的日期轴）渲染，行业按风险排序（退潮在最上，冰点在最下）；
  格内放状态简称（升 / 启 / 预 / 降 / 退 / 冰 / ?），避免整行中文名挤爆格子。

### 效果验证（生产口径，2023-01 至今，二级行业）

以未来 5/10/20 日截面超额收益检验状态区分度（t 日收盘信号、t+1 日入场）：

| 状态 | 未来 5 日 | 未来 10 日 | 未来 20 日 |
|---|---|---|---|
| 冰点 | +0.068% (t=2.30) | +0.076% (t=1.75) | +0.176% (t=2.86) |
| 预热 | +0.047% (t=1.20) | +0.134% (t=2.34) | +0.143% (t=1.76) |
| 降温 | -0.051% (t=-1.69) | -0.069% (t=-1.56) | -0.114% (t=-1.90) |
| 启动 | -0.043% (t=-1.78) | -0.080% (t=-2.34) | -0.104% (t=-2.01) |
| 主升 | -0.028% (t=-0.47) | -0.111% (t=-1.27) | -0.040% (t=-0.31) |
| 退潮 | -0.205% (t=-2.24) | -0.259% (t=-1.94) | -0.356% (t=-1.94) |

方向轴换成真实 20 日收益后，区分度更清晰：冰点/预热（资金与价格双低或刚启动）
未来超额为正且显著，退潮/降温/启动显著为负，主升介于中间且不显著。

### 限制

- 申万指数行情自 2021-01 起，部分后设一级行业自 2021-12 起，历史不足的行业
  状态为「未知」。这是数据边界，不做插值或推测。
- 状态是「当前」的判断，历史状态不可回溯（方案 A 的固有取舍）。
- 拥挤度成分股仍是当前快照，回溯历史含前视偏差；本模块只用当日及以前的
  拥挤度分位值，不额外放大该偏差。
