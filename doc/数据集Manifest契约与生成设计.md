# 数据集 Manifest 契约与生成设计

状态：设计稿（待与 Helix 对齐）
日期：2026-10-04
范围：stockdata 侧如何生成、发布 Manifest 并交付给 Helix 登记

## 1. 背景

Helix 的 `docs/current/stockdata数据契约.md` 规定：stockdata 负责采集、清洗、
质量检查、**生成 manifest 和发布数据集版本**；Helix 只登记 `datasetId + version
+ manifestHash`，不生产数据也不修改基表。

目标链路：

```text
stockdata 采集 -> ClickHouse 基表 -> 稳定视图 -> dataset manifest
              -> Helix 管理员登记并发布 -> QWeSDK Worker 按 RunSpec 读取
```

当前 stockdata 侧**尚未实现任何 Manifest 生成能力**（全仓检索 `manifest` 无结果），
而 Helix 侧的登记接口、校验逻辑与数据库约束均已就绪。本设计补齐 stockdata 这一环。

## 2. 权威规范来源

**重要**：Helix 的契约文档与实现存在偏差，**以 Java 实现为准**。三处不一致：

| 项 | 契约文档 | Java 实现 | 采用 |
|---|---|---|---|
| 数据源标识 | 未提及 | 必须有 `sourceType: "clickhouse"` | 实现 |
| 版本字段名 | `version` | `releaseVersion` | 实现 |
| 登记时校验 | 描述为「覆盖视图名、DDL hash、行数…」 | 仅校验 `sourceType`/`datasetId`/`releaseVersion`/`coverage`/`components.daily.*`/hash 一致 | 实现 |

权威文件：

- `Helix/backend/src/main/java/com/helix/quant/admin/ManifestHashing.java` — hash 算法
- `Helix/backend/src/main/java/com/helix/quant/admin/AdminDatasetService.java`
  的 `validateClickHouseManifest()` — 登记校验
- `Helix/backend/src/main/resources/db/migration/V048__clickhouse_only_dataset_contract.sql`
  — 数据库层约束

> 建议同步向 Helix 提出：把上述三项补进 `stockdata数据契约.md`，避免后续按文档实现
> 却被校验拒绝。若 stockdata 先按文档写 `version` 字段，登记会因缺少 `releaseVersion`
> 而失败。

## 3. Manifest 字段定义

### 3.1 必需字段（Java 会校验）

```json
{
  "sourceType": "clickhouse",
  "datasetId": "cn-stock-daily",
  "releaseVersion": "2026-08-11",
  "coverage": { "start": "2010-01-01", "end": "2026-08-11" },
  "components": {
    "daily": {
      "database": "default",
      "tables": {
        "none": "stock_daily",
        "qfq":  "stock_daily_qfq_v",
        "hfq":  "stock_daily_hfq_v"
      }
    }
  }
}
```

约束：

- `sourceType` 必须精确等于 `clickhouse`（区分大小写）。
- `datasetId`、`releaseVersion` 必须与 Helix 登记请求中的 `id`、`version` 一致；
  Java 侧对这两个字段是「若存在则必须相等」（`requireMatches` 允许缺省），但
  **stockdata 必须始终写入**，否则 Manifest 无法自证身份。
- `coverage.start` / `coverage.end` 必须与登记请求的 `coverageStart` / `coverageEnd`
  完全一致，格式 `YYYY-MM-DD`。
- `components.daily.database` 必须为 `default`（缺省时 Java 也按 `default` 处理，
  但应显式写入）。
- `components.daily.tables` 必须同时含 `none` / `qfq` / `hfq` 三个键，每个值须匹配
  `^[A-Za-z_][A-Za-z0-9_]{0,127}$`。
- **不声明 `columns`**。日线字段投影由 QWe 执行协议固定为
  `code/date/open/high/low/close/volume`，字段白名单不允许由 Manifest 控制，
  否则等于让数据侧决定 Worker 查询哪些列。

### 3.2 信息字段（Java 不校验，但 Helix 会存储与展示）

这些字段不参与 Java 的登记校验，但会被写入 `dataset_versions` 并展示给管理员，
因此仍应生成：

```json
{
  "schemaVersion": "v1",
  "market": "CN_A_SHARE",
  "frequency": "1d",
  "timeZone": "Asia/Shanghai",
  "adjustmentModes": ["none", "qfq", "hfq"],
  "latestCompleteTradingDate": "2026-08-11",
  "commonBacktestEnd": "2026-08-11",
  "rowCounts": { "stock_daily": 18413186, "stock_daily_qfq_v": 18413186 },
  "generatedAt": "2026-08-11T22:00:00+08:00",
  "qualityStatus": "passed",
  "pointInTime": { "financials": false, "indexConstituents": false }
}
```

### 3.3 qualityStatus 的取值

Helix 的 `JdbcAdminDatasetRepository.normalizeQualityStatus()` 接受四种输入并映射为
数据库的三种存储值（`dataset_versions.quality_status` 的 CHECK 只允许后三者）：

| 传入值 | 存储值 |
|---|---|
| `passed` | `ready` |
| `passed_with_warnings` | `warning` |
| `blocked` | `blocked` |
| `ready` / `warning` | 同义，等价于前两者 |

**`failed` 不在接受列表**，传入会抛 `AdminDatasetValidationException`。
因此质量模块内部可以用 `failed` 判定，但交付给 Helix 时必须映射为 `blocked`。

注意区分两套同名概念：数据集登记的 `qualityStatus`（上表）与回测结果 API 的
`qualityStatus`（`passed` / `passed_with_warnings` / `blocked` / `unavailable`，
见前端 typed client）。契约文档第 82 行描述的是**回测**那套，不要套用到数据集登记上。

## 4. manifestHash 计算规则

必须与 `ManifestHashing.java` 逐字节一致，否则 Helix 登记会被拒绝
（报错「manifest hash 与 Manifest JSON 不一致」）。

算法：

1. 复制 Manifest，**移除顶层的 `manifestHash` 字段**（只移除顶层，嵌套同名字段保留）。
2. 递归按 key 字典序排序（Jackson `SORT_PROPERTIES_ALPHABETICALLY` +
   `ORDER_MAP_ENTRIES_BY_KEYS`）。
3. 序列化为 **无空白分隔符** 的 JSON（`,` 和 `:` 后不加空格）。
4. UTF-8 编码后取 SHA-256。
5. 格式化为 `sha256:{64 位小写十六进制}`。

Python 参考实现：

```python
import hashlib, json

def manifest_sha256(manifest: dict) -> str:
    payload = {k: v for k, v in manifest.items() if k != "manifestHash"}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                           ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"sha256:{digest}"
```

### 4.1 跨语言互通的三个坑

**（1）浮点数格式化不同。** Java 的 `Double.toString` 对绝对值 ≥ 1e7 使用科学计数法，
Python 的 `json.dumps` 不使用：

| 值 | Java | Python |
|---|---|---|
| 18413186.0 | `1.8413186E7` | `18413186.0` |
| 10000000.0 | `1.0E7` | `10000000.0` |

→ **所有数值字段必须用整数或字符串，禁止用浮点。** 行数、交易日数用 int；
比率类若必须出现，用字符串。

**（2）`ensure_ascii=False` 必须显式指定。** 默认 `True` 会把中文转成 `\uXXXX`，
而 Jackson 直接输出 UTF-8 原字符，两者字节不同。

**（3）不可重算性。** hash 覆盖除自身外的**全部**字段，包括 `generatedAt` 这类
时间戳。因此同一份数据重新生成 Manifest 会得到不同 hash——这是预期行为
（每次发布都是新版本），但意味着**不能事后「重算」已有 Manifest 的 hash**，
必须保留原始 JSON 原文。

### 4.2 建议：hash 一致性自检

生成器应内置一条测试：固定一份样例 Manifest，断言 Python 产出的 hash 等于
Java 侧 `ManifestHashing.sha256()` 的结果。Java 侧可加一个只读端点或测试夹具
输出期望值，供 Python 测试引用。这是唯一能防止两边悄悄漂移的手段。

## 5. 快照模式选择

Helix 支持两种 `storageMode`：

| 模式 | 语义 | 可复现性 |
|---|---|---|
| `immutable_table` | 指向带版本号的不可变表 | 承诺重跑得到相同数据 |
| `current_view` | 指向滚动视图，需记录读取时点 | **不承诺**可复现 |

**当前 stockdata 只有滚动对象**：`stock_daily` 是 `ReplacingMergeTree` 基表，
`stock_daily_qfq_v` / `stock_daily_hfq_v` 是随基表实时变化的视图。因此第一版
只能发 `current_view`：

```json
"components": {"daily": {"database": "default", "tables": {
  "none": "stock_daily", "qfq": "stock_daily_qfq_v", "hfq": "stock_daily_hfq_v"}}}
```

并需在 Manifest 中显式声明读取时点（`generatedAt`）与
`latestCompleteTradingDate`，让 Helix 知道这一版对应哪个时间点的数据。

**分期建议**：先跑通 `current_view`，让链路可用；再评估 `immutable_table`——
即每次发布把数据快照成带版本号的表（如 `stock_daily__20260811`）。后者才真正
满足回测可复现，但需要额外的存储与快照流程。**不要在未实现快照的情况下宣称
`immutable_table`**，那会让 Helix 误以为数据可复现。

## 6. 版本切分方式

- 版本号建议用 `YYYY-MM-DD`（当前完整数据日），与 `coverage.end` 一致，便于人读。
- **版本发布后不可修改**。数据修复必须新建版本（如 `2026-08-12`），Helix 新增登记
  记录，历史 RunSpec 不回写。
- `coverage.end` 表示当前版本的最新完整数据日，不代表以后不能有新数据。
- `latestCompleteTradingDate` 不得晚于 `coverage.end`；`commonBacktestEnd` 同理
  （Java 会校验）。`commonBacktestEnd` 是各回测必需组件共同可用的最晚日期，
  回测日期不得超过它。
- `storageMode != current_view` 时，`latestCompleteTradingDate` 缺省会被 Java
  置为 `coverage.end`。

## 7. 生成流程

建议落在 `stockdata/backend/stocks/` 下新增模块，与交易日历的实现风格一致
（`trading_calendar.py` 已有「生成 -> 校验 -> 发布快照」的成熟模式，可复用其结构）：

```text
stocks/dataset_manifest.py      Manifest 构建、hash 计算、DDL hash
stocks/tasks/dataset_manifest.py  django-q 任务入口（发布新版本）
stocks/management/commands/publish_dataset.py  手工发布命令
views/dataset_manifest_views.py 只读接口：列出已发布版本、查看某版本 manifest
```

生成步骤：

1. **确认数据就绪**：`stock_daily` 的最新完整交易日、各表行数。
2. **计算 DDL hash**：对 `none/qfq/hfq` 三张表的 `SHOW CREATE TABLE`/`SHOW CREATE VIEW`
   规范化后取摘要。视图定义变化必须产生新 DDL hash（契约文档要求）。
3. **构建 Manifest**：填入 §3 的字段，`coverage.end` = 最新完整交易日。
4. **质量检查**：行数非零、字段齐备、无未来数据泄漏、复权因子覆盖完整。
   结果写入 `qualityStatus`，并生成质量报告供 `qualityReportRef` 引用。
5. **计算 manifestHash**（§4）。
6. **落盘**：`datasets/{datasetId}/releases/{version}/manifest.json`
   （契约文档推荐的路径）。
7. **发布版本**：记录到 stockdata 侧的版本表，标记为已发布、不可变。

### 7.1 与 Helix 的交接

stockdata 发布后，管理员在 Helix 登记 `datasetId + version + manifestHash` 及元数据。
**登记不等于发布**：Helix 管理员还需把生命周期从 `registered` 推进到 `ready`，
才能用于新回测。

因此建议 stockdata 侧提供一个只读查询接口或导出命令，输出 Helix 登记所需的
完整字段（含 manifest JSON 原文），减少管理员手工抄录出错。

## 8. 生命周期

Helix 侧状态：`registered` → `ready` / `blocked` / `withdrawn`。

stockdata 侧需要配合的语义：

- 数据质量不达标时，应在发布前拦截，而不是发布后让 Helix 去 `blocked`。
- 发现已发布版本有严重问题时，stockdata 应发**新版本**，并通知 Helix 把旧版本
  置为 `withdrawn`。stockdata 不直接改 Helix 状态。
- `blocked` 用于「已知有问题但需保留可查」的版本。

## 9. 待确认事项

### 9.1 已从 Helix 代码确认（无需外部答复）

原先列为「待确认」的五项中，四项可直接从 Helix 源码得出结论：

**1. DDL hash 放哪个字段 —— Helix 无此概念，不存在「正确位置」。**

契约文档第 47 行要求「`manifestHash` 必须覆盖……DDL hash」，但检索 Helix 全部
Java 源码，**没有任何 `ddlHash` / `componentsDdlHash` 字段**，既不校验也不存储。
即这是契约文档单方面的要求，实现侧从未承接。

当前做法：stockdata 把 `componentsDdlHash` 写入 Manifest，因而被 `manifestHash`
覆盖——满足文档「hash 必须覆盖 DDL hash」的字面要求，且因 Java 不校验额外字段
而不会被拒绝。**无需等待确认**，但需知悉 Helix 不会据此做任何判断。

**2. 数据集粒度 —— 支持多组件。**

`DatasetAdminRequest.componentCoverage` 是无结构校验的 `Map<String, Object>`；
前端 typed client 定义为 `{[key: string]: unknown}`，页面未硬编码 `daily`。
故 `components` 可扩展为多组件（如 `daily` + `financial` + `index`）。

但 Java 的 `validateClickHouseManifest()` **只校验 `components.daily`**，其它组件
即使声明也不会被校验。当前先按单 `daily` 组件实现；将来加组件时，新组件不会被
Helix 校验，需自行保证正确性。

**3. `current_view` 的读取时点 —— 无独立字段，用 generatedAt 表达。**

Helix 对 `current_view` 的强制要求只有两项：`latestCompleteTradingDate` 与
`commonBacktestEnd` 非空（见 `AdminDatasetService` 第 64-67 行）。没有
`readAt` / `asOf` 之类的时点字段。Manifest 的 `generatedAt` 即发布时点，可满足
「记录读取时点」的意图。

已验证：构建器产出的 Manifest 在 `current_view` 模式下两项均非空。

**4. `qualityReportRef` 指向何处 —— 任意字符串，Helix 只存不读。**

`JdbcAdminDatasetRepository` 将其写入 `quality_report_ref` 列并原样读出，
不解析、不访问。故载体形式不受约束。当前 stockdata 无对象存储，**留空不填**
（填占位值反而误导），待有载体后再补。

### 9.2 仍需确认

**5. 契约文档是否补入 `sourceType` / `releaseVersion`。**

这两项是 Java 实现要求、文档未记载的字段（详见 §2 表格）。stockdata 已按实现
写入，功能不受影响。仅建议同步文档，避免后来者照文档实现被拒。属文档维护事项，
不阻塞开发。

### 9.3 结论

原五项中四项已闭环，**Manifest 生成链路无阻塞项**。第 5 项为文档维护建议。


## 10. 实施顺序建议

1. 与 Helix 对齐 §9 的五个问题，并同步修正契约文档偏差。
2. 实现 `manifest_sha256()` 与跨语言一致性测试（§4.2）——**先做这个**，
   它是整条链路的地基，出错最难排查。
3. 实现 Manifest 构建与 DDL hash（§7 步骤 1-5）。
4. 实现发布流程与落盘（§7 步骤 6-7）。
5. 提供 Helix 登记所需的导出能力（§7.1）。
6. 端到端联调：stockdata 发布 → Helix 登记 → 管理员置 `ready` → 创建回测。

第 2 步之前不要动后续实现：hash 算法若与 Java 不一致，后面全部返工。
