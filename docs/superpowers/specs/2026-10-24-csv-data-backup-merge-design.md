# CSV 行情数据备份、合并与 ClickHouse 装载设计

## 1. 文档信息

| 项目 | 内容 |
|---|---|
| 状态 | 待审核设计 |
| 日期 | 2026-10-24 |
| 适用项目 | `/Users/nan/git/stockdata` |
| 设计范围 | ClickHouse 行情数据导出、本地 CSV 合并、校验、重新装载、任务状态和页面交互 |
| 不包含 | 不改变 AKShare 数据源参数，不在本设计中重做股票分析、数据巡检和数据集发布 |

## 2. 背景与问题

当前系统已经有三块相关能力：

1. `backend/stocks/backup.py` 可以备份 SQLite 应用元数据和 ClickHouse 表结构，但不备份行情数据本身。
2. `backend/views/restore_backup.py` 可以把本地 CSV 合并成临时 `all.csv`，再通过 `backend/views/restore_import.py` 导入 ClickHouse。
3. 数据更新任务可以把股票、ETF、指数等数据写入正式 CSV 目录或待装载目录，再由任务队列统一执行。

现有链路存在以下边界：

- 当前合并主要是“正式目录 + 追加目录”，还没有把 ClickHouse 导出的同一股票文件纳入统一合并。
- 现有按日期合并逻辑只能覆盖部分数据集，财务、指数成分和其他非日线数据需要各自的业务键。
- 直接把合并后的全量 CSV `INSERT` 到原 ClickHouse 表，会留下物理重复版本；不过当前 `ReplacingMergeTree` 表的逻辑读取使用 `FINAL` 或 `argMax`，对常规增量写入来说，重复版本不会改变逻辑结果。影子表交换的主要价值是物理清理和精确恢复，不是所有增量装载的必要条件。
- `_merge_jobs` 和 `_load_queue` 主要保存在进程内，服务重启后无法完整恢复装载任务和每个文件的进度。
- `all.csv` 适合做临时装载载体，不适合作为正式数据源，也不应放进正式数据目录参与下一次合并。

本设计的核心结论是：

> ClickHouse 导出文件、本地正式文件、本地待装载文件，按照“一个股票/ETF/指数文件一个合并单元”逐文件合并；文件内部依据数据集业务主键去重；常规更新使用差异行增量装载，手动备份恢复和物理整理使用影子表替换。

## 3. 目标与非目标

### 3.1 目标

- 从 ClickHouse 导出可恢复的行情数据 CSV。
- 保持当前“一个股票、一个 ETF 或一个指数一个文件”的目录组织方式。
- 同时合并 ClickHouse 导出、本地正式 CSV、本地待装载 CSV。
- 对不同数据集使用明确且可测试的业务主键。
- 相同主键数据冲突时有固定优先级，并记录冲突，不静默丢数据。
- 任何阶段失败都不损坏原正式 CSV 和正式 ClickHouse 表。
- 自动更新与手动全量恢复使用不同装载模式，避免每次队列完成都进行全表重灌。
- 支持大数据量流式处理，避免把整个数据集读进内存。
- 任务状态持久化，服务重启后可以查询、恢复或重试。
- 数据更新页、任务队列页和数据备份页能看到同一条链路的真实状态。

### 3.2 非目标

- 不把所有行情数据改成一个长期保存的 `all.csv`。
- 不用 CSV 合并流程替代增量更新任务。增量更新仍然负责生成下载任务，任务队列仍然负责调用数据源并写入 CSV。
- 不在本设计中改变 ClickHouse 表的业务字段、复权视图口径或 AKShare 接口参数。
- 不把股票基础信息、交易日历、SQLite 应用元数据强行改造成行情 CSV。它们沿用各自的同步或应用备份机制。

## 4. 术语与数据来源

### 4.1 三类输入

| 名称 | 含义 | 示例 |
|---|---|---|
| ClickHouse 导出 | 本次备份任务从 ClickHouse 当前表导出的已入库数据 | `backup_exports/<job_id>/source/clickhouse/stock_daily/000001.csv` |
| 本地正式 CSV | 已经归档到正式数据目录的数据文件 | `data/daily/000001.csv` |
| 本地待装载 CSV | 数据更新任务新下载、尚未完成装载的数据文件 | `data/daily_append/000001.csv` |

本地正式目录和待装载目录均只允许通过临时文件写入后原子改名，防止合并任务读取到半行或半个文件。

### 4.2 处理单元

处理单元是某个数据集下的一个文件键。对股票日线和 ETF 日线，它通常就是股票代码或 ETF 代码；对申万指数，它是 `IndustryCode`；对指数成分，它沿用当前按股票代码分文件的方式。

“一个文件一个处理单元”只决定任务如何拆分、如何重试，并不替代业务主键。每个文件仍必须按数据集合同中的唯一键去重。

## 5. 数据集目录与主键合同

### 5.1 可纳入 CSV 备份与合并的表

| 数据集 | ClickHouse 表 | 正式目录 | 待装载目录 | 文件单元 | 业务主键 |
|---|---|---|---|---|---|
| 股票日线 | `stock_daily` | `data/daily` | `data/daily_append` | `code.csv` | `code + date` |
| ETF 日线 | `etf_daily` | `data/etf_daily` | `data/etf_daily_append` | `code.csv` | `code + date` |
| 指数日线 | `index_daily` | `data/index_daily` | `data/index_daily_append` | `code.csv` | `code + date` |
| 股票复权因子 | `fq_factor` | `data/adjust_factors` | 同正式目录 | `code.csv` | `code + date` |
| ETF 复权因子 | `etf_fq_factor` | `data/etf_factors` | 同正式目录 | `code.csv` | `code + date` |
| 财务数据 | `stock_fin` | `data/financial_data` | 同正式目录 | `code.csv` | `code + date`，以当前表结构为准 |
| 指数成分 | `stock_index` | `data/index_components` | 同正式目录 | `code.csv` | `code + index_code` |
| 申万指数日线 | `sw_index` | `data/sw_index_download` | `data/sw_index_append` | `IndustryCode.csv` | `IndustryCode + date` |

### 5.2 不单独导出的对象

- `stock_daily_qfq_v`、`stock_daily_hfq_v`：由 `stock_daily` 和 `fq_factor` 计算，不导出独立 CSV。
- `etf_daily_v`、`etf_daily_qfq_v`、`etf_daily_hfq_v`：由 ETF 基表和 ETF 复权因子计算，不导出独立 CSV。
- 其他 ClickHouse 视图：恢复时先恢复基表，再按现有建表脚本重建视图。
- SQLite 应用数据库和 ClickHouse DDL：继续由 `stocks/backup.py` 备份，不混入行情 CSV 合并作业。

### 5.3 主键规则

1. 读入 CSV 后先按数据集合同映射字段名和日期格式。
2. 文件名中的代码必须与行内 `code` 或 `IndustryCode` 一致；不一致的文件校验失败。
3. 同一文件内同一业务主键只能保留一行。
4. 不允许用“整行文本是否相同”代替业务键去重。浮点格式、列顺序或字段空值变化都不能绕过主键去重。
5. 财务数据当前 ClickHouse 表没有独立的报表类型字段，因此设计按现有 `code + date` 合并。若未来表结构允许同一股票同一日期存在多种合法记录，必须先扩充表结构和数据合同，再修改主键，不允许在实现中偷偷改成整行去重。

## 6. 总体架构

```text
数据更新页
  └─ 生成增量/一次性下载任务
       └─ SQLite tasks 表
            └─ QueueUpdateTask 统一消费
                 └─ 下载并写入正式目录或待装载目录

数据备份与归档页
  └─ 创建 CSV 归档任务
       └─ 持久化 DataArchiveJob
            └─ 导出 ClickHouse 到临时目录
                 └─ 按文件键合并本地正式 CSV、待装载 CSV、CH 导出 CSV
                      └─ 生成 merged CSV + manifest
                           ├─ 差异模式：只导入变化行 → 校验逻辑结果
                           └─ 全量模式：导入影子表 → 校验影子表 → 原子替换正式表
                                └─ 原子替换正式 CSV
                                     └─ 清理待装载目录，保留审计结果
```

数据下载和数据归档是两个不同阶段：

- 增量更新、一次性更新都只生成下载任务；实际下载仍由任务队列执行。
- CSV 归档任务负责把已有数据整理成可恢复的一致快照，不直接调用 AKShare。
- 归档任务可以由页面或计划任务触发。队列跑空后的自动触发由配置开关控制，默认关闭，并且必须经过最小间隔和数据集级合并去抖。

## 7. 临时目录和正式目录

### 7.1 任务临时目录

每个任务使用独立目录：

```text
backend/data/backup_exports/<job_id>/
├── manifest.json
├── source/
│   ├── clickhouse/<dataset_id>/<file_key>.csv
│   └── local-snapshot.json
├── merged/<dataset_id>/<file_key>.csv
├── load/<dataset_id>.csv
├── rollback/<dataset_id>/<file_key>.csv
└── logs/<dataset_id>.jsonl
```

约定：

- `source/clickhouse` 是本次 ClickHouse 导出快照，不能直接作为正式数据目录。
- `merged` 是逐文件合并后的结果，所有校验均针对它执行。
- `load` 只存导入阶段需要的临时打包文件；可以是 `all.csv`，但任务成功后必须删除。
- `rollback` 只在正式文件替换阶段保存被替换的旧文件，任务成功后按保留策略清理。
- 任务失败时保留 `manifest.json`、失败文件和错误日志，支持页面查看和重试。

### 7.2 正式目录写入规则

- 合并阶段不直接修改 `data/daily`、`data/etf_daily` 等正式目录。
- 每个结果先写成 `<file>.csv.tmp`，关闭并校验后使用同目录原子改名。
- 正式文件替换必须记录旧文件路径、旧文件 SHA-256、新文件 SHA-256 和替换时间。
- 待装载目录只有在 ClickHouse 正式表替换成功后才清理。
- 任何失败都不能删除待装载文件；下一次重试必须仍然能找到这些文件。

## 8. 详细处理流程

### 8.1 创建任务和获取锁

1. 页面选择一个或多个数据集，也可以选择“全部可备份数据集”。
2. 服务创建持久化 `DataArchiveJob`，生成不可变 `job_id`。
3. 同一数据集同时只能存在一个 `exporting`、`merging`、`loading` 或 `committing` 任务。
4. 任务开始时获取数据集锁，保护正式目录替换和待装载目录快照；下载任务不需要等待归档任务结束。
5. 待装载目录在任务开始阶段复制到任务目录的 `source/local-pending/<dataset_id>/`。复制使用临时文件、大小和 SHA-256 二次确认；源文件在复制期间变化时只重试该文件。
6. 待装载目录完成快照后，下载任务可以继续写入原目录。当前任务只处理快照中的文件，后续新文件由下一次归档任务处理。

### 8.2 ClickHouse 导出

1. 根据数据集合同生成明确列清单，排除 `_version` 等内部列。
2. 使用流式 HTTP 查询导出，逻辑上等价于：

   ```sql
   SELECT <contract_columns>
   FROM default.<table> FINAL
   ORDER BY <file_key>, <business_key_without_file_key>
   FORMAT CSVWithNames
   ```

3. 不为每个代码建立一次数据库连接；按数据集流式读取结果，再按文件键拆分到多个 CSV。默认设置 `max_threads=1` 控制 `FINAL` 的读放大；数据量较大时按 ClickHouse 分区切片，但每个切片仍必须按同一逻辑键合并。
4. 使用 `FINAL` 获取 `ReplacingMergeTree` 的逻辑结果，避免把物理重复版本原样导出。
5. 每个导出文件记录行数、最小/最大日期、SHA-256、表名、列合同和导出时间。
6. 如果 ClickHouse 导出失败，任务直接进入 `export_failed`，不修改本地任何正式文件。
7. 如果某个数据集不能使用 `FINAL` 或表结构与合同不一致，任务必须在预检阶段失败，不能降级为不告知用户的普通 `SELECT`。

### 8.3 本地输入快照

正式目录不复制到任务目录，避免产生不必要的两倍磁盘占用。待装载目录会按 8.1 的规则复制，因为它是正在变化的输入。任务创建时扫描并记录：

- 正式目录和待装载目录的绝对安全路径。
- 正式文件的文件名、大小、mtime、SHA-256、行数和表头。
- 待装载快照文件的复制来源、大小、SHA-256、行数和表头。
- 扫描时的目录版本和扫描完成时间。

合并前再次检查正式文件 SHA-256。如果正式文件在任务期间被替换，归档任务进入 `source_changed`，放弃当前结果并重新开始扫描；待装载文件不再因为后续下载而触发整个任务重扫。

### 8.4 按文件合并

对每个数据集的每个文件键执行以下步骤：

1. 收集三个来源中存在的文件：ClickHouse 导出文件、本地正式文件、本地待装载快照文件。
2. 按统一列合同读取，支持 UTF-8 BOM；未知列记录警告并丢弃，缺失必需列直接失败。
3. 标准化代码、日期、数值字段和空值表示。
4. 计算业务主键。
5. 将同一业务主键的多行按照来源优先级选择一行。
6. 按业务键排序，输出到 `merged/<dataset_id>/<file_key>.csv`。
7. 输出文件关闭后重新读取表头和主键，确认没有重复键。
8. 写入文件级统计：输入行数、输出行数、新增行数、重复行数、冲突行数、来源行数和错误数。

### 8.5 冲突优先级

同一业务主键的内容比较使用标准化后的字段值，不比较原始 CSV 文本。`1.0` 与 `1.000`、BOM、列序差异在标准化后视为同一内容；冲突行 SHA-256 也基于标准化后的列序和字段值计算。内容不同才算冲突。默认优先级如下：

```text
本地待装载 CSV > ClickHouse 导出 CSV > 本地正式 CSV
```

理由：

- 待装载目录通常是最新下载但尚未入库的数据，不能因为备份时点较早而被覆盖。
- ClickHouse 是已确认入库的数据事实来源，优先于可能过期的本地正式文件。
- 本地正式文件仍保留所有只在本地存在的唯一行，不会因优先级较低而被删除。

每个冲突必须记录：业务主键、胜出来源、被覆盖来源、两行的 SHA-256。默认策略不允许静默覆盖。页面需要显示冲突数量，并允许下载冲突明细 CSV。

### 8.6 合并结果校验

数据集级校验必须全部通过后才能进入 ClickHouse 装载：

- 结果目录存在且文件数量与 manifest 一致。
- 所有文件表头与数据集合同一致。
- 所有必需列存在，列值能够按目标 ClickHouse 类型解析。
- 文件名代码与行内代码一致。
- 日期格式统一，日期不为空；日线数据不能出现超出任务允许范围的未来日期。
- 业务主键无重复。
- 记录每个文件和整个数据集的行数、日期范围和 SHA-256。
- 任何源文件变化、空文件、非法文件名、主键为空或字段转换失败均导致该数据集校验失败。

校验失败时保留任务目录，不替换正式 CSV，不清理待装载目录，也不触碰正式 ClickHouse 表。

### 8.7 ClickHouse 装载模式

任务必须明确选择以下模式之一：

#### 差异装载模式 `merge_load_delta`

1. 适用于数据更新后的常规装载、队列跑空后的收尾和小范围手动更新，默认模式。
2. 对每个 merged 文件读取 ClickHouse 当前逻辑行，比较标准化后的业务键和值。
3. 只生成“ClickHouse 中不存在或内容不同”的差异行，差异行通过现有流式 HTTP 导入器 `INSERT` 到正式表。
4. 由于目标表是 `ReplacingMergeTree`，导入后新版本的 `_version` 会覆盖相同业务键的逻辑读取结果。物理旧版本由 ClickHouse 后台合并或维护任务回收。
5. 导入完成后用 `FINAL` 或对应 `argMax` 查询校验差异行已经成为逻辑结果，再提交正式 CSV 和清理已处理的待装载快照。
6. 差异模式不负责清理 ClickHouse 中不属于 merged 并集的额外业务键；发现这类问题时必须转为全量模式或专项修复任务。

#### 全量装载模式 `merge_load_full`

1. 适用于用户手动备份恢复、ClickHouse 物理数据整理、表被污染后的精确恢复和首次建立本地 CSV 快照。
2. 为每个数据集创建临时表，例如 `stock_daily__archive_<job_id>`。
3. 临时表按 `SHOW CREATE TABLE` 原样复制正式表的字段、引擎、分区、排序键、TTL 和设置，不自行推断主键；`etf_daily` 当前没有 `PRIMARY KEY`，也必须以 DDL 原文为准。
4. 将全部 merged 文件装入临时表。为兼容当前导入器，可以把 merged 文件打包为临时 `load/<dataset_id>.csv`；该文件不进入正式数据目录。
5. 大表使用流式 HTTP 上传；按高基数分区的数据集继续使用分批导入，避免单个 INSERT 跨越过多分区。
6. 导入完成后执行影子表校验：
   - 行数等于 merged manifest 行数。
   - `count()`、最小日期、最大日期与 manifest 一致。
   - 按业务主键抽样查询，确认关键文件的首行、末行和冲突胜出行存在。
   - 对需要恢复的视图执行最小查询，确认基表列合同可用。
7. 影子表校验失败时删除影子表，保留任务目录和错误信息；正式表不变。

直接向正式表执行全量 CSV `INSERT` 不能作为 `merge_load_full` 的完成方式；它只能用于明确的差异装载场景。

### 8.8 正式提交与回滚

全量模式提交阶段采用可恢复的两阶段顺序：

1. 将待替换的正式 CSV 文件复制或硬链接到 `rollback`，记录旧文件校验值。
2. 原子替换正式 CSV 文件为 merged 文件。
3. 预检确认 `default` 数据库使用 Atomic 数据库引擎，然后使用 ClickHouse `EXCHANGE TABLES` 或等价的原子表名交换，把影子表替换为正式表名。普通视图按表名解析，交换后继续指向正式表名，不需要重建视图。
4. 重新检查正式表和正式 CSV 的 manifest 摘要。
5. 提交成功后清空已纳入本次任务的待装载文件，删除临时 `load` 文件，按保留策略清理 rollback。
6. 写入 `committed_at` 和最终统计。

差异模式在差异行导入成功、逻辑结果校验通过后再替换正式 CSV；差异导入失败时正式 CSV 和待装载快照保留不变。

如果全量模式第 2 步失败，恢复已经替换的文件并保持正式表不动。如果第 3 步失败，从 rollback 恢复正式 CSV，删除影子表，任务进入 `failed`。如果进程在第 2、3 步之间退出，服务启动时根据 manifest 的提交阶段执行恢复：

- 正式表仍是旧表、文件已替换：恢复旧文件。
- 正式表已交换、文件未全部替换：使用 rollback 补齐文件，不能删除新文件来源。
- 正式表未交换、文件已经部分替换：从 rollback 恢复所有已经替换的文件，删除影子表，任务回到 `failed` 并允许重试。
- 两者状态无法确认：进入 `needs_recovery`，页面禁止自动清理，并要求执行恢复检查。

只有 `completed` 状态允许删除待装载文件。`partial` 状态只允许清理已经独立提交成功的数据集。

## 9. 任务状态与持久化

### 9.1 状态机

```text
queued
  → exporting
  → merging
  → validating
  → loading_delta 或 loading_shadow
  → committing_files
  → committing_clickhouse
  → completed
```

可进入的异常状态：

- `source_changed`：本地源文件在任务期间发生变化。
- `validation_failed`：CSV 或 manifest 校验不通过。
- `export_failed`：ClickHouse 导出失败。
- `load_failed`：影子表导入失败。
- `needs_recovery`：提交中断，无法自动判断最终状态。
- `partial`：多数据集任务中部分数据集成功、部分失败。
- `cancelled`：尚未进入提交阶段时由用户取消。

进入 `committing_files` 后不接受普通取消请求，只允许继续提交或执行恢复。

### 9.2 持久化对象

新增归档任务模型 `DataArchiveJob`，不把详细进度塞进 `TaskRun.result`。建议字段：

| 字段 | 含义 |
|---|---|
| `job_id` | 全局唯一任务编号 |
| `kind` | `csv_backup_merge_load` |
| `dataset_ids` | JSON 数据集列表 |
| `status` | 当前状态 |
| `phase` | 当前阶段 |
| `manifest_path` | 任务 manifest 路径 |
| `total_files` / `completed_files` | 文件级进度 |
| `input_rows` / `merged_rows` / `loaded_rows` | 行数统计 |
| `duplicate_rows` / `conflict_rows` | 去重和冲突统计 |
| `error_message` | 用户可读错误摘要 |
| `created_at` / `started_at` / `ended_at` | 生命周期时间 |
| `retry_of` | 重试来源任务，可为空 |

文件级事实只写入任务目录中的 `files.jsonl` 和原子更新的 `manifest.json`，记录每个数据集、文件键的状态、行数、日期范围、校验值、错误和来源。`DataArchiveJob` 只负责列表、筛选、阶段和汇总状态，不新增每个文件一行的 SQLite 记录。

`manifest.json` 与 `files.jsonl` 是文件级进度的唯一事实来源。`DataArchiveJob` 的 `completed_files`、行数和冲突数只在阶段切换、每批文件完成或定时心跳时更新；实现必须按批次写入，单个任务的 SQLite 写入次数控制在 100 次以内，避免与 `tasks` 表形成写竞争。SQLite 开启 WAL 模式。

现有 `TaskRun` 可以继续记录“谁触发了归档任务”和调度执行日志，但不能再作为唯一状态来源。现有 `_merge_jobs`、`_load_queue` 可以作为短期内存调度结构，最终状态必须落库。

### 9.3 重启恢复

- 服务启动时扫描数据库中非终态归档任务。
- 如果任务目录和 manifest 完整，任务进入 `queued` 或从上一个安全阶段继续。
- 如果源文件 SHA-256 已变化，重新执行导出和合并，不复用旧 merged 文件。
- 超过配置时长未更新心跳的任务标记为 `failed` 或 `needs_recovery`，不自动删除临时目录。
- 页面可以查看失败原因、继续任务、从头重试或删除已确认无用的任务现场。
- 如果任务数据库记录已经不存在，但 `backup_exports/` 下仍有任务目录，启动扫描器将其标记为孤儿目录；默认只报告，不自动删除，超过保留期后才允许管理员清理。

## 10. 页面设计

### 10.1 页面定位

将当前“数据库备份”页面扩展为“数据备份与归档”，但不把行情 CSV 和 SQLite 配置备份混成一个任务。

页面分为两个相互独立的区域：

#### 应用配置备份

- SQLite 元数据备份。
- ClickHouse 表结构备份。
- 现有备份列表、下载和删除。
- 继续使用 `stockdata-backup-*.zip`。

#### 行情数据 CSV 备份与归档

- 数据集选择：股票日线、ETF 日线、指数日线、复权因子、财务、指数成分、申万指数。
- 操作范围：全部数据集、指定数据集、指定代码或指数。
- 操作按钮：`导出并合并`、`仅导出校验`、`重试失败文件`、`下载冲突明细`。
- 显示正式目录、待装载文件数量、ClickHouse 最新日期和最近一次归档状态。

### 10.2 任务详情

任务卡片显示：

- 当前阶段和百分比：导出、合并、校验、影子表装载、提交。
- 文件进度：`已完成文件 / 总文件`。
- 行数：输入、合并后、去重、冲突、最终装载。
- 日期范围：按数据集显示最早日期和最晚日期。
- 当前文件键和最近错误。
- 成功、部分成功、校验失败、装载失败、源文件变化、需要恢复等明确状态。

失败任务提供：

- 查看错误明细。
- 重新执行失败文件。
- 从头重试。
- 下载 manifest 和冲突明细。

页面不展示“已完成”而后台仍在清理的假状态。只有后端写入 `completed` 后，前端才显示“已入库并已清理待装载文件”。

### 10.3 与数据更新页的关系

数据更新页继续保留“增量更新”和“一次性更新”两个分组：

- 两组操作都只负责生成任务。
- 所有下载都由任务队列执行。
- 下载成功后写入指定正式目录或待装载目录。
- 队列跑空后的自动触发默认关闭；启用时只允许触发 `merge_load_delta`，并按数据集合并连续触发请求，使用可配置的最小间隔，避免下载、归档、下载循环阻塞。
- 数据备份与归档页可以手动触发同一套归档流程，不重复实现下载逻辑。

## 11. 接口设计

现有 `api/backup/*` 继续服务 SQLite/DDL 备份，不改变含义。行情 CSV 使用独立接口，避免前端把两种备份误认为同一种文件。

### 11.1 数据集和状态

```text
GET  /api/data-archives/datasets
GET  /api/data-archives/jobs
GET  /api/data-archives/jobs/<job_id>
GET  /api/data-archives/jobs/<job_id>/files
```

数据集接口返回：数据集 ID、展示名、正式目录、待装载目录、ClickHouse 表、业务主键、文件数量、行数、日期范围和当前锁状态。

### 11.2 创建与控制任务

```text
POST /api/data-archives/jobs
POST /api/data-archives/jobs/<job_id>/retry
POST /api/data-archives/jobs/<job_id>/cancel
POST /api/data-archives/jobs/<job_id>/recover
GET  /api/data-archives/jobs/<job_id>/conflicts.csv
GET  /api/data-archives/jobs/<job_id>/manifest
```

创建请求至少包含：

```json
{
  "dataset_ids": ["stock_daily", "etf_daily"],
  "scope": "all",
  "codes": [],
  "mode": "merge_load_delta",
  "conflict_policy": "pending_local_first"
}
```

后端返回 `202 Accepted` 和 `job_id`，前端通过轮询或现有任务状态机制读取持久化状态。请求本身不执行长时间导出、不等待 ClickHouse 装载结束。

### 11.3 幂等要求

- 同一数据集已有非终态任务时，创建请求返回已有任务，不重复导出。
- 同一 `job_id` 的重试不会覆盖原任务目录；新任务通过 `retry_of` 关联。
- 在同一输入快照、同一合同和同一优先级下，同一文件键重复执行应产生相同内容和 SHA-256；ClickHouse 导出随时间变化时不承诺跨快照相同。
- 任务成功后重复点击不会重新导入相同数据，除非用户明确选择“重新生成快照”。

## 12. 错误处理与运维策略

### 12.1 可重试错误

- ClickHouse 网络超时、连接失败。
- 单个 CSV 文件暂时被其他进程占用。
- HTTP 导入超时但未确认服务器结果。
- 服务进程在导出或合并阶段重启。

重试前先检查 manifest 和影子表是否存在，避免重复创建或重复提交。HTTP 导入结果不明确时，必须查询影子表行数和任务标识，不能凭 HTTP 200 判断成功。

### 12.2 不可自动重试错误

- 表字段与数据集合同不一致。
- 文件缺少业务键、代码与文件名不一致。
- 同一文件存在无法解析的日期或数值。
- 任务提交阶段状态不明。
- ClickHouse 不支持所需的表交换能力且没有维护窗口。
- 任务创建前磁盘可用空间不足以容纳临时 merged 文件、导入文件、影子表和 rollback 保留量。

这些情况进入人工处理或 `needs_recovery`，保留现场。

### 12.3 告警与权限

- `failed`、`validation_failed`、`load_failed`、`needs_recovery` 和磁盘预检失败调用现有 `stocks/notifications.py` 的 `send_alert`，告警内容包含 `job_id`、数据集、阶段和任务目录。
- 创建、取消、重试、恢复、删除任务现场和触发全量模式需要管理员权限；普通用户可以查看状态和下载结果。
- 接口在服务端执行权限校验，不能只依赖页面隐藏按钮。

### 12.4 清理策略

- 成功任务的临时目录保留 30 天，只保留 manifest、统计和日志；`load` 文件成功后立即删除。
- 失败和需要恢复的任务目录默认永久保留，直到用户确认删除。
- 旧的本地正式 CSV 不自动删除；备份替换产生的 rollback 文件至少保留到任务完成后的下一次成功归档。
- 清理前检查任务状态，禁止清理非终态任务目录。
- 清理器只扫描 `LOAD_SOURCES` 注册的数据目录和 `backup_exports/<job_id>` 任务目录；`data/quarantine/`、`data/sw_index_legacy_csv/` 和其他未注册目录一律忽略。

## 13. 与现有代码的关系

### 13.1 可以复用

- `backend/views/restore_rows.py` 的字段合同、字段投影和基础格式校验思路。
- `backend/views/restore_import.py` 的流式 HTTP CSV 上传、分批导入和 ClickHouse 响应解析。
- `backend/stocks/backup.py` 的应用备份文件命名、列表、下载、删除风格。
- `backend/stocks/tasks/base.py` 和现有任务队列的生成、执行、重试语义。
- 当前 `LOAD_SOURCES` 的数据集目录映射，但需要扩展为正式目录、待装载目录、ClickHouse 表、文件键和业务主键的单一合同。

### 13.2 必须统一或改造

- 把按日期的局部合并逻辑和新的按数据集主键合并逻辑统一到一个合并服务，避免两套去重口径。
- `_merge_stock_csvs_to_all` 不能继续承担业务去重，只能负责已校验 merged 文件的临时打包，或被目录流式装载器替换。
- `import_csv_to_database` 需要支持目标为影子表，并在导入完成后返回可核对的行数和目标表名。
- `_merge_jobs` 和 `_load_queue` 的最终状态迁移到持久化 `DataArchiveJob`；进程内结构只做调度缓存。
- `stocks/backup.py` 增加行情 CSV 备份入口时，必须与 SQLite/DDL zip 备份分开列示和管理。
- 数据集目录映射、字段合同、主键合同和页面展示应从同一份后端数据集注册表下发，避免前后端各写一份。

## 14. 测试设计

### 14.1 单元测试

- 正式文件、待装载文件、ClickHouse 文件三方合并。
- 文件不存在、空文件、BOM、列顺序不同、额外 `_version` 列。
- 日线相同日期覆盖、复权因子覆盖、指数成分复合键去重。
- 本地待装载优先级和冲突记录。
- 文件名代码与行内代码不一致。
- 日期、数值、空值和非法字段校验。
- 合并后主键唯一、排序稳定、SHA-256 稳定。
- 原子替换失败时旧文件仍可恢复。

### 14.2 ClickHouse 集成测试

- 从 `ReplacingMergeTree` 含重复版本的测试表导出，确认 `FINAL` 后只生成一行。
- 影子表导入后行数与 manifest 一致。
- 影子表校验失败不改变正式表。
- `EXCHANGE TABLES` 成功后正式表和视图仍可查询。
- 导入超时、连接断开、影子表创建失败时可以重试。
- 提交阶段进程退出后，启动恢复逻辑能恢复旧文件或标记 `needs_recovery`。

### 14.3 页面和任务测试

- 创建任务立即返回 `job_id`，长任务不阻塞 HTTP 请求。
- 服务重启后仍可查询任务、阶段、进度和错误。
- 多数据集任务正确显示 `completed` 或 `partial`。
- 失败文件可单独重试，成功文件不会重复处理。
- 数据更新页生成的任务仍由任务队列执行，归档页不直接调用 AKShare。
- 桌面和窄屏页面中，进度、冲突数量、错误文本和按钮不重叠、不溢出。

## 15. 实施顺序

1. 固化数据集注册表：目录、表名、字段合同、文件键、业务主键和视图依赖。
2. 实现纯 Python 的按文件合并器和 manifest 生成器，先覆盖现有目录，不接 ClickHouse。
3. 增加合并器、冲突策略、原子文件替换和回滚测试。
4. 实现 ClickHouse 流式导出和影子表装载，完成行数与日期校验。
5. 实现持久化 `DataArchiveJob`、重启恢复和任务锁。
6. 将现有恢复/装载入口迁移到统一服务，保留旧接口的兼容适配层。
7. 增加数据备份与归档 API 和页面任务详情。
8. 将数据更新队列跑空后的自动装载接入统一归档服务。
9. 在真实数据上先执行“仅导出校验”，再执行小范围代码归档，最后开放全部数据集。

## 16. 验收标准

满足以下条件才算完成：

- 对任意一个股票或 ETF，ClickHouse 导出文件、本地正式文件和本地待装载文件可以合并成一个无重复 CSV。
- 同一业务主键冲突时，系统按固定优先级选择并保存冲突明细。
- 合并失败不会覆盖正式 CSV，不会删除待装载 CSV。
- ClickHouse 正式表中不存在因为本次全量导入产生的重复业务键。
- ClickHouse 行数、日期范围和 CSV manifest 一致。
- 服务重启后任务状态和失败现场仍然存在，并可以重试或恢复。
- `all.csv`（如果保留）只存在于任务临时目录，成功后自动删除。
- SQLite/DDL 备份与行情 CSV 备份在页面和文件层面清晰分离。
- 增量更新和一次性更新仍然只生成任务，实际下载统一由任务队列执行。

## 17. 最终设计结论

采用“按股票/ETF/指数文件合并”的方案，不采用把所有来源直接追加到 ClickHouse 正式表的方案。

正式数据链路固定为：

```text
ClickHouse 全量导出
  + 本地正式 CSV
  + 本地待装载 CSV
→ 按文件键读取
→ 按数据集业务主键去重
→ 记录覆盖和冲突
→ 写入临时 merged CSV
→ 校验 manifest
→ 导入 ClickHouse 影子表
→ 校验影子表
→ 原子替换正式 CSV 和正式表
→ 成功后清理待装载文件
```

这个方案保留当前目录和任务队列习惯，同时解决 CSV 重复、ClickHouse 重复、任务重启丢失状态和失败后数据损坏四个核心问题。
