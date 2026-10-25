# CSV 归档任务进度与剩余时间设计

| 项目 | 内容 |
|---|---|
| 状态 | 设计（待实现） |
| 版本 | v1.1 |
| 日期 | 2026-10-25 |
| 适用项目 | `/Users/nan/git/stockdata` |
| 审核意见 | `docs/superpowers/specs/2026-10-25-csv-archive-progress-estimate-design-review.md` |
| 设计范围 | 归档任务运行态字段、进度采集与节流、速度与 ETA、状态接口扩展、归档页面展示 |
| 不包含 | 不改变 CSV 合并规则与冲突判定，不改变 ClickHouse 装载语义，不引入 WebSocket，不建历史阶段统计表 |

## 1. 背景与目标

当前行情 CSV 归档任务已经具备持久化任务状态和前端轮询，但进度字段只在数据集或大阶段结束时更新。股票日线、财务数据、复权因子等数据集包含数千个文件，单个阶段可能持续数分钟到几十分钟，期间页面上的文件数、百分比和阶段文字不变化，用户无法判断任务是在继续执行还是已经卡住。

本次改造目标：

1. 让后端在长阶段中持续报告可观察的进度，并在任何阻塞调用期间保持心跳。
2. 根据真实处理速度动态估算剩余时间，速度变化时允许 ETA 上下调整。
3. 在页面显示当前数据集、当前文件或批次、处理速度、已运行时间、预计剩余时间和最后心跳。
4. 任务无进度但仍有心跳时显示“处理中”；超过阈值既无进度又无心跳时显示“长时间无进度更新”，不能直接判定任务失败。
5. 保持现有任务创建、状态接口、manifest 和失败重试流程兼容。

## 2. 现状与问题定位

后端入口为 `backend/views/data_archive_api.py` 的 `_run_archive_job`。当前 `_update_job` 只持久化任务生命周期和聚合统计字段，且主要调用点位于：

- 数据集导出开始前（`:262`）；
- 数据集合并开始前（`:265`）及完成后（`:277`）；
- 装载阶段开始前（`:292`、`:302`）；
- 文件提交开始前（`:314`）及数据集完成后（`:319`）；
- 整个任务完成（`:327`）或失败时（`:353`）。

`export_dataset`、`prepare_archive_dataset`、`load_delta_dataset` 和文件提交函数没有统一的进度回调，因此页面虽然每 3 秒轮询一次，得到的数值可能长时间不变。

除“更新太慢”之外，现有实现还有三处会直接影响本次设计的事实：

1. **总文件数口径会让百分比提前到 100% 再回退。** `total_files` 在每个数据集合并完成后累加（`:272-285`），`completed_files` 在每个数据集提交后累加（`:318-323`）。多数据集任务在第一个数据集提交完成时 `total_files == completed_files`，页面显示 100%；第二个数据集合并完成后总数变大，百分比又掉回一半。
2. **失败时阶段信息被覆盖。** 异常分支把 `phase` 写成 `PHASE_COMPLETED`（`:353-359`），失败现场只剩状态和错误文本，无法回答“卡在哪个阶段”。
3. **长阻塞调用期间没有心跳来源。** worker 是单个 daemon 线程（`:362-368`），`import_csv_to_database` 是一次同步 `requests.post`（`views/restore_import.py:148-163`），返回前线程不执行任何 Python 代码；`export_dataset` 也是单次流式请求（`stocks/csv_archive_clickhouse.py:285-342`）。这段时间内任何“每 5 秒报一次”的心跳都无法由业务线程产生。

前端入口为 `frontend/js/backup-sync.js` 的 `initDataArchivePage`，当前进度主要由 `completed_files / total_files` 计算（`1459-1464`），且 `completed_files` 只在数据集完成后增加。这会造成两个问题：

- 长阶段显示 0% 或旧百分比，产生“卡住”的错觉；
- 没有处理速度和心跳信息，无法区分慢任务、等待 ClickHouse、进程异常和真正卡死。

## 3. 设计原则

### 3.1 manifest 是文件级事实来源

manifest 继续记录文件级合并结果、行数、冲突和 SHA-256。它是归档结果的事实来源，不把每个文件的完整详情复制到 SQLite。

### 3.2 SQLite 只保存可查询的运行态摘要

`DataArchiveJob` 保存页面需要的当前运行态和聚合进度。进度更新采用节流策略：阶段变化立即写入，计数按固定时间间隔或明显变化写入，避免每个文件一次 SQLite UPDATE 造成任务队列写竞争。

### 3.3 ETA 是估算，不是承诺

ETA 由当前任务的实际速度计算，必须标注“预计”。初始采样不足、任务处于排队或阶段不可线性估算时显示“统计中”，不使用固定总时长冒充准确值。

### 3.4 心跳与进度分离，且心跳独立于业务线程

任务可能在 ClickHouse 查询、表导出、导入提交等阶段长时间没有可计数的完成文件，但仍然在工作。因此分别维护：

- `last_heartbeat_at`：由独立心跳线程每 5 秒写入，只表示 worker 进程仍在运行；
- `progress_updated_at`：最近一次可计量进度发生变化的时间，只在业务埋点写入。

心跳线程不写任何进度字段，业务埋点不写心跳字段，两者互不覆盖。这样“导入期间没有进度”和“进程已经死了”才能被区分开。

### 3.5 进度单调

对外展示的已完成量只增不减。跨数据集循环中切换阶段、切换数据集都不允许百分比回退；总量在任务开始时按目录估算，任务结束时以 manifest 实际值覆盖。

### 3.6 失败保留现场

失败、中断、待恢复的任务保留最后的数据集、文件、阶段和计数，只清理与“正在运行”相关的估算字段，使页面不再显示继续倒数的 ETA。

## 4. 后端任务状态模型

在 `DataArchiveJob` 增加以下字段，并创建迁移 `0016_archive_job_progress`（现有最后一个迁移为 `0015_dataarchivejob`）：

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `current_dataset_id` | `CharField(64)` | `''` | 当前处理的数据集 ID |
| `current_file` | `CharField(255)` | `''` | 当前文件名或当前批次标识 |
| `current_item_index` | `IntegerField` | `0` | 当前阶段已处理单元数 |
| `current_item_total` | `IntegerField` | `0` | 当前阶段总单元数，未知为 0 |
| `phase_started_at` | `DateTimeField` | `NULL` | 当前阶段开始时间 |
| `last_heartbeat_at` | `DateTimeField` | `NULL` | 心跳线程最近一次写入时间 |
| `progress_updated_at` | `DateTimeField` | `NULL` | 最近一次可计量进度变化时间 |
| `processed_files` | `IntegerField` | `0` | 跨数据集累计已合并文件数，只增不减 |
| `estimated_total_files` | `IntegerField` | `0` | 创建任务时估算的文件总数，运行中只增不减 |
| `progress_rate` | `FloatField` | `NULL` | 全局文件速率，单位 `files/min` |
| `phase_rate` | `FloatField` | `NULL` | 当前阶段速率，单位见 `phase_rate_unit` |
| `phase_rate_unit` | `CharField(16)` | `''` | 枚举值：`files` / `batches` / `rows` |
| `eta_seconds` | `IntegerField` | `NULL` | 任务剩余秒数估算，不可估算时为 NULL |

时间、速率、ETA 字段均为 `null=True, blank=True`；计数与字符串字段给默认值，存量行迁移后表现为“无运行态”。

### 4.1 总文件数与已处理数

`total_files` 与 `completed_files` 保留原有语义，`processed_files` 是新增的进度主轴：

- `estimated_total_files`：任务创建时按正式目录与待处理目录的 CSV 数量估算并写入（两个目录相同时只算一次，`fq_factor`、`stock_fin`、`stock_index`、`etf_fq_factor` 属于这种情况）；运行中发现更多 ClickHouse 或展开文件时只增加。估算可以直接复用 `_archive_disk_preflight` 已有的目录遍历，它本来就要逐文件 `stat` 计算体积。
- `total_files`：任务级最终文件数。创建任务时同步写入初始估算值以兼容旧页面；任务完成时必须用 manifest 的 `summary.file_count` 覆盖。活动新页面不使用它作为进度分母。
- `processed_files`：跨数据集累计已合并文件数。数据集合并完成后加上该数据集 `file_count`；合并过程中等于“已完成数据集之和 + 当前数据集已合并文件数”。该值只增不减。
- `completed_files`：仍然表示已提交到正式目录的文件数，语义不变，用于展示“已落盘”数量。

活动任务百分比由前端按 `min(99, round(processed_files / max(estimated_total_files, 1) * 100))` 计算；`estimated_total_files` 为 0 时显示 0%，不显示 NaN。只有 `status == completed` 才显示 100%。

估算与实际值存在偏差是允许的：`stock_index` 的历史文件可能按行展开成多个文件名（`stocks/csv_archive.py:347-352`），ClickHouse 中也可能存在本地没有的股票代码。因此进度上限做 `min(100, ...)` 截断，完成时以实际值为准，页面不对偏差做告警。

### 4.2 状态接口返回

现有 `/api/data-archives/jobs` 和 `/api/data-archives/jobs/<job_id>` 返回结构保持兼容，在 `job` 中追加：

```json
{
  "current_dataset_id": "stock_daily",
  "current_file": "000711.csv",
  "current_item_index": 711,
  "current_item_total": 4981,
  "phase_started_at": "2026-10-25T17:20:00+08:00",
  "last_heartbeat_at": "2026-10-25T17:20:08+08:00",
  "progress_updated_at": "2026-10-25T17:20:07+08:00",
  "processed_files": 1598,
  "estimated_total_files": 22000,
  "progress_rate": 42.3,
  "phase_rate": 42.3,
  "phase_rate_unit": "files",
  "eta_seconds": 2280
}
```

`eta_seconds` 为 `null` 时，前端显示“正在统计”。接口不改变原有状态值，旧页面可以忽略新增字段。

## 5. 后端进度采集

### 5.1 统一进度报告器与心跳线程

在 `stocks/` 下新增 `archive_progress.py`，提供 `ArchiveProgressReporter`，职责四项：

1. 维护内存中的当前阶段、数据集、文件、计数与采样窗口；
2. 计算全局速率、阶段速率与 ETA；
3. 按节流规则调用统一写入函数（扩展 `_update_job` 的字段白名单，新增字段必须加入 `allowed` 集合，否则写入会被静默丢弃）；
4. 管理心跳线程的启停。

建议接口：

```python
with ArchiveProgressReporter(job_id, total_files=estimated_total) as reporter:
    reporter.stage("exporting", dataset_id="stock_daily", item_total=0)
    reporter.advance(current_file="000711.csv")        # 导出阶段：只更新当前文件
    reporter.stage("merging", dataset_id="stock_daily", item_total=4981)
    reporter.advance(1, current_file="000711.csv")     # 合并阶段：推进计数
    reporter.finish_files(4981)                        # 数据集合并完成，推进 processed_files
```

实现约束：

- 心跳线程为 daemon，每 5 秒只 `UPDATE` `last_heartbeat_at`；`__exit__` 中停止并 `join` 短超时。心跳线程不复用 ClickHouse 连接，在线程内使用 Django 的 `close_old_connections()` 管理 ORM 连接，并在线程退出时再次调用；不得把业务线程连接传给心跳线程。
- reporter 不把自身传入所有深层函数；对已有函数增加可选的 `progress_callback=None` 参数，保持原调用方兼容。
- reporter 内部时钟可注入（`now_fn`），便于测试节流与采样。

### 5.2 需要报告进度的长操作

| 阶段 | 进度单元 | 总量来源 | 当前对象 | 报告点 |
|---|---|---|---|---|
| 文件数量预扫描 | 数据集 | `len(dataset_ids)` | 数据集名 | 每个数据集开始时 |
| 导出 ClickHouse | 已导出文件数 / 行数 | 未知 | `<file_key>.csv` | 每 2000 行或每 2 秒，以先到者为准 |
| 待处理目录快照 | 文件 | 目录内 CSV 数 | 文件名 | 每文件（受节流） |
| 合并正式目录、待处理目录、CH 导出 | 文件 | 分组后的文件数 | 当前 CSV 文件名 | 每文件（受节流），同时推进 `processed_files` |
| 全量模式装载前打包 | 文件 | 合并文件数 | 文件名 | 每 50 个文件 |
| 增量装载的比对批次 | 批 | `ceil(文件数 / 100)` | `batch 3/50` | 每批完成 |
| ClickHouse 导入 | 无批次回调 | 无 | 导入文件名 | 仅心跳；`fq_factor` 走分批导入时按批报告 |
| 提交正式文件 | 文件 | 合并文件数 | 当前 CSV 文件名 | 每文件（受节流） |
| 清理已快照的待处理文件 | 文件 | 快照文件数 | 文件名 | 每 50 个文件 |

两点必须写进实现：

- **导出阶段没有分片，也没有总量。** 它是一次 `FINAL` 流式导出，边读边按 file key 落盘，只能报告“已导出文件数 / 行数”，不参与 ETA 计算。
- **ClickHouse 导入是一次阻塞 POST。** 除 `fq_factor` 使用分批导入外，其余数据集的导入期间只有心跳，没有进度。页面在该阶段显示“装载中（导入无批次回调）”，不显示阶段 ETA。

### 5.3 写入节流

两条互不干扰的写路径：

**进度写**（业务线程，写入除 `last_heartbeat_at` 以外的字段）：

- 状态、阶段或当前数据集变化：立即写入；
- 计数有变化且距上次进度写 ≥ 2 秒，或 `processed_files` / `current_item_index` 增量 ≥ 50：写入；
- 完成、失败、异常、待恢复：立即写入终态。

**心跳写**（心跳线程，只写 `last_heartbeat_at`）：固定每 5 秒一次。进度写和心跳写都使用同一个进程内写锁，锁只覆盖单次 SQLite UPDATE；冲突时由 SQLite 的 `timeout=20` 兜底。

按此规则，一个 40 分钟、5000 文件的任务大约产生 1200 次进度写和 480 次心跳写，而不是 5000 次以上；文件级明细仍由 manifest 与 `files.jsonl` 承担。

### 5.4 并发与写入失败

- 不同数据集的任务可以并行，多个 worker 线程会同时更新 `data_archive_jobs`。WAL 已在 `stocks/apps.py:52` 开启，解决读写互斥；写写互斥由 reporter 内的模块级写锁保证（与 `stocks/tasks/tasksOrm.py` 的 `_WRITE_LOCK` 同一思路）。
- 进度写入失败不中断归档主流程：捕获异常、记录日志，同一任务 60 秒内只记一条，避免刷屏；心跳线程遇到写失败同样只记日志并继续下一轮。
- 单次写入只提交发生变化的字段，不做整行 `save()`。

## 6. 速度与 ETA

### 6.1 全局速率

```text
window = 最近 60 秒
processed_delta = processed_files(now) - processed_files(window_start)
elapsed_minutes = (now - window_start) / 60
raw_rate = processed_delta / elapsed_minutes
progress_rate = EWMA(raw_rate, alpha=0.3)
```

有效样本少于 2 个，或窗口跨度少于 10 秒时，`progress_rate` 为 NULL，页面显示“统计中”。阶段速率 `phase_rate` 用同一套算法，但以 `current_item_index` 为样本，阶段切换时重置采样。

### 6.2 任务剩余时间

```text
remaining = estimated_total_files - processed_files
eta_seconds = remaining / (progress_rate / 60)
```

`estimated_total_files` 为 0、`progress_rate` 为 NULL 或 `<= 0`、`remaining <= 0` 时，`eta_seconds` 为 NULL。任务完成或失败时强制写 NULL。

这个口径不需要额外统计后续阶段的耗时：`processed_files` 跨数据集累计，本身已经包含“还剩几个数据集”的信息，任务拓扑变化（数据集多少、顺序）会自动反映在速率里。

### 6.3 阶段剩余时间

阶段 ETA 只用于有明确总量的阶段，作为面板上的辅助行：

- 合并、提交、清理：`(current_item_total - current_item_index) / phase_rate`；
- 增量装载比对：按批次剩余数计算；
- 导出、ClickHouse 导入：不显示阶段 ETA，只显示已耗时。

### 6.4 卡住提示阈值

页面计算当前时间与 `last_heartbeat_at` 的差值（心跳由独立线程维护，因此该值在导入期间仍然新鲜）：

- `<= 15 秒`：处理中；
- `15 秒 ~ 2 分钟`：处理中，显示“当前阶段暂未产生新计数”；
- `> 2 分钟`：显示“超过 2 分钟未收到后端心跳，请检查日志”，保留运行状态，不自动失败任务。

阈值只影响页面提示，不改变后端任务状态。

## 7. 前端展示设计

### 7.1 当前任务面板

在现有 `#archiveActiveJob` 面板中增加三层信息，沿用已有元素并新增两个挂载点：

1. **总进度**：`#archiveActiveProgressBar` / `#archiveActiveProgressText`，活动任务百分比按 `processed_files / estimated_total_files` 计算并封顶 99%，完成任务显示 100%。
2. **当前处理**：`#archiveActivePhase` 保留“阶段 · 模式”，新增 `#archiveActiveDetail` 显示“数据集 · 当前文件/批次”。
3. **运行指标**：`#archiveActiveMetrics` 保留原有 6 个计数，新增独立一行 `#archiveActiveRuntime` 显示已运行、速度、预计剩余、最后心跳。

示例：

```text
合并中 · 增量合并装载
总进度 32%     1,598 / 4,981 文件
当前：stock_daily · 正在比对 000711.csv
速度：42 文件/分钟    预计剩余：1 小时 20 分钟
已运行：18 分钟       最近心跳：8 秒前
```

指标缺失时显示 `-` 或“统计中”，不显示 `0` 造成误解。

### 7.2 任务列表

任务表的进度列保留总百分比，同时追加一行简短信息：

- `1,598/4,981 文件 · 42 文件/分钟`
- `预计剩余 1 小时 20 分钟`
- 无 ETA 时显示 `正在统计`

错误列在错误文本之外显示最后阶段（取任务记录的 `phase`，失败时不再被覆盖），便于失败后定位。

### 7.3 轮询与页面刷新

- 活跃任务继续每 3 秒请求状态接口；
- 页面重新打开时从接口恢复当前任务，不依赖浏览器内存；
- 页面切后台不停止后端任务；
- 任务完成、失败或需要恢复后停止轮询；
- ETA 倒计时以最近一次接口返回的 `eta_seconds` 为基准，本地每 3 秒递减，收到新值后重置；不使用浏览器时钟与服务端时间戳相减。

### 7.4 兼容与降级

新增字段全部按“可能缺失”处理：字段为 `undefined` 时按旧逻辑展示 `completed_files / total_files`，不抛错、不显示 `NaN`。这样接口先上线、前端后上线也能正常工作。

## 8. 错误与恢复

- 进度与心跳写入失败不能中断归档主流程，只记录限流日志并继续执行。
- 主任务失败时保留最后一个阶段、数据集、文件和计数；失败分支不再把 `phase` 改写为 `completed`，阶段信息原样保留，同时把 `eta_seconds`、`progress_rate`、`phase_rate` 置 NULL。
- 重试任务从新的任务记录开始，`retry_of` 继续关联原任务，新记录重新做文件数估算，不复用原任务的运行态字段。
- 进程重启恢复沿用 `recover_archive_jobs()`：进入 `needs_recovery` 或 `failed` 的任务清理运行态估算字段（心跳、速率、ETA、当前文件可保留用于定位），避免页面显示过期心跳和继续倒数的 ETA。
- 进度接口读取不到任务时保持现有 404/错误响应，不新增特殊错误格式。

## 9. 测试设计

### 9.1 后端单元测试

- 采样不足时 `progress_rate`、`phase_rate`、`eta_seconds` 为 NULL；
- 两个以上采样点后能得到正确速率和 ETA；
- 阶段切换重置阶段采样，但不重置全局速率与 `processed_files`；
- 节流：逐文件调用 `advance` 时，注入时钟推进 1 秒不会触发写入，推进 3 秒触发一次；
- 心跳线程在无进度变化时仍更新 `last_heartbeat_at`，且不修改其他字段；
- reporter 退出后心跳线程已停止，数据库连接已关闭；
- 任务完成和失败会立即写入终态，失败不改写 `phase`；
- `_job_payload` 返回新增字段，旧字段值不变。

### 9.2 API 测试

- 创建任务后立即返回 `estimated_total_files` 估算值与初始运行态字段；
- 查询活跃任务能看到当前阶段、当前文件、心跳、`processed_files` 与 ETA；
- 查询已完成任务返回 `eta_seconds: null`、`progress_rate: null`、`total_files` 为实际文件数；
- 失败任务保留最后阶段、数据集和错误信息；
- 重试不复用原任务的运行态字段；
- 新增字段不在白名单时会被丢弃，测试断言字段确实落库（防回归）。

### 9.3 前端测试/验证

- 活跃任务显示当前数据集、当前文件、速度、ETA 和最后心跳；
- ETA 为 null 时显示“正在统计”；
- 超过心跳阈值显示提示但不把状态改为失败；
- `total_files` 为 0 时百分比为 0% 而不是 NaN；
- 页面刷新后能根据接口恢复显示；
- 完成任务显示 100% 并停止轮询。

### 9.4 写放大与并发验证

- 单任务 5000 文件、40 分钟场景下，`data_archive_jobs` 的 UPDATE 次数不超过 2000 次；
- 两个不同数据集的任务并行运行时，不出现 `database is locked`，页面进度不互相覆盖。

## 10. 实施顺序

1. 模型字段与迁移 `0016_archive_job_progress`，扩展 `_update_job` 白名单与 `_job_payload`；
2. `ArchiveProgressReporter` 与心跳线程，含注入时钟的单测；
3. 合并与提交两处埋点，同时推进 `processed_files`（覆盖绝大部分耗时）；
4. 导出、待处理快照、全量打包、增量比对批次、清理四处埋点；
5. 创建任务时的文件数预扫描，写入 `estimated_total_files`，保留 `total_files` 作为最终 manifest 文件数；
6. 前端面板与任务列表；
7. 用真实任务跑一遍验收标准。

## 11. 实施边界

本次不引入 WebSocket、不改变归档数据合并规则、不改变 ClickHouse 装载语义、不把完整文件级事件塞入 SQLite，也不自动因为“无进度”取消任务。不新增历史阶段耗时表，ETA 只依赖当前任务自身的采样。第一阶段只解决可观察性和时间估算；后续如需审计级事件查询，再单独设计 JSONL 事件接口。

## 12. 验收标准

使用包含股票日线和至少一个小数据集的归档任务验证：

1. 任务运行超过 10 秒后，页面能显示非空的阶段、当前数据集和最后心跳。
2. 在合并阶段持续观察 3 分钟，`processed_files` 与当前文件至少变化 3 次，最后心跳始终不超过 10 秒。
3. 有足够采样后页面显示动态速度和预计剩余时间；速度变化时 ETA 随之调整。
4. 在 ClickHouse 导入阶段（超过 2 分钟）页面仍显示心跳在 10 秒内，不出现“长时间无进度”提示。
5. 多数据集任务全程百分比单调不减，第一个数据集提交完成时不超过 100%。
6. 页面刷新后能恢复同一任务的进度，不需要重新创建任务。
7. 人为阻塞后端心跳超过 2 分钟，页面提示检查日志，但任务状态仍由后端真实状态决定。
8. 归档现有成功路径和相关测试不回归。
