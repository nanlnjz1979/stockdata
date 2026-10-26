# 《CSV 归档任务进度与剩余时间设计》审核意见

| 项目 | 内容 |
|---|---|
| 审核对象 | `docs/superpowers/specs/2026-10-25-csv-archive-progress-estimate-design.md` |
| 审核日期 | 2026-10-25 |
| 审核方式 | 逐节对照现有代码核实（`views/data_archive_api.py`、`stocks/archive_service.py`、`stocks/csv_archive.py`、`stocks/csv_archive_clickhouse.py`、`views/restore_import.py`、`frontend/js/backup-sync.js`、`stocks/apps.py`） |

## 总评

方向正确，问题定位也准：进度只在数据集边界更新、`completed_files` 只在提交后增加、页面 3 秒轮询拿到的是不变的数字，这三条与代码完全一致。字段设计、节流思路、心跳与进度分离的原则都成立。

但有三处按现有实现**做不出来**，属于必须先改方案的地方：

1. 文档要求装载阶段"每 5 秒心跳"，而 worker 是单个线程，`import_csv_to_database` 是一次同步阻塞的 HTTP POST，这段时间线程不会执行任何 Python 代码，心跳无从产生；按文档 6.3 的 2 分钟阈值，任何一次超过 2 分钟的导入都会在页面上报"长时间无进度"。
2. `total_files` 的口径会让页面**先 100% 再回落**：它只在每个数据集合并后累加，`completed_files` 只在提交后累加，第一个数据集提交完成时两者相等，页面直接 100%，第二个数据集合并完成后总数变大又掉回 50%。
3. 6.2 的"已知后续阶段的历史平均值"没有数据来源：`DataArchiveJob` 只有 `created_at/started_at/ended_at`，没有阶段耗时记录，manifest 也只有 `generated_at`。

另有一处现状与文档 8 节相反：失败路径现在把 `phase` 写成 `completed`（`data_archive_api.py:353-359`），所以"错误列显示最后阶段"当前拿不到任何阶段信息。

## 已核实无误的部分（可放心依赖）

- 第 2 节列出的 `_update_job` 调用点与代码一致：导出前（`data_archive_api.py:262`）、合并前（265）、合并后汇总（277）、装载前（292/302）、提交前（314）、提交后（319）、终态（327/353）。
- "`completed_files` 只在数据集完成后增加"属实（`data_archive_api.py:318`），且是提交后而不是合并后。
- 前端每 3 秒轮询（`backup-sync.js:1617`）、进度只由 `completed/total` 计算（`1459-1464`）、活跃任务面板已有 `#archiveActivePhase` 与 `#archiveActiveMetrics` 两个可挂载点（`1506-1531`），7.1 的三层信息有位置可放。
- 接口路径与现有路由一致（`stocks/urls.py:178-182`），追加字段属于向后兼容扩展，旧页面可以忽略。
- migration 序号衔接正确：现有最后一个迁移是 `0015_dataarchivejob`，新增为 `0016_*`。
- SQLite 已是 WAL（`stocks/apps.py:52`），文档 5.3 担心的写竞争前提成立，节流方向正确。
- `STATUS_VALIDATING`/`PHASE_VALIDATING` 虽在模型里定义，但 `_run_archive_job` 从未使用，文档没有为它编造进度，处理正确。

## P0 — 按现方案实现不出来，需要改设计

### P0-1 心跳必须由独立线程产生，不能依赖业务线程"每 5 秒报一次"

`_launch_archive_job` 起的是单个 daemon 线程（`data_archive_api.py:362-368`），整条链路都在这个线程里顺序执行。其中：

- `export_dataset` 是**一次**流式请求，边读边切文件（`csv_archive_clickhouse.py:285-342`），读到行时可以插心跳，可行；
- `merge_dataset`/`commit_merged_files` 是逐文件循环（`csv_archive.py:366`、`archive_service.py:109`），可行；
- `import_csv_to_database` 是**一次** `requests.post` 同步上传（`restore_import.py:148-163`），返回前线程完全阻塞，**不可行**。全量装载（`pack_merged_files` 打包后整表导入）和增量导入都走它，文档 5.2 却要求"装载：每批完成、每 5 秒心跳"。

结果是：一次 10 分钟的导入，`last_heartbeat_at` 会停在导入开始的时刻，6.3 的 2 分钟阈值必然误报"超过 2 分钟未收到后端进度"。

**建议**：心跳与业务埋点彻底分开，由 `ArchiveProgressReporter` 起一个 daemon 心跳线程，每 5 秒只更新 `last_heartbeat_at` 一个字段，`finally` 里停止线程；线程退出前必须 `connection.close()`（项目在 `QueueUpdateTask.py` 已踩过"每起一次线程漏一个连接"的坑）。装载阶段的进度文案改为"装载中（ClickHouse 导入无批次回调）"，不再承诺按批推进；只有 `fq_factor` 走 `import_csv_to_database_partitioned`（`data_archive_api.py:208-228`）时可以按批报进度。

### P0-2 `total_files` 口径导致"提前 100%"和百分比回退

`total_files` 在每个数据集合并后累加（`data_archive_api.py:272-285`），`completed_files` 在提交后累加（`318-323`）。多数据集任务的真实序列是：

- 开始到第一个数据集合并完成：`total=0`，页面 0%；
- 第一个数据集提交完成：`total=completed=4981`，页面 **100%**；
- 第二个数据集合并完成：`total=9962`、`completed=4981`，页面掉到 50%。

另外 `stock_index` 的合并会按行展开文件名（`csv_archive.py:347-352`），实际合并文件数可能大于源文件数，任何"先数源文件"的估算都会有偏差。

**建议**：文档 5.2 里"归档任务开始时先统计文件数"要写实为**创建任务时**统计，并给出偏差处理：

- 创建任务（含重试）时复用 `_archive_disk_preflight` 已有的目录遍历（`data_archive_api.py:104-134` 已经逐文件 `stat`，加一次计数边际成本几乎为零），把估算值直接写进 `total_files`；
- 新增只增不减的 `processed_files`（见 P0-3），百分比按 `min(100, processed_files / max(total_files, 1))` 计算，天然不会回退；
- 任务完成时用 manifest 的 `summary.file_count` 覆盖 `total_files`，页面以最终值为准。

### P0-3 "后续阶段历史平均值"无数据来源，ETA 应改为全局文件速率

`DataArchiveJob` 没有阶段耗时字段，也没有历史任务统计表；manifest 只记 `generated_at`。6.2 的"当前阶段剩余时间 + 已知后续阶段历史平均值"在现有数据模型下无法实现，实现者只能硬编码常数或临时加一张统计表——前者会给出错误承诺，后者超出本次改造边界。

而且任务的真实拓扑是"导出→合并→装载→提交"按数据集循环，不是单次线性流程，任何"当前阶段 + 后续阶段"的加总都缺一个"还剩几个数据集"的维度。

**建议**：主 ETA 改用**全局文件速率**：

```text
rate = (processed_files_now - processed_files_window_start) / 分钟
eta  = (total_files - processed_files) / (rate / 60)
```

`processed_files` 跨数据集累计、只增不减，天然覆盖"还剩几个数据集"，不需要任何历史数据。阶段 ETA 只作为辅助行，仅在有 `current_item_total` 的阶段（合并、提交、delta 批次比对）显示。

## P1 — 需要补充或明确

- **P1-1 `_update_job` 白名单会静默吞掉新字段**（`data_archive_api.py:184-192`）。新增字段不加进 `allowed` 集合，写入不报错也不生效，属于最难排查的一类问题。建议 reporter 统一走一个扩展过白名单的写入函数，并在单测里断言"新字段确实落库"。同一处还有失败路径：`except` 里把 `phase` 写成 `PHASE_COMPLETED`（`353-359`），与文档 8 节"保留最后一个阶段"直接矛盾，应改为失败时不改写 `phase`。
- **P1-2 5.2 的进度单元与实现不符，且漏了三处长操作**。导出没有"分片"，是一次 `FINAL` 全表流式导出，按 file key 边读边落盘（`csv_archive_clickhouse.py:315-342`），总量未知，只能报"已导出文件数/行数"，不能算 ETA。未列入的长操作：待处理目录快照复制 `snapshot_pending_directory`（`archive_service.py:46`，逐文件复制 + SHA）、全量模式装载前打包 `pack_merged_files`（`csv_archive_clickhouse.py:149-165`，把所有合并文件拼成一个 CSV）、提交后的 `clear_snapshotted_pending`（`archive_service.py:144`，逐文件重算 SHA）。这三处都是 O(文件数 × 字节) 的耗时点。
- **P1-3 节流规则自相矛盾**。5.3 同时写了"进度最多每 2 秒写一次"和"心跳每 5 秒写一次"，两者写的是同一行记录，只能有一条频率。应拆成两条互不干扰的写路径：进度写 ≤ 2 秒一次（有变化才写），心跳写独立 5 秒一次、只碰 `last_heartbeat_at`。另外 6.3 只用 `last_heartbeat_at` 判空闲，与 3.4"两者分离"冲突：在没有独立心跳线程的阶段，合并过程中的心跳本来就不更新，应取 `max(last_heartbeat_at, progress_updated_at)`。采用 P0-1 的独立心跳线程后，6.3 的写法才成立，两者需一并确定。
- **P1-4 多任务并发写 SQLite 缺写锁**。不同数据集的任务可以并行（`_find_active_dataset_conflict` 只拦数据集重叠），多个 worker 线程会同时 `UPDATE` 同一张表；WAL 只解决读写互斥，不解决写写互斥，项目在 `tasksOrm.py:44` 已为此加了进程内 `_WRITE_LOCK`。建议 reporter 的写库复用同样的进程内锁，并把"写失败不中断主流程"落成具体做法：捕获异常、按 60 秒限流记日志（避免像取消补偿任务那样每 30 秒刷屏）。
- **P1-5 速率与 ETA 的边界条件**。6.1 引用了 `phase_start_index`，字段表里没有这个字段；"最近 3 个采样点的加权平均"没给权重和采样间隔，建议直接定为"60 秒滑动窗口 + EWMA(α=0.3)，样本不足 2 个或窗口不足 10 秒则 NULL"。`rate=0` 时 `remaining/rate` 会除零，必须规定 `rate<=0` 或 `total<=processed` 时 `eta_seconds` 为 NULL。前端倒计时要用"最近一次轮询的 ETA 每 3 秒递减"，不要用浏览器时钟减服务端时间戳（时钟漂移会让倒计时跳变）。
- **P1-6 前端落点要写具体**。`#archiveActiveMetrics` 现在是 6 项一行（`backup-sync.js:1520-1527`），再塞 4 项会挤爆；任务表是 7 列（`1558-1567`），进度列要容纳第二行需要改样式。文档应指明新增信息放在哪一行/哪个元素，否则实现时会各写一套。

## P2 — 小问题

- 字段需 `null=True, blank=True`（时间、速率、ETA）或给默认值（计数、字符串），migration 命名建议 `0016_archive_job_progress`，并确认对存量行无影响。
- `progress_rate_unit` 用自由文本（`files/min`、`batches/min`、`rows/min`）不如用枚举 `files|batches|rows` + 前端映射文案，避免拼写漂移导致前端判断失效。
- 已完成/失败任务的 `eta_seconds` 必须为 NULL，`progress_rate` 建议一并清零，否则页面会显示"已完成的 3 分钟后"这类无意义残留。
- 节流与采样逻辑必须能注入时钟（`now_fn`），否则"每 2 秒一次""10 秒内不出速率"这类断言只能靠 sleep，测试会不稳定。
- 验收标准第 2 条（"当前文件或批次会变化，或心跳时间持续更新"）不可量化，建议给出具体观察时长与判定动作。
- 5.2 表格里的"报告频率"建议直接写成"每 N 个单元或每 M 秒，以先到者为准"，避免"每完成 50 个文件或最多 2 秒一次"被读成两种不同含义。

## 结论

方案的骨架（运行态字段 + 节流 + 心跳/进度分离 + 前端三层信息）保留，不需要推倒。三处 P0 是硬伤：心跳要有独立线程、总量口径要改成"创建时估算 + 只增不减的已处理数"、ETA 要改成全局文件速率而不是历史阶段均值。P1-1（白名单、失败覆盖 `phase`）属于不改就一定踩的坑，建议与 P0 一起落到设计里。

改完即可按"字段与 migration → reporter 与心跳线程 → 合并/提交埋点 → 导出/快照/打包/装载埋点 → 接口字段 → 前端"的顺序实施；合并与提交两处埋点先做，就能覆盖绝大部分耗时场景。
