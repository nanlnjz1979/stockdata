# 数据集中心与发布可观测性设计

**Date:** 2026-11-04  
**Status:** Approved for implementation

## 1. 背景

当前“数据集发布”只是“数据更新”页面中的一张小卡片，只显示发布任务的
`queued / running / success / failed` 和最终结果字符串。实际发布链路包含：

- 一次共享的 ClickHouse 结构快照；
- 6 个 Manifest 数据集的覆盖判定；
- 版本兼容判断；
- 质量门禁；
- Manifest 生成与本地不可变登记；
- Helix 远端同步；
- 多数据集部分失败隔离。

现有界面无法回答以下问题：

- 一共有多少个发布数据集；
- 每个数据集背后有多少张表、覆盖到哪一天；
- 当前正在处理哪个数据集、执行到哪一步；
- 某个数据集失败在覆盖、版本、质量、Manifest 还是 Helix；
- 已有版本与本次实际复用版本有什么区别；
- 是否只重试失败的数据集。

因此将数据集发布从“数据更新”页迁出，新建独立“数据集中心”页面，并增加
持久化发布进度。

## 2. 目标

1. 导航栏新增独立“数据集中心”。
2. 明确展示两个不同口径：
   - 对外发布的 Manifest 数据集：当前为 6 个；
   - 底层 CSV 数据源：当前为 8 个。
3. 展示每个发布数据集的表、覆盖日期、当前使用版本、历史版本数量。
4. 一轮发布执行时，按数据集和阶段展示过程状态、耗时和错误。
5. 发布完成后显示新发布、复用、跳过、失败的数量。
6. 自动发布与手动发布共用同一套进度和历史记录。
7. 支持只重试失败的数据集。
8. 历史任务没有进度快照时兼容显示，不伪造阶段数据。

## 3. 非目标

- 不修改 Manifest schema。
- 不覆盖或删除历史不可变版本。
- 不允许从页面手工填写版本号、覆盖区间或质量门禁参数。
- 不把完整异常堆栈直接返回给浏览器。
- 不在本轮增加跨进程任务队列；发布仍由现有 `scheduler_light` 执行。
- 不重构 CSV 归档、数据更新和今日增量闭环。

## 4. 信息架构

### 4.1 导航

新增一级导航：

```text
分析
数据状态
数据更新
数据集中心
指数日线
任务状态
计划任务
参数配置
```

点击后切换到独立 `section#dataset-center`。原“数据更新”页中的“数据集发布”
卡片移除，避免两个入口维护两套状态。

### 4.2 页面结构

页面自上而下分为：

1. 页面标题与操作区；
2. 数据集总览指标；
3. 最近一轮发布进度；
4. 数据集明细；
5. 版本记录；
6. 运行历史；
7. 数据集/错误详情抽屉。

#### 页面标题

- 标题：`数据集中心`
- 说明：统一查看发布数据集、底层数据源、当前版本、质量门禁、Helix 同步和
  每轮发布进度。
- 操作：
  - `刷新`
  - `发布全部数据集`

#### 总览指标

固定显示四个指标：

1. `发布数据集`
   - 值来自 `AUTO_PUBLISH_DATASETS` 数量。
   - 当前为 6。
2. `底层 CSV 数据源`
   - 值来自 `DATASET_REGISTRY` 数量。
   - 当前为 8。
3. `历史发布版本`
   - 值来自 `list_published()` 聚合。
   - 不用前端写死。
4. `最近一轮`
   - 成功数 / 发布数据集总数。
   - 同时显示耗时和新发布、复用、跳过、失败数。

#### 最近一轮发布进度

标题区显示：

- 发布任务编号；
- 触发方式：手动 / 自动；
- 开始时间；
- 总体状态：排队中、处理中、已完成、部分失败、全部失败、已跳过、中断。

进度区显示：

- 当前动作；
- 已运行时间；
- 预计剩余时间；
- 已完成数据集数；
- 已完成步骤百分比。

预计时间只在存在最近成功历史时显示。没有历史时只显示已运行时间和当前动作，
不伪造 ETA。

#### 阶段轨道

整轮发布显示 8 个阶段：

1. 发布准备；
2. 结构快照；
3. 覆盖判定；
4. 版本判定；
5. 质量门禁；
6. Manifest 发布；
7. Helix 同步；
8. 汇总。

阶段状态：

- `pending`
- `running`
- `success`
- `warning`
- `skipped`
- `failed`

并发发布时，阶段轨道展示聚合状态。例如两个数据集正在质量检查时，质量阶段
显示“2 个处理中”；其余数据集完成后仍保留各自状态。

#### 数据集明细

表格固定展示所有发布数据集，而不是只显示失败或今天有变化的数据集。

列：

- 数据集；
- 底层表数量；
- 覆盖到；
- 当前使用版本；
- 覆盖判定；
- 版本判定；
- 质量门禁；
- Manifest；
- Helix；
- 本轮结果；
- 详情。

初始骨架阶段没有运行时，阶段列显示 `—`；发布中显示实时状态；任务结束后保留
本轮快照。

每行可展开数据集抽屉，展示：

- dataset ID；
- 数据说明；
- 发布的表；
- 对应底层 CSV 数据源；
- coverage start/end；
- 当前使用版本；
- 本轮计划版本；
- 各阶段开始、结束时间和消息；
- Manifest hash 与路径；
- Helix 状态；
- 错误分类和处理建议。

#### 版本记录

表格列：

- 数据集；
- 当前使用版本；
- 同日最高修订；
- 版本总数；
- 覆盖区间；
- 质量状态；
- 发布时间；
- Manifest 是否可读取；
- 远端状态。

“当前使用版本”与“最新发布时间版本”必须分开显示。历史上可能存在更高修订号
但因配置不兼容被跳过的情况，不能把二者混为一谈。

#### 运行历史

读取 `TaskRun.func = stocks.dataset_auto_publish:auto_publish_job` 的运行记录。

列：

- 任务编号；
- 触发方式；
- 开始时间；
- 耗时；
- 数据集结果统计；
- 错误摘要；
- 总状态；
- 详情。

错误详情抽屉默认只显示：

- 数据集；
- 失败阶段；
- 错误码；
- 中文摘要；
- 处理建议；
- 是否可重试；
- 对其他数据集的影响范围。

完整 Python 堆栈继续只写服务端日志。页面可复制“诊断摘要”，不包含环境变量、
密码、Cookie 或内部堆栈。

## 5. 发布进度模型

### 5.1 数据存储

在 `TaskRun` 增加：

```python
progress = models.TextField(blank=True, default="")
progress_updated_at = models.DateTimeField(null=True, blank=True)
```

`progress` 存 JSON 文本。采用单个 JSON 快照而不是新增步骤表，原因：

- 每个任务只有 6 个数据集、约 40 个步骤；
- 历史记录已经由 `TaskRun` 保存；
- 页面按任务读取整份快照即可；
- 避免并发步骤行造成 SQLite 多行写竞争和额外迁移复杂度。

### 5.2 JSON schema v1

```json
{
  "schemaVersion": 1,
  "kind": "dataset_publish",
  "overall": {
    "status": "running",
    "stage": "quality",
    "message": "正在执行质量门禁",
    "startedAt": "2026-11-04T21:18:32+08:00",
    "stoppedAt": null,
    "elapsedMs": 6400,
    "estimatedTotalMs": 10000,
    "completedDatasets": 3,
    "totalDatasets": 6,
    "completedSteps": 19,
    "totalSteps": 38,
    "percent": 50
  },
  "summary": {
    "published": 0,
    "unchanged": 3,
    "skipped": 0,
    "failed": 0,
    "blocked": 0,
    "conflict": 0
  },
  "steps": {
    "prepare": {
      "status": "success",
      "startedAt": "2026-11-04T21:18:32+08:00",
      "stoppedAt": "2026-11-04T21:18:32+08:00",
      "message": "发布配置已加载"
    }
  },
  "datasets": [
    {
      "datasetId": "cn-stock-daily",
      "label": "A股日线",
      "status": "running",
      "coverageStart": "2010-01-01",
      "coverageEnd": "2026-11-04",
      "version": "2026-11-04",
      "steps": {
        "coverage": {
          "status": "success",
          "startedAt": "2026-11-04T21:18:33+08:00",
          "stoppedAt": "2026-11-04T21:18:34+08:00",
          "message": "三张行情表覆盖到 2026-11-04"
        },
        "version": {
          "status": "success",
          "message": "复用已有版本"
        },
        "quality": {
          "status": "running",
          "message": "正在检查 3 张表"
        }
      },
      "error": null
    }
  ],
  "errors": []
}
```

步骤状态只允许：

```text
pending | running | success | warning | skipped | failed
```

### 5.3 百分比

百分比按确定性步骤数计算，不按时间估算：

```text
completed_steps / total_steps * 100
```

- 全局阶段计入 2 个准备步骤；
- 每个数据集固定计入 6 个步骤；
- 跳过和复用也视为完成；
- 失败步骤也计入已处理，因此任务结束时百分比为 100。

6 个数据集的固定总步骤数为：

```text
2 global + (6 datasets * 6 steps) = 38
```

ETA 与进度百分比分离。ETA 只能基于最近 5 次成功运行的中位耗时，并显示为范围，
例如“预计还需 2-6 秒”。

## 6. 进度写入架构

新增 `stocks/dataset_publish_progress.py`：

```python
class PublishProgressReporter:
    def __init__(self, task_run_id, dataset_specs): ...
    def start_global(self, step, message=""): ...
    def finish_global(self, step, status="success", message="", detail=None): ...
    def start_dataset(self, dataset_id, step, message=""): ...
    def finish_dataset(
        self,
        dataset_id,
        step,
        status="success",
        message="",
        detail=None,
        error=None,
    ): ...
    def set_dataset_version(self, dataset_id, **values): ...
    def finish(self, status, message=""): ...
    def snapshot(self): ...
```

实现约束：

- 使用 `threading.RLock` 保护内存快照；
- 两个数据集工作线程共享同一个 Reporter；
- 写入 `TaskRun.progress` 时重新序列化整份快照；
- 高频中间事件最多每 150ms 落库一次；
- 阶段完成、数据集完成和最终状态立即落库；
- 进度持久化失败只记录 warning，不得阻断真实发布；
- JSON 字段使用 camelCase，与现有 Manifest API 风格一致。

### 6.1 获取当前任务编号

新增 `stocks/job_context.py`：

```python
current_task_run_id: ContextVar[int | None]
```

`scheduler_light._execute_job()` 在调用任务函数前绑定 `run.id`，调用结束后重置。
`auto_publish_job()` 通过 contextvar 获取 task run id。

如果没有 task run id（命令行调用、单元测试或内部调用），使用 no-op reporter，
发布行为与当前一致。

### 6.2 线程传递

`auto_publish_job()` 在创建工作线程之前取得 Reporter，并显式传给
`auto_publish_all(progress=reporter)`。不得依赖 `ContextVar` 自动传播到
`ThreadPoolExecutor` 工作线程。

`auto_publish_dataset()` 增加可选 keyword：

```python
progress: PublishProgressReporter | None = None
```

未传入时行为不变。

## 7. 发布阶段埋点

### 7.1 全局

`prepare`

- 开始：收到发布请求；
- 完成：数据目录、数据集配置和 ClickHouse 目标确认。

`structure_snapshot`

- 开始：读取共享数据库结构；
- 完成：记录对象数量、catalog hash。

`summary`

- 开始：所有数据集结果已收集；
- 完成：计算新发布、复用、跳过、失败数并写入终态。

### 7.2 每个数据集

`coverage`

- 开始：连接、空表判断、交易日历检查、coverage end 计算；
- 完成：记录 coverage start/end，或 skipped 原因。

`version`

- 开始：查找同日基础版本和修订号；
- 完成：记录复用版本、计划新版本或版本冲突。

`quality`

- 开始：执行质量门禁；
- 完成：记录质量状态、表数、检查项数和阻断项。

`manifest`

- 开始：构建 Manifest；
- 中间：Manifest hash 已生成；
- 完成：Manifest 已写入本地不可变版本。

`helix_sync`

- 开始：向 Helix 登记；
- 完成：记录 `ready`、`already_published`、`blocked`、`failed` 或 `conflict`。

`result`

- 写入最终数据集状态；
- 复用和跳过是成功完成，不是失败；
- 单个数据集失败不阻止其他数据集。

## 8. 发布结果与错误分类

### 8.1 数据集最终状态

```text
published
unchanged
skipped
blocked
failed
conflict
```

### 8.2 总体状态

```text
queued
running
success
partial_failure
failed
skipped
interrupted
```

规则：

- 所有数据集为 `published / unchanged / skipped`：`success`；
- 至少一个失败，至少一个成功：`partial_failure`；
- 所有数据集失败：`failed`；
- 所有数据集 skipped：`skipped`；
- 进程退出且无终态：`interrupted`。

### 8.3 错误码

| 错误码 | 触发场景 | 默认阶段 | 可重试 |
|---|---|---|---|
| `CLICKHOUSE_UNAVAILABLE` | ClickHouse 连接失败 | prepare/coverage | 是 |
| `CALENDAR_UNAVAILABLE` | 交易日历不可用 | coverage | 是 |
| `DATA_EMPTY` | 必需表为空 | coverage | 是 |
| `COVERAGE_FAILED` | 未覆盖目标结束日期 | quality | 是 |
| `QUALITY_FAILED` | 质量门禁存在阻断项 | quality | 是 |
| `VERSION_CONFLICT` | 同日版本均不兼容或追号达到上限 | version | 否 |
| `MANIFEST_FAILED` | Manifest 构建、hash 或写入失败 | manifest | 视情况 |
| `HELIX_BLOCKED` | Helix 配置或凭据不足 | helix_sync | 否 |
| `HELIX_FAILED` | Helix 网络或服务失败 | helix_sync | 是 |
| `HELIX_CONFLICT` | Helix 已存在不兼容记录 | helix_sync | 否 |
| `INTERRUPTED` | 进程退出、任务超时 | overall | 是 |
| `UNKNOWN` | 未归类异常 | 当前阶段 | 视情况 |

错误对象：

```json
{
  "code": "QUALITY_FAILED",
  "stage": "quality",
  "datasetId": "cn-etf-daily",
  "message": "ETF 日线质量检查未通过",
  "detail": "etf_daily_v 最晚数据未覆盖 coverage.end",
  "hint": "先完成 ETF 日线更新，再只重试该数据集",
  "retryable": true
}
```

API 不返回堆栈。服务端日志保留完整堆栈。

## 9. API 设计

### 9.1 `GET /api/datasets/overview`

返回：

```json
{
  "success": true,
  "summary": {
    "publishDatasetCount": 6,
    "sourceDatasetCount": 8,
    "versionCount": 104
  },
  "datasets": [
    {
      "dataset_id": "cn-stock-daily",
      "label": "A股日线",
      "description": "A 股全市场日线行情与复权执行映射",
      "sourceDatasetIds": ["stock_daily", "fq_factor"],
      "tables": ["stock_daily_v", "stock_daily_qfq_v", "stock_daily_hfq_v"],
      "schedule": "每日 07:00",
      "versionCount": 28,
      "latestVersion": "2026-11-04-v8",
      "latestPublishedAt": "2026-11-04T20:58:40+08:00",
      "activeVersion": "2026-11-04"
    }
  ],
  "latestRun": {
    "id": 335,
    "status": "success",
    "started": "2026-11-04T21:07:44+08:00",
    "stopped": "2026-11-04T21:07:54+08:00",
    "result": "…",
    "progress": {}
  }
}
```

`activeVersion` 来自最近成功任务的 progress。没有 progress 时为 `null`，前端显示
“尚无可追踪基线”，不用最新发布时间版本冒充当前使用版本。

### 9.2 `GET /api/datasets/publish`

保留现有行为，扩展返回：

```json
{
  "success": true,
  "task": {
    "id": 336,
    "status": "running",
    "started": "…",
    "stopped": null,
    "result": null,
    "progress": {}
  },
  "eta": {
    "available": true,
    "lowSeconds": 2,
    "highSeconds": 6,
    "basisRuns": 5
  }
}
```

旧任务 `progress` 为空时返回 `null`。

### 9.3 `GET /api/datasets/publish/history`

查询参数：

- `limit`，默认 30，最大 100；
- `status`，可选；
- `trigger`，可选 `manual / scheduled`。

返回最近发布任务的摘要。触发方式由 `TaskRun.kwargs` 中的 source 或任务名推导：

- `手动发布数据集` 为 `manual`；
- `DATASET_AUTO_PUBLISH` 对应调度记录为 `scheduled`。

### 9.4 `POST /api/datasets/publish`

默认发布全部：

```json
{}
```

指定重试：

```json
{
  "dataset_ids": ["cn-etf-daily"]
}
```

新增校验：

- `dataset_ids` 必须是数组；
- 每个 ID 必须在 `AUTO_PUBLISH_DATASETS` 中；
- 不允许空数组；
- 已有运行中的发布时沿用当前 202 响应，不重复提交。

`auto_publish_job(dataset_ids=None)` 接受可选列表，并只运行匹配的数据集。

### 9.5 `GET /api/datasets/versions`

保持现有契约。数据集中心首次实现直接使用当前版本列表；版本记录页在浏览器内
按 dataset ID 过滤。版本超过 500 时再增加服务端分页，不在本轮提前实现。

## 10. 数据集目录

在 `dataset_auto_publish.py` 增加公开只读函数：

```python
def published_dataset_catalog() -> list[dict]:
    ...
```

该函数返回 UI 所需的安全元数据，不返回内部日期对象、数据库连接或异常对象。

当前 6 个发布数据集的展示名称固定为：

1. `cn-stock-daily`：A股日线；
2. `cn-etf-daily`：ETF 日线；
3. `cn-stock-dimensions`：股票基础维度；
4. `cn-sw-industry`：申万行业；
5. `cn-index-daily`：指数日线；
6. `cn-stock-financials`：财务数据。

底层 8 个 CSV 数据源继续以 `stocks.csv_archive.DATASET_REGISTRY` 为权威来源，
页面只显示总数，不在前端写死。

## 11. 前端设计

### 11.1 文件

- 修改 `frontend/index.html`：
  - 新增导航；
  - 新增 `section#dataset-center`；
  - 移除“数据更新”中的发布卡片；
  - 引入 `frontend/js/dataset-center.js`。
- 新增 `frontend/js/dataset-center.js`：
  - 独立页面状态与轮询；
  - 概览 API；
  - 版本列表；
  - 运行历史；
  - 错误详情抽屉；
  - 定向重试。
- 修改 `frontend/styles.css`：
  - 数据集中心指标、进度轨道、状态表、抽屉和响应式样式。

### 11.2 视觉规范

- 沿用现有 Stock Data 深色/浅色主题变量；
- 状态不能只依赖颜色，必须同时有文字和图标；
- 表格容器负责横向滚动，不能撑宽页面；
- 桌面端显示完整阶段列；
- 窄屏时阶段轨道横向滚动，数据集表格横向滚动；
- 错误详情使用右侧抽屉，不中断当前轮询；
- 不把阶段卡片嵌套在卡片中。

### 11.3 轮询

- 页面加载时请求 `/api/datasets/overview`；
- 若有 queued/running 发布任务，每 1 秒请求 `/api/datasets/publish?task_id=...`；
- 空闲时每 10 秒刷新概览；
- 页面隐藏时停止高频轮询，恢复可见后立即刷新；
- 网络失败连续 3 次后显示“状态未知”，后台任务不被判定失败；
- 切换“版本记录”和“运行历史”不会停止当前发布进度轮询。

### 11.4 操作

- `发布全部数据集`：POST 空 JSON。
- `只重试失败项`：从当前 progress errors 中提取 dataset IDs，POST
  `dataset_ids`。
- `打开 Manifest`：调用现有版本详情接口。
- `复制诊断摘要`：只复制任务、数据集、阶段、错误码、错误摘要和建议。

## 12. 兼容与降级

- 旧 `TaskRun` 没有 progress：运行历史显示最终结果，阶段区显示“该历史任务没有
  阶段明细”。
- 概览接口读取版本失败：数据集清单仍显示，版本字段显示“读取失败”。
- Helix 状态读取失败：数据集本地发布状态仍显示，远端列显示错误，不把整个页面
  判为失败。
- 进度写入失败：日志 warning，发布继续。
- 发布线程在进程退出时中断：ManualJobView 的 orphan 逻辑继续生效；页面显示
  `INTERRUPTED`。

## 13. 安全

- 页面无任意 dataset ID 绕过：后端重新校验允许列表。
- 错误 detail 在入库前截断到 4000 字符。
- API 不返回环境变量、请求头、密码、token、Cookie。
- Helix 凭据只以“已配置/未配置”状态展示。
- Manifest 原文接口保持现有只读行为。
- 复制诊断不包含完整 traceback。

## 14. 可观测性

每次发布记录：

- run id；
- 触发方式；
- 总耗时；
- 每个数据集的阶段耗时；
- 新发布、复用、跳过、失败数量；
- 错误码分布；
- 共享结构快照耗时；
- 并发 worker 数。

日志至少包含：

```text
[自动发布] run=336 stage=prepare status=success elapsed=0.12s
[自动发布] run=336 dataset=cn-stock-daily stage=quality status=success elapsed=2.31s
[自动发布] run=336 summary elapsed=9.72s published=0 unchanged=6 failed=0
```

## 15. 测试策略

### 15.1 后端单元测试

- Reporter 初始快照包含 6 个数据集和正确步骤总数；
- Reporter 在并发线程更新时不丢状态；
- Reporter 持久化失败不影响发布；
- 阶段状态只允许合法值；
- 错误分类映射正确；
- 百分比在结束时为 100；
- 旧任务无 progress 返回 null。

### 15.2 发布链测试

- 6 个数据集全部成功时 overall 为 success；
- 一个失败、其余成功时 overall 为 partial_failure；
- 全部失败时 overall 为 failed；
- 全部 skipped 时 overall 为 skipped；
- 指定 `dataset_ids` 时只执行目标数据集；
- 未知 dataset ID 返回 400；
- 运行中重复 POST 返回现有任务。

### 15.3 API 测试

- overview 返回 publishDatasetCount=6、sourceDatasetCount=8；
- 版本总数来自数据库；
- latestRun 带 progress；
- history 支持 limit 和 status；
- serialize_run 不因损坏 JSON 崩溃；
- 版本读取失败不会清空数据集列表。

### 15.4 前端验证

- 导航切换到数据集中心；
- 6 行发布数据集始终显示；
- 运行中状态每秒刷新；
- 阶段、数据集和百分比同步变化；
- 部分失败显示错误条；
- 错误抽屉展示错误码、阶段、建议与技术详情；
- 只重试失败项发送正确 dataset IDs；
- 版本记录和运行历史页签可切换；
- 桌面和窄屏无内容重叠或页面横向撑宽。

### 15.5 回归验证

完成后必须运行：

```bash
cd backend
./venv/bin/python manage.py test stocks
./venv/bin/python -m compileall -q stocks
cd ..
git diff --check
```

并通过真实发布任务验证：

- 发布接口成功；
- 6 个数据集都在进度快照中出现；
- 页面在发布过程中显示阶段更新；
- 发布结束后历史记录可回看；
- 上一次完整发布 6 个数据集全部 unchanged。

## 16. 实施顺序

1. TaskRun progress 字段与 Reporter；
2. scheduler 任务上下文与序列化；
3. 发布链阶段埋点与错误分类；
4. 发布目录、overview 和 history API；
5. 定向重试；
6. 独立页面 HTML/CSS/JS；
7. 导航迁移并删除旧发布卡片；
8. 自动化测试与真实浏览器验证；
9. 重载后端并执行一次真实发布。

## 17. 验收标准

- 导航存在“数据集中心”；
- 页面始终显示 6 个发布数据集；
- 页面明确区分 6 个发布数据集和 8 个底层 CSV 数据源；
- 发布过程中可看到每一步和每个数据集状态；
- 完成时显示阶段耗时、结果统计和 ETA 依据；
- 错误可按数据集和阶段定位；
- 支持只重试失败数据集；
- 自动发布和手动发布共享进度与历史；
- 历史旧任务不因缺少 progress 而报错；
- 全量后端测试通过；
- 真实发布任务成功且页面与 API 状态一致。
