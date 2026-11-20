# 数据装载进度条设计

> 状态：已确认设计，待实现。

## 目标

在 stockdata 队列卡片的「数据装载（CSV → ClickHouse）」区域增加一条可视化进度条，让用户能直接看出装载任务处于哪个阶段、整体完成了多少，以及 ClickHouse 导入是否仍在进行。

## 展示设计

- 进度条放在 `queueLoadStatus` 与 `queueLoadMetrics` 之间。
- 左侧显示当前阶段名称，右侧显示整体百分比。
- 运行中使用主题色进度条；ClickHouse HTTP 导入期间叠加横向流动的高光，表示任务仍在进行。
- 已完成显示 100%，失败时保留最后进度并使用错误色，排队时显示 0% 或排队态。
- 进度条使用 `role="progressbar"`、`aria-valuemin`、`aria-valuemax`、`aria-valuenow` 和可读的 `aria-valuetext`。
- 保留现有装载状态文案、指标和待执行队列，不改变「立即装载」「重新装载」交互。

## 进度模型

后端继续通过现有装载 job 快照提供 `stage`、`percent`、文件计数和时间字段。各阶段使用有上限的权重区间，避免某阶段完成后整体百分比倒退：

| 阶段 | 整体区间 | 推进依据 |
|---|---:|---|
| 开始/准备 | 0–5% | 任务创建与快照开始 |
| 合并 CSV | 5–55% | 已处理文件 / 总文件 |
| 打包 `all.csv` | 55–70% | 已打包文件 / 总文件 |
| 导入 ClickHouse | 70–92% | 阶段开始时固定为 70%，响应成功后进入 92% |
| 提交归档文件 | 92–99% | 已提交文件 / 总文件 |
| 完成 | 100% | 导入和提交均已成功 |

ClickHouse 使用单次流式 HTTP INSERT，当前接口不提供可可靠对应的行级完成度。因此导入阶段不伪造持续增长的百分比，而用流动高光表达“仍在执行”。导入成功后再推进到提交阶段。

前端只在 running 状态展示进度条；queued、completed、failed 使用明确终态。百分比必须夹在 0–100 之间，缺失值按 0 处理。

## 数据流与组件

1. `_run_daily_load_pipeline` 内的 `_update/_stage` 和现有文件级 `progress_callback` 将阶段、百分比和文件计数写入 job；同一 job 的百分比只增不减。
2. `_serialize_load_job` 继续输出统一字段，不新增跨模块契约。
3. `load-progress-ui.js` 提供纯函数 `progressState(job)`，负责阶段标签、百分比、模式（determinate/indeterminate）和可访问文本。
4. `status-update.js` 在 `renderLoadPipeline` 中同步进度条的宽度、ARIA 属性、颜色状态与流动状态。
5. `index.html` 和 `styles.css` 只负责结构与主题化展示。

## 错误处理

- `job` 缺失时隐藏进度条，保持现有“未启动/待装载”文案。
- 失败时进度条保留最后有效百分比并切换错误色；状态文案仍展示失败原因和重试入口。
- 异常或缺失 `percent` 不得产生 `NaN`、负宽度或 ARIA 非法值。
- 进度更新不得影响装载后台任务；展示异常只影响 UI。

## 测试

- 前端纯函数测试：各阶段百分比、0–100 夹取、运行/完成/失败/排队状态、流动导入态。
- 页面结构测试：进度条存在且具备完整 ARIA 属性。
- 后端定向测试：阶段回调推进百分比、百分比单调不倒退、导入完成进入提交与 100%。
- 验证命令：`node --test frontend/tests/load-progress-ui.test.js`、相关 Django 装载队列测试、`git diff --check`。

## 非目标

- 不展示 ClickHouse 内部 SQL 执行行级进度。
- 不重构下载队列或数据集归档流程。
- 不新增独立实时推送通道，仍沿用现有轮询快照。
