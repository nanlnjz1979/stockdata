# 申万指数缺口修复设计

## 背景

数据巡检可以发现 `sw_index` 的整日缺失，但现有修复逻辑只理解带股票代码的 finding，
因此会跳过 `__dataset__` 中的 `sw_index_missing_date`，不会生成任何申万修复动作。
这会造成 2026-10-15 的指数数据缺失继续影响后续 20 日动量状态；同时，
`sw_congestion` 仍可能有数据，所以页面会出现“成交额占比可显示、指数动量未知”的混合状态。

## 目标

1. 巡检修复接口能识别 `sw_index_missing_date` 并返回申万专用修复动作。
2. 申万修复复用现有“抓取 -> CSV 增量 -> 合并/装载 ClickHouse -> 装载后复核”链路。
3. 申万动作不生成 `STOCK_Update`，不伪造估算行情。
4. 数据源返回空结果时，结果必须是 `still_missing`/“数据源未提供”，不能误报修复成功。
5. 页面能区分股票补数、申万指数修复和需要人工确认的缺口。

## 方案

在 `stocks.tasks.sw_akshare_update` 增加面向缺失日期的公开入口。入口接收日期列表，
拒绝空日期，若已有更新运行则返回冲突；否则启动同一后台更新线程，并将缺口日期作为
补洞目标。修复流程仍由现有 `_fetch_symbol`、`_append_records_by_code`、
`_load_into_clickhouse` 和 `_verify_sw_index_gaps` 完成。

`stocks.integrity_repair.build_repair_tasks` 只负责股票任务和动作预览：解析数据集 finding
中的 `sw_index_missing_date`，返回 `sw_index_missing_dates` 与 `sw_index_repair_required`，
但不把日期当作股票代码。`IntegrityRunRepairView` 在确认执行时调用申万专用入口，并把
启动结果合并到响应；股票任务继续沿用原有 dry-run/确认流程。

## 状态与错误处理

- 申万修复启动成功：返回 `sw_index_repair.started=true` 及日期列表。
- 已有更新运行：返回未启动和明确原因，不创建重复任务。
- 数据源没有返回缺口日期：后台状态保留 `still_missing`，接口/页面提示“数据源未提供，需人工确认”。
- 抓取或装载异常：进入现有 `failed` 状态，不清理未装载的增量文件。
- 不写入估算值、不用前后日期插值填充正式行情。

## 测试

- 数据集 finding 能提取 `sw_index_missing_date` 日期，并且不生成 `STOCK_Update`。
- 修复预览包含申万动作，普通股票 finding 仍生成股票任务。
- 申万专用入口能启动并透传缺口日期；已有运行时不重复启动。
- 空数据源经过装载后仍返回 `still_missing`，不能报告“已修复”。
- API 响应包含申万修复状态和人工确认提示。
