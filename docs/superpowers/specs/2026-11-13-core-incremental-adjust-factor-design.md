# 核心增量一键生成纳入股票复权因子

## 目标

让「核心日线 · 一键生成」覆盖「增量更新 → 复权因子更新 → 股票因子刷新」，避免用户误以为一键生成已经刷新了回测所需的复权因子。

## 范围

- 新增第 6 个阶段 `fq_factor`，顺序为：停牌名单 → 股票日线 → 指数日线 → ETF 日线 → 申万指数 → 股票复权因子。
- 复用 `AdjustFactorTask` 与手工按钮的任务生成口径：`force=True`，正式生成只入队，队列跑空后由现有 `finalize` 装载 `fq_factor`。
- `dry_run=1` 预览不算任务数：返回 `preview` 阶段并说明正式生成会刷新股票因子；不读取外部目录、不访问行情源、不写任务。
- 任一阶段失败只标 `partial`，不阻断后续阶段，不回滚已生成任务。
- ETF 复权因子的异步刷新链路不纳入本次队列阶段，仍保留手动按钮与 19:30 定时任务。

## 接口

`POST /api/stocks/update/core-incremental/generate` 的 `stages` 新增：

```json
{
  "key": "fq_factor",
  "label": "股票复权因子",
  "status": "success",
  "generated": 4800,
  "skipped": 0,
  "message": "生成 4800 个任务"
}
```

正式执行调用 `AdjustFactorTask.generate(taskID(), "", params={"force": True}, priority=1, conn=conn, dry_run=False)`；`dry_run` 不调用该任务。

## 界面

- 卡片标题、流程条、预览与执行文案明确包含股票复权因子。
- 流程条显示 6 阶段；`fq_factor` 阶段沿用现有状态标签和结果汇总。
- 不新增单独按钮；现有「股票因子刷新」按钮保留，用于只刷新因子的场景。

## 验收

- 成功响应包含 6 个阶段，`fq_factor` 位于最后，且顶层 `generated` 包含股票因子任务数。
- 正式执行向 `AdjustFactorTask.generate` 传 `force=True`、`dry_run=False`；预览不调用它。
- 股票因子失败时整体为 `partial`，前 5 阶段结果保留。
- 后端阶段测试、页面文案测试和核心增量前端作用域测试通过。
