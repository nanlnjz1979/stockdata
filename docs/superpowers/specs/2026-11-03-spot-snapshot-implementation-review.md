# 《全市场日终快照（SPOT_SNAPSHOT_Update）》实现代码审查

| 项目 | 内容 |
|---|---|
| 审查日期 | 2026-11-03 |
| 审查对象 | `backend/stocks/spot_snapshot.py`、`backend/stocks/tasks/spot_snapshot_update.py`、`backend/views/spot_snapshot_api.py`、`backend/stocks/tests/test_spot_snapshot.py`、`frontend/js/spot-snapshot.js` 及五处注册改动 |
| 审查依据 | `2026-11-03-spot-snapshot-design.md`（修订稿）、`2026-11-03-spot-snapshot-design-review.md`（审核意见）、`2026-11-03-spot-snapshot-code-audit.md`（设计复核） |
| 审查方式 | 逐函数对照设计不变量与既有链路代码；关键结论均以可复现脚本验证，不靠静态推断 |
| 总体结论 | **设计落地质量高，6 个 P0 中 5 个已在代码层真正关闭；但有 3 个 P1 缺陷会让「任务成功」不等于「数据可信」，建议修完再开生产调度** |
| 修复状态 | **2026-11-03 已修复 P1-1/P1-2/P1-3 与 P2-1～P2-3、P2-4（文档）、P2-5；新增 23 个回归测试，全套 1659 个测试连续三轮通过** |

## 总评

实现与设计的骨架是吻合的，而且做到了几件不容易的事：

- 分页完整性不是「取完就算」，而是**逐页校验非末页必须满页 + total 漂移检测 + 累计条数必须等于 total**（`spot_snapshot.py:238-308`）。这比设计要求的更严。
- 落盘不写 `data/daily_append`，批次目录与 16:30 增量的缺口判定天然隔离，第 4 条不变量成立。
- 装载主路径在任务内主动提交，`finalize` 只做幂等恢复，不承担保证（`spot_snapshot_update.py:291`）。
- `recover_batches()` 对 `queued/running` 的 LoadJob 会跳过，不会重复提交（`spot_snapshot.py:912-917`）。
- 价格尺度校验复用了 `stocks.price_scale.is_amplified()`，且历史收盘价是**一条批量 SQL** 取回，不是 5000 次点查（`spot_snapshot.py:530-554`）——这是设计复核 N-2 里点名要做的，做对了。
- 单测 50 个全通过；与相邻模块联跑 129 个测试也全通过。

但有三处「看起来安全、实际不成立」的逻辑，会让失败被报成成功。这些是本次审查的主要发现。

---

## P1 — 建议修复后再开生产调度

### P1-1 `_verify_task_binding()` 在任务表读不出来时返回成功

`backend/stocks/tasks/spot_snapshot_update.py:309-345`

设计第 3 条不变量写的是「任务返回成功时，必须已经创建并持久化一个 LoadJob，且任务记录可查到 `load_job_id`」。实现里：

```python
try:
    bound = Task.objects.filter(task_id=self.task_id).values_list("load_job_id", flat=True).first()
except Exception as exc:  # noqa: BLE001
    logger.warning("[快照] 回查任务装载状态失败 task=%s: %s", self.task_id, exc)
    return True          # ← 查不到就当成功
```

实测（模拟任务表查询抛错）：

```
result = True  (expected False per design invariant)
```

`load_job_id` 回填是尽力而为的（`_update_task_load_state` 内部吞异常），所以「回填失败」不是理论情况。当 SQLite 锁住、迁移未完成或磁盘异常时，任务会被记成「成功」，而任务行上没有 `load_job_id`——界面显示成「下载完成但没入库」，恢复器也不知道该找哪个 job。这正是设计第 3 条不变量要防的情况，实现把它放过了。

**建议**：查询异常时 `record_error()` 后 `return False`，让队列重试或恢复器接管；只在「查得到且等于 job_id」或「查得到且为空且补写成功」时返回 True。

### P1-2 `_resume_existing()` 不检查已有 LoadJob 是否在途，会重复提交装载

`backend/stocks/tasks/spot_snapshot_update.py:132-160`

`recover_batches()` 处理得很对：先查 manifest 里的 `load_job_id`，若对应 LoadJob 是 `queued/running` 就跳过（`spot_snapshot.py:912-917`）。但任务侧的 `_resume_existing()` 没有这道判断：

```python
with snapshot.batch_lock(batch_id):
    job_id = snapshot.submit_load(manifest, task_id=self.task_id or "")   # 无条件重提
```

实测：manifest 已是 `state=loading`、`load_job_id=job-1`（可能仍在跑），`_resume_existing` 依然注册了一个新的 LoadJob。

后果不是「多一条日志」：装载链路是**单并发**的（`_active_merge_job_id`），重复提交会把当前批次排到队尾，而 `start_load_pipeline` 的排队上限 `MAX_PENDING_LOAD_JOBS` 很小。同时同一个 `append_path` 被两个 job 先后处理，`clear_snapshotted_pending` 会按 sha 比对删文件，第二次可能删不到或删到已合并过的文件。

触发路径很现实：16:45 手动补抓同一天 → `find_batch` 命中 15:45 的 `loading` 批次 → 直接重复提交。

**建议**：`_resume_existing` 复用 `recover_batches` 的判定逻辑——先查 LoadJob 状态，`queued/running` 直接返回成功（幂等），`completed` 走 `_bind_completed`，只有 `failed`/缺失才重提。

### P1-3 `verify_quote_date()` 的日期证明在 `f124` 缺失时形同虚设

`backend/stocks/spot_snapshot.py:846-867`

实现把「行情日期证明」建立在 `f124` 上，判据是：

```python
total = sum(classification.quote_dates.values())
matched = classification.quote_dates.get(target_date.isoformat(), 0)
if matched == 0:  return "…"
if matched < total: return "行情日期混杂…"
```

问题在 `total` 的定义：它是**「带得上 f124 的行数」**，不是批次的行数。`normalize_row` 对 `f124` 缺失并不报错（`_quote_moment` 返回 `None`，行照样进 `valid`），于是这些行根本不进 `quote_dates`。

实测：

```
5000 个 valid 行，只有 1 行带 f124
verify_quote_date -> None   （判定为通过）
```

也就是说：**东财一旦不再返回 `f124`，或者只对部分股票返回 `f124`，日期证明会自动退化成「有一行对得上就算过」**，而这正是设计 P0-2 要防的那种「没证明数据属于目标交易日」。

雪上加霜的是，`evaluate_gate()` 的入参里根本没有 `quote_dates`（`pool_size/total_reported/raw_rows/price_scale_rejected/no_reference`），所以「带日期的行占比」这个比例**在整条链路里没有任何地方把关**。

对照设计复核 N-2 的结论：`f18`（昨收）就在请求字段列表里（`SPOT_FIELDS` 含 `f18`），但**代码里从头到尾没有用过它**（`rg f18` 只命中注释和字段常量）。`f18` 与库内上一交易日收盘价相等、`f2` 与之不等，正是「这是今天的收盘」的决定性判据，且不依赖对第三方字段语义的猜测。

**建议**（二选一或都做）：

1. 把日期证明的判据从「行数比例」改成「**基准股对账**」：取若干只基准股，用 `f18` 与 `f2` 分别和 `stock_daily` 上一交易日的 `close` 比对，`f18 == prev_close and f2 != prev_close` 才算「今天的收盘」；
2. 至少给 `verify_quote_date` 加一条硬门槛：**带 `f124` 的行数必须达到 `valid` 行数的某个比例**（例如 90%），否则整批失败。这样 `f124` 哪天消失或被裁掉，批次会显式失败而不是悄悄放行。

---

## P2 — 建议一并处理

### P2-1 「无法解释缺失」的双门槛用了 AND，与注释宣称的意图相反

`backend/stocks/spot_snapshot.py:823-828`

注释说「比例防大面积缺失，绝对条数防股票池大时少量缺失被比例稀释」。但代码是：

```python
if (missing_ratio > MAX_UNEXPLAINED_RATIO and unexplained_count > MAX_UNEXPLAINED_COUNT):
```

AND 意味着**两个条件都超才失败**。实测：

| 股票池 | 未解释缺失 | 比例 | 结果 |
|---|---|---|---|
| 1000 | 60 | 6.00% | FAIL |
| 5577 | 60 | 1.08% | FAIL |
| 20000 | 60 | 0.30% | **pass** |
| 20000 | 200 | 1.00% | **pass** |

池子越大，比例越被稀释，同样 60 只缺失反而更容易通过——与注释的意图正好相反。注释说的「绝对条数防稀释」，用 AND 是做不到的（AND 只会让稀释更严重）。

单测 `test_large_pool_small_unexplained_fails_on_count` 只覆盖了池 5000 / 缺失 60 这一组，恰好在两侧都超的区间里，所以测试通过掩盖了逻辑方向的问题。

**建议**：改成 OR（任一超限即失败），或明确把注释改成「两个条件同时超才认为是大面积故障」。按现在的阈值（0.5% / 50 条）和当前池 5577、实测缺失约 8 只来看，OR 的口径不会误伤。

### P2-2 `needs_attention` 是终态，但没有复位入口

`spot_snapshot.py:918-921` 会把重试超限的批次标成 `needs_attention`。之后：

- `recover_batches()` 只扫 `ready/loading/load_failed`，不再看这个批次；
- `find_batch()` 仍会返回它，于是手工补抓同一天会走进 `_resume_existing` 的 `state not in ("ready","loading","load_failed")` 分支，任务失败并提示「需人工处理」；
- 仓库里**没有任何重置或删除批次的接口**（`rg delete_batch|reset_batch|remove_batch|purge` 无命中）。

也就是说，一次装载失败超限后，那一天的快照**永久卡死**，只能人工改目录里的 `manifest.json`。

**建议**：加一个管理接口（`POST /api/stocks/spot-snapshot/batches/<id>/retry`），把 `needs_attention` 退回 `ready` 并重置 `load_attempts`。

### P2-3 manifest 状态机里 `failed` / `expired` / `load_failed` 三个状态从未被写入

实测扫描全部写入点：

| 状态 | 被写入 | 被引用 |
|---|---|---|
| `ready` | 是（`spot_snapshot.py:678`） | 是 |
| `loading` | 是 | 是 |
| `completed` | 是 | 是 |
| `needs_attention` | 是 | 是 |
| `load_failed` | **否** | 是 |
| `failed` | **否** | **否** |
| `expired` | **否** | **否** |
| `building` | **否** | **否** |

设计 §3.4 定义的 8 状态机，实际只有 4 个状态可达。`load_failed` 被 `recover_batches()` 扫描却永不产生——LoadJob 失败时 manifest 仍停在 `loading`，靠 `recover_batches` 查 LoadJob 状态来识别，逻辑上能跑通，但状态机文档与实现不符，排查时会误导。

**建议**：要么让 LoadJob 失败回调时写 `load_failed`，要么在文档里注明这三个状态是「预留，当前不产生」。

### P2-4 快照行的成交量/换手率精度低于增量链路

`spot_snapshot.py:403-440`

- 成交量：`f5`（手）× 100 → 股。实测对比 `data/daily/003816.csv` 的 2026-11-03 行：库里 `204535522` 股（不是整百），快照算得 `204535500` 股，**差 22 股**。
- 换手率：`f8` 只有 2 位小数。库里存 `0.005195451301231701`（9 位），快照得 `0.0052`，相对误差约 0.088%。

合并时 `SOURCE_PRIORITY` 里 `pending(30) > formal(10)`，快照批次作为 pending 会**覆盖**同一天增量写入的行。所以同一天里，只要快照跑过，该股票的成交量/换手率就是快照那份低精度值。

金额与 OHLC 是精确的，所以问题局限在两个字段。17:00 巡检目前不校验成交量/换手率（`integrity_rules.py` 只查价格与负成交量），暂时不会被拦下，但数据精度确实比增量链路差一档。

**建议**：在字段映射文档里写明这两个字段的精度来源与已知误差；或者让快照不覆盖已有行（`pending` 优先级问题需要单独评估）。

### P2-5 `f18` 请求了却没用

`SPOT_FIELDS` 含 `f18`（`spot_snapshot.py:73`），但代码里没有任何地方读它。带着一个不用的字段请求是纯粹的浪费，也说明 P1-3 那条更稳的日期证明路径没被走通。见 P1-3 建议 1。

---

## P3 — 观察项，暂不阻塞

- **调度注册**：五处齐全（`tasks/__init__.py` 的 `__all__` + `TASK_CLASSES`、`tasks/scheduler.py` 的 `tasks` 映射 + `BUILTIN_SCHEDULES`、`schedule_configs.py` 的 `DEFAULT_CONFIGS`），P0-1 确实关闭了。实测 `register_schedules()` 返回 `enabled=17`，新计划已入表。
- **CSV 契约**：实现写 `2026-11-03 00:00:00`，真实 `data/daily` 写 `2026-11-02`。实测走真实归一化 `_normalise_row` 后输出 `2026-11-03`，**兼容**（`_normalise_date` 会取 `value[:10]`）。
- **`proxies={"http": None, "https": None}`**：与仓库既有写法（`stock_no_trade.py:154`、`restore_import.py:162`）一致，确认为「绕过环境代理」而非误配。
- **北交所**：`_classify_absent` 把 BJ 缺失单列 `bj_unverifiable`，只告警不阻断（`spot_snapshot.py:518-521`），设计复核 N-4 的随机整批失败风险已规避。
- **退市股**：实测股票池 5577 只与 339 只已确认退市**无交集**，所以「池里没排退市股」这条设计要求当前是满足的——但 `_load_pool()` 里并没有显式排除退市股，是巧合而非显式约束。建议补一行过滤，避免将来退市股留在 `stock_info` 缓存里时突然大面积缺失。
- **无成交名单覆盖**：`_load_no_trade_codes` 只查 `trade_date=target_date`，而 `StockNoTradeDaily` 由 15:10 的腾讯链路写、且只覆盖 sh/sz（`stock_no_trade.py:342`）。15:45 的快照依赖 15:10 的采集结果，中间隔 35 分钟，当日 15:10 之后才停牌的股票会落到「无法解释」。当前阈值（P2-1 修好后为 OR）下 8/5577 ≈ 0.14% 仍会通过，但值得在文档里写明这个时间差依赖。
- **接口连通性**：本次审查沙箱无法访问东财（`82.push2.eastmoney.com` 等 5 个主机全部 `RemoteDisconnected`），**未能做端到端实拉**。分页上限 100、`f124` 时间语义、`f5/f8` 单位等结论沿用 2026-11-03 收盘后的实测记录（见 `2026-11-03-spot-snapshot-code-audit.md` §7），未经本次复验。上线前建议在服务进程所在主机上重跑一次全量分页，确认 60 页能取满 5927 条。

---

## 验证记录

```
python manage.py test stocks.tests.test_spot_snapshot
  → Ran 50 tests, OK

python manage.py test stocks.tests.test_spot_snapshot stocks.tests.test_route_snapshot
                    stocks.tests.test_scheduler_bootstrap stocks.tests.test_load_queue
                    stocks.tests.test_retry_load_status
  → Ran 129 tests, OK
```

缺陷复现脚本（全部在 `backend/` 下用 `manage.py shell` 执行）：

| 编号 | 现象 | 复现结果 |
|---|---|---|
| P1-1 | 任务表查询抛错时 `_verify_task_binding` | `result = True`（应为 False） |
| P1-2 | `_resume_existing` 遇已有 `loading` 批次 | `submit_load` 被调用 1 次，注册了第二个 LoadJob |
| P1-3 | 5000 行仅 1 行带 `f124` | `verify_quote_date -> None`（判定通过） |
| P2-1 | 池 20000 / 缺失 60 | `pass`（AND 逻辑下未被拦下） |
| P2-3 | 扫描 manifest 状态写入点 | `load_failed`/`failed`/`expired`/`building` 均无写入 |

---

## 结论与建议顺序

设计里的 6 个 P0：**P0-1（调度注册）、P0-3（批次原子性）、P0-4（装载交接）、P0-5（价格尺度）、P0-6（股票池完整性）在代码层已真正关闭**；**P0-2（目标交易日证明）只做了一半**——`f124` 路径写好了，但判据在 `f124` 缺失时退化（P1-3），且更稳的 `f18` 对账路径没走（P2-5）。

建议顺序：

1. **P1-3 + P2-5**：日期证明改硬（`f18` 基准股对账，或给 `f124` 覆盖率加门槛）。这一条不修，P0-2 就还不能算关闭。
2. **P1-1**：任务表读失败不许报成功。
3. **P1-2**：`_resume_existing` 先查 LoadJob 状态再决定是否重提。
4. **P2-1**：双门槛改 OR，并补一个「池子变大时同比例缺失也会失败」的测试。
5. **P2-2 / P2-3**：补批次重置接口 + 让状态机文档与实现一致。
6. **P2-4**：在字段映射里写明精度差异。

修完 1–3 就可以开生产调度（`DEFAULT_CONFIGS['SPOT_SNAPSHOT_Update']['enabled']` 已是 `True`，**建议在修完前先置为 `False`**，避免带缺陷的批次写进 `stock_daily`）。P2 各项可在灰度期内处理。


---

## 修复记录（2026-11-03）

本节记录上述问题的实际修复，供复核。

### P1-1 任务表读失败不再报成功

`backend/stocks/tasks/spot_snapshot_update.py` — `_verify_task_binding()`

查询抛异常时改为 `record_error()` + `return False`；补写 `load_job_id` 那一支
同样在失败时记原因并返回 False。现在只有「查得到且等于 job_id」或「查得到且
为空、补写成功」两种情况返回 True。

### P1-2 同日批次不再重复提交装载

`backend/stocks/tasks/spot_snapshot_update.py` — `_resume_existing()`

新增 `_existing_load_job()`：补提交前先查 manifest 里的 `load_job_id` 对应的
LoadJob 状态。

- `completed` → 补 manifest 状态并走 `_bind_completed()`；
- `queued` / `running` → 幂等返回成功，**不重复提交**；
- `failed` / 查不到 → 才重提。

同时补上了任务路径上缺失的重试上限判断（`load_attempts >= MAX_LOAD_ATTEMPTS`
直接失败，转人工）。

### P1-3 行情日期证明加硬，并接上昨收对账

`backend/stocks/spot_snapshot.py`

1. 新增 `MIN_QUOTE_DATE_COVERAGE = 0.90` 与 `quote_date_coverage_error()`：
   带 `f124` 的行必须覆盖 ≥90% 的有效行，否则日期证明不成立。
   原来「5000 行只有 1 行带 f124 也能通过」的情况现在会被明确拒绝。
2. 新增 `verify_prev_close_alignment()`——**用 `f18`（昨收）做独立对账**：
   `f18 == 库里的上一交易日收盘价` 且 `f2 != 它` 才算「今天的收盘」；
   收盘价仍等于上一交易日收盘价的，整批拒绝。这条路径不依赖对第三方时间字段
   语义的猜测，是 `f124` 失效时的兜底。
3. `NormalizedRow` 新增 `prev_close` 字段承载 `f18`。
4. 任务层（`_build_batch`）的判定顺序调整为：`f124` 覆盖充足 → 走原判据；
   覆盖不足 → 强制走昨收对账；两条都不成立 → 整批失败。

### P2-1 「无法解释缺失」双门槛不再被大池子稀释

`backend/stocks/spot_snapshot.py` — `evaluate_gate()`

原来是 `比例超 且 条数超`（AND）。现在：

- 条数超 `MAX_UNEXPLAINED_COUNT`（50）→ 一律拦下（**这才是防稀释的那一道**）；
- 比例超 `MAX_UNEXPLAINED_RATIO`（0.5%）**且**缺失量 ≥ `MIN_UNEXPLAINED_COUNT_FOR_RATIO`（5）→ 拦下。

加最小条数这一档，是因为纯 OR 会让 10 只的小池子缺 1 只（10%）就整批失败。
按现阈值，池 5577 下比例门槛实际约 28 条、条数门槛 50 条，实测基线约 8 只
（0.14%），余量充足。

### P2-2 批次复位入口

`backend/stocks/spot_snapshot.py` 新增 `reset_batch()`；对外接口
`POST /api/stocks/spot-snapshot/batches/<batch_id>/reset`
（`backend/views/spot_snapshot_api.py`，路由已登记进
`backend/stocks/tests/test_route_snapshot.py` 的基线）。

前端 `frontend/js/spot-snapshot.js` 在「需人工 / 装载失败」两态显示复位按钮，
`frontend/index.html` 补了表头，`frontend/styles.css` 补了样式。

### P2-3 状态机与实现对齐

- 新增 `mark_batch_load_failed()`：`recover_batches()` 发现 LoadJob 失败时，
  先把 manifest 写成 `load_failed` 再重提。之前 `load_failed` 只被读、从不被写。
- 模块文档里的状态机改为标注「实际可达状态」，并说明 `building` / `failed` /
  `expired` 目前不产生及原因。

### P2-4 精度差异写进代码注释

`backend/stocks/spot_snapshot.py` 的字段常量处写明：成交量因 `f5` 以「手」为
单位只有整数，×100 后必是 100 的倍数（2026-11-03 差 22 股）；换手率 `f8` 只有
2 位小数，相对误差约 0.088%。并说明合并时 pending 优先级更高，快照行会覆盖
同一天增量写入的行。

### P2-5 `f18` 从「请求了不用」变成真正使用

见 P1-3：`f18` 现在承载昨收对账，是 `f124` 失效时的日期证明路径。

### 附带修正

`_load_pool()` 显式排除已确认退市的代码（设计 §4.1 的要求）。此前是隐式成立
——实测池 5577 只与 339 只已确认退市无交集，属缓存内容恰好如此，不是代码保证。

### 验证

```
stocks.tests.test_spot_snapshot                     73 tests, OK（新增 23 个）
stocks.tests.test_route_snapshot                    OK（路由基线已登记新路由）
stocks.tests.test_spot_snapshot + 相邻 4 个模块      152 tests, OK
全量 stocks                                        1659 tests, OK × 3 轮
```

新增回归测试覆盖：行情时间稀疏被拒、覆盖率门槛、昨收对账的通过/拒绝/样本
不足/口径不一致、任务绑定失败的四条分支、`_resume_existing` 的在途/排队/
已完成/失败/超限五条分支、阈值稀释、批次复位、`load_failed` 写入。
