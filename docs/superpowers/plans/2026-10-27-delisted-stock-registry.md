# 退市股票登记与停牌判定 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按 v1.3 设计落地退市主数据、无成交采集、健康看板判定、结构化 API 与内嵌管理界面。

**Architecture:** SQLite 保存退市登记、审计事件、无成交事实、采集覆盖和候选忽略；服务层集中处理校验、事务、乐观锁和候选快照；健康看板只消费已确认退市与完整覆盖事实；原生 JavaScript 在「数据健康」内提供登记簿子视图。

**Tech Stack:** Django 4.2、Django REST Framework、SQLite、requests、原生 JavaScript/CSS、Django TestCase、Node `--check`。

## Global Constraints

- 不自动同步交易所上市状态，只有 `confirmed` 记录影响健康统计。
- 一个代码保留一条当前记录，历史由 `delisted_stock_event` 保存。
- 页面不提供硬删除；DELETE 只保留给命令行/受控运维。
- 所有写操作与审计事件同一事务；写操作必须校验 `operator`。
- 更新/撤销使用 `expected_updated_at`；候选确认使用不可猜测的 `candidate_token`。
- 停牌候选只使用连续、完整覆盖的成功采集交易日。
- 北交所首版标记 `suspension_unknown`，不借用沪深覆盖。
- 未覆盖历史不能宣称为停牌或缺口；成功但零行仍是已知覆盖。
- 保留工作区所有既有修改，不切分支、不创建 worktree、不提交用户未提交内容。
- 后端命令统一使用 `backend/venv/bin/python manage.py ...`。

---

### Task 1: 模型、迁移、登记服务与管理命令

**Files:**
- Modify: `backend/stocks/models.py`
- Create: `backend/stocks/migrations/0018_delisted_stock_registry.py`
- Create: `backend/stocks/delisted.py`
- Create: `backend/stocks/management/commands/delisted.py`
- Create: `backend/stocks/tests/test_delisted_registry.py`

**Interfaces:**
- Produces: `DelistedStock`, `DelistedStockEvent`, `StockNoTradeDaily`, `StockNoTradeSyncRun`, `StockReviewDismissal`
- Produces: `create_pending(payload)`, `update_pending(code, payload)`, `confirm_delisted(code, payload)`, `revoke_delisted(code, payload)`, `delete_delisted(code, operator, confirm_code, dry_run)`, `list_events(code)`
- Produces: `DelistedConflict(code, message, details=None)` with `code` in `stale_record`, `candidate_stale`, `duplicate_code`

- [ ] **Step 1: 写模型与审计事务失败测试**

```python
class DelistedServiceTests(TestCase):
    def test_confirm_writes_record_and_event_atomically(self):
        item = create_pending({
            "code": "600200", "name": "江苏吴中", "market": "sh",
            "last_trade_date": "2025-12-29", "reason": "par_value",
            "evidence_url": "https://example.com/notice", "note": "连续无成交",
            "operator": "tester",
        })
        confirmed = confirm_delisted("600200", {
            "reason": "par_value", "evidence_url": "https://example.com/notice",
            "note": "已核对公告", "operator": "tester", "acknowledged": True,
            "expected_updated_at": item["updated_at"],
        })
        self.assertEqual(confirmed.status, "confirmed")
        self.assertEqual(list_events("600200")[0]["action"], "confirmed")

    def test_stale_update_is_rejected(self):
        item = create_pending({...})
        update_pending("600200", {... "expected_updated_at": item["updated_at"]})
        with self.assertRaises(DelistedConflict) as ctx:
            update_pending("600200", {... "expected_updated_at": item["updated_at"]})
        self.assertEqual(ctx.exception.code, "stale_record")
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_delisted_registry -v 2`
Expected: FAIL because models/service do not exist.

- [ ] **Step 3: 添加五张模型与 0018 迁移**

模型约束必须包含：`code` 唯一；合法 status/market/reason；`(trade_date, market, code)` 唯一；`(trade_date, market, attempt_no)` 唯一；事件索引 `(code, -created_at)`。

- [ ] **Step 4: 实现事务服务与管理命令**

`create_pending` 对重复代码返回 `duplicate_code`；`update_pending` 只允许 pending/revoked；`confirm_delisted` 要求 `acknowledged is True`、证据 URL、原因、说明和 operator；`revoke_delisted` 拒绝空白、纯空格和仅“误操作”；`delete_delisted` 在删除前写 `deleted` 事件且要求 dry-run 或 `confirm_code` 匹配。管理命令覆盖 add/list/confirm/revoke/history/remove。

- [ ] **Step 5: 运行测试和迁移检查**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_delisted_registry -v 2 && venv/bin/python manage.py makemigrations --check --dry-run`
Expected: PASS and “No changes detected”.

---

### Task 2: 无成交采集、覆盖护栏与调度

**Files:**
- Create: `backend/stocks/tasks/stock_no_trade.py`
- Modify: `backend/stocks/tasks/scheduler.py`
- Create: `backend/stocks/tests/test_stock_no_trade.py`

**Interfaces:**
- Produces: `infer_market(code) -> str`
- Produces: `parse_tencent_quotes(text) -> dict[str, dict]`
- Produces: `is_no_trade(quote, trade_date) -> bool`
- Produces: `sync_stock_no_trade(trade_date=None, fetch=None, sleep=None) -> dict`
- Produces: scheduler job `SYNC_STOCK_NO_TRADE` at `15:10:00`

- [ ] **Step 1: 写解析、零成交和护栏失败测试**

```python
def test_zero_volume_quote_is_no_trade():
    quote = {"volume": 0, "open": 0, "high": 0, "low": 0,
             "quote_time": "2026102715:00:00"}
    self.assertTrue(is_no_trade(quote, date(2026, 10, 27)))

def test_partial_market_does_not_replace_previous_success(self):
    StockNoTradeSyncRun.objects.create(... status="success", ...)
    result = sync_stock_no_trade(trade_date=date(2026, 10, 27),
                                 fetch=lambda codes: {"quotes": {}, "missing": codes})
    self.assertEqual(result["status"], "failed")
    self.assertEqual(StockNoTradeDaily.objects.filter(...).count(), 1)
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_stock_no_trade -v 2`
Expected: FAIL because module does not exist.

- [ ] **Step 3: 实现腾讯批量解析与完整性校验**

按 `6 -> sh`、`0/3 -> sz`、`4/8/9 -> bj` 推断市场；本期只请求 sh/sz；每批 800 只、间隔 0.5 秒；任何缺失、重复、字段不足或报价日期不符记为 partial/failed；失败写运行记录并 `send_alert`，不删旧成功数据。

- [ ] **Step 4: 实现幂等事务写入和调度注册**

成功时按 `(trade_date, market)` 先删后插，再写 `success` run；`no_trade_count=0` 仍写 run。`sync_stock_no_trade_job` 在非交易日或日历不可用时写 skipped/返回 skipped；将任务加入 `BUILTIN_SCHEDULES` 的 15:10 位置。

- [ ] **Step 5: 运行测试**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_stock_no_trade stocks.tests.test_scheduler_bootstrap -v 2`
Expected: PASS.

---

### Task 3: 健康看板前置分类、覆盖信息与统计口径

**Files:**
- Modify: `backend/views/heatmap.py`
- Modify: `backend/stocks/tests/test_heatmap_view.py`

**Interfaces:**
- Produces: `classify_market_status(...) -> dict`
- Produces: `build_coverage_context(...) -> dict`
- Payload adds `counts`, per-stock `gap_days`, `suspended_days`, `unknown_days`, `history_unknown_days`, `observed_from`, `coverage`.

- [ ] **Step 1: 写判定矩阵测试**

```python
def test_complete_zero_trade_window_is_suspended(self):
    payload = classify_market_status(
        last_update=date(2026, 10, 8), reference=date(2026, 10, 13),
        market="sh", open_days=[...], complete_dates={...},
        no_trade_dates={...}, lagged_threshold=10)
    self.assertEqual(payload["status"], "suspended")

def test_confirmed_delisted_wins_over_everything(self):
    payload = classify_market_status(..., delisted=True, last_update=None)
    self.assertEqual(payload["status"], "delisted")

def test_failed_coverage_never_becomes_gap(self):
    payload = classify_market_status(..., complete_dates=set(), no_trade_dates=set())
    self.assertEqual(payload["status"], "suspension_unknown")
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_heatmap_view -v 2`
Expected: FAIL for missing helper/status.

- [ ] **Step 3: 实现覆盖上下文和前置分类**

从 SQLite 加载 confirmed 退市、完整 success run、无成交事实；按市场构造 complete dates；以 `max(last_update, coverage_start - 1)` 为窗口起点；执行“退市 → gap → suspended → suspended_observed → suspension_unknown → 原分档”优先级；把行情查询窗口放宽至 3 年。

- [ ] **Step 4: 返回可对账的 counts 与 coverage**

`covered = fresh + good + recent + stale + lagged + gap + suspended + suspended_observed + suspension_unknown + unknown`；及时率分母仅 `fresh + good + recent + stale + lagged + gap` 中的可评估可交易股票，其中 timely 分子为 `fresh`。`archived_delisted` 单独计算。

- [ ] **Step 5: 运行完整健康看板测试**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_heatmap_view -v 2`
Expected: PASS.

---

### Task 4: 退市管理 API、候选快照与冲突语义

**Files:**
- Create: `backend/views/delisted_api.py`
- Modify: `backend/stocks/urls.py`
- Create: `backend/stocks/tests/test_delisted_api.py`

**Interfaces:**
- Produces: `DelistedListView`, `DelistedSummaryView`, `DelistedCandidatesView`, `DelistedConfirmView`, `DelistedRevokeView`, `DelistedIgnoreView`, `DelistedEventsView`, `DelistedDeleteView`
- Produces: `list_candidates(today=None) -> list[dict]`, `candidate_token(code, observed_through) -> str`
- Static routes `/summary`, `/candidates` precede `/<str:code>` routes.

- [ ] **Step 1: 写 API 契约测试**

```python
def test_candidate_confirm_creates_confirmed_record_and_event(self):
    response = self.client.post("/api/stocks/delisted/600200/confirm", data={
        "candidate_token": self.token, "name": "江苏吴中", "market": "sh",
        "last_trade_date": "2025-12-29", "delist_date": "2025-12-30",
        "reason": "par_value", "evidence_url": "https://example.com/notice",
        "note": "已核对公告", "operator": "tester", "acknowledged": True,
    }, content_type="application/json")
    self.assertEqual(response.status_code, 201)
    self.assertEqual(DelistedStock.objects.get(code="600200").source, "candidate")

def test_stale_candidate_returns_409(self):
    response = self.client.post(... token="invalid" ...)
    self.assertEqual(response.status_code, 409)
    self.assertEqual(response.json()["code"], "candidate_stale")
```

- [ ] **Step 2: 运行测试确认失败**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_delisted_api -v 2`
Expected: FAIL with 404/missing module.

- [ ] **Step 3: 实现查询、分页、筛选和候选计算**

候选必须连续 5 个完整覆盖交易日无成交、未 confirmed、未处于有效忽略期；返回 `candidate_token`、`observed_through`、`registry_status`；已有 pending 合并为一条。token 使用 `django.core.signing.dumps/loads`，salt 固定为 `delisted-candidate-v1`。

- [ ] **Step 4: 实现所有写接口与 409 映射**

登录用户存在时覆盖 operator；请求 JSON 校验；`DelistedConflict` 映射 `duplicate_code/stale_record/candidate_stale` 为 409；DELETE 要求 dry-run 或 `confirm_code`；所有响应使用可序列化对象。

- [ ] **Step 5: 运行 API 与路由快照测试**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_delisted_api stocks.tests.test_route_snapshot -v 2`
Expected: PASS; update route snapshot only if the test’s established expected list requires it.

---

### Task 5: 数据健康入口与登记簿页面结构

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/js/analysis-dashboard.js`
- Create: `frontend/js/delisted-registry.js`

**Interfaces:**
- Produces: global `window.DelistedRegistry.open()`, `window.DelistedRegistry.close()`, `window.DelistedRegistry.refreshBadge()`
- Health panel keeps `heatmapData`, current page, filters and scroll in module state.

- [ ] **Step 1: 添加可访问的页面骨架与入口**

健康标题右侧增加「退市登记」按钮和候选徽标；新增 `#stockAnalysisPanelDelisted` 子视图，含返回按钮、摘要、候选区、标签页、筛选工具栏、表格、检查器、时间线和对话框根节点。脚本加载顺序在 `market-data.js` 之后、`analysis-dashboard.js` 之前。

- [ ] **Step 2: 实现子视图切换和上下文恢复**

`DelistedRegistry.open()` 记录健康面板滚动位置并显示登记簿；`close()` 恢复健康面板与原滚动位置。`analysis-dashboard.js` 在切离 health 时关闭登记簿，避免隐藏状态泄漏。

- [ ] **Step 3: 实现加载/空态/错误态和候选徽标**

首屏请求 summary + candidates；候选数为 0 时徽标隐藏；失败显示 `role="alert"` 错误条且不伪造空数据；每次请求递增 `requestSeq`。

- [ ] **Step 4: Node 语法检查**

Run: `node --check frontend/js/delisted-registry.js && node --check frontend/js/analysis-dashboard.js`
Expected: exit 0.

---

### Task 6: 登记簿交互、表单、乐观锁与时间线

**Files:**
- Modify: `frontend/js/delisted-registry.js`
- Modify: `frontend/styles.css`

**Interfaces:**
- Consumes all Task 4 API endpoints.
- Produces: create/edit/confirm/revoke/re-register/ignore flows; stale conflicts preserve form values.

- [ ] **Step 1: 实现列表、候选合并、筛选与分页**

搜索 300ms 防抖；筛选变更回第 1 页；`updated_at` 排序；桌面表格行可键盘打开详情；移动行布局由 CSS 接管；所有后端文本先 `escapeHtml`。

- [ ] **Step 2: 实现详情检查器与审计时间线**

选中代码时请求 `/events`，旧请求按序号丢弃；展示状态、日期、原因、证据、操作者、说明；证据链接仅允许 http/https 且带 `target="_blank" rel="noopener noreferrer"`。

- [ ] **Step 3: 实现表单与二次确认**

新建/编辑/撤销/重新登记/忽略均使用真实 label、字段错误关联和焦点管理；确认流程先核验表单，再显示最终弹层，最终确认前不调用 confirm API；提交中禁用按钮。

- [ ] **Step 4: 实现 409 与反馈**

`stale_record` 和 `candidate_stale` 保留表单内容并显示重新载入/刷新候选操作；成功 Toast 后局部刷新列表、摘要、候选和健康看板徽标。

- [ ] **Step 5: 样式与响应式**

使用 `.delisted-registry` 作用域；桌面登记簿 + sticky 检查器，<1100px 抽屉，<760px 单列 + 全屏 Sheet；状态文字+颜色；暗色主题走现有变量；`prefers-reduced-motion` 关闭动画；点击目标至少 40px。

- [ ] **Step 6: 静态验证**

Run: `node --check frontend/js/delisted-registry.js && rg -n "confirm\\(|delete.*api/stocks/delisted" frontend/js/delisted-registry.js`
Expected: syntax passes and no page hard-delete call.

---

### Task 7: 健康看板前端适配与最终验证

**Files:**
- Modify: `frontend/js/market-data.js`
- Modify: `frontend/index.html`
- Modify: `frontend/styles.css`

**Interfaces:**
- Consumes Task 3 `counts` and new statuses.
- Produces six summary cards, new filters, status breakdown, coverage note and candidate badge refresh hook.

- [ ] **Step 1: 扩展状态元数据与筛选**

增加 `delisted`、`suspended`、`suspended_observed`、`suspension_unknown`、`gap` 的标签和主题样式；筛选支持真缺口、停牌、停牌观察中、停牌待判定、退市；默认全部。

- [ ] **Step 2: 改用后端 counts 渲染统计**

覆盖、可评估可交易、停牌（含观察中）、停牌待判定、退市、及时率全部取 `backendData.counts`，不再用列表长度计算及时率；展示 complete/missing dates 与市场覆盖。

- [ ] **Step 3: 排序与状态文案**

后端保证 gap 优先于停牌；前端保留后端顺序。状态列显示 observed_from、suspended_days、unknown_days 的摘要，未知与停牌不显示为普通滞后。

- [ ] **Step 4: 运行后端回归与迁移检查**

Run: `cd backend && venv/bin/python manage.py test stocks.tests.test_delisted_registry stocks.tests.test_stock_no_trade stocks.tests.test_heatmap_view stocks.tests.test_delisted_api stocks.tests.test_scheduler_bootstrap stocks.tests.test_route_snapshot -v 2`
Expected: PASS.

- [ ] **Step 5: 运行全量后端测试**

Run: `cd backend && venv/bin/python manage.py test stocks.tests -v 1`
Expected: PASS, or record pre-existing failures separately without changing unrelated code.

- [ ] **Step 6: 前端静态与可运行性验证**

Run: `node --check frontend/js/market-data.js && node --check frontend/js/delisted-registry.js && node --check frontend/js/analysis-dashboard.js && cd backend && venv/bin/python manage.py check`
Expected: all exit 0.

- [ ] **Step 7: 真实迁移与 API 冒烟**

Run: `cd backend && venv/bin/python manage.py migrate --plan && venv/bin/python manage.py migrate && venv/bin/python manage.py shell -c "from django.urls import reverse; print(reverse('delisted-list'))"`
Expected: migration applies 0018; route reverses to `/api/stocks/delisted`.

- [ ] **Step 8: 浏览器人工核对**

打开 `http://127.0.0.1:8000`，进入「分析 → 数据健康 → 退市登记」；验证桌面/窄屏、候选徽标、新建、二次确认、撤销、时间线、Esc 关闭、返回滚动位置；截图记录最终界面。
