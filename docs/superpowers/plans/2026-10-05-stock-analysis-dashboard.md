# Stock Analysis Dashboard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add real-data market overview, SW industry ranking and stock detail views to the existing Analysis section while preserving the stock data health dashboard.

**Architecture:** Add read-only DRF endpoints backed by ClickHouse and mount them under the existing API router. Add a dedicated classic frontend script and scoped markup/styles to the existing single-page app; reuse ECharts and the existing daily-bar API for stock history. Do not alter health-dashboard refresh/task behavior.

**Tech Stack:** Django REST Framework, ClickHouse driver, Django URL routing, vanilla JavaScript, ECharts, Django/unittest tests.

## Global Constraints

- Read actual stored data only; do not add mock or fallback market values.
- Market breadth counts only stocks with both selected trading-day observations and returns the valid sample count.
- Industry returns compare the current and previous available SW index observations; unavailable pairs are excluded and disclosed.
- Stock codes are six digits; financial fields must exist in `stock_fin` and be returned with reporting dates.
- Preserve the existing health dashboard and its refresh and incremental-task behavior.
- Keep analysis UI in the existing page and report loading, empty, and error states.

---

## File Structure

- Create `backend/views/analysis_views.py` for parameter validation, ClickHouse queries, and market/industry/financial read APIs.
- Modify `backend/stocks/urls.py` to register the analysis endpoints.
- Create `backend/stocks/tests/test_analysis_views.py` for endpoint and query-result behavior using mocked connections.
- Modify `backend/stocks/tests/test_route_snapshot.py` only if the route snapshot requires explicit entries for the new API paths.
- Modify `frontend/index.html` by adding analysis tabs and containers after the existing health view, plus loading the new script in the existing ordered script list. Do not rewrite the health dashboard markup.
- Create `frontend/js/analysis-dashboard.js` for view switching, API calls, rendering, drill-down, input validation, and recoverable UI states.
- Modify `frontend/styles.css` only with narrowly scoped `.stock-analysis-*` rules; preserve existing user edits.

## Task 1: Add and test read-only analysis APIs

**Files:**
- Create: `backend/views/analysis_views.py`
- Modify: `backend/stocks/urls.py`
- Create: `backend/stocks/tests/test_analysis_views.py`
- Modify if needed: `backend/stocks/tests/test_route_snapshot.py`

**Interfaces:**
- `GET /api/stocks/analysis/market-overview` returns `date`, index summaries, `advancers`, `decliners`, `unchanged`, `sample_count`, `amount`, and a status/note describing incomplete data.
- `GET /api/stocks/analysis/industries` returns the selected latest complete date, ranked SW industry rows (`industry_code`, name, return, component count), and skipped-row count/status.
- `GET /api/stocks/analysis/industries/<industry_code>/stocks` returns `{industry_code, industry_name, stocks:[{code,name}]}` from the latest stored SW classification.
- `GET /api/stocks/analysis/stocks/<code>/financials` validates a six-digit code and returns dated records for existing fields `CM_NPAS`, `CM_TOR`, `CM_ROE`, `GCP_TORGR`, and `CM_PER` where available, in chronological order.
- Every endpoint returns a clear 4xx for invalid input, a real empty result when data is absent, and a 500 response on database failure; all acquired connections are returned in `finally`.

- [ ] **Step 1: Write failing API tests** for code validation, market up/down/flat classification and sample denominator, missing prior values, industry change and skipped observations, component lookup, financial ordering/empty result, and database failures.
- [ ] **Step 2: Run the focused tests** with `cd backend && python manage.py test stocks.tests.test_analysis_views -v 2`; confirm the tests fail because the views/routes do not exist.
- [ ] **Step 3: Implement minimal query helpers and DRF views** in `analysis_views.py`, with bounded result counts, validated URL/query inputs, parameterized code filters where supported by the ClickHouse client, and deterministic response schemas.
- [ ] **Step 4: Register the four routes** in `stocks/urls.py` without changing existing routes.
- [ ] **Step 5: Run the focused tests and route snapshot test** with `cd backend && python manage.py test stocks.tests.test_analysis_views stocks.tests.test_route_snapshot -v 2`.

## Task 2: Add the analysis workspace UI and interactions

**Files:**
- Modify: `frontend/index.html`
- Modify: `frontend/styles.css`
- Create: `frontend/js/analysis-dashboard.js`

**Interfaces:**
- Tabs: `市场概览`, `行业热度`, `个股详情`, and existing `数据健康`; the existing health content remains available and unchanged.
- The market view displays the returned trading date, index closes, breadth counts, valid sample count, and amount only when the API supplies values.
- The industry view ranks actual returned SW industries; selecting an industry loads its stored constituents, and selecting a constituent opens its six-digit code in the stock view.
- The stock view validates six digits, requests existing daily bars with `adjust=qfq`, renders close and volume, and requests the new financial endpoint for dated indicator history.
- Each view renders loading, empty, and retryable error states; tab navigation never clears or corrupts health-dashboard state.

- [ ] **Step 1: Add semantic tab controls and empty-state containers** after the current health view without modifying its DOM IDs or action buttons.
- [ ] **Step 2: Add focused responsive styles** for summary metrics, ranked industry rows, constituent list, stock query form, and chart containers.
- [ ] **Step 3: Create the frontend controller** with accessible tab selection, lazy loading, request error handling, HTML-safe text rendering, and bounded chart lifecycle management.
- [ ] **Step 4: Load the script after `core.js` and `market-data.js`** in the existing serial loader so API_BASE and ECharts are available.
- [ ] **Step 5: Verify JavaScript syntax** using `node --check frontend/js/analysis-dashboard.js` and inspect the diff to confirm no health-dashboard logic changed.

## Task 3: Verify the end-to-end analysis flow

**Files:**
- Modify only if verification finds an implementation defect: files from Tasks 1 and 2.

- [ ] **Step 1: Run the backend analysis and route tests** and the existing health/incremental task test coverage (`stocks.tests.test_heatmap_view` plus the relevant update-task tests).
- [ ] **Step 2: Run the broader backend test suite** with `cd backend && python manage.py test stocks.tests -v 1` if environment dependencies and duration permit; report unrelated pre-existing failures separately.
- [ ] **Step 3: Start the existing frontend/backend development setup** following the repository README and exercise market overview, industry-to-stock drill-down, invalid stock code, empty financial data, API failure, narrow layout, and the unchanged data-health refresh/task flow.
- [ ] **Step 4: Inspect the final diff and git status** to ensure the unrelated pre-existing dirty files remain intact and only task files are included in the implementation.

## Self-Review

- Spec coverage: market breadth and data date are covered in Task 1 and rendered in Task 2; SW ranking and constituent drill-down are covered in Tasks 1 and 2; stock bars and financial history are covered in Tasks 1 and 2; empty/error behavior and health-dashboard preservation are covered throughout; test expectations are covered in Tasks 1 and 3.
- Placeholder scan: no TODO/TBD implementation steps remain.
- Type/route consistency: industry stock route uses `industry_code`; financial route uses six-digit `code`; frontend calls these exact registered route shapes.
- Constraint: the codebase-memory MCP graph tools are unavailable in this session; exploration used the repository source and schema files directly.
