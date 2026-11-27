const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const FRONTEND_DIR = path.join(__dirname, '..');
const html = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');
const js = fs.readFileSync(path.join(FRONTEND_DIR, 'js', 'status-update.js'), 'utf8');
const css = fs.readFileSync(path.join(FRONTEND_DIR, 'styles.css'), 'utf8');

function loadSwCongestionHelpers() {
  const start = js.indexOf('function formatSwCongestionRate');
  const end = js.indexOf('(function initManualJobs()', start);
  assert.notEqual(start, -1, '未找到拥挤度格式化函数');
  assert.notEqual(end, -1, '未找到手动任务初始化入口');

  const source = `${js.slice(start, end)}
module.exports = {
  formatSwCongestionRate,
  buildSwCongestionIssueView,
  buildSwCongestionFailureHint,
};`;
  const context = { module: { exports: {} } };
  vm.runInNewContext(source, context);
  return context.module.exports;
}

test('增量更新区域展示申万行业拥挤度重算卡片', () => {
  assert.match(html, /<span class="update-subhead-count">8 项<\/span>/);
  assert.match(html, /id="updateSwCongestionCard"/);
  assert.match(html, /申万行业拥挤度/);
  assert.match(html, /id="updateSwCongestion"/);
  assert.match(html, /检查并立即重算/);
  assert.match(html, /id="updateSwCongestionStatus"/);
});

test('拥挤度卡片展示提交前检查结果字段', () => {
  assert.match(html, /id="swCongestionTargetDate"/);
  assert.match(html, /id="swCongestionStockDailyLatest"/);
  assert.match(html, /id="swCongestionCoverage"/);
  assert.match(html, /id="swCongestionMappingRate"/);
  assert.match(html, /id="swCongestionSourceState"/);
  assert.match(html, /id="swCongestionCheckResult"/);
  assert.match(html, /id="swCongestionCheckSummary"/);
  assert.match(html, /id="swCongestionCheckCount"/);
  assert.match(html, /id="swCongestionIssues"/);
  assert.match(html, /id="swCongestionCheckHint"/);
  assert.match(html, /role="alert"/);
});

test('拥挤度按钮提交手动刷新接口并接入检查结果回调', () => {
  assert.match(js, /\/api\/stocks\/sw\/congestion\/refresh/);
  assert.match(js, /buttonId:\s*'updateSwCongestion'/);
  assert.match(js, /statusId:\s*'updateSwCongestionStatus'/);
  assert.match(js, /onData:\s*renderSwCongestionChecks/);
  assert.match(js, /onError:\s*renderSwCongestionError/);
  assert.match(js, /onStart:\s*clearSwCongestionFailureView/);
  assert.match(js, /checks\.issues/);
  assert.match(js, /minimumMappingRate/);
  assert.match(js, /coverageStart/);
  assert.match(js, /coverageEnd/);
  assert.match(js, /statusEl\.dataset\.state = 'error'/);
  assert.match(js, /delete statusEl\.dataset\.state/);
});

test('拥挤度失败原因拆出匹配率差额和未匹配数量', () => {
  const { buildSwCongestionIssueView } = loadSwCongestionHelpers();
  const view = buildSwCongestionIssueView(
    '目标日股票行业匹配率 93.59% 低于 95%（5215/5572）',
    {
      mappingRate: 93.59,
      matchedStocks: 5215,
      dailyStocks: 5572,
      minimumMappingRate: 95,
    },
  );

  assert.equal(view.title, '行业匹配率不足：93.59% < 95%');
  assert.equal(view.detail, '未匹配 357 只（已匹配 5215 / 日线股票 5572）');
});

test('拥挤度失败提示给出行业分类处理入口', () => {
  const { buildSwCongestionFailureHint } = loadSwCongestionHelpers();
  const hint = buildSwCongestionFailureHint([
    '目标日股票行业匹配率 93.59% 低于 95%（5215/5572）',
  ]);

  assert.match(hint, /申万数据 → 行业分类/);
  assert.match(hint, /更新分类与成分/);
  assert.match(hint, /重新检查/);
});

test('拥挤度失败详情在卡片正文展示并使用危险色', () => {
  assert.match(css, /\.sw-congestion-check-result\s*\{/);
  assert.match(css, /\.sw-congestion-check-result\[hidden\]\s*\{\s*display:\s*none/);
  assert.match(css, /#update \.status\.update-status\[data-state="error"\]/);
  assert.match(js, /resultEl\.hidden = false/);
  assert.match(js, /issuesEl\.replaceChildren\(\)/);
});

test('拥挤度提交被拒时必须弹提示，不能静默', () => {
  // 2026-11-22 用户报「点了没反应」：后端回 400（非交易日短路），前端
  // renderSwCongestionError 对该状态直接 return，既不弹 toast 也不改提示语，
  // 按钮又立刻恢复原样，于是三个表现叠在一起就是「没反应」。
  // 被拒时必须有一次可见反馈。
  assert.match(js, /toast\(`申万行业拥挤度未提交：\$\{reason\}`\)/);
  assert.match(js, /toast\(`申万行业拥挤度未提交：\$\{message\}`\)/);
  const errorHandler = js.slice(
    js.indexOf('function renderSwCongestionError'),
    js.indexOf('function createManualJob'),
  );
  assert.ok(errorHandler.includes('toast('), '错误分支没有 toast 提示');
});
