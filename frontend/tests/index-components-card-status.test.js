const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const FRONTEND = path.join(__dirname, '..');
const BACKEND = path.join(FRONTEND, '..', 'backend');
const js = fs.readFileSync(path.join(FRONTEND, 'js', 'status-update.js'), 'utf8');
const html = fs.readFileSync(path.join(FRONTEND, 'index.html'), 'utf8');
const freshnessPy = fs.readFileSync(
  path.join(BACKEND, 'views', 'freshness_view.py'), 'utf8',
);

/**
 * 「指数成份更新」卡片长期只有 `--` / `无` / `尚未生成任务`，看着像整页没加载。
 * 根因是后端新鲜度与待装载统计都不含快照表 stock_index。这组用例锁定前后端
 * 双向契约，并用 vm 跑渲染函数验证实际文案。
 */
function makeEl(dataset, initial = '--') {
  return {
    dataset,
    textContent: initial,
    classList: { remove() {}, add() {}, toggle() {} },
  };
}

function runBlock(block, sandbox) {
  const ctx = vm.createContext(sandbox);
  vm.runInContext(block, ctx);
  return ctx;
}

// ── 契约断言 ────────────────────────────────────────────────────────────────

test('指数成份卡片绑定了新鲜度 / 待装载 / 迷你装载三个状态位', () => {
  const card = html.slice(
    html.indexOf('id="updateIndexComponentsCard"'),
    html.indexOf('id="updateSwIndexCard"'),
  );
  assert.match(card, /data-freshness="stock_index"/);
  assert.match(card, /data-pending="stock_index"/);
  assert.match(card, /data-mini-load="stock_index"/);
});

test('后端新鲜度把 stock_index 当快照表单独采集，不混进 max(date) 循环', () => {
  assert.match(freshnessPy, /SNAPSHOT_TABLE_SLA\s*=\s*\(/);
  assert.match(freshnessPy, /\('stock_index', '指数成份', 30\)/);
  assert.match(freshnessPy, /uniqExact\(index_code\), max\(_version\)/);
  assert.match(freshnessPy, /items\.update\(_collect_snapshot_freshness\(conn, today\)\)/);
});

test('新鲜度接口缺表时不再留 --，显示明确占位', () => {
  const fn = js.slice(js.indexOf('async function loadFreshness('), js.indexOf('function formatQueueDuration('));
  assert.doesNotMatch(fn, /if \(!item\) return;/);
  assert.match(fn, /暂无统计/);
  assert.match(fn, /markFreshnessFailure\(nodes, '读取失败'\)/);
  // 请求失败与 success=false 两条路径都要兜底
  assert.equal((fn.match(/markFreshnessFailure\(nodes, '读取失败'\)/g) || []).length, 2);
});

test('快照表新鲜度附带覆盖的指数数，不再只显示一个日期', () => {
  assert.match(js, /item\.index_count/);
  assert.match(js, /个指数/);
  assert.match(js, /toLocaleString\('zh-CN'\)/);
});

test('快照型数据集的「待装载」显示为不适用，不再误写成无', () => {
  assert.match(js, /const SNAPSHOT_PENDING_TABLES = new Set\(\[/);
  assert.match(js, /'stock_index', 'fq_factor', 'etf_fq_factor', 'stock_fin'/);
  assert.match(js, /SNAPSHOT_PENDING_TABLES\.has\(el\.dataset\.pending\) \? '不适用' : '无'/);
});

// ── 行为验证 ────────────────────────────────────────────────────────────────

test('读取失败只覆盖仍是 -- 的占位，不误伤已渲染的日期', () => {
  const failStart = js.indexOf('  function markFreshnessFailure(');
  const failEnd = js.indexOf('  async function loadFreshness(');
  const block = js.slice(failStart, failEnd);
  const nodes = [makeEl({}, '--'), makeEl({}, '2026-11-06（已最新）')];
  const ctx = runBlock(block, {});
  vm.runInContext('markFreshnessFailure', ctx)(nodes, '读取失败');
  assert.equal(nodes[0].textContent, '读取失败');
  assert.equal(nodes[1].textContent, '2026-11-06（已最新）');
});

test('renderCardPending：快照表显示不适用，日线表按待装载数渲染', () => {
  const start = js.indexOf('  // 快照型数据集（指数成份');
  const end = js.indexOf('  // 卡片级迷你装载行');
  assert.ok(start !== -1 && end > start);
  const block = js.slice(start, end);

  const els = [
    makeEl({ pending: 'stock_index' }),
    makeEl({ pending: 'stock_daily' }),
    makeEl({ pending: 'fq_factor' }),
  ];
  let miniLoadCalls = 0;
  const ctx = runBlock(block, {
    document: { querySelectorAll: () => els },
    renderMiniLoad: () => { miniLoadCalls += 1; },
  });
  vm.runInContext('renderCardPending', ctx)({
    items: [{ table_name: 'stock_daily', pending_files: 3 }],
  });

  assert.equal(els[0].textContent, '不适用');
  assert.equal(els[1].textContent, '3 个文件');
  assert.equal(els[2].textContent, '不适用');
  assert.equal(miniLoadCalls, 1);
});
