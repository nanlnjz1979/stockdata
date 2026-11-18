const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const JS_PATH = path.join(__dirname, '..', 'js', 'status-update.js');
const source = fs.readFileSync(JS_PATH, 'utf8');
const HTML_PATH = path.join(__dirname, '..', 'index.html');
const html = fs.readFileSync(HTML_PATH, 'utf8');

/**
 * 锁定「任务队列更新，点击启动后状态刷新变成自动，更新完成后变成手动」。
 *
 * 除了源码契约断言，还会把 status-update.js 里 @queue-refresh-linkage 标记的
 * 状态机整段抽出来，在 vm 中注入 DOM / 时钟 / setupRefreshMode 桩后真实执行，
 * 验证「启动 → 自动 → 终态 → 手动」以及用户手动接管的优先级。
 */
function loadLinkage() {
  const startMark = '// @queue-refresh-linkage:begin';
  const endMark = '// @queue-refresh-linkage:end';
  const start = source.indexOf(startMark);
  const end = source.indexOf(endMark);
  assert.ok(start !== -1, '状态机需要 begin 标记');
  assert.ok(end > start, '状态机需要 end 标记');
  const block = source.slice(start, end);

  const radios = {
    auto: { checked: false },
    manual: { checked: true },
  };
  const setupCalls = [];
  let now = 1_000_000;

  const sandbox = {
    console,
    Date: { now: () => now },
    document: {
      querySelector(selector) {
        if (selector.includes('value="auto"')) return radios.auto;
        if (selector.includes('value="manual"')) return radios.manual;
        return null;
      },
    },
    setupRefreshMode() {
      setupCalls.push(vm.runInContext('currentRefreshMode', ctx));
    },
  };
  const ctx = vm.createContext(sandbox);
  vm.runInContext(block, ctx);

  return {
    radios,
    setupCalls,
    begin: vm.runInContext('beginQueueRefresh', ctx),
    endIfDone: vm.runInContext('endQueueRefreshIfDone', ctx),
    setMode: vm.runInContext('setRefreshMode', ctx),
    isTerminal: vm.runInContext('isQueueTerminal', ctx),
    mode: () => vm.runInContext('currentRefreshMode', ctx),
    managed: () => vm.runInContext('queueRefreshManaged', ctx),
    advance: (ms) => { now += ms; },
  };
}

const COMPLETED = {
  running: false,
  stopped: false,
  paused: false,
  stopping: false,
  total_codes: 10,
  updated_count: 10,
  pending_count: 0,
  processing_count: 0,
  message: '队列执行完成',
};

const RUNNING = {
  running: true,
  total_codes: 10,
  updated_count: 1,
  pending_count: 9,
  processing_count: 1,
};

// ── 源码契约 ────────────────────────────────────────────────────────────────

test('刷新模式单选控件仍在页面上，且默认是手动', () => {
  assert.match(html, /name="refreshMode" value="auto"/);
  assert.match(html, /name="refreshMode" value="manual" checked/);
  assert.match(html, /id="autoRefreshSettings"/);
  assert.match(html, /id="manualRefreshBtn"/);
});

test('状态变量只在 IIFE 顶部声明一次，不留下重复声明', () => {
  assert.equal((source.match(/const STATUS_POLLING_KEY\s*=/g) || []).length, 1);
  assert.equal((source.match(/let currentRefreshMode\s*=/g) || []).length, 1);
  assert.equal((source.match(/let currentInterval\s*=/g) || []).length, 1);
});

test('队列启动成功后切到自动刷新（含「已在运行」与「继续」路径）', () => {
  const startHandler = source.slice(
    source.indexOf("queueStartBtn?.addEventListener('click'"),
    source.indexOf("queueStopBtn?.addEventListener('click'"),
  );
  assert.match(startHandler, /beginQueueRefresh\(\)/);
  // already_running 分支也要开自动跟踪，且结束中/已暂停时不开
  assert.match(startHandler, /if \(!d\.stopping && !d\.paused\) beginQueueRefresh\(\)/);

  const toggleHandler = source.slice(
    source.indexOf("queueToggleBtn?.addEventListener('click'"),
    source.indexOf('// 今日增量闭环'),
  );
  assert.match(toggleHandler, /if \(d\.running && !queuePaused\) beginQueueRefresh\(\)/);
});

test('队列终态恢复手动刷新，判定挂在 updateQueueStatusText 末尾', () => {
  const statusFn = source.slice(
    source.indexOf('function updateQueueStatusText('),
    source.indexOf('// 装载状态：队列跑空后'),
  );
  assert.match(statusFn, /endQueueRefreshIfDone\(qctrl, state\)/);
  assert.ok(
    statusFn.indexOf('endQueueRefreshIfDone(qctrl, state)') > statusFn.indexOf('renderQueueAlert(qctrl)'),
    '终态判定必须在状态渲染之后',
  );
});

test('用户手动切 radio 会放弃队列接管，且统一走 setRefreshMode', () => {
  assert.match(source, /setRefreshMode\('auto', \{ userInitiated: true \}\)/);
  assert.match(source, /setRefreshMode\('manual', \{ userInitiated: true \}\)/);
  assert.match(source, /if \(opts\.userInitiated\) \{[\s\S]*?queueRefreshManaged = false/);
  // radio 监听里不再直接改 currentRefreshMode，避免与状态机脱节
  assert.doesNotMatch(source, /addEventListener\('change', function\(\) \{\s*if \(this\.checked\) \{\s*currentRefreshMode =/);
});

test('自动刷新定时器仍在 MemoryManager 名下，且只在数据更新页可见时打接口', () => {
  assert.match(source, /MemoryManager\.registerInterval\(STATUS_POLLING_KEY, intervalId\)/);
  assert.match(source, /if \(!PageLifecycle\.isActive\('update'\)\) return;/);
});

// ── 状态机行为 ──────────────────────────────────────────────────────────────

test('启动 → 自动刷新；队列运行中保持自动；完成后恢复手动', () => {
  const s = loadLinkage();
  assert.equal(s.mode(), 'manual');
  assert.equal(s.managed(), false);

  s.begin();
  assert.equal(s.mode(), 'auto');
  assert.equal(s.radios.auto.checked, true);
  assert.equal(s.radios.manual.checked, false);
  assert.equal(s.managed(), true);

  s.endIfDone(RUNNING, 'running');
  assert.equal(s.mode(), 'auto', '运行中不能切回手动');

  // 启动瞬间后端状态尚未同步，宽限期内的旧「已完成」不应误判收尾
  s.endIfDone(COMPLETED, 'completed');
  assert.equal(s.mode(), 'auto', '宽限期内不切回');

  s.advance(6000);
  s.endIfDone(COMPLETED, 'completed');
  assert.equal(s.mode(), 'manual');
  assert.equal(s.radios.manual.checked, true);
  assert.equal(s.radios.auto.checked, false);
  assert.equal(s.managed(), false);
  assert.deepEqual(s.setupCalls, ['auto', 'manual']);
});

test('后端只给 message=队列执行完成、state 仍是 idle 时也能收尾', () => {
  const s = loadLinkage();
  s.begin();
  s.advance(6000);
  // total_codes 大于 updated_count（有失败/跳过），前端 completed 分支不成立
  s.endIfDone({ ...COMPLETED, total_codes: 20, updated_count: 8 }, 'idle');
  assert.equal(s.mode(), 'manual');
});

test('停止、熔断、启动失败都属于队列终态，收尾后不再空转轮询', () => {
  for (const state of ['stopped', 'circuit-break', 'error']) {
    const s = loadLinkage();
    s.begin();
    s.advance(6000);
    s.endIfDone({ ...COMPLETED, stopped: true, updated_count: 0 }, state);
    assert.equal(s.mode(), 'manual', `${state} 应恢复手动`);
  }
});

test('暂停中 / 结束中不算终态，仍有待处理任务也不算完成', () => {
  const s = loadLinkage();
  assert.equal(s.isTerminal({ ...RUNNING, paused: true }, 'paused'), false);
  assert.equal(s.isTerminal({ ...RUNNING, stopping: true }, 'stopping'), false);
  assert.equal(s.isTerminal({ running: false, pending_count: 3, updated_count: 8 }, 'idle'), false);
  assert.equal(s.isTerminal(COMPLETED, 'completed'), true);
});

test('用户显式选了自动刷新，队列完成时不覆盖用户选择', () => {
  const s = loadLinkage();
  s.setMode('auto', { userInitiated: true });
  s.begin();
  assert.equal(s.managed(), false, '用户原本就是自动，队列不该接管');
  s.advance(6000);
  s.endIfDone(COMPLETED, 'completed');
  assert.equal(s.mode(), 'auto');
});

test('启动后用户手动改回手动，队列完成也不会再动刷新模式', () => {
  const s = loadLinkage();
  s.begin();
  s.setMode('manual', { userInitiated: true });
  s.advance(6000);
  const callsBefore = s.setupCalls.length;
  s.endIfDone(COMPLETED, 'completed');
  assert.equal(s.mode(), 'manual');
  assert.equal(s.setupCalls.length, callsBefore, '不应重复重建定时器');
});

test('重复点击启动不会重复接管，也不会把恢复模式记成 auto', () => {
  const s = loadLinkage();
  s.begin();
  s.advance(1000);
  s.begin();
  assert.equal(s.mode(), 'auto');
  s.advance(5000);
  s.endIfDone(COMPLETED, 'completed');
  assert.equal(s.mode(), 'manual');
});
