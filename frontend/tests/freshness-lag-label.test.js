const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const source = fs.readFileSync(path.join(__dirname, '..', 'js', 'status-update.js'), 'utf8');

/**
 * 锁住「数据最新」卡片里滞后文案的单位。
 *
 * 事故：2026-11-09 周一凌晨，数据到周五 11-06 本来是最新的，旧口径按日历天
 * 算出「滞后 3 天」并把卡片染红。后端改为日线类按交易日、低频表按日历天后，
 * 前端必须分别显示「个交易日」和「天」，且 lag=0 时不能再写「今天」——
 * 周一显示的其实是上周五的数据。
 */
const START = 'const lag = Number(item.lag_days);';
const END_LINE = "el.classList.add(item.state || 'ok');";
const start = source.indexOf(START);
const end = source.indexOf(END_LINE, start);
assert.ok(start >= 0 && end > start, '找不到新鲜度滞后文案的渲染代码块');
const block = source.slice(start, end + END_LINE.length);

function render(item) {
  const el = { textContent: '', classList: { add(cls) { el.state = cls; } } };
  new Function('item', 'el', block)(item, el);
  return el;
}

test('日线类：数据已到最近交易日时显示「已最新」而不是滞后或今天', () => {
  const el = render({
    latest: '2026-11-06', lag_days: 0, lag_unit: 'trading_day', state: 'ok',
  });
  assert.equal(el.textContent, '2026-11-06（已最新）');
  assert.equal(el.state, 'ok');
});

test('日线类：滞后按交易日计并显示单位', () => {
  const el = render({
    latest: '2026-11-02', lag_days: 4, lag_unit: 'trading_day', state: 'stale',
  });
  assert.equal(el.textContent, '2026-11-02（滞后 4 个交易日）');
  assert.equal(el.state, 'stale');
});

test('低频表：仍按日历天显示「天」', () => {
  const el = render({
    latest: '2026-11-04', lag_days: 3, lag_unit: 'calendar_day', state: 'ok',
  });
  assert.equal(el.textContent, '2026-11-04（滞后 3 天）');
});

test('低频表：当天数据仍显示「今天」', () => {
  const el = render({
    latest: '2026-11-09', lag_days: 0, lag_unit: 'calendar_day', state: 'ok',
  });
  assert.equal(el.textContent, '2026-11-09（今天）');
});

test('旧版缺 lag_unit 时按日历天兜底，不误报交易日', () => {
  const el = render({ latest: '2026-11-06', lag_days: 3, state: 'stale' });
  assert.equal(el.textContent, '2026-11-06（滞后 3 天）');
});

test('复权因子：显示上次刷新时间，不拿除权事件日期当数据日期', () => {
  const el = render({
    latest: '2026-11-18',
    latest_event_date: '2026-11-18',
    last_refresh_at: '2026-11-19 18:12',
    lag_days: 1,
    lag_unit: 'calendar_day',
    state: 'ok',
  });
  assert.equal(el.textContent, '2026-11-19 18:12（1 天前刷新）');
  assert.equal(el.state, 'ok');
  // 事件日期留在 tooltip 里，不丢信息
  assert.equal(el.title, '最近除权日 2026-11-18');
});

test('复权因子：当天刷新显示「今天刷新」', () => {
  const el = render({
    latest: '2026-11-20',
    last_refresh_at: '2026-11-20 19:31',
    lag_days: 0,
    lag_unit: 'calendar_day',
    state: 'ok',
  });
  assert.equal(el.textContent, '2026-11-20 19:31（今天刷新）');
});
