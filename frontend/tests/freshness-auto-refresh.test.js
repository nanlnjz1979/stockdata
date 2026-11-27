const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const source = fs.readFileSync(path.join(__dirname, '..', 'js', 'status-update.js'), 'utf8');

/**
 * 锁住「装载完成后新鲜度会自动刷新」。
 *
 * 事故背景：队列跑完、装载也完成了，但「数据最新 / 滞后 N 个交易日」卡片
 * 还停在旧值——因为 loadFreshness 只在 loadStatus()（切页签、刷新页面）时调用，
 * 不在轮询链路里。用户看着队列已经空了、卡片还红着，会以为数据没进库。
 */

function sliceFunction(name) {
  const start = source.indexOf(`function ${name}(`);
  assert.ok(start >= 0, `找不到 ${name}`);
  // 边界要同时覆盖 `function` 与 `async function`：漏了 async 会把后面的
  // loadFreshness 整段吞进来，断言就变成「文件里存在某段代码」而不是
  // 「这个函数里有」，等于没测。
  const markers = ['\n  function ', '\n  async function ', '\n\t  function ', '\n\t  async function '];
  const candidates = markers
    .map((marker) => source.indexOf(marker, start + 10))
    .filter((index) => index > start);
  const end = candidates.length ? Math.min(...candidates) : source.length;
  return source.slice(start, end);
}

test('装载完成的那一刻会强制刷新新鲜度', () => {
  const block = sliceFunction('renderLoadPipeline');

  assert.match(block, /jobStatus === 'completed'/, '需要识别装载完成状态');
  assert.match(block, /lastLoadStatus !== 'completed'/, '需要判断这是「刚完成」而不是一直停在完成态');
  assert.match(block, /loadFreshness\(true\)/, '完成时必须带 force 刷新，绕过前后端各 60s 缓存');
});

test('轮询链路里也会顺带刷新新鲜度（兜底）', () => {
  const block = sliceFunction('pollProgress');

  assert.match(block, /loadFreshness\(\)/, 'pollProgress 需要调用 loadFreshness 兜底');
});

test('强制刷新有节流，避免连续触发打爆接口', () => {
  const block = sliceFunction('renderLoadPipeline');

  assert.match(block, /lastForcedFreshnessAt/, '需要记录上次强制刷新时刻');
  assert.match(block, /now - lastForcedFreshnessAt > \d+/, '需要最小间隔保护');
});
