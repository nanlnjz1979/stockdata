const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const FRONTEND = path.join(__dirname, '..');
const html = fs.readFileSync(path.join(FRONTEND, 'index.html'), 'utf8');

/**
 * 一键更新卡片的文案必须说清它到底覆盖哪些数据集。
 *
 * 真实问题：标题写「一键更新股票、指数、ETF、申万指数和股票复权因子」，
 * 「指数」会被读成指数成份、「ETF」会被读成 ETF 复权因子，
 * 而这两项都不在核心增量的范围里（指数日线、ETF 日线才在）。
 * 文案含糊会让用户以为功能漏了两项。
 */

/** 取核心增量卡片这段 HTML。 */
function coreIncrementalCard() {
  const start = html.indexOf('id="coreIncrementalCard"');
  const end = html.indexOf('id="incrementalClosure"');
  assert.ok(start !== -1 && end > start, '应能找到核心增量卡片');
  return html.slice(start, end);
}

test('标题区分「指数日线」与「ETF 日线」，不再用含糊的「指数」「ETF」', () => {
  const card = coreIncrementalCard();
  assert.match(card, /一键更新股票、指数日线、ETF 日线、申万指数和股票复权因子/);
  // 不再出现容易被读成指数成份 / ETF 复权因子的简写
  assert.doesNotMatch(card, /一键更新股票、指数、ETF、申万指数和股票复权因子/);
});

test('卡片说明写清 ETF 复权因子与指数成份不在一键更新范围内', () => {
  const card = coreIncrementalCard();
  // 两项不在范围里，各自的刷新节奏要写出来
  assert.match(card, /ETF 复权因子/);
  assert.match(card, /指数成份/);
  assert.match(card, /每周六/);
  assert.match(card, /半年调样/);
});

test('未纳入的两项必须写明「不在一键更新范围」，不能只列名字', () => {
  const card = coreIncrementalCard();
  assert.match(card, /不在一键更新范围/);
});

test('一键更新流程步骤仍完整列出 6 个阶段', () => {
  const card = coreIncrementalCard();
  for (const step of [
    '停牌名单检查', '股票日线', '指数日线', 'ETF 日线', '申万指数', '股票复权因子',
  ]) {
    assert.ok(card.includes(step), `流程里应包含「${step}」`);
  }
});
