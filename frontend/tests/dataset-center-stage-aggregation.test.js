const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const JS_PATH = path.join(__dirname, '..', 'js', 'dataset-center.js');
const source = fs.readFileSync(JS_PATH, 'utf8');

function loadAggregator() {
  const startMark = '// @stage-aggregation:begin';
  const endMark = '// @stage-aggregation:end';
  const start = source.indexOf(startMark);
  const end = source.indexOf(endMark);
  assert.ok(start !== -1, '阶段聚合需要 begin 标记');
  assert.ok(end > start, '阶段聚合需要 end 标记');
  const ctx = vm.createContext({});
  vm.runInContext(source.slice(start, end), ctx);
  return vm.runInContext('aggregateStepStatus', ctx);
}

test('发布已结束时，复用已有版本造成的 skipped 不再显示转圈', () => {
  const aggregate = loadAggregator();
  // #572 真实快照：覆盖 6 成功 + 1 跳过，版本与质量/ Manifest 大量 skipped。
  assert.equal(
    aggregate(['success', 'success', 'success', 'success', 'success', 'success', 'skipped'], true),
    'success',
  );
  assert.equal(
    aggregate(['success', ...Array(13).fill('skipped')], true),
    'success',
  );
  assert.equal(aggregate(['success', ...Array(6).fill('skipped')], true), 'success');
});

test('发布进行中仍把成功加跳过的混合状态视为运行中', () => {
  const aggregate = loadAggregator();
  assert.equal(aggregate(['success', 'skipped'], false), 'running');
  assert.equal(aggregate(['running', 'success'], false), 'running');
  assert.equal(aggregate(['failed', 'success'], true), 'failed');
  assert.equal(aggregate(['skipped', 'skipped'], true), 'skipped');
});
