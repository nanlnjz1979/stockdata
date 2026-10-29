const test = require('node:test');
const assert = require('node:assert/strict');

const ui = require('../js/integrity-scan-ui.js');

test('formats duration and percentage consistently', () => {
  assert.equal(ui.formatDuration(42), '00:42');
  assert.equal(ui.formatDuration(196), '03:16');
  assert.equal(ui.formatDuration(3723), '01:02:03');
  assert.equal(ui.formatDuration(null), '—');
  assert.equal(ui.formatPercent(34.94), '34.9%');
  assert.equal(ui.formatPercent(null), '—');
});

test('labels active and completed run options', () => {
  assert.equal(
    ui.runOptionLabel({
      run_id: 20,
      display_status: 'running',
      overall_progress: 34.9,
      elapsed_seconds: 42,
    }),
    '#20 · 运行中 · 34.9% · 已运行 00:42',
  );
  assert.equal(
    ui.runOptionLabel({
      run_id: 18,
      display_status: 'success',
      overall_progress: 100,
      elapsed_seconds: 196,
    }),
    '#18 · 已完成 · 耗时 03:16',
  );
});

test('builds a four-stage timeline', () => {
  const timeline = ui.stageTimeline({
    stage: 'scanning',
    display_status: 'running',
  });
  assert.deepEqual(
    timeline.items.map(item => item.state),
    ['completed', 'completed', 'running', 'pending'],
  );
});

test('marks old runs without stage data as unavailable', () => {
  const timeline = ui.stageTimeline({
    stage: 'unknown',
    display_status: 'stopped',
  });
  assert.equal(timeline.unavailable, true);
  assert.deepEqual(timeline.items.map(item => item.state), [
    'pending', 'pending', 'pending', 'pending',
  ]);
});

test('maps the dataset finding to user-facing copy', () => {
  assert.deepEqual(
    ui.findingView({
      code: '__dataset__',
      name: '数据集一致性',
      status: 'partial',
      severity: 'warning',
      total_records: 0,
    }),
    {
      code: '跨表检查',
      name: '数据集一致性',
      status: '部分完整',
      severity: '警告',
      recordCount: '—',
    },
  );
});

test('protects a selected historical view from live snapshots', () => {
  assert.equal(ui.shouldRenderSummary(18, { run_id: 20 }), false);
  assert.equal(ui.shouldRenderSummary(20, { run_id: 20 }), true);
  assert.equal(ui.shouldRenderSummary(null, { run_id: 20 }), true);
});

test('detects active queued and running snapshots', () => {
  assert.equal(ui.isActiveRun({ display_status: 'running' }), true);
  assert.equal(ui.isActiveRun({ display_status: 'queued' }), true);
  assert.equal(ui.isActiveRun({ display_status: 'interrupted' }), false);
  assert.equal(ui.isActiveRun({ display_status: 'success' }), false);
});

test('keeps ordinary finding labels and record counts', () => {
  assert.deepEqual(
    ui.findingView({
      code: '600000',
      name: '浦发银行',
      status: 'partial',
      severity: 'failed',
      total_records: 12,
    }),
    {
      code: '600000',
      name: '浦发银行',
      status: '部分完整',
      severity: '失败问题',
      recordCount: '12',
    },
  );
});
