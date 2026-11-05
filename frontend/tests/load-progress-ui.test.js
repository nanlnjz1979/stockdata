const test = require('node:test');
const assert = require('node:assert/strict');

const ui = require('../js/load-progress-ui.js');

test('lists queued datasets in execution order with pending file counts', () => {
  const items = ui.queueItems(
    {
      queued_jobs: [
        { job_id: 'etf', label: 'ETF 日线', table_name: 'etf_daily', queue_position: 2 },
        { job_id: 'sw', label: '申万指数', table_name: 'sw_index', queue_position: 3 },
        { job_id: 'index', label: '指数日线', table_name: 'index_daily', queue_position: 4 },
      ],
    },
    {
      items: [
        { table_name: 'etf_daily', pending_files: 162 },
        { table_name: 'sw_index', pending_files: 57 },
        { table_name: 'index_daily', pending_files: 47 },
      ],
    },
  );

  assert.deepEqual(items, [
    { position: 1, label: 'ETF 日线', tableName: 'etf_daily', pendingFiles: 162 },
    { position: 2, label: '申万指数', tableName: 'sw_index', pendingFiles: 57 },
    { position: 3, label: '指数日线', tableName: 'index_daily', pendingFiles: 47 },
  ]);
});

test('builds detailed load metrics for the running job', () => {
  const metrics = ui.metricItems(
    {
      status: 'running',
      started_at: '2026-11-04T20:00:00+08:00',
      completed_files: 80,
      total_files: 100,
      success_count: 78,
      failed_count: 2,
      merged_rows: 12345,
      current_code: '000001',
    },
    Date.parse('2026-11-04T20:02:05+08:00'),
  );

  assert.deepEqual(metrics, [
    { label: '文件', value: '80 / 100' },
    { label: '成功 / 失败', value: '78 / 2' },
    { label: '合并输入', value: '12,345 行' },
    { label: '当前代码', value: '000001' },
    { label: '已用时', value: '02:05' },
  ]);
});

test('uses friendly stage labels and ignores missing metrics', () => {
  assert.equal(ui.stageLabel('importing'), '导入 ClickHouse');
  assert.equal(ui.stageLabel('committing_files'), '提交归档文件');
  assert.deepEqual(ui.metricItems({ status: 'queued' }), []);
  assert.deepEqual(ui.queueItems(null, null), []);
});
