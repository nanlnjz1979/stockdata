const test = require('node:test');
const assert = require('node:assert/strict');

const datasetJson = require('../js/dataset-center-json.js');

const overview = {
  datasets: [
    {
      dataset_id: 'cn-stock-daily',
      label: 'A股日线',
      description: 'A 股全市场日线',
      activeVersion: '2026-11-04',
      latestVersion: '2026-11-04',
      latestPublishedAt: '2026-11-04T07:00:00+08:00',
      tables: ['stock_daily', 'fq_factor'],
      sourceDatasetIds: ['stock_daily', 'fq_factor'],
    },
    {
      dataset_id: 'cn-etf-daily',
      label: 'ETF 日线',
      activeVersion: '2026-11-03-v6',
      latestVersion: '2026-11-03-v6',
      tables: ['etf_daily'],
      sourceDatasetIds: ['etf_daily'],
    },
  ],
};

const progressDatasets = [
  {
    datasetId: 'cn-stock-daily',
    status: 'unchanged',
    version: '2026-11-04',
    coverageStart: '2010-01-01',
    coverageEnd: '2026-11-04',
  },
  {
    datasetId: 'cn-etf-daily',
    status: 'failed',
    version: null,
    coverageStart: '2016-10-31',
    coverageEnd: '2026-11-03',
  },
];

const versions = [
  {
    datasetId: 'cn-stock-daily',
    version: '2026-11-04',
    coverageStart: '2010-01-01',
    coverageEnd: '2026-11-04',
    publishedAt: '2026-11-04T07:00:00+08:00',
  },
];

test('copies only currently successful datasets and uses current progress', () => {
  const payload = datasetJson.successfulDatasets({
    overview,
    progressDatasets,
    versions,
    generatedAt: '2026-11-04T21:00:00+08:00',
  });

  assert.equal(payload.count, 1);
  assert.equal(payload.datasets[0].dataset_id, 'cn-stock-daily');
  assert.equal(payload.datasets[0].status, 'unchanged');
  assert.equal(payload.datasets[0].version, '2026-11-04');
  assert.equal(payload.datasets[0].coverage.end, '2026-11-04');
  assert.deepEqual(payload.datasets[0].tables, ['stock_daily', 'fq_factor']);
});

test('copies one dataset with its current release and coverage', () => {
  const payload = datasetJson.datasetById({
    overview,
    progressDatasets,
    versions,
    datasetId: 'cn-stock-daily',
    generatedAt: '2026-11-04T21:00:00+08:00',
  });

  assert.equal(payload.dataset_id, 'cn-stock-daily');
  assert.equal(payload.name, 'A股日线');
  assert.equal(payload.published_at, '2026-11-04T07:00:00+08:00');
  assert.equal(payload.coverage.start, '2010-01-01');
});

test('returns null when the requested dataset does not exist', () => {
  const payload = datasetJson.datasetById({
    overview,
    progressDatasets,
    versions,
    datasetId: 'missing',
  });

  assert.equal(payload, null);
});

test('extracts the Helix registration request from the API envelope', () => {
  const request = {
    id: 'cn-stock-daily',
    version: '2026-11-04',
    schemaVersion: 'v2',
    manifestJson: { schemaVersion: 'v2' },
  };

  assert.deepEqual(
    datasetJson.helixRegistrationRequest({
      success: true,
      endpoint: 'POST /api/v1/admin/datasets',
      request,
    }),
    request,
  );
});

test('rejects dataset-center overview data as a Helix registration package', () => {
  assert.throws(
    () => datasetJson.helixRegistrationRequest({
      schema_version: 1,
      data: { datasets: [] },
    }),
    /缺少 Helix 登记请求/,
  );
});

test('rejects a Helix response whose request has no manifestJson', () => {
  assert.throws(
    () => datasetJson.helixRegistrationRequest({
      success: true,
      request: {
        id: 'cn-stock-daily',
        version: '2026-11-04',
        schemaVersion: 'v2',
      },
    }),
    /缺少 manifestJson/,
  );
});

test('uses the active version for a Helix registration even when the latest run failed', () => {
  const target = datasetJson.helixRegistrationTarget({
    overview,
    progressDatasets,
    versions,
    datasetId: 'cn-etf-daily',
  });

  assert.deepEqual(target, {
    id: 'cn-etf-daily',
    label: 'ETF 日线',
    version: '2026-11-03-v6',
  });
});
