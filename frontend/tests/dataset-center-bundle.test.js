const test = require('node:test');
const assert = require('node:assert/strict');

const datasetJson = require('../js/dataset-center-json.js');

const compositeCatalog = {
  dataset_id: 'cn-all-in-one',
  label: '全部数据集',
  description: '六个数据集版本的不可变组合引用',
  kind: 'composite',
  capability: 'backtest_composite',
  activeVersion: '2026-11-04-b1',
  members: [
    {
      datasetId: 'cn-stock-daily',
      version: '2026-11-04',
      manifestHash: 'sha256:aaa',
      role: 'primaryStockDaily',
      required: true,
      market: 'CN_A_SHARE',
      coverage: { start: '2010-01-01', end: '2026-11-04' },
      qualityStatus: 'passed',
      storageMode: 'current_view',
    },
    {
      datasetId: 'cn-etf-daily',
      version: '2026-11-03',
      manifestHash: 'sha256:bbb',
      role: 'primaryEtfDaily',
      required: true,
      market: 'CN_A_ETF',
      coverage: { start: '2016-10-31', end: '2026-11-03' },
      qualityStatus: 'passed',
      storageMode: 'current_view',
    },
  ],
};

test('composite registration target uses active composite version', () => {
  const target = datasetJson.helixRegistrationTarget({
    overview: { datasets: [compositeCatalog] },
    progressDatasets: [],
    datasetId: 'cn-all-in-one',
  });

  assert.deepEqual(target, {
    id: 'cn-all-in-one',
    label: '全部数据集',
    version: '2026-11-04-b1',
    kind: 'composite',
  });
});

test('composite payload keeps frozen member versions and hashes', () => {
  const payload = datasetJson.compositePayload({
    catalog: compositeCatalog,
  });

  assert.equal(payload.dataset_id, 'cn-all-in-one');
  assert.equal(payload.kind, 'composite');
  assert.equal(payload.member_count, 2);
  assert.equal(payload.members[0].dataset_id, 'cn-stock-daily');
  assert.equal(payload.members[0].version, '2026-11-04');
  assert.equal(payload.members[0].manifest_hash, 'sha256:aaa');
  assert.equal(payload.members[1].role, 'primaryEtfDaily');
});

test('composite payload returns null without a composite catalog', () => {
  assert.equal(
    datasetJson.compositePayload({
      catalog: { dataset_id: 'cn-stock-daily' },
    }),
    null,
  );
});

test('composite coverage is the common interval of all members', () => {
  const coverage = datasetJson.compositeCoverage({
    catalog: {
      members: [
        { coverage: { start: '2010-01-01', end: '2026-11-04' } },
        { coverage: { start: '2016-10-31', end: '2026-09-30' } },
      ],
    },
  });

  assert.deepEqual(coverage, { start: '2016-10-31', end: '2026-09-30' });
});

test('composite rows sort before component rows', () => {
  const ordered = datasetJson.sortCatalogByKind([
    { dataset_id: 'cn-stock-daily' },
    { dataset_id: 'cn-all-in-one', kind: 'composite' },
    { dataset_id: 'cn-etf-daily' },
  ]);

  assert.deepEqual(
    ordered.map((item) => item.dataset_id),
    ['cn-all-in-one', 'cn-stock-daily', 'cn-etf-daily'],
  );
});
