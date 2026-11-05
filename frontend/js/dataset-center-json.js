(function(root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  if (root) root.DatasetCenterJson = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function() {
  'use strict';

  const SUCCESS_STATUSES = new Set(['success', 'published', 'unchanged']);

  function list(value) {
    return Array.isArray(value) ? value.slice() : [];
  }

  function isObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
  }

  function text(value) {
    const normalized = value == null ? '' : String(value).trim();
    return normalized || null;
  }

  function datasetPayload(catalog, progress, versionRecord) {
    const version = text(
      progress?.version
      || catalog?.activeVersion
      || catalog?.latestVersion
      || versionRecord?.version,
    );
    const status = text(progress?.status) || (version ? 'available' : 'pending');
    return {
      dataset_id: text(catalog?.dataset_id),
      name: text(catalog?.label),
      description: text(catalog?.description),
      status,
      version,
      latest_version: text(catalog?.latestVersion || versionRecord?.version),
      active_version: text(catalog?.activeVersion || version),
      coverage: {
        start: text(
          progress?.coverageStart
          || versionRecord?.coverageStart
          || catalog?.coverage_start,
        ),
        end: text(
          progress?.coverageEnd
          || versionRecord?.coverageEnd
          || catalog?.coverage_end,
        ),
      },
      tables: list(catalog?.tables),
      source_dataset_ids: list(catalog?.sourceDatasetIds),
      published_at: text(
        versionRecord?.publishedAt
        || catalog?.latestPublishedAt,
      ),
    };
  }

  function maps({ progressDatasets, versions }) {
    return {
      progress: new Map(
        list(progressDatasets)
          .filter(item => item?.datasetId)
          .map(item => [item.datasetId, item]),
      ),
      versions: new Map(
        list(versions)
          .filter(item => item?.datasetId && item?.version)
          .map(item => [`${item.datasetId}:${item.version}`, item]),
      ),
    };
  }

  function successfulDatasets({
    overview,
    progressDatasets,
    versions,
    generatedAt = new Date().toISOString(),
  }) {
    const indexes = maps({ progressDatasets, versions });
    const datasets = list(overview?.datasets)
      .map((catalog) => {
        const progress = indexes.progress.get(catalog.dataset_id);
        const versionRecord = indexes.versions.get(
          `${catalog.dataset_id}:${progress?.version || catalog.activeVersion || catalog.latestVersion}`,
        );
        return datasetPayload(catalog, progress, versionRecord);
      })
      .filter((dataset) => (
        dataset.dataset_id
        && dataset.version
        && SUCCESS_STATUSES.has(dataset.status)
      ));

    return {
      schema_version: 1,
      source: 'stockdata.dataset-center',
      generated_at: generatedAt,
      count: datasets.length,
      datasets,
    };
  }

  function datasetById({
    overview,
    progressDatasets,
    versions,
    datasetId,
    generatedAt = new Date().toISOString(),
  }) {
    const snapshot = successfulDatasets({
      overview,
      progressDatasets,
      versions,
      generatedAt,
    });
    return snapshot.datasets.find(item => item.dataset_id === datasetId) || null;
  }

  function helixRegistrationRequest(response) {
    const request = response?.request;
    if (!isObject(request)) {
      throw new Error('接口响应缺少 Helix 登记请求，请确认数据集版本已发布');
    }
    if (!isObject(request.manifestJson)) {
      throw new Error('Helix 登记请求缺少 manifestJson');
    }
    if (!text(request.id) || !text(request.version)) {
      throw new Error('Helix 登记请求缺少数据集 ID 或版本');
    }
    return request;
  }

  function helixRegistrationTarget({ overview, progressDatasets, datasetId }) {
    const catalog = list(overview?.datasets)
      .find(item => item?.dataset_id === datasetId);
    if (!catalog) return null;
    const progress = list(progressDatasets)
      .find(item => item?.datasetId === datasetId);
    const version = text(
      catalog.activeVersion || catalog.latestVersion || progress?.version,
    );
    if (!version) return null;
    const target = {
      id: text(catalog.dataset_id),
      label: text(catalog.label),
      version,
    };
    // 组合数据集有独立 kind，登记包复制时需要区分它是组合产物而非叶 Manifest
    if (catalog.kind === 'composite') target.kind = 'composite';
    return target;
  }

  /** 组合数据集的成员引用：冻结的版本与 hash，Helix 展开时按此解析。 */
  function compositePayload({ catalog }) {
    if (!catalog || catalog.kind !== 'composite') return null;
    const members = list(catalog.members).map((member) => ({
      dataset_id: text(member?.datasetId),
      version: text(member?.version),
      manifest_hash: text(member?.manifestHash),
      role: text(member?.role),
      required: member?.required !== false,
      market: text(member?.market),
      coverage: {
        start: text(member?.coverage?.start),
        end: text(member?.coverage?.end),
      },
      quality_status: text(member?.qualityStatus),
      storage_mode: text(member?.storageMode),
    }));
    return {
      dataset_id: text(catalog.dataset_id),
      name: text(catalog.label),
      kind: 'composite',
      version: text(catalog.activeVersion || catalog.latestVersion),
      member_count: members.length,
      members,
    };
  }

  /** 组合数据集的共同覆盖：起点取成员最晚，终点取成员最早。 */
  function compositeCoverage({ catalog }) {
    const members = list(catalog?.members)
      .map((member) => member?.coverage)
      .filter((coverage) => coverage && coverage.start && coverage.end);
    if (!members.length) return null;
    const starts = members.map((coverage) => coverage.start).sort();
    const ends = members.map((coverage) => coverage.end).sort();
    return { start: starts[starts.length - 1], end: ends[0] };
  }

  /** 组合数据集排在组件之前，其余保持后端顺序。 */
  function sortCatalogByKind(catalog) {
    const items = list(catalog);
    const composites = items.filter((item) => item?.kind === 'composite');
    const components = items.filter((item) => item?.kind !== 'composite');
    return composites.concat(components);
  }

  return {
    SUCCESS_STATUSES,
    datasetPayload,
    successfulDatasets,
    datasetById,
    helixRegistrationRequest,
    helixRegistrationTarget,
    compositePayload,
    compositeCoverage,
    sortCatalogByKind,
  };
});
