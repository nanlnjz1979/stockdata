/**
 * 数据集中心。
 *
 * 独立展示 6 个发布数据集、8 个底层数据源、发布阶段、版本记录与运行历史。
 * 发布仍走 /api/datasets/publish，与每日 07:00 的自动发布共用同一条任务链路。
 */
(function initDatasetCenter() {
  const section = document.getElementById('dataset-center');
  if (!section) return;

  const endpoints = {
    overview: `${API_BASE}/api/datasets/overview`,
    versions: `${API_BASE}/api/datasets/versions`,
    history: `${API_BASE}/api/datasets/publish/history?limit=50`,
    publish: `${API_BASE}/api/datasets/publish`,
    registration: (datasetId, version) => (
      `${API_BASE}/api/datasets/versions/${encodeURIComponent(datasetId)}/${encodeURIComponent(version)}/registration`
    ),
  };

  const datasetIcons = {
    'cn-stock-daily': 'ri-stock-line',
    'cn-etf-daily': 'ri-funds-line',
    'cn-stock-dimensions': 'ri-layout-grid-line',
    'cn-sw-industry': 'ri-building-2-line',
    'cn-index-daily': 'ri-line-chart-line',
    'cn-stock-financials': 'ri-file-chart-2-line',
    'cn-all-in-one': 'ri-database-2-line',
  };

  const stepLabels = {
    coverage: '覆盖',
    version: '版本',
    quality: '质量',
    manifest: 'Manifest',
    helix_sync: 'Helix',
    result: '结果',
  };

  const statusLabels = {
    queued: '排队中',
    pending: '等待',
    running: '处理中',
    success: '成功',
    warning: '需关注',
    skipped: '已跳过',
    published: '已发布',
    unchanged: '已复用',
    blocked: '已阻断',
    failed: '失败',
    conflict: '冲突',
  };

  const stageDefinitions = [
    { key: 'prepare', label: '发布准备', kind: 'global' },
    { key: 'structure_snapshot', label: '结构快照', kind: 'global' },
    { key: 'coverage', label: '覆盖判定', kind: 'dataset' },
    { key: 'version_quality', label: '版本与质量', kind: 'dataset', steps: ['version', 'quality'] },
    { key: 'manifest', label: 'Manifest', kind: 'dataset' },
    { key: 'helix_sync', label: 'Helix 同步', kind: 'dataset' },
    { key: 'summary', label: '汇总', kind: 'summary' },
  ];

  const state = {
    overview: null,
    versions: [],
    history: [],
    activeTab: 'overview',
    versionDataset: '',
    historyStatus: '',
    historyTrigger: '',
    drawerError: null,
    drawerDatasetId: null,
    drawerRunId: null,
    pollTimer: null,
    inflight: false,
    lastAddress: null,
    lastFocused: null,
  };
  const effectiveProgressCache = new WeakMap();

  const els = {
    notice: document.getElementById('datasetCenterNotice'),
    publishCount: document.getElementById('datasetCenterPublishCount'),
    sourceCount: document.getElementById('datasetCenterSourceCount'),
    versionCount: document.getElementById('datasetCenterVersionCount'),
    latestRun: document.getElementById('datasetCenterLatestRun'),
    latestRunHint: document.getElementById('datasetCenterLatestRunHint'),
    runStatus: document.getElementById('datasetCenterRunStatus'),
    runTrigger: document.getElementById('datasetCenterRunTrigger'),
    runMeta: document.getElementById('datasetCenterRunMeta'),
    progress: document.getElementById('datasetCenterProgress'),
    progressMeta: document.getElementById('datasetCenterProgressMeta'),
    progressTrack: document.getElementById('datasetCenterProgressTrack'),
    progressBar: document.getElementById('datasetCenterProgressBar'),
    stages: document.getElementById('datasetCenterStages'),
    rows: document.getElementById('datasetCenterRows'),
    sourceList: document.getElementById('datasetCenterSourceList'),
    errorStrip: document.getElementById('datasetCenterErrorStrip'),
    errorSummary: document.getElementById('datasetCenterErrorSummary'),
    versionDataset: document.getElementById('datasetCenterVersionDataset'),
    versionSummary: document.getElementById('datasetCenterVersionSummary'),
    versionRows: document.getElementById('datasetCenterVersionRows'),
    historyStatus: document.getElementById('datasetCenterHistoryStatus'),
    historyTrigger: document.getElementById('datasetCenterHistoryTrigger'),
    historySummary: document.getElementById('datasetCenterHistorySummary'),
    historyRows: document.getElementById('datasetCenterHistoryRows'),
    publishButton: document.getElementById('datasetCenterPublish'),
    retryFailedButton: document.getElementById('datasetCenterRetryFailed'),
    refreshButton: document.getElementById('datasetCenterRefresh'),
    copySuccessfulButton: document.getElementById('datasetCenterCopySuccessful'),
    copyOverviewButton: document.getElementById('datasetCenterCopyOverview'),
    drawer: document.getElementById('datasetCenterErrorDrawer'),
    drawerTitle: document.getElementById('datasetCenterErrorTitle'),
    drawerSubtitle: document.getElementById('datasetCenterErrorSubtitle'),
    drawerBody: document.getElementById('datasetCenterErrorBody'),
    retryOne: document.getElementById('datasetCenterRetryOne'),
    copyError: document.getElementById('datasetCenterCopyError'),
  };

  function safeText(value, fallback = '—') {
    const text = value == null ? '' : String(value).trim();
    return text || fallback;
  }

  function formatNumber(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function formatDateTime(value, withSeconds = true) {
    if (!value) return '—';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return safeText(value);
    return new Intl.DateTimeFormat('zh-CN', {
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: withSeconds ? '2-digit' : undefined,
      hour12: false,
    }).format(date);
  }

  function formatDuration(ms) {
    const value = Number(ms);
    if (!Number.isFinite(value) || value < 0) return '—';
    if (value < 1000) return `${Math.round(value)}ms`;
    if (value < 60 * 1000) return `${(value / 1000).toFixed(value < 10 * 1000 ? 1 : 0)}s`;
    const minutes = Math.floor(value / 60000);
    const seconds = Math.round((value % 60000) / 1000);
    return `${minutes}m ${seconds}s`;
  }

  function statusClass(status) {
    if (status === 'running' || status === 'queued') return 'is-running';
    if (status === 'success' || status === 'published' || status === 'unchanged' || status === 'passed') return 'is-success';
    if (status === 'warning' || status === 'skipped' || status === 'blocked' || status === 'conflict') return 'is-warning';
    if (status === 'failed') return 'is-error';
    return 'is-neutral';
  }

  function statusPill(status, label) {
    const normalized = safeText(status, 'pending');
    return `<span class="dataset-center-pill ${statusClass(normalized)}">${escapeHtml(label || statusLabels[normalized] || normalized)}</span>`;
  }

  function runStatus(run) {
    if (!run) return 'pending';
    if (run.status) return run.status;
    return run.progress?.overall?.status || 'pending';
  }

  function isActiveRun(run) {
    return ['queued', 'running'].includes(runStatus(run));
  }

  function effectiveProgress(run = state.overview?.latestRun) {
    if (!run) return null;
    if (run.progress) return run.progress;
    if (effectiveProgressCache.has(run)) return effectiveProgressCache.get(run);
    if (!run.result || !(state.overview?.datasets || []).length) {
      effectiveProgressCache.set(run, null);
      return null;
    }

    const parsed = new Map();
    const resultText = String(run.result).replace(/^(?:failed|success):\s*/i, '');
    resultText.split(';').forEach((part) => {
      const match = part.trim().match(/^([a-z0-9_-]+)=([a-z_]+)(?::\s*(.*))?$/i);
      if (!match) return;
      parsed.set(match[1].trim(), {
        status: match[2].trim(),
        version: ['published', 'unchanged'].includes(match[2].trim())
          ? ((match[3] || '').trim() || null)
          : null,
        message: (match[3] || '').trim(),
      });
    });
    if (!parsed.size) {
      effectiveProgressCache.set(run, null);
      return null;
    }

    const summary = {
      published: 0,
      unchanged: 0,
      skipped: 0,
      failed: 0,
      blocked: 0,
      conflict: 0,
    };
    const legacyStep = (status) => ({
      status,
      startedAt: run.started || null,
      stoppedAt: run.stopped || null,
      message: '历史任务未记录阶段明细',
    });
    const datasets = state.overview.datasets.map((catalogItem) => {
      const result = parsed.get(catalogItem.dataset_id) || {
        status: 'skipped',
        version: null,
        message: '',
      };
      if (Object.prototype.hasOwnProperty.call(summary, result.status)) {
        summary[result.status] += 1;
      }
      const resultStatus = Object.prototype.hasOwnProperty.call(statusLabels, result.status)
        ? result.status
        : 'skipped';
      return {
        datasetId: catalogItem.dataset_id,
        label: catalogItem.label,
        status: resultStatus,
        coverageStart: null,
        coverageEnd: null,
        version: result.version,
        steps: {
          coverage: legacyStep('skipped'),
          version: legacyStep('skipped'),
          quality: legacyStep('skipped'),
          manifest: legacyStep('skipped'),
          helix_sync: legacyStep('skipped'),
          result: legacyStep(
            ['failed', 'blocked', 'conflict'].includes(resultStatus) ? 'failed' : 'success',
          ),
        },
        error: ['failed', 'blocked', 'conflict'].includes(resultStatus) ? {
          code: (
            resultStatus === 'conflict'
            || String(result.message || '').includes('修订版本已到')
          ) ? 'VERSION_CONFLICT' : 'PUBLISH_FAILED',
          stage: 'result',
          message: result.message || run.result || '发布失败',
          detail: result.message || run.result || '',
          hint: (
            resultStatus === 'conflict'
            || String(result.message || '').includes('修订版本已到')
          )
            ? '检查同一天历史版本与当前配置，确认后重新发布'
            : '查看失败原因并修复后，只重试该数据集',
          retryable: !(
            resultStatus === 'conflict'
            || String(result.message || '').includes('修订版本已到')
          ),
          datasetId: catalogItem.dataset_id,
        } : null,
      };
    });
    const status = runStatus(run);
    const progress = {
      schemaVersion: 0,
      kind: 'dataset_publish_legacy',
      legacy: true,
      overall: {
        status,
        stage: 'summary',
        message: status === 'success'
          ? '本轮发布完成（历史任务未记录阶段明细）'
          : (run.result || '发布任务失败'),
        startedAt: run.started || null,
        stoppedAt: run.stopped || null,
        elapsedMs: Number(run.durationMs || 0),
        estimatedTotalMs: null,
        completedDatasets: datasets.length,
        totalDatasets: datasets.length,
        completedSteps: datasets.length * 6 + 2,
        totalSteps: datasets.length * 6 + 2,
        percent: 100,
      },
      summary,
      steps: {
        prepare: legacyStep('skipped'),
        structure_snapshot: legacyStep('skipped'),
      },
      datasets,
      errors: datasets.map((dataset) => dataset.error).filter(Boolean),
    };
    effectiveProgressCache.set(run, progress);
    return progress;
  }

  function progressDatasets() {
    const progress = effectiveProgress();
    if (!progress || !Array.isArray(progress.datasets)) return [];
    return progress.datasets;
  }

  function progressDataset(datasetId) {
    return progressDatasets().find((item) => item.datasetId === datasetId) || null;
  }

  function catalogDataset(datasetId) {
    return (state.overview?.datasets || []).find((item) => item.dataset_id === datasetId) || null;
  }

  function datasetLabel(datasetId) {
    const dataset = catalogDataset(datasetId) || progressDataset(datasetId);
    return dataset?.label || datasetId || '未知数据集';
  }

  function collectErrors(run = state.overview?.latestRun) {
    const progress = effectiveProgress(run);
    if (!progress) return [];
    if (Array.isArray(progress.errors) && progress.errors.length) {
      return progress.errors.filter(Boolean);
    }
    return (progress.datasets || [])
      .map((dataset) => dataset.error)
      .filter(Boolean);
  }

  function failedDatasetIds(run = state.overview?.latestRun) {
    const progress = effectiveProgress(run);
    if (!progress) return [];
    const errorsById = new Map(
      collectErrors(run).map((error) => [error.datasetId || error.dataset_id, error]),
    );
    return (progress.datasets || [])
      .filter((dataset) => (
        ['failed', 'blocked', 'conflict'].includes(dataset.status)
        || errorsById.has(dataset.datasetId)
      ))
      .map((dataset) => dataset.datasetId);
  }

  function retryableDatasetIds(run = state.overview?.latestRun) {
    const errors = collectErrors(run);
    return failedDatasetIds(run).filter((datasetId) => {
      const error = errors.find((item) => item.datasetId === datasetId);
      return !error || error.retryable !== false;
    });
  }

  function setNotice(message = '', kind = 'warning') {
    if (!els.notice) return;
    els.notice.hidden = !message;
    els.notice.className = `dataset-center-notice is-${kind}`;
    els.notice.textContent = message;
  }

  function renderSummary() {
    const summary = state.overview?.summary || {};
    els.publishCount.textContent = formatNumber(summary.publishDatasetCount);
    els.sourceCount.textContent = formatNumber(summary.sourceDatasetCount);
    els.versionCount.textContent = formatNumber(summary.versionCount);

    const run = state.overview?.latestRun;
    const status = runStatus(run);
    const datasets = progressDatasets();
    const total = datasets.length || summary.publishDatasetCount || 0;
    const completed = datasets.filter((item) => !['pending', 'running'].includes(item.status)).length;
    if (!run) {
      els.latestRun.textContent = '—';
      els.latestRunHint.textContent = '尚未执行发布';
      els.latestRun.className = '';
      return;
    }
    if (status === 'success') {
      els.latestRun.textContent = `${total} / ${total}`;
      els.latestRun.className = 'is-success';
      els.latestRunHint.textContent = `全部完成 · ${run.trigger === 'manual' ? '手动触发' : '自动触发'}`;
    } else if (status === 'failed') {
      const failed = failedDatasetIds(run).length;
      els.latestRun.textContent = failed ? `${failed} 项失败` : '执行失败';
      els.latestRun.className = 'is-error';
      els.latestRunHint.textContent = `最近一轮 · ${formatDateTime(run.started, false)}`;
    } else {
      els.latestRun.textContent = `${completed} / ${total || '—'}`;
      els.latestRun.className = 'is-running';
      els.latestRunHint.textContent = status === 'queued' ? '等待工作线程' : '正在处理';
    }
  }

  // @stage-aggregation:begin
  function aggregateStepStatus(values, runFinished = false) {
    const statuses = values.filter(Boolean);
    if (!statuses.length || statuses.every((item) => item === 'pending')) return 'pending';
    if (statuses.some((item) => item === 'running')) return 'running';
    if (statuses.some((item) => item === 'failed')) return 'failed';
    if (statuses.some((item) => ['warning', 'blocked', 'conflict'].includes(item))) return 'warning';
    if (statuses.every((item) => ['success', 'published', 'unchanged'].includes(item))) return 'success';
    if (statuses.every((item) => item === 'skipped')) return 'skipped';
    // 复用已有版本时，叶子数据集的 quality/manifest 会被 skipped；本轮已结束
    // 不能把它当成进行中，否则阶段条永远显示转圈。
    const settled = statuses.every((item) => ['success', 'published', 'unchanged', 'skipped'].includes(item));
    if (!runFinished && settled) return 'running';
    if (runFinished && statuses.some((item) => ['success', 'published', 'unchanged'].includes(item))) return 'success';
    return 'pending';
  }

  // @stage-aggregation:end

  function stageState(definition, progress) {
    if (!progress) return { status: 'pending', detail: '等待发布' };
    const overallStatus = progress.overall?.status || 'pending';
    const runFinished = ['success', 'partial_failure', 'failed', 'blocked', 'conflict'].includes(overallStatus)
      || Boolean(progress.overall?.stoppedAt);

    if (definition.kind === 'global') {
      const step = progress.steps?.[definition.key] || {};
      return {
        status: step.status || 'pending',
        detail: step.message || (step.status === 'success' ? '已完成' : '等待'),
      };
    }

    if (definition.kind === 'summary') {
      const overall = progress.overall || {};
      const datasets = progress.datasets || [];
      const done = datasets.filter((item) => !['pending', 'running'].includes(item.status)).length;
      let status = overall.status || 'pending';
      if (status === 'failed') status = 'failed';
      else if (status === 'queued') status = 'queued';
      return {
        status,
        detail: datasets.length ? `${done} / ${datasets.length} 个已结束` : '等待数据集',
      };
    }

    const steps = definition.steps || [definition.key];
    const values = [];
    const messages = [];
    (progress.datasets || []).forEach((dataset) => {
      steps.forEach((step) => {
        const item = dataset.steps?.[step];
        if (item) {
          values.push(item.status);
          if (item.message) messages.push(item.message);
        }
      });
    });
    const status = aggregateStepStatus(values, runFinished);
    const finished = values.filter((item) => !['pending', 'running'].includes(item)).length;
    return {
      status,
      detail: messages[0] || (values.length ? `${finished} / ${values.length} 步已结束` : '等待'),
    };
  }

  function stageIcon(status) {
    if (status === 'running' || status === 'queued') return 'ri-loader-4-line';
    if (status === 'success' || status === 'published' || status === 'unchanged') return 'ri-check-line';
    if (status === 'failed') return 'ri-close-line';
    if (status === 'warning' || status === 'blocked' || status === 'conflict') return 'ri-alert-line';
    if (status === 'skipped') return 'ri-skip-forward-line';
    return 'ri-circle-line';
  }

  function renderStages() {
    const progress = effectiveProgress();
    els.stages.innerHTML = stageDefinitions.map((definition) => {
      const stage = stageState(definition, progress);
      return `
        <div class="dataset-center-stage ${statusClass(stage.status)}">
          <span class="dataset-center-stage-node">
            <i class="${stageIcon(stage.status)}" aria-hidden="true"></i>
          </span>
          <strong>${escapeHtml(definition.label)}</strong>
          <small title="${escapeHtml(stage.detail)}">${escapeHtml(stage.detail)}</small>
        </div>
      `;
    }).join('');
  }

  function estimateRemaining(progress) {
    const overall = progress?.overall;
    if (!overall || overall.status !== 'running') return '';
    const elapsed = Number(overall.elapsedMs || 0);
    const percent = Number(overall.percent || 0);
    if (!elapsed || percent <= 0 || percent >= 100) return '';
    return formatDuration((elapsed / percent) * (100 - percent));
  }

  function renderRun() {
    const run = state.overview?.latestRun;
    const progress = effectiveProgress(run);
    const overall = progress?.overall;
    const status = runStatus(run);

    els.runStatus.textContent = statusLabels[status] || safeText(status);
    els.runStatus.className = `dataset-center-status ${statusClass(status)}`;
    els.runTrigger.hidden = !run;
    els.runTrigger.textContent = run?.trigger === 'manual' ? '手动触发' : '自动触发';

    if (!run) {
      els.runMeta.textContent = '尚未执行发布；每日 07:00 会自动执行同一链路';
      els.progress.textContent = '尚未读取发布进度';
      els.progressMeta.textContent = '0 / 0 个数据集';
      els.progressBar.style.transform = 'scaleX(0)';
      els.progressTrack.setAttribute('aria-valuenow', '0');
      els.publishButton.disabled = false;
      els.retryFailedButton.hidden = true;
      renderStages();
      renderErrorStrip();
      return;
    }

    const started = formatDateTime(run.started);
    els.runMeta.textContent = `任务 #${run.id} · 开始于 ${started} · 与每日 07:00 自动发布共用同一链路`;

    const percent = Math.max(0, Math.min(100, Number(overall?.percent || (status === 'success' ? 100 : 0))));
    const completed = Number(overall?.completedDatasets || 0);
    const total = Number(overall?.totalDatasets || state.overview?.summary?.publishDatasetCount || 0);
    const remaining = estimateRemaining(progress);
    const elapsed = overall?.elapsedMs != null ? formatDuration(overall.elapsedMs) : formatDuration(run.durationMs);

    const message = overall?.message || run.result || (
      status === 'success' ? '本轮发布完成' :
        status === 'failed' ? '本轮发布存在失败项' :
          status === 'queued' ? '发布任务已排队' : '正在发布数据集'
    );
    els.progress.textContent = message;
    els.progressMeta.textContent = status === 'running'
      ? `已运行 ${elapsed}${remaining ? ` · 预计还需 ${remaining}` : ''} · 已完成 ${completed} / ${total} 个数据集`
      : `${status === 'success' ? `耗时 ${elapsed}` : `已耗时 ${elapsed}`} · 已完成 ${completed} / ${total} 个数据集`;
    els.progressBar.style.transform = `scaleX(${percent / 100})`;
    els.progressTrack.setAttribute('aria-valuenow', String(Math.round(percent)));

    const active = isActiveRun(run);
    els.publishButton.disabled = active;
    const retryableIds = retryableDatasetIds(run);
    els.retryFailedButton.hidden = active || retryableIds.length === 0;
    els.retryFailedButton.dataset.datasetIds = JSON.stringify(retryableIds);
    renderStages();
    renderErrorStrip();
  }

  function renderMetrics() {
    renderSummary();
    renderRun();
  }

  function currentDatasetRows() {
    const catalog = state.overview?.datasets || [];
    const snapshots = new Map(progressDatasets().map((item) => [item.datasetId, item]));
    return catalog.map((dataset) => ({
      catalog: dataset,
      progress: snapshots.get(dataset.dataset_id) || null,
    }));
  }

  function stepPill(dataset, step) {
    const item = dataset.progress?.steps?.[step];
    const status = item?.status || 'pending';
    return `<span class="dataset-center-step-pill ${statusClass(status)}" title="${escapeHtml(item?.message || '')}">${escapeHtml(statusLabels[status] || stepLabels[step])}</span>`;
  }

  function renderDatasetRows() {
    const rows = currentDatasetRows();
    // 组合数据集固定排在组件之前，其余保持后端顺序
    if (!rows.length) {
      els.rows.innerHTML = '<tr><td colspan="11" class="dataset-center-empty">没有可展示的发布数据集</td></tr>';
      return;
    }
    const ordered = window.DatasetCenterJson
      ? window.DatasetCenterJson.sortCatalogByKind(
        rows.map((row) => row.catalog),
      )
      : rows.map((row) => row.catalog);
    const rowByCatalog = new Map(rows.map((row) => [row.catalog.dataset_id, row]));
    els.rows.innerHTML = ordered.map((catalog) => {
      const { progress } = rowByCatalog.get(catalog.dataset_id) || {};
      const dataset = progress || {};
      const activeVersion = catalog.activeVersion || catalog.latestVersion || dataset.version;
      const coverageEnd = dataset.coverageEnd || (
        state.versions.find((item) => item.datasetId === catalog.dataset_id)?.coverageEnd
      );
      const resultStatus = dataset.status || 'pending';
      const error = dataset.error;
      const isComposite = catalog.kind === 'composite';
      const tableCount = isComposite
        ? (Array.isArray(catalog.members) ? catalog.members.length : 0)
        : (Array.isArray(catalog.tables) ? catalog.tables.length : 0);
      const sourceCount = Array.isArray(catalog.sourceDatasetIds) ? catalog.sourceDatasetIds.length : 0;
      const actionLabel = error ? '查看错误' : '查看详情';
      // 组合数据集的覆盖是成员交集，必须用计算值，不能用单个成员的终点
      const compositeCoverage = isComposite && window.DatasetCenterJson
        ? window.DatasetCenterJson.compositeCoverage({ catalog })
        : null;
      const effectiveCoverageEnd = compositeCoverage
        ? compositeCoverage.end
        : coverageEnd;
      const kindTag = isComposite
        ? '<span class="dataset-center-pill is-running">组合</span>'
        : '';
      return `
        <tr class="${error ? 'has-error' : ''}${isComposite ? ' is-composite' : ''}">
          <td>
            <div class="dataset-center-name">
              <span class="dataset-center-name-icon"><i class="${datasetIcons[catalog.dataset_id] || 'ri-stack-line'}" aria-hidden="true"></i></span>
              <span>
                <strong>${escapeHtml(catalog.label)} ${kindTag}</strong>
                <small>${escapeHtml(catalog.dataset_id)}</small>
              </span>
            </div>
          </td>
          <td>
            <span class="dataset-center-table-count">${formatNumber(tableCount)} ${isComposite ? '个成员' : '张'}</span>
            <small class="dataset-center-cell-note">${isComposite ? '引用六个数据集版本' : `${formatNumber(sourceCount)} 个 CSV 数据源`}</small>
          </td>
          <td class="dataset-center-mono">${escapeHtml(effectiveCoverageEnd || '—')}</td>
          <td class="dataset-center-version">${escapeHtml(activeVersion || '—')}</td>
          <td>${stepPill({ progress }, 'coverage')}</td>
          <td>${stepPill({ progress }, 'version')}</td>
          <td>${stepPill({ progress }, 'quality')}</td>
          <td>${stepPill({ progress }, 'manifest')}</td>
          <td>${stepPill({ progress }, 'helix_sync')}</td>
          <td>${statusPill(resultStatus)}</td>
          <td class="dataset-center-action-cell">
            <div>
              <button class="dataset-center-icon-btn" type="button"
                      data-helix-registration="${escapeHtml(catalog.dataset_id)}"
                      aria-label="${escapeHtml(`复制 Helix 登记包：${catalog.label}`)}"
                      title="${escapeHtml(`复制 Helix 登记包：${activeVersion || '当前版本'}`)}">
                <i class="ri-file-shield-2-line" aria-hidden="true"></i>
              </button>
              <button class="dataset-center-icon-btn" type="button"
                      data-dataset-detail="${escapeHtml(catalog.dataset_id)}"
                      aria-label="${escapeHtml(`${actionLabel}：${catalog.label}`)}"
                      title="${escapeHtml(actionLabel)}">
                <i class="${error ? 'ri-error-warning-line' : 'ri-arrow-right-s-line'}" aria-hidden="true"></i>
              </button>
            </div>
          </td>
        </tr>
      `;
    }).join('');
  }

  function renderSources() {
    const sources = state.overview?.sources || [];
    if (!sources.length) {
      els.sourceList.textContent = '暂无数据源信息';
      return;
    }
    els.sourceList.innerHTML = sources.map((source) => `
      <span class="dataset-center-source-chip" title="${escapeHtml(`${source.dataset_id} · ${source.table}`)}">
        <strong>${escapeHtml(source.label)}</strong>
        <span>${escapeHtml(source.dataset_id)}</span>
      </span>
    `).join('');
  }

  function renderErrorStrip() {
    const run = state.overview?.latestRun;
    const failedIds = failedDatasetIds(run);
    if (!failedIds.length) {
      els.errorStrip.hidden = true;
      els.errorSummary.replaceChildren();
      return;
    }
    const errors = collectErrors(run);
    const first = errors[0];
    const label = first?.datasetId ? datasetLabel(first.datasetId) : `${failedIds.length} 个数据集`;
    const stage = first?.stage ? (stepLabels[first.stage] || first.stage) : '发布';
    const reason = first?.message || run?.result || '发布未完成';
    els.errorStrip.hidden = false;
    els.errorSummary.innerHTML = `
      <strong>${failedIds.length} 个数据集需要处理</strong>
      <span>${escapeHtml(label)}在${escapeHtml(stage)}阶段失败：${escapeHtml(reason)}</span>
    `;
  }

  function renderVersions() {
    const catalog = state.overview?.datasets || [];
    const options = ['<option value="">全部数据集</option>'].concat(
      catalog.map((item) => `<option value="${escapeHtml(item.dataset_id)}">${escapeHtml(item.label)}</option>`),
    );
    els.versionDataset.innerHTML = options.join('');
    els.versionDataset.value = state.versionDataset;

    const filtered = state.versionDataset
      ? state.versions.filter((item) => item.datasetId === state.versionDataset)
      : state.versions;
    els.versionSummary.textContent = `显示 ${formatNumber(filtered.length)} / ${formatNumber(state.versions.length)} 个版本`;

    if (!filtered.length) {
      els.versionRows.innerHTML = '<tr><td colspan="7" class="dataset-center-empty">当前筛选没有版本记录</td></tr>';
      return;
    }

    els.versionRows.innerHTML = filtered.map((version) => {
      const catalogItem = catalogDataset(version.datasetId);
      const active = catalogItem?.activeVersion === version.version;
      return `
        <tr>
          <td>
            <div class="dataset-center-version-name">
              <strong>${escapeHtml(catalogItem?.label || version.datasetId)}</strong>
              <small>${escapeHtml(version.datasetId)}</small>
            </div>
          </td>
          <td>
            <span class="dataset-center-version">${escapeHtml(version.version)}</span>
            ${active ? '<span class="dataset-center-pill is-success">当前使用</span>' : ''}
          </td>
          <td class="dataset-center-mono">${escapeHtml(version.coverageStart)} → ${escapeHtml(version.coverageEnd)}</td>
          <td>${statusPill(version.qualityStatus, version.qualityStatus === 'passed' ? '通过' : version.qualityStatus)}</td>
          <td><span class="dataset-center-storage">${escapeHtml(version.storageMode || '—')}</span></td>
          <td class="dataset-center-mono">${escapeHtml(formatDateTime(version.publishedAt))}</td>
          <td><span class="dataset-center-pill is-success">已落盘</span></td>
        </tr>
      `;
    }).join('');
  }

  function historyFilteredItems() {
    return state.history.filter((run) => {
      if (state.historyStatus && runStatus(run) !== state.historyStatus) return false;
      if (state.historyTrigger && run.trigger !== state.historyTrigger) return false;
      return true;
    });
  }

  function historySummary(run) {
    const summary = effectiveProgress(run)?.summary || {};
    const parts = [
      ['published', '发布'],
      ['unchanged', '复用'],
      ['skipped', '跳过'],
    ].map(([key, label]) => `${label} ${Number(summary[key] || 0)}`);
    const failed = Number(summary.failed || 0) + Number(summary.blocked || 0) + Number(summary.conflict || 0);
    if (failed) parts.push(`失败 ${failed}`);
    return parts.join(' · ');
  }

  function historyErrorText(run) {
    const errors = collectErrors(run);
    if (errors.length) {
      return errors[0].message || errors[0].code || '发布失败';
    }
    return run.result || '';
  }

  function renderHistory() {
    const filtered = historyFilteredItems();
    els.historySummary.textContent = `显示 ${formatNumber(filtered.length)} / ${formatNumber(state.history.length)} 轮发布`;
    if (!filtered.length) {
      els.historyRows.innerHTML = '<tr><td colspan="8" class="dataset-center-empty">当前筛选没有发布记录</td></tr>';
      return;
    }
    els.historyRows.innerHTML = filtered.map((run) => {
      const status = runStatus(run);
      const canInspect = status === 'failed' || collectErrors(run).length > 0;
      return `
        <tr class="${status === 'failed' ? 'has-error' : ''}">
          <td class="dataset-center-mono">#${escapeHtml(run.id)}</td>
          <td>${run.trigger === 'manual' ? '手动' : '自动'}</td>
          <td class="dataset-center-mono">${escapeHtml(formatDateTime(run.started))}</td>
          <td class="dataset-center-mono">${escapeHtml(formatDuration(run.durationMs))}</td>
          <td>${escapeHtml(historySummary(run))}</td>
          <td class="dataset-center-history-error" title="${escapeHtml(historyErrorText(run))}">${escapeHtml(historyErrorText(run) || '—')}</td>
          <td>${statusPill(status)}</td>
          <td class="dataset-center-action-cell">
            ${canInspect ? `
              <button class="dataset-center-icon-btn is-danger" type="button"
                      data-history-error="${escapeHtml(run.id)}" aria-label="查看任务 #${escapeHtml(run.id)} 错误详情">
                <i class="ri-error-warning-line" aria-hidden="true"></i>
              </button>
            ` : '<span class="dataset-center-muted">—</span>'}
          </td>
        </tr>
      `;
    }).join('');
  }

  function renderAll() {
    if (!state.overview) return;
    const warnings = state.overview.warnings || [];
    setNotice(warnings.join('；'), 'warning');
    renderMetrics();
    renderDatasetRows();
    renderSources();
    renderVersions();
    renderHistory();
  }

  async function apiFetch(url, options = {}) {
    const response = await fetch(url, {
      headers: {
        Accept: 'application/json',
        ...(options.body ? { 'Content-Type': 'application/json' } : {}),
        ...(options.headers || {}),
      },
      ...options,
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok || data.success === false) {
      throw new Error(data.message || data.detail || `HTTP ${response.status}`);
    }
    return data;
  }

  async function loadCurrentRun() {
    const data = await apiFetch(endpoints.publish);
    if (state.overview) state.overview.latestRun = data.task || null;
    renderMetrics();
    renderDatasetRows();
    renderErrorStrip();
    return data;
  }

  function clearPoll() {
    if (state.pollTimer) {
      clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function schedulePoll(delay, full = false) {
    clearPoll();
    if (!PageLifecycle.isActive('dataset-center')) return;
    state.pollTimer = setTimeout(() => refresh({ full }), delay);
  }

  async function refresh({ full = false, manual = false } = {}) {
    if (state.inflight) return;
    if (!manual && !PageLifecycle.isActive('dataset-center')) {
      clearPoll();
      return;
    }
    state.inflight = true;
    if (manual) els.refreshButton.disabled = true;
    try {
      const progressOnly = !full && isActiveRun(state.overview?.latestRun);
      if (full || !state.overview) {
        const [overview, versions, history] = await Promise.all([
          apiFetch(endpoints.overview),
          apiFetch(endpoints.versions),
          apiFetch(endpoints.history),
        ]);
        state.overview = overview;
        state.versions = Array.isArray(versions.versions) ? versions.versions : [];
        state.history = Array.isArray(history.items) ? history.items : [];
      } else if (progressOnly) {
        await loadCurrentRun();
      } else {
        state.overview = await apiFetch(endpoints.overview);
      }
      renderAll();
      const active = isActiveRun(state.overview?.latestRun);
      const address = [
        state.overview?.latestRun?.id,
        runStatus(state.overview?.latestRun),
        state.overview?.latestRun?.progressUpdatedAt,
      ].join(':');
      const becameIdle = state.lastAddress && state.lastAddress !== address && !active;
      state.lastAddress = address;
      if (becameIdle) {
        schedulePoll(250, true);
      } else {
        schedulePoll(active ? 1000 : 10000, !active);
      }
    } catch (error) {
      console.error('数据集中心刷新失败:', error);
      setNotice(`刷新失败：${error.message || error}`, 'error');
      if (!state.overview) {
        els.rows.innerHTML = '<tr><td colspan="11" class="dataset-center-empty">读取失败，请点击右上角刷新重试</td></tr>';
      }
      schedulePoll(isActiveRun(state.overview?.latestRun) ? 3000 : 10000);
    } finally {
      state.inflight = false;
      els.refreshButton.disabled = false;
    }
  }

  function switchTab(tab) {
    state.activeTab = tab;
    document.querySelectorAll('[data-dataset-tab]').forEach((button) => {
      const active = button.dataset.datasetTab === tab;
      button.classList.toggle('active', active);
      button.setAttribute('aria-selected', String(active));
    });
    const panels = {
      overview: document.getElementById('datasetCenterOverview'),
      versions: document.getElementById('datasetCenterVersions'),
      history: document.getElementById('datasetCenterHistory'),
    };
    Object.entries(panels).forEach(([key, panel]) => {
      if (panel) panel.hidden = key !== tab;
    });
  }

  function openDrawer() {
    state.lastFocused = document.activeElement;
    els.drawer.hidden = false;
    document.body.classList.add('dataset-center-drawer-open');
    els.drawer.querySelector('button, [href], input, select, textarea')?.focus();
  }

  function closeDrawer() {
    els.drawer.hidden = true;
    document.body.classList.remove('dataset-center-drawer-open');
    state.drawerError = null;
    state.drawerDatasetId = null;
    state.drawerRunId = null;
    els.retryOne.hidden = true;
    if (state.lastFocused && typeof state.lastFocused.focus === 'function') {
      state.lastFocused.focus();
    }
  }

  function genericErrorForDataset(datasetId) {
    const dataset = progressDataset(datasetId);
    if (dataset?.error) return dataset.error;
    const run = state.overview?.latestRun;
    if (runStatus(run) === 'failed') {
      return {
        code: 'PUBLISH_FAILED',
        stage: 'result',
        message: run.result || '发布任务失败',
        detail: run.result || '',
        hint: '检查失败阶段后重试该数据集',
        retryable: true,
        datasetId,
      };
    }
    return null;
  }

  function detailRow(label, value) {
    return `
      <div class="dataset-center-detail-row">
        <dt>${escapeHtml(label)}</dt>
        <dd>${escapeHtml(value || '—')}</dd>
      </div>
    `;
  }

  /** 数据集说明区块：说明与发布进度相互独立，失败时也要能看到。 */
  function datasetDescriptionSection(catalog) {
    const details = catalog?.details || {};
    const contents = Array.isArray(details.contents) ? details.contents : [];
    const modes = Array.isArray(details.adjustmentModes) ? details.adjustmentModes : [];
    const limits = Array.isArray(details.limitations) ? details.limitations : [];
    const pointInTime = details.pointInTime || {};
    const pointInTimeText = pointInTime.financials
      ? '财务数据支持按可见日 as-of 合并'
      : '当前不声明财务时点能力';
    const indexPIT = pointInTime.indexConstituents
      ? '；指数成分支持历史时点'
      : '';
    return `
      <section class="dataset-center-drawer-section">
        <h4>数据集说明</h4>
        <p class="dataset-center-description">${escapeHtml(
          details.purpose || catalog?.description || '暂无说明',
        )}</p>
        <dl class="dataset-center-detail-list">
          ${detailRow('包含内容', contents.join('、'))}
          ${detailRow('更新频率', details.updateCadence)}
          ${detailRow('覆盖口径', details.coverageRule)}
          ${detailRow('复权方式', modes.join(' / '))}
          ${detailRow('Point-in-Time', pointInTimeText + indexPIT)}
          ${detailRow('Helix 用法', details.helixUsage)}
          ${detailRow('限制', limits.join('；'))}
        </dl>
      </section>
    `;
  }

  /** 组合数据集的成员列表：冻结的版本、hash、角色与覆盖。 */
  function compositeMembersSection(catalog) {
    const members = Array.isArray(catalog?.members) ? catalog.members : [];
    if (!members.length) return '';
    const roleLabels = {
      primaryStockDaily: 'A 股主行情',
      primaryEtfDaily: 'ETF 主行情',
      dimensions: '基础维度',
      industry: '行业数据',
      indexDaily: '指数数据',
      financials: '财务数据',
    };
    const rows = members.map((member) => `
      <tr>
        <td>${escapeHtml(member.datasetId || '—')}</td>
        <td class="dataset-center-mono">${escapeHtml(member.version || '—')}</td>
        <td>${escapeHtml(roleLabels[member.role] || member.role || '—')}</td>
        <td class="dataset-center-mono">${escapeHtml(
          member.coverage?.start || '—',
        )} → ${escapeHtml(member.coverage?.end || '—')}</td>
        <td>${statusPill(
          member.qualityStatus === 'passed' ? 'success' : member.qualityStatus,
          member.qualityStatus === 'passed' ? '通过' : member.qualityStatus,
        )}</td>
        <td class="dataset-center-mono">${escapeHtml(
          String(member.manifestHash || '').slice(0, 14) || '—',
        )}</td>
      </tr>
    `).join('');
    return `
      <section class="dataset-center-drawer-section">
        <h4>组成成员（${members.length}）</h4>
        <p class="dataset-center-description">
          组合数据集只冻结下面这些成员的版本与 hash，不会复制任何行情表。
          Helix 展开时按策略市场挑选主行情，其余成员按角色作为辅助数据。
        </p>
        <div class="dataset-center-table-wrap">
          <table class="dataset-center-table dataset-center-members-table">
            <thead>
              <tr>
                <th>数据集</th><th>版本</th><th>角色</th>
                <th>覆盖</th><th>质量</th><th>Hash</th>
              </tr>
            </thead>
            <tbody>${rows}</tbody>
          </table>
        </div>
      </section>
    `;
  }

  function showDatasetDrawer(datasetId) {
    const dataset = progressDataset(datasetId);
    const catalog = catalogDataset(datasetId);
    const error = genericErrorForDataset(datasetId);
    const run = state.overview?.latestRun;
    state.drawerDatasetId = datasetId;
    state.drawerError = error;
    state.drawerRunId = run?.id || null;

    els.drawerTitle.textContent = `${catalog?.label || datasetId}${error ? ' · 发布错误' : ' · 发布详情'}`;
    els.drawerSubtitle.textContent = run?.id
      ? `数据集 ${datasetId} · 任务 #${run.id}`
      : `数据集 ${datasetId}`;

    const stepRows = Object.entries(stepLabels).map(([step, label]) => {
      const item = dataset?.steps?.[step] || { status: 'pending', message: '' };
      return `
        <div class="dataset-center-detail-row">
          <dt>${escapeHtml(label)}</dt>
          <dd>${statusPill(item.status)} <span>${escapeHtml(item.message || '')}</span></dd>
        </div>
      `;
    }).join('');

    const errorSection = error ? `
      <section class="dataset-center-drawer-section">
        <h4>错误分类</h4>
        <span class="dataset-center-error-code">${escapeHtml(error.code || 'UNKNOWN')}</span>
        <p class="dataset-center-error-message">${escapeHtml(error.message || '发布失败')}</p>
      </section>
      <section class="dataset-center-drawer-section">
        <h4>处理信息</h4>
        <dl class="dataset-center-detail-list">
          ${detailRow('数据集', `${catalog?.label || datasetId}（${datasetId}）`)}
          ${detailRow('失败阶段', stepLabels[error.stage] || error.stage || '发布')}
          ${detailRow('操作建议', error.hint || '检查发布配置后重试')}
          ${detailRow('可重试', error.retryable === false ? '需先修复配置' : '可以重试')}
        </dl>
      </section>
      <section class="dataset-center-drawer-section">
        <h4>技术详情</h4>
        <pre class="dataset-center-error-detail">${escapeHtml(error.detail || error.message || '')}</pre>
      </section>
    ` : `
      <section class="dataset-center-drawer-section">
        <h4>执行情况</h4>
        <dl class="dataset-center-detail-list">${stepRows}</dl>
      </section>
    `;

    // 说明与成员列表始终展示，错误信息追加在后面
    els.drawerBody.innerHTML = [
      datasetDescriptionSection(catalog),
      compositeMembersSection(catalog),
      errorSection,
    ].join('');
    els.retryOne.hidden = (
      !error
      || error.retryable === false
      || ['queued', 'running'].includes(runStatus(run))
    );
    els.retryOne.dataset.datasetIds = JSON.stringify([datasetId]);
    openDrawer();
  }

  function showRunError(runId) {
    const run = state.history.find((item) => String(item.id) === String(runId))
      || (String(state.overview?.latestRun?.id) === String(runId) ? state.overview.latestRun : null);
    if (!run) return;
    const error = collectErrors(run)[0] || {
      code: 'PUBLISH_FAILED',
      stage: 'result',
      message: run.result || '发布任务失败',
      detail: run.result || '',
      hint: '查看本轮数据集结果后重试失败项',
      retryable: true,
    };
    const datasetId = error.datasetId || failedDatasetIds(run)[0] || null;
    state.drawerError = error;
    state.drawerDatasetId = datasetId;
    state.drawerRunId = run.id;
    els.drawerTitle.textContent = datasetId
      ? `${datasetLabel(datasetId)} · 发布错误`
      : `任务 #${run.id} · 发布错误`;
    els.drawerSubtitle.textContent = `任务 #${run.id} · ${formatDateTime(run.started)} · ${run.trigger === 'manual' ? '手动触发' : '自动触发'}`;
    els.drawerBody.innerHTML = `
      <section class="dataset-center-drawer-section">
        <h4>错误分类</h4>
        <span class="dataset-center-error-code">${escapeHtml(error.code || 'UNKNOWN')}</span>
        <p class="dataset-center-error-message">${escapeHtml(error.message || run.result || '发布失败')}</p>
      </section>
      <section class="dataset-center-drawer-section">
        <h4>处理信息</h4>
        <dl class="dataset-center-detail-list">
          ${detailRow('数据集', datasetId ? `${datasetLabel(datasetId)}（${datasetId}）` : '—')}
          ${detailRow('失败阶段', stepLabels[error.stage] || error.stage || '发布')}
          ${detailRow('操作建议', error.hint || '检查发布配置后重试')}
        </dl>
      </section>
      <section class="dataset-center-drawer-section">
        <h4>技术详情</h4>
        <pre class="dataset-center-error-detail">${escapeHtml(error.detail || error.message || run.result || '')}</pre>
      </section>
    `;
    els.retryOne.hidden = !datasetId || error.retryable === false || isActiveRun(run);
    els.retryOne.dataset.datasetIds = JSON.stringify(datasetId ? [datasetId] : []);
    openDrawer();
  }

  function openFirstError() {
    const errors = collectErrors();
    if (errors.length && errors[0].datasetId) {
      showDatasetDrawer(errors[0].datasetId);
      return;
    }
    const firstFailed = failedDatasetIds()[0];
    if (firstFailed) showDatasetDrawer(firstFailed);
  }

  async function copyText(text, successMessage) {
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
      } else {
        const textarea = document.createElement('textarea');
        textarea.value = text;
        textarea.style.position = 'fixed';
        textarea.style.opacity = '0';
        document.body.appendChild(textarea);
        textarea.select();
        document.execCommand('copy');
        textarea.remove();
      }
      toast(successMessage);
    } catch (errorObject) {
      toast(`复制失败：${errorObject.message || errorObject}`, 'error');
    }
  }

  async function copyDiagnostics() {
    const error = state.drawerError;
    if (!error) {
      toast('没有可复制的错误信息');
      return;
    }
    const text = [
      `code: ${error.code || 'UNKNOWN'}`,
      `stage: ${error.stage || '—'}`,
      `dataset_id: ${error.datasetId || state.drawerDatasetId || '—'}`,
      `message: ${error.message || '—'}`,
      `hint: ${error.hint || '—'}`,
      '',
      error.detail || '',
    ].join('\n');
    await copyText(text, '诊断信息已复制');
  }

  async function copySuccessfulDatasets() {
    if (!window.DatasetCenterJson) {
      toast('数据集 JSON 工具未加载', 'error');
      return;
    }
    const progressDatasets = currentDatasetRows()
      .map((row) => row.progress)
      .filter(Boolean);
    const payload = window.DatasetCenterJson.successfulDatasets({
      overview: state.overview,
      progressDatasets,
      versions: state.versions,
    });
    if (!payload.count) {
      toast('当前没有创建成功的数据集');
      return;
    }
    await copyText(
      JSON.stringify(payload, null, 2),
      `已复制 ${payload.count} 个创建成功的数据集`,
    );
  }

  async function copyOverviewJson() {
    if (!state.overview) {
      toast('数据集概览尚未加载');
      return;
    }
    const payload = {
      schema_version: 1,
      exported_at: new Date().toISOString(),
      data: state.overview,
    };
    await copyText(JSON.stringify(payload, null, 2), '数据集概览 JSON 已复制');
  }

  async function copyHelixRegistration(datasetId, triggerButton = null) {
    if (!window.DatasetCenterJson) {
      toast('数据集 JSON 工具未加载', 'error');
      return;
    }
    const target = window.DatasetCenterJson.helixRegistrationTarget({
      overview: state.overview,
      progressDatasets: currentDatasetRows()
        .map((row) => row.progress)
        .filter(Boolean),
      datasetId,
    });
    if (!target?.version) {
      toast('该数据集当前没有可用版本');
      return;
    }
    if (triggerButton) triggerButton.disabled = true;
    try {
      const response = await apiFetch(endpoints.registration(target.id, target.version));
      const request = window.DatasetCenterJson.helixRegistrationRequest(response);
      await copyText(
        JSON.stringify(request, null, 2),
        `${target.id}@${target.version} 的 Helix 登记包已复制`,
      );
    } catch (errorObject) {
      toast(`复制 Helix 登记包失败：${errorObject.message || errorObject}`, 'error');
    } finally {
      if (triggerButton) triggerButton.disabled = false;
    }
  }

  async function publishDatasets(datasetIds = null, triggerButton = null) {
    if (state.inflight) return;
    const active = isActiveRun(state.overview?.latestRun);
    if (active) {
      toast('已有一轮发布正在运行');
      return;
    }
    const button = triggerButton || els.publishButton;
    const original = button.innerHTML;
    button.disabled = true;
    button.textContent = '正在提交…';
    try {
      const payload = datasetIds?.length ? { dataset_ids: datasetIds } : {};
      const data = await apiFetch(endpoints.publish, {
        method: 'POST',
        body: JSON.stringify(payload),
      });
      toast(data.message || '发布任务已提交');
      closeDrawer();
      switchTab('overview');
      await refresh({ full: true, manual: true });
      schedulePoll(1000);
    } catch (error) {
      toast(`发布提交失败：${error.message || error}`, 'error');
    } finally {
      button.disabled = false;
      button.innerHTML = original;
      renderRun();
    }
  }

  function confirmPublishAll() {
    const ids = (state.overview?.datasets || []).map((item) => item.dataset_id);
    if (!ids.length) {
      toast('尚未读取到发布数据集，请先刷新');
      return;
    }
    if (typeof window.showConfirmDialog !== 'function') {
      publishDatasets();
      return;
    }
    window.showConfirmDialog({
      title: '确认发布全部数据集',
      bodyHtml: `
        <p style="margin-top:0;">将依次检查并发布当前已登记的全部数据集。</p>
        <p style="margin-bottom:0;color:var(--muted);font-size:13px;">已兼容且内容未变化的版本会直接复用；质量门禁不通过的数据集不会生成新版本。</p>
      `,
      confirmText: '开始发布',
      onConfirm: () => publishDatasets(),
    });
  }

  function retryFromButton(button) {
    let ids = [];
    try {
      ids = JSON.parse(button.dataset.datasetIds || '[]');
    } catch (error) {
      ids = [];
    }
    if (!Array.isArray(ids) || !ids.length) {
      toast('没有可重试的失败数据集');
      return;
    }
    publishDatasets(ids, button);
  }

  function bindEvents() {
    document.querySelectorAll('[data-dataset-tab]').forEach((button) => {
      button.addEventListener('click', () => switchTab(button.dataset.datasetTab));
      button.addEventListener('keydown', (event) => {
        if (!['ArrowLeft', 'ArrowRight'].includes(event.key)) return;
        event.preventDefault();
        const tabs = Array.from(document.querySelectorAll('[data-dataset-tab]'));
        const current = tabs.indexOf(button);
        const next = event.key === 'ArrowRight'
          ? (current + 1) % tabs.length
          : (current - 1 + tabs.length) % tabs.length;
        tabs[next].focus();
        switchTab(tabs[next].dataset.datasetTab);
      });
    });

    els.refreshButton.addEventListener('click', () => refresh({ full: true, manual: true }));
    els.copySuccessfulButton.addEventListener('click', copySuccessfulDatasets);
    els.copyOverviewButton.addEventListener('click', copyOverviewJson);
    els.publishButton.addEventListener('click', confirmPublishAll);
    els.retryFailedButton.addEventListener('click', () => retryFromButton(els.retryFailedButton));
    els.retryOne.addEventListener('click', () => retryFromButton(els.retryOne));
    els.copyError.addEventListener('click', copyDiagnostics);
    els.versionDataset.addEventListener('change', () => {
      state.versionDataset = els.versionDataset.value;
      renderVersions();
    });
    els.historyStatus.addEventListener('change', () => {
      state.historyStatus = els.historyStatus.value;
      renderHistory();
    });
    els.historyTrigger.addEventListener('change', () => {
      state.historyTrigger = els.historyTrigger.value;
      renderHistory();
    });

    els.rows.addEventListener('click', (event) => {
      const copyButton = event.target.closest('[data-helix-registration]');
      if (copyButton) {
        copyHelixRegistration(copyButton.dataset.helixRegistration, copyButton);
        return;
      }
      const button = event.target.closest('[data-dataset-detail]');
      if (button) showDatasetDrawer(button.dataset.datasetDetail);
    });
    els.historyRows.addEventListener('click', (event) => {
      const button = event.target.closest('[data-history-error]');
      if (button) showRunError(button.dataset.historyError);
    });
    els.errorSummary.addEventListener('click', openFirstError);
    document.getElementById('datasetCenterOpenErrors')?.addEventListener('click', openFirstError);

    document.getElementById('datasetCenterCloseError')?.addEventListener('click', closeDrawer);
    els.drawer.addEventListener('click', (event) => {
      if (event.target === els.drawer) closeDrawer();
    });
    document.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && !els.drawer.hidden) closeDrawer();
    });
  }

  function initialize() {
    bindEvents();
    switchTab('overview');
    PageLifecycle.onChange((activeSection, visible) => {
      if (activeSection === 'dataset-center' && visible) {
        refresh({ full: !state.overview });
      } else {
        clearPoll();
      }
    });
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initialize, { once: true });
  } else {
    initialize();
  }
})();
