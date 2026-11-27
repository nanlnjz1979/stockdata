(function(root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  if (root) root.LoadProgressUI = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function() {
  'use strict';

  const STAGE_LABELS = {
    queued: '等待执行',
    merging: '合并 CSV',
    packing: '打包 all.csv',
    importing: '导入 ClickHouse',
    committing_files: '提交归档文件',
  };

  function count(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function formatDuration(seconds) {
    if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) {
      return '';
    }
    const total = Math.max(0, Math.floor(Number(seconds)));
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    const two = value => String(value).padStart(2, '0');
    return hours > 0
      ? `${two(hours)}:${two(minutes)}:${two(secs)}`
      : `${two(minutes)}:${two(secs)}`;
  }

  function elapsedSeconds(startedAt, now = Date.now()) {
    if (!startedAt) return null;
    const started = Date.parse(startedAt);
    if (!Number.isFinite(started)) return null;
    return Math.max(0, Math.floor((Number(now) - started) / 1000));
  }

  function stageLabel(stage) {
    return STAGE_LABELS[stage] || '处理中';
  }

  function clampPercent(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return 0;
    return Math.min(100, Math.max(0, Math.round(number)));
  }

  function progressState(job) {
    if (!job || !job.status) {
      return {
        visible: false,
        status: 'idle',
        stage: '',
        label: '',
        mode: 'determinate',
        percent: 0,
        valueText: '',
      };
    }

    const status = String(job.status);
    const stage = String(job.stage || (status === 'completed' ? 'completed' : ''));
    let label = stageLabel(stage);
    if (status === 'completed') label = '装载完成';
    if (status === 'queued') label = '等待执行';
    if (status === 'failed' && !stage) label = '装载失败';
    const percent = status === 'completed'
      ? 100
      : (status === 'queued' ? 0 : clampPercent(job.percent));
    const mode = status === 'running' && stage === 'importing'
      ? 'indeterminate'
      : 'determinate';

    return {
      visible: true,
      status,
      stage,
      label,
      mode,
      percent,
      valueText: `${label}，${percent}%`,
    };
  }

  function metricItems(job, now = Date.now()) {
    if (!job || job.status === 'queued') return [];
    const metrics = [];
    const completed = Number(job.completed_files) || 0;
    const total = Number(job.total_files) || 0;
    if (total > 0) {
      metrics.push({ label: '文件', value: `${count(completed)} / ${count(total)}` });
    }
    const succeeded = Number(job.success_count) || 0;
    const failed = Number(job.failed_count) || 0;
    if (succeeded > 0 || failed > 0) {
      metrics.push({
        label: '成功 / 失败',
        value: `${count(succeeded)} / ${count(failed)}`,
      });
    }
    const mergedRows = Number(job.merged_rows) || 0;
    if (mergedRows > 0) {
      metrics.push({ label: '合并输入', value: `${count(mergedRows)} 行` });
    }
    if (job.current_code) {
      metrics.push({ label: '当前代码', value: String(job.current_code) });
    }
    const loadedRows = Number(job.loaded_rows) || 0;
    if (loadedRows > 0) {
      metrics.push({ label: '写入行数', value: `${count(loadedRows)} 行` });
    }
    const elapsed = elapsedSeconds(job.started_at, now);
    if (elapsed !== null) {
      metrics.push({
        label: job.status === 'completed' ? '耗时' : '已用时',
        value: formatDuration(elapsed),
      });
    }
    return metrics;
  }

  function queueItems(job, pending) {
    const queued = Array.isArray(job?.queued_jobs) ? job.queued_jobs : [];
    const pendingByTable = new Map(
      (Array.isArray(pending?.items) ? pending.items : [])
        .map(item => [item.table_name, Number(item.pending_files) || 0]),
    );
    return queued.map((item, index) => ({
      position: index + 1,
      label: item.label || item.table_name || `任务 ${index + 1}`,
      tableName: item.table_name || '',
      pendingFiles: pendingByTable.get(item.table_name) || 0,
    }));
  }

  return {
    STAGE_LABELS,
    formatDuration,
    elapsedSeconds,
    stageLabel,
    clampPercent,
    progressState,
    metricItems,
    queueItems,
  };
});
