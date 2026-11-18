(function(root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  if (root) root.IntegrityScanUI = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function() {
  'use strict';

  const STAGES = [
    { id: 'preparing', label: '准备数据' },
    { id: 'cross_table', label: '跨表检查' },
    { id: 'scanning', label: '扫描股票' },
    { id: 'summarizing', label: '汇总结果' },
  ];

  const STATUS_META = {
    queued: { label: '排队中', tone: 'neutral', icon: 'ri-time-line' },
    running: { label: '运行中', tone: 'running', icon: 'ri-loader-4-line' },
    success: { label: '已完成', tone: 'success', icon: 'ri-checkbox-circle-fill' },
    stopped: { label: '已停止', tone: 'warning', icon: 'ri-pause-circle-fill' },
    failed: { label: '运行失败', tone: 'error', icon: 'ri-error-warning-fill' },
    interrupted: { label: '运行中断', tone: 'error', icon: 'ri-link-unlink' },
  };

  function statusMeta(snapshot) {
    const status = snapshot.display_status || snapshot.status || 'queued';
    return STATUS_META[status] || {
      label: status,
      tone: 'neutral',
      icon: 'ri-question-line',
    };
  }

  function formatDuration(seconds) {
    if (seconds === null || seconds === undefined || Number.isNaN(Number(seconds))) {
      return '—';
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

  function formatPercent(value) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) {
      return '—';
    }
    return `${Number(value).toFixed(1)}%`;
  }

  function isActiveRun(snapshot) {
    return ['queued', 'running'].includes(snapshot?.display_status || snapshot?.status);
  }

  function runOptionLabel(run) {
    const meta = statusMeta(run);
    const duration = run.elapsed_seconds;
    if (meta.label === '已完成') {
      return `#${run.run_id} · ${meta.label} · 耗时 ${formatDuration(duration)}`;
    }
    const progress = run.overall_progress === null || run.overall_progress === undefined
      ? ''
      : ` · ${formatPercent(run.overall_progress)}`;
    const elapsed = duration === null || duration === undefined
      ? ''
      : ` · 已运行 ${formatDuration(duration)}`;
    return `#${run.run_id} · ${meta.label}${progress}${elapsed}`;
  }

  function stageTimeline(snapshot) {
    const stage = snapshot.stage || 'unknown';
    const status = snapshot.display_status || snapshot.status;
    if (stage === 'unknown') {
      return {
        unavailable: true,
        items: STAGES.map(item => ({ ...item, state: 'pending' })),
      };
    }
    const currentIndex = STAGES.findIndex(item => item.id === stage);
    return {
      unavailable: false,
      items: STAGES.map((item, index) => {
        let state = 'pending';
        if (status === 'success' && stage === 'done') {
          state = 'completed';
        } else if (currentIndex >= 0 && index < currentIndex) {
          state = 'completed';
        } else if (index === currentIndex) {
          state = status === 'running'
            ? 'running'
            : (status === 'queued' ? 'queued' : status);
        }
        return { ...item, state };
      }),
    };
  }

  function findingView(finding) {
    const statusLabels = {
      complete: '完整',
      partial: '部分完整',
      missing: '缺失',
      suspended: '停牌已解释',
      delisted: '退市已解释',
    };
    const severityLabels = { warning: '警告', failed: '失败问题', info: '已解释' };
    const isDataset = finding.code === '__dataset__';
    return {
      code: isDataset ? '跨表检查' : finding.code,
      name: isDataset ? '数据集一致性' : (finding.name || '—'),
      status: statusLabels[finding.status] || finding.status,
      severity: severityLabels[finding.severity] || finding.severity,
      recordCount: isDataset ? '—' : String(finding.total_records ?? '—'),
    };
  }

  const GENERIC_RUN_MESSAGES = [
    '巡检完成', '巡检运行失败', '巡检已停止', '巡检进行中', '巡检已排队',
  ];

  function findingsEmptyMessage(run, hasSeverityFilter) {
    if (hasSeverityFilter) return '当前筛选下没有问题记录';
    if (!run) return '该次运行尚未产生巡检结果';

    const status = run.display_status || run.status;
    const errors = Number(run.errors || 0);
    const checked = Number(run.checked || 0);
    const message = String(run.message || '').trim();
    const detail = message && !GENERIC_RUN_MESSAGES.includes(message)
      ? `。${message.slice(0, 300)}`
      : '';
    const fallback = '，请查看服务端日志后重试';

    // 有检查异常时，0 条 finding 不代表「数据没问题」，而是「这批没查成」。
    // 服务端已带回原因就直接用，避免把错误数量重复说两遍。
    if (errors > 0) {
      return detail
        ? `问题明细不可用${detail}`
        : `本次巡检有 ${errors} 项检查执行失败，问题明细不可用${fallback}`;
    }
    if (status === 'failed' || status === 'interrupted' || status === 'stopped') {
      return `本次巡检未完成，问题明细不可用${detail || fallback}`;
    }
    if (!checked) return '该次运行尚未产生巡检结果';
    return '本次巡检没有发现问题';
  }

  function passRateHintText(snapshot) {
    const rate = snapshot?.pass_rate;
    if (rate !== null && rate !== undefined && !Number.isNaN(Number(rate))) {
      return '';
    }
    return Number(snapshot?.errors || 0) > 0
      ? '检查未成功执行，通过率不可计算'
      : '暂无可计入通过率的检查';
  }

  function shouldRenderSummary(selectedRunId, snapshot) {
    if (selectedRunId === null || selectedRunId === undefined || selectedRunId === '') {
      return true;
    }
    return String(selectedRunId) === String(snapshot?.run_id);
  }

  return {
    STAGES,
    STATUS_META,
    statusMeta,
    formatDuration,
    formatPercent,
    runOptionLabel,
    stageTimeline,
    findingView,
    findingsEmptyMessage,
    passRateHintText,
    shouldRenderSummary,
    isActiveRun,
  };
});
