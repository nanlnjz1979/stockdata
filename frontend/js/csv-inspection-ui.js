/**
 * CSV 数据体检面板。
 *
 * 后端一次扫描完成格式标准化与异常检查；这里只负责展示可恢复的进度快照、
 * 过滤可定位明细并导出结果，不会触发逐文件浏览器请求。
 */
(function initCsvInspectionPanel() {
  'use strict';

  const panel = document.getElementById('csvInspectionPanel');
  if (!panel) return;

  const $ = id => document.getElementById(id);
  const els = {
    runSelect: $('csvRunSelect'),
    startBtn: $('csvStartBtn'),
    stopBtn: $('csvStopBtn'),
    notice: $('csvSyncNotice'),
    progressValue: $('csvProgressValue'),
    statusBadge: $('csvStatusBadge'),
    statusIcon: $('csvStatusIcon'),
    statusText: $('csvStatusText'),
    stageLabel: $('csvStageLabel'),
    message: $('csvMessage'),
    elapsed: $('csvElapsed'),
    eta: $('csvEta'),
    dataDir: $('csvDataDir'),
    progressDetail: $('csvProgressDetail'),
    progressTrack: $('csvProgressTrack'),
    progressBar: $('csvProgressBar'),
    currentFile: $('csvCurrentFile'),
    stageTimeline: $('csvStageTimeline'),
    passRate: $('csvPassRate'),
    passRateHint: $('csvPassRateHint'),
    passed: $('csvPassed'),
    warning: $('csvWarning'),
    failed: $('csvFailed'),
    errors: $('csvErrors'),
    skipped: $('csvSkipped'),
    checked: $('csvChecked'),
    total: $('csvTotal'),
    formatOk: $('csvFormatOk'),
    totalRecords: $('csvTotalRecords'),
    standardizedRecords: $('csvStandardizedRecords'),
    headerNorm: $('csvHeaderNorm'),
    codeNorm: $('csvCodeNorm'),
    dateNorm: $('csvDateNorm'),
    numericNorm: $('csvNumericNorm'),
    severityFilter: $('csvSeverityFilter'),
    ruleFilter: $('csvRuleFilter'),
    searchInput: $('csvSearchInput'),
    refreshBtn: $('csvRefreshBtn'),
    exportBtn: $('csvExportBtn'),
    findingsEmpty: $('csvFindingsEmpty'),
    findingsWrap: $('csvFindingsWrap'),
    findingsBody: $('csvFindingsBody'),
    findingsMoreWrap: $('csvFindingsMoreWrap'),
    findingsMore: $('csvFindingsMore'),
    findingsMeta: $('csvFindingsMeta'),
  };

  const ACTIVE_STATUSES = new Set(['queued', 'running']);
  const STAGE_ORDER = ['preparing', 'scanning', 'summarizing'];
  const STATUS_META = {
    queued: { label: '排队中', tone: 'neutral', icon: 'ri-time-line' },
    running: { label: '运行中', tone: 'running', icon: 'ri-loader-4-line' },
    success: { label: '已完成', tone: 'success', icon: 'ri-checkbox-circle-fill' },
    stopped: { label: '已停止', tone: 'warning', icon: 'ri-pause-circle-fill' },
    failed: { label: '运行失败', tone: 'error', icon: 'ri-error-warning-fill' },
    interrupted: { label: '运行中断', tone: 'error', icon: 'ri-link-unlink' },
  };
  const SEVERITY_META = {
    failed: { label: '数据失败', tone: 'failed' },
    warning: { label: '警告', tone: 'warning' },
    error: { label: '检查异常', tone: 'error' },
    skipped: { label: '跳过', tone: 'skipped' },
  };
  const RULE_LABELS = {
    missing_columns: '缺少必需列',
    extra_columns: '存在额外列',
    duplicate_columns: '标准化后重复列',
    no_records: '空文件',
    invalid_code: '股票代码无法解析',
    missing_code: '股票代码为空',
    code_mismatch: '文件名与内容代码不一致',
    invalid_date: '交易日期无法解析',
    duplicate_date: '重复交易日',
    out_of_order: '日期未升序',
    non_positive_price: '价格非正',
    price_out_of_range: '价格超出上限',
    high_below_low: '最高价低于最低价',
    price_outside_high_low: '开盘或收盘越界',
    negative_volume: '成交量为负',
    negative_amount: '成交额为负',
    negative_turnover: '换手率为负',
    price_jump: '疑似未复权跳变',
    amount_volume_mismatch: '成交额与量价不一致',
    zero_volume: '零成交量',
    file_missing: '文件不存在',
    check_error: '程序检查异常',
  };

  let currentSnapshot = null;
  let displayedSnapshot = null;
  let historyItems = [];
  let selectedRunId = null;
  let findingsPage = 0;
  let findingsTotal = 0;
  let findingsShown = 0;
  let detailSequence = 0;
  let detailController = null;
  let pollTimer = null;
  let pollInFlight = false;
  let searchTimer = null;
  let startInFlight = false;
  let stopInFlight = false;

  const numberOrNull = value => {
    if (value === null || value === undefined || value === '') return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
  };

  const formatCount = value => {
    const number = numberOrNull(value);
    return number === null ? '—' : Math.max(0, Math.trunc(number)).toLocaleString('zh-CN');
  };

  const formatPercent = value => {
    const number = numberOrNull(value);
    return number === null ? '—' : `${number.toFixed(1)}%`;
  };

  const formatDuration = seconds => {
    const total = numberOrNull(seconds);
    if (total === null) return '—';
    const value = Math.max(0, Math.floor(total));
    const hours = Math.floor(value / 3600);
    const minutes = Math.floor((value % 3600) / 60);
    const secs = value % 60;
    const two = part => String(part).padStart(2, '0');
    return hours > 0
      ? `${two(hours)}:${two(minutes)}:${two(secs)}`
      : `${two(minutes)}:${two(secs)}`;
  };

  const isActiveRun = snapshot => ACTIVE_STATUSES.has(snapshot?.display_status || snapshot?.status);

  const statusMeta = snapshot => {
    const status = snapshot?.display_status || snapshot?.status;
    return STATUS_META[status] || { label: '未运行', tone: 'neutral', icon: 'ri-time-line' };
  };

  const ruleLabel = code => {
    if (RULE_LABELS[code]) return RULE_LABELS[code];
    if (code?.startsWith('invalid_numeric_')) {
      return `${code.slice('invalid_numeric_'.length)} 无法解析为数值`;
    }
    return code || '未命名规则';
  };

  const basename = path => {
    const text = String(path || '');
    return text.split(/[\\/]/).filter(Boolean).pop() || '—';
  };

  const setText = (element, value) => {
    if (element) element.textContent = value;
  };

  const setNotice = (message, tone = 'error') => {
    if (!els.notice) return;
    els.notice.hidden = !message;
    els.notice.textContent = message || '';
    els.notice.className = `csv-scan-notice is-${tone}`;
  };

  const setButtonBusy = (button, busy) => {
    if (!button) return;
    button.setAttribute('aria-busy', busy ? 'true' : 'false');
    button.classList.toggle('is-busy', busy);
  };

  function renderTimeline(snapshot) {
    if (!els.stageTimeline) return;
    const status = snapshot?.display_status || snapshot?.status || '';
    const stage = snapshot?.stage || '';
    const currentIndex = STAGE_ORDER.indexOf(stage);
    const isDone = status === 'success' || stage === 'done';

    els.stageTimeline.querySelectorAll('.csv-scan-stage').forEach((item, index) => {
      let state = 'pending';
      if (isDone || (currentIndex >= 0 && index < currentIndex)) {
        state = 'completed';
      } else if (index === currentIndex) {
        if (status === 'running') state = 'running';
        else if (status === 'queued') state = 'queued';
        else if (status === 'stopped') state = 'stopped';
        else if (status === 'failed' || status === 'interrupted') state = 'failed';
      }
      item.className = `csv-scan-stage is-${state}`;
      item.removeAttribute('aria-current');
      if (state === 'running') item.setAttribute('aria-current', 'step');
      const indexEl = item.querySelector('.csv-scan-stage-index');
      if (indexEl) indexEl.textContent = state === 'completed' ? '✓' : String(index + 1);
    });
  }

  function progressDetail(snapshot) {
    const status = snapshot?.display_status || snapshot?.status;
    const checked = numberOrNull(snapshot?.checked) || 0;
    const total = numberOrNull(snapshot?.total) || 0;
    if (!snapshot) return '等待开始';
    if (status === 'queued') return '任务已排队';
    if (status === 'stopped') return `已停止，完成 ${formatCount(checked)} / ${formatCount(total)}`;
    if (status === 'failed' || status === 'interrupted') {
      return `已中断，完成 ${formatCount(checked)} / ${formatCount(total)}`;
    }
    if (snapshot.stage === 'preparing') return '正在扫描 CSV 目录';
    if (snapshot.stage === 'scanning') {
      return `${formatCount(checked)} / ${formatCount(total)} 个文件`;
    }
    if (snapshot.stage === 'summarizing') return '正在生成可定位明细';
    if (status === 'success') return `${formatCount(total)} 个文件已完成`;
    return '等待开始';
  }

  function etaText(snapshot) {
    if (!snapshot || !isActiveRun(snapshot)) return '—';
    const eta = numberOrNull(snapshot.eta_seconds);
    if (eta !== null) return formatDuration(eta);
    if (snapshot.stage === 'preparing') return '准备中';
    if (snapshot.stage === 'scanning') return '采样中';
    if (snapshot.stage === 'summarizing') return '即将完成';
    return '计算中';
  }

  function renderControlState() {
    const active = isActiveRun(currentSnapshot);
    if (els.startBtn) els.startBtn.disabled = active || startInFlight;
    if (els.stopBtn) {
      els.stopBtn.disabled = !active || Boolean(currentSnapshot?.stopping) || stopInFlight;
      els.stopBtn.title = active ? '停止后只等待正在读取的文件结束' : '当前没有运行中的体检';
    }
    if (els.exportBtn) els.exportBtn.disabled = !selectedRunId;
  }

  function renderSummary(snapshot) {
    displayedSnapshot = snapshot || null;
    const meta = statusMeta(snapshot);
    const status = snapshot?.display_status || snapshot?.status || '';
    const progress = numberOrNull(snapshot?.overall_progress);
    const percent = progress === null ? 0 : Math.min(100, Math.max(0, progress));

    setText(els.progressValue, snapshot ? formatPercent(percent) : '—');
    if (els.statusBadge) els.statusBadge.className = `csv-scan-status is-${meta.tone}`;
    if (els.statusIcon) {
      els.statusIcon.className = `${meta.icon}${status === 'running' ? ' csv-scan-spin' : ''}`;
    }
    setText(els.statusText, meta.label);
    setText(els.stageLabel, snapshot
      ? (status === 'success' ? '体检完成' : (snapshot.stage_label || '阶段信息不可用'))
      : '尚未开始体检');
    setText(els.message, snapshot?.message || '点击「开始体检」扫描 CSV 目录');
    setText(els.elapsed, snapshot ? formatDuration(snapshot.elapsed_seconds) : '—');
    setText(els.eta, etaText(snapshot));
    setText(els.dataDir, snapshot?.data_dir || '—');
    if (els.dataDir) els.dataDir.title = snapshot?.data_dir || '';
    setText(els.progressDetail, progressDetail(snapshot));
    setText(els.currentFile, basename(snapshot?.current_file));
    if (els.currentFile) els.currentFile.title = snapshot?.current_file || '';

    if (els.progressBar) els.progressBar.style.transform = `scaleX(${percent / 100})`;
    if (els.progressTrack) {
      els.progressTrack.setAttribute('aria-valuenow', String(Math.round(percent * 10) / 10));
      els.progressTrack.setAttribute('aria-valuetext', `${formatPercent(percent)}，${progressDetail(snapshot)}`);
    }

    renderTimeline(snapshot);

    const passed = numberOrNull(snapshot?.passed) || 0;
    const warning = numberOrNull(snapshot?.warning) || 0;
    const failed = numberOrNull(snapshot?.failed) || 0;
    const errors = numberOrNull(snapshot?.errors) || 0;
    const skipped = numberOrNull(snapshot?.skipped) || 0;
    const denominator = passed + warning + failed;
    const passRate = denominator > 0 ? passed / denominator * 100 : null;
    setText(els.passRate, formatPercent(passRate));
    setText(els.passRateHint, denominator > 0
      ? `正常 ${formatCount(passed)} · 警告 ${formatCount(warning)} · 失败 ${formatCount(failed)}`
      : '暂无计入通过率的文件');
    setText(els.passed, snapshot ? formatCount(passed) : '—');
    setText(els.warning, snapshot ? formatCount(warning) : '—');
    setText(els.failed, snapshot ? formatCount(failed) : '—');
    setText(els.errors, snapshot ? formatCount(errors) : '—');
    setText(els.skipped, snapshot ? formatCount(skipped) : '—');
    setText(els.checked, snapshot ? formatCount(snapshot.checked) : '—');
    setText(els.total, snapshot ? formatCount(snapshot.total) : '—');

    const normalized = snapshot?.normalized_fields || {};
    setText(els.formatOk, snapshot ? formatCount(snapshot.format_ok) : '—');
    setText(els.totalRecords, snapshot ? formatCount(snapshot.total_records) : '—');
    setText(els.standardizedRecords, snapshot ? formatCount(snapshot.standardized_records) : '—');
    setText(els.headerNorm, snapshot ? formatCount(normalized.header) : '—');
    setText(els.codeNorm, snapshot ? formatCount(normalized.code) : '—');
    setText(els.dateNorm, snapshot ? formatCount(normalized.date) : '—');
    setText(els.numericNorm, snapshot ? formatCount(normalized.numeric) : '—');

    renderControlState();
  }

  function runLabel(run) {
    if (window.IntegrityScanUI?.runOptionLabel) {
      return window.IntegrityScanUI.runOptionLabel(run);
    }
    const meta = statusMeta(run);
    return `#${run.run_id} · ${meta.label} · ${formatCount(run.checked)} / ${formatCount(run.total)}`;
  }

  function renderRunOptions() {
    if (!els.runSelect) return;
    const items = historyItems.slice();
    if (currentSnapshot?.run_id && !items.some(item => String(item.run_id) === String(currentSnapshot.run_id))) {
      items.unshift(currentSnapshot);
    }
    if (items.length === 0) {
      els.runSelect.innerHTML = '<option value="">暂无运行记录</option>';
      els.runSelect.disabled = true;
      return;
    }
    els.runSelect.disabled = false;
    els.runSelect.innerHTML = items.map(item => (
      `<option value="${escapeHtml(item.run_id)}">${escapeHtml(runLabel(item))}</option>`
    )).join('');
    if (selectedRunId !== null && items.some(item => String(item.run_id) === String(selectedRunId))) {
      els.runSelect.value = String(selectedRunId);
    }
  }

  async function loadRuns() {
    const response = await fetch(`${API_BASE}/api/stocks/integrity/csv/runs?limit=30`);
    const data = await readJsonResponse(response, '运行记录加载失败');
    historyItems = data.items || [];
    renderRunOptions();
    return historyItems;
  }

  async function readJsonResponse(response, fallbackMessage) {
    let data = null;
    try {
      data = await response.json();
    } catch (error) {
      // 5xx 可能返回 HTML，保留 HTTP 状态比暴露解析异常更有诊断价值。
    }
    if (!response.ok) {
      const detail = data?.message ? `：${data.message}` : '';
      throw new Error(`${fallbackMessage}（HTTP ${response.status}）${detail}`);
    }
    if (!data?.success) throw new Error(data?.message || fallbackMessage);
    return data;
  }

  async function fetchCurrentSnapshot() {
    const response = await fetch(`${API_BASE}/api/stocks/integrity/csv/current`);
    const data = await readJsonResponse(response, '体检状态读取失败');
    return data.data || null;
  }

  function populateRuleFilter(ruleCounts) {
    if (!els.ruleFilter) return;
    const selected = els.ruleFilter.value;
    const entries = Object.entries(ruleCounts || {})
      .sort((left, right) => Number(right[1]) - Number(left[1]) || left[0].localeCompare(right[0], 'zh-CN'));
    els.ruleFilter.innerHTML = '<option value="">全部规则</option>' + entries.map(([code, count]) => (
      `<option value="${escapeHtml(code)}">${escapeHtml(ruleLabel(code))} (${formatCount(count)})</option>`
    )).join('');
    els.ruleFilter.value = entries.some(([code]) => code === selected) ? selected : '';
  }

  function severityBadge(severity) {
    const meta = SEVERITY_META[severity] || { label: severity || '未知', tone: 'skipped' };
    return `<span class="csv-scan-severity is-${meta.tone}">${escapeHtml(meta.label)}</span>`;
  }

  function sampleList(issue) {
    const samples = Array.isArray(issue.samples) ? issue.samples : [];
    if (samples.length === 0) return '<span class="csv-scan-sample-empty">无可展示样例行</span>';
    const lines = samples.slice(0, 3).map(sample => {
      const row = sample.row === null || sample.row === undefined
        ? '文件级'
        : `第 ${escapeHtml(sample.row)} 行`;
      const date = sample.date ? `<span>${escapeHtml(sample.date)}</span>` : '';
      const field = sample.field ? `<code>${escapeHtml(sample.field)}</code>` : '<span>—</span>';
      const value = sample.value === '' || sample.value === null || sample.value === undefined
        ? '(空)'
        : escapeHtml(sample.value);
      return `<li>
        <span class="csv-scan-row">${row}</span>
        ${date}
        ${field}
        <span>原值 <code>${value}</code></span>
        <span>期望 <code>${escapeHtml(sample.expected || '符合规则')}</code></span>
      </li>`;
    });
    if (samples.length > 3) {
      lines.push(`<li class="csv-scan-sample-more">另有 ${formatCount(samples.length - 3)} 个样例，可在导出 CSV 中查看</li>`);
    }
    return `<ul class="csv-scan-samples">${lines.join('')}</ul>`;
  }

  function findingRows(finding) {
    const issues = Array.isArray(finding.issues) && finding.issues.length
      ? finding.issues
      : [{ code: '', severity: finding.severity, message: '未提供规则说明', count: 1, samples: [] }];
    const stock = `<div class="csv-scan-stock">
      <strong>${escapeHtml(finding.code || '—')}</strong>
      <span>${escapeHtml(finding.name || '—')}</span>
      <small>${formatCount(finding.total_records)} 条 · 最新 ${escapeHtml(finding.last_date || '—')}</small>
    </div>`;
    return issues.map((issue, index) => `<tr>
      ${index === 0 ? `<td rowspan="${issues.length}" class="csv-scan-stock-cell">${stock}</td>` : ''}
      <td>${severityBadge(issue.severity || finding.severity)}</td>
      <td>
        <div class="csv-scan-rule">
          <strong>${escapeHtml(ruleLabel(issue.code))}</strong>
          ${issue.code ? `<code>${escapeHtml(issue.code)}</code>` : ''}
          <p>${escapeHtml(issue.message || '—')}</p>
        </div>
      </td>
      <td>${sampleList(issue)}</td>
      <td class="csv-scan-hit">${formatCount(issue.count || 1)}</td>
    </tr>`).join('');
  }

  function setFindingsEmpty(message) {
    if (els.findingsEmpty) {
      els.findingsEmpty.textContent = message;
      els.findingsEmpty.hidden = false;
    }
    if (els.findingsWrap) els.findingsWrap.hidden = true;
  }

  function renderFindings(items, append) {
    if (!els.findingsBody) return;
    if (!items.length) {
      if (append) return;
      const message = (els.severityFilter?.value || els.ruleFilter?.value || els.searchInput?.value.trim())
        ? '当前筛选下没有匹配的异常记录'
        : (displayedSnapshot?.checked ? '本次体检没有发现异常记录' : '该次运行尚未产生异常记录');
      setFindingsEmpty(message);
      return;
    }
    if (els.findingsEmpty) els.findingsEmpty.hidden = true;
    if (els.findingsWrap) els.findingsWrap.hidden = false;
    const html = items.map(findingRows).join('');
    if (append) els.findingsBody.insertAdjacentHTML('beforeend', html);
    else els.findingsBody.innerHTML = html;
  }

  function updateFindingsMore() {
    if (!els.findingsMoreWrap || !els.findingsMore || !els.findingsMeta) return;
    const hasMore = findingsShown < findingsTotal;
    els.findingsMoreWrap.hidden = !hasMore && findingsShown === 0;
    els.findingsMore.hidden = !hasMore;
    els.findingsMore.disabled = !hasMore;
    els.findingsMeta.textContent = findingsShown > 0
      ? `已显示 ${formatCount(findingsShown)} / ${formatCount(findingsTotal)} 个问题股票`
      : '';
  }

  function queryString() {
    const params = new URLSearchParams();
    params.set('page_size', '50');
    if (els.severityFilter?.value) params.set('severity', els.severityFilter.value);
    if (els.ruleFilter?.value) params.set('rule', els.ruleFilter.value);
    if (els.searchInput?.value.trim()) params.set('q', els.searchInput.value.trim());
    return params;
  }

  async function loadDetail(runId, page = 1) {
    if (!runId) return;
    const requestSequence = ++detailSequence;
    if (detailController) detailController.abort();
    detailController = new AbortController();
    if (els.refreshBtn) els.refreshBtn.disabled = true;
    if (els.findingsMore) els.findingsMore.disabled = true;

    const params = queryString();
    params.set('page', String(page));
    try {
      const response = await fetch(
        `${API_BASE}/api/stocks/integrity/csv/runs/${encodeURIComponent(runId)}?${params.toString()}`,
        { signal: detailController.signal },
      );
      const data = await readJsonResponse(response, '异常明细加载失败');
      if (requestSequence !== detailSequence) return;

      selectedRunId = String(runId);
      findingsPage = numberOrNull(data.page) || page;
      findingsTotal = numberOrNull(data.total) || 0;
      findingsShown = (page > 1 ? findingsShown : 0) + (data.items || []).length;
      populateRuleFilter(data.rule_counts || {});
      if (data.run) renderSummary(data.run);
      renderFindings(data.items || [], page > 1);
      updateFindingsMore();
      renderRunOptions();
      setNotice('');
    } catch (error) {
      if (error.name === 'AbortError') return;
      if (requestSequence !== detailSequence) return;
      console.error('加载 CSV 体检明细失败:', error);
      setFindingsEmpty('异常明细加载失败，请点击「刷新明细」重试');
      setNotice(`明细同步失败：${error.message}`);
    } finally {
      if (requestSequence === detailSequence) {
        if (els.refreshBtn) els.refreshBtn.disabled = false;
        updateFindingsMore();
      }
    }
  }

  function renderEmptyState() {
    selectedRunId = null;
    findingsPage = 0;
    findingsTotal = 0;
    findingsShown = 0;
    renderSummary(null);
    populateRuleFilter({});
    setFindingsEmpty('暂无运行记录。点击「开始体检」扫描 CSV 目录。');
    updateFindingsMore();
    renderRunOptions();
  }

  function startPolling() {
    if (pollTimer) return;
    pollTimer = window.setInterval(pollStatus, 1500);
  }

  function stopPolling() {
    if (!pollTimer) return;
    window.clearInterval(pollTimer);
    pollTimer = null;
  }

  async function pollStatus() {
    if (!PageLifecycle.isActive('status') || pollInFlight) return;
    pollInFlight = true;
    try {
      const wasActive = isActiveRun(currentSnapshot);
      const snapshot = await fetchCurrentSnapshot();
      currentSnapshot = snapshot;
      renderControlState();
      const active = isActiveRun(snapshot);
      if (selectedRunId === null || String(selectedRunId) === String(snapshot?.run_id)) {
        if (snapshot?.run_id) selectedRunId = String(snapshot.run_id);
        renderSummary(snapshot);
      }
      renderRunOptions();
      setNotice('');

      if (active) {
        startPolling();
      } else {
        stopPolling();
        if (wasActive) {
          await loadRuns();
          if (selectedRunId && String(selectedRunId) === String(snapshot?.run_id)) {
            await loadDetail(selectedRunId, 1);
          }
        }
      }
    } catch (error) {
      console.error('CSV 体检状态同步失败:', error);
      setNotice(`进度同步暂时失败，正在自动重试：${error.message}`);
    } finally {
      pollInFlight = false;
    }
  }

  async function bootstrap() {
    setNotice('');
    try {
      const [snapshotResult, runsResult] = await Promise.allSettled([
        fetchCurrentSnapshot(),
        loadRuns(),
      ]);
      if (snapshotResult.status === 'fulfilled') currentSnapshot = snapshotResult.value;
      if (runsResult.status === 'fulfilled') historyItems = runsResult.value;
      if (snapshotResult.status === 'rejected') {
        setNotice(`状态读取失败：${snapshotResult.reason.message}`);
      } else if (runsResult.status === 'rejected') {
        setNotice(`运行记录读取失败：${runsResult.reason.message}`);
      }

      const active = isActiveRun(currentSnapshot);
      const preferred = active
        ? currentSnapshot?.run_id
        : (historyItems[0]?.run_id || currentSnapshot?.run_id);
      renderRunOptions();
      if (preferred) {
        selectedRunId = String(preferred);
        await loadDetail(preferred, 1);
      } else {
        renderEmptyState();
      }
      if (active) startPolling();
    } catch (error) {
      console.error('CSV 体检面板初始化失败:', error);
      setNotice('CSV 体检状态初始化失败，正在自动重试');
      startPolling();
    }
  }

  async function startInspection() {
    if (startInFlight || isActiveRun(currentSnapshot)) return;
    startInFlight = true;
    setButtonBusy(els.startBtn, true);
    if (els.startBtn) els.startBtn.disabled = true;
    setNotice('');
    try {
      const response = await fetch(`${API_BASE}/api/stocks/integrity/csv/start`, { method: 'POST' });
      const data = await readJsonResponse(response, '启动失败');
      toast(data.message || 'CSV 体检已启动');
      await pollStatus();
      startPolling();
      await loadRuns().catch(() => {});
    } catch (error) {
      console.error('启动 CSV 体检失败:', error);
      setNotice(error.message);
      toast(`启动 CSV 体检失败：${error.message}`, 'error');
    } finally {
      startInFlight = false;
      setButtonBusy(els.startBtn, false);
      renderControlState();
    }
  }

  async function stopInspection() {
    if (stopInFlight || !isActiveRun(currentSnapshot)) return;
    stopInFlight = true;
    setButtonBusy(els.stopBtn, true);
    if (els.stopBtn) els.stopBtn.disabled = true;
    try {
      const response = await fetch(`${API_BASE}/api/stocks/integrity/csv/stop`, { method: 'POST' });
      const data = await readJsonResponse(response, '停止失败');
      toast(data.message || '已请求停止 CSV 体检');
      await pollStatus();
    } catch (error) {
      console.error('停止 CSV 体检失败:', error);
      toast(`停止 CSV 体检失败：${error.message}`, 'error');
    } finally {
      stopInFlight = false;
      setButtonBusy(els.stopBtn, false);
      renderControlState();
    }
  }

  function refreshFirstPage() {
    if (selectedRunId) loadDetail(selectedRunId, 1);
  }

  els.startBtn?.addEventListener('click', startInspection);
  els.stopBtn?.addEventListener('click', stopInspection);
  els.runSelect?.addEventListener('change', () => {
    const runId = els.runSelect.value;
    if (!runId) {
      renderEmptyState();
      return;
    }
    selectedRunId = runId;
    loadDetail(runId, 1);
  });
  els.severityFilter?.addEventListener('change', refreshFirstPage);
  els.ruleFilter?.addEventListener('change', refreshFirstPage);
  els.searchInput?.addEventListener('input', () => {
    window.clearTimeout(searchTimer);
    searchTimer = window.setTimeout(refreshFirstPage, 300);
  });
  els.refreshBtn?.addEventListener('click', async () => {
    if (!selectedRunId) return;
    try {
      const snapshot = await fetchCurrentSnapshot();
      currentSnapshot = snapshot;
      renderControlState();
      if (snapshot?.run_id && String(snapshot.run_id) === String(selectedRunId)) renderSummary(snapshot);
      await loadRuns();
    } catch (error) {
      console.warn('刷新 CSV 体检运行记录失败:', error);
    }
    await loadDetail(selectedRunId, 1);
  });
  els.findingsMore?.addEventListener('click', () => {
    if (selectedRunId) loadDetail(selectedRunId, findingsPage + 1);
  });
  els.exportBtn?.addEventListener('click', () => {
    if (!selectedRunId) return;
    const params = queryString();
    params.delete('page_size');
    window.open(
      `${API_BASE}/api/stocks/integrity/csv/runs/${encodeURIComponent(selectedRunId)}/export?${params.toString()}`,
      '_blank',
    );
  });

  if (window.PageLifecycle?.onChange) {
    PageLifecycle.onChange((section, visible) => {
      if (section === 'status' && visible && isActiveRun(currentSnapshot)) pollStatus();
    });
  }

  bootstrap();
})();
