/**
 * 全市场日终快照批次卡片。
 *
 * 为什么单独一块、不并进「今日增量闭环」：那张卡片按「任务行 × 单股代码」统计，
 * 一条任务对应一只股票；快照是「一条任务覆盖全市场」，塞进去会变成
 * generated=1、code=-、覆盖 5000 只却无法按代码展开。所以这里按**批次**展示。
 *
 * 依赖全局：qs、API_BASE、toast、escapeHtml。
 */
(function initSpotSnapshot(){
  const root = qs('#spotSnapshot');
  const rowsEl = qs('#spotSnapshotRows');
  if (!root || !rowsEl) return;

  const dateEl = qs('#spotSnapshotDate');
  const stateEl = qs('#spotSnapshotState');
  const writtenEl = qs('#spotSnapshotWritten');
  const poolEl = qs('#spotSnapshotPool');
  const expectedEl = qs('#spotSnapshotExpectedMissing');
  const expectedHintEl = qs('#spotSnapshotExpectedHint');
  const unexplainedEl = qs('#spotSnapshotUnexplained');
  const scaleEl = qs('#spotSnapshotScaleRejected');
  const errorEl = qs('#spotSnapshotError');
  const errorTextEl = qs('#spotSnapshotErrorText');
  const tableWrapEl = qs('#spotSnapshotTableWrap');
  const emptyEl = qs('#spotSnapshotEmpty');
  const refreshBtn = qs('#spotSnapshotRefresh');
  const generateBtn = qs('#spotSnapshotGenerate');
  const targetDateInput = qs('#spotSnapshotTargetDate');

  // 批次状态 → 中文标签与色调。状态机见 stocks/spot_snapshot.py 模块文档。
  const STATE_LABELS = {
    building: ['构建中', 'running'],
    ready: ['待装载', 'warning'],
    loading: ['装载中', 'running'],
    completed: ['已入库', 'success'],
    load_failed: ['装载失败', 'error'],
    needs_attention: ['需人工', 'error'],
    failed: ['失败', 'error'],
    expired: ['已过期', 'neutral'],
  };

  let loading = false;
  let lastPayload = null;

  // 补抓目标日期默认填今天：用户点「补抓」多半就是要补当天，
  // 空着还得先去日历里点一下才能用。用本地时区的年月日——toISOString()
  // 会按 UTC 换算，在东八区凌晨会被算成前一天。
  function todayLocal(){
    const now = new Date();
    const month = String(now.getMonth() + 1).padStart(2, '0');
    const day = String(now.getDate()).padStart(2, '0');
    return `${now.getFullYear()}-${month}-${day}`;
  }

  function initTargetDateDefault(){
    if (!targetDateInput) return;
    if (!targetDateInput.value) targetDateInput.value = todayLocal();
    // 补抓按钮的 title 跟着日期走，鼠标悬停就能看到将要补哪一天
    const syncTitle = () => {
      if (generateBtn) {
        generateBtn.title = targetDateInput.value
          ? `补抓 ${targetDateInput.value} 的全市场日终快照`
          : '补抓全市场日终快照';
      }
    };
    syncTitle();
    targetDateInput.addEventListener('change', syncTitle);
  }

  function stateLabel(state){
    return STATE_LABELS[state] || ['未知', 'neutral'];
  }

  function fmtTime(value){
    if (!value) return '—';
    return String(value).replace('T', ' ').slice(0, 19);
  }

  function missingTotal(item){
    const missing = item.missing || {};
    return Object.keys(missing).reduce((sum, key) => sum + (Number(missing[key]) || 0), 0);
  }

  function expectedMissing(item){
    const missing = item.missing || {};
    return (Number(missing.no_trade) || 0)
      + (Number(missing.not_listed) || 0)
      + (Number(missing.delisted) || 0)
      + (Number(missing.bj_unverifiable) || 0);
  }

  function showError(message){
    if (!errorEl || !errorTextEl) return;
    if (!message) {
      errorEl.hidden = true;
      errorTextEl.textContent = '';
      return;
    }
    errorEl.hidden = false;
    errorTextEl.textContent = message;
  }

  function renderSummary(item){
    if (!item) {
      if (dateEl) dateEl.textContent = '—';
      if (stateEl) { stateEl.textContent = '暂无批次'; stateEl.className = 'spot-snapshot-state neutral'; }
      if (writtenEl) writtenEl.textContent = '—';
      if (poolEl) poolEl.textContent = '股票池 —';
      if (expectedEl) expectedEl.textContent = '—';
      if (unexplainedEl) unexplainedEl.textContent = '—';
      if (scaleEl) scaleEl.textContent = '—';
      return;
    }
    const [label, tone] = stateLabel(item.state);
    if (dateEl) dateEl.textContent = item.target_date || '—';
    if (stateEl) {
      stateEl.textContent = label;
      stateEl.className = `spot-snapshot-state ${tone}`;
    }
    if (writtenEl) writtenEl.textContent = Number(item.written_codes || 0).toLocaleString('zh-CN');
    if (poolEl) poolEl.textContent = `股票池 ${Number(item.pool_codes || 0).toLocaleString('zh-CN')}`;
    if (expectedEl) expectedEl.textContent = Number(expectedMissing(item)).toLocaleString('zh-CN');
    if (expectedHintEl) {
      const missing = item.missing || {};
      expectedHintEl.textContent =
        `停牌 ${missing.no_trade || 0} · 未上市 ${missing.not_listed || 0} · `
        + `退市 ${missing.delisted || 0} · 北交所待核 ${missing.bj_unverifiable || 0}`;
    }
    if (unexplainedEl) {
      const value = Number((item.missing || {}).unexplained || 0);
      unexplainedEl.textContent = value.toLocaleString('zh-CN');
      unexplainedEl.classList.toggle('is-bad', value > 0);
    }
    if (scaleEl) {
      const value = Number(item.price_scale_rejected || 0);
      scaleEl.textContent = value.toLocaleString('zh-CN');
      scaleEl.classList.toggle('is-bad', value > 0);
    }
  }

  function renderRows(items){
    if (!items || !items.length) {
      rowsEl.innerHTML = '';
      if (tableWrapEl) tableWrapEl.hidden = true;
      if (emptyEl) emptyEl.hidden = false;
      return;
    }
    if (tableWrapEl) tableWrapEl.hidden = false;
    if (emptyEl) emptyEl.hidden = true;
    rowsEl.innerHTML = items.map(item => {
      const [label, tone] = stateLabel(item.state);
      const scale = Number(item.price_scale_rejected || 0);
      const missing = missingTotal(item);
      const unexplained = Number((item.missing || {}).unexplained || 0);
      const loadStatus = item.load_status || '—';
      // 批次卡在「需人工」或「装载失败」时给一个复位入口：这两个状态不会被
      // 恢复器自动扫描，没有复位就只能手工改目录里的 manifest.json。
      const canReset = item.state === 'needs_attention' || item.state === 'load_failed';
      const resetCell = canReset
        ? `<button class="btn outline spot-snapshot-reset" type="button"
                 data-batch="${escapeHtml(item.batch_id || '')}">复位</button>`
        : '';
      return `<tr>
        <td><strong>${escapeHtml(item.target_date || '—')}</strong></td>
        <td><span class="spot-snapshot-state ${tone}">${escapeHtml(label)}</span></td>
        <td>${Number(item.written_codes || 0).toLocaleString('zh-CN')} / ${Number(item.pool_codes || 0).toLocaleString('zh-CN')}</td>
        <td class="${unexplained > 0 ? 'is-bad' : ''}">${missing.toLocaleString('zh-CN')}</td>
        <td class="${scale > 0 ? 'is-bad' : ''}">${scale.toLocaleString('zh-CN')}</td>
        <td title="${escapeHtml(item.load_job_id || '')}">${escapeHtml(loadStatus)}</td>
        <td>${escapeHtml(fmtTime(item.updated_at || item.created_at))}</td>
        <td>${resetCell}</td>
      </tr>`;
    }).join('');
  }

  async function load(options = {}){
    if (loading) return;
    loading = true;
    if (options.silent !== true) root.setAttribute('aria-busy', 'true');
    try {
      const res = await fetch(`${API_BASE}/api/stocks/spot-snapshot/batches?limit=20`);
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) {
        throw new Error(data.error || `HTTP ${res.status}`);
      }
      lastPayload = data;
      const items = Array.isArray(data.items) ? data.items : [];
      renderSummary(items[0]);
      renderRows(items);
      showError('');
    } catch (error) {
      // 接口挂了不要清空上一次的表格：刷新失败时保留旧数据比显示空白更有用
      showError(`读取快照批次失败：${error.message || error}`);
      if (!lastPayload) {
        renderSummary(null);
        renderRows([]);
      }
    } finally {
      loading = false;
      root.setAttribute('aria-busy', 'false');
    }
  }

  async function resetBatch(batchId){
    if (!batchId) return;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/spot-snapshot/batches/${encodeURIComponent(batchId)}/reset`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) {
        throw new Error(data.error || `HTTP ${res.status}`);
      }
      toast(data.message || '批次已复位');
      await load({ silent: true });
    } catch (error) {
      toast(`复位失败：${error.message || error}`);
    }
  }

  async function generate(){
    const value = (targetDateInput && targetDateInput.value || '').trim();
    if (!value) {
      toast('请先选择要补抓的日期');
      return;
    }
    if (generateBtn) generateBtn.disabled = true;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/spot-snapshot/generate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ target_date: value }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) {
        throw new Error(data.error || `HTTP ${res.status}`);
      }
      toast(data.message || '已提交');
      await load({ silent: true });
    } catch (error) {
      toast(`补抓失败：${error.message || error}`);
    } finally {
      if (generateBtn) generateBtn.disabled = false;
    }
  }

  if (rowsEl) {
    rowsEl.addEventListener('click', (event) => {
      const button = event.target.closest('.spot-snapshot-reset');
      if (!button) return;
      event.preventDefault();
      resetBatch(button.dataset.batch || '');
    });
  }

  if (refreshBtn) refreshBtn.addEventListener('click', () => load());
  if (generateBtn) generateBtn.addEventListener('click', generate);

  // 切到「数据更新」页时刷新一次：这张卡平时不常驻，进页面才拉数据
  const updateTab = document.querySelector('.sidebar .tab[data-target="update"]');
  if (updateTab) updateTab.addEventListener('click', () => load({ silent: true }));

  initTargetDateDefault();
  load();
})();
