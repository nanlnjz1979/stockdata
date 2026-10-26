/**
 * 计划任务与参数配置页模块（按 IIFE 分段）。
 *
 * 分段：任务列表(initTasks：筛选/分页/重试/删除/自动刷新)、调度参数配置表编辑
 * (initConfig：行内编辑 + 自定义时间选择器 + 保存即生效)、交易日历同步
 * (initTradingCalendarSync：提交任务并轮询进度)。
 * 本文件的确认框是自建的 modal（confirmDialog），不走 core.js 的 showConfirmDialog。
 * 依赖全局：qs、API_BASE、toast。
 */
(function initTasks(){
  const typeSel = qs('#taskTypeFilter');
  const statusSel = qs('#taskStatusFilter');
  const applyBtn = qs('#taskApply');
  const tbody = qs('#taskListTable');
  const tasksTab = document.querySelector('.sidebar .tab[data-target="tasks"]');
  if (!tbody) return;
  const prevBtn = qs('#taskPrev');
  const nextBtn = qs('#taskNext');
  const pageInfo = qs('#taskPageInfo');
  const listTotalEl = qs('#taskListTotal');
  const pageSizeSel = qs('#taskPageSize');
  const pageJumpInput = qs('#taskPageJump');
  const pageJumpBtn = qs('#taskPageJumpBtn');
  const autoRefreshToggle = qs('#taskAutoRefresh');
  const paramSearch = qs('#taskParamSearch');
  const deleteFilteredBtn = qs('#taskDeleteFiltered');
  const deleteFilteredHint = qs('#taskDeleteFilteredHint');

  let page = 1;
  let pageSize = (pageSizeSel && parseInt(pageSizeSel.value, 10)) || 50;
  // 记住最近一次加载的条数，供删除确认框显示「将删除 N 个」
  let lastFilteredTotal = 0;
  let lastAllTotal = 0;
  let lastSummary = null;
  let lastLoadedAt = 0;

  // 状态默认值仅作首屏兜底；正式以接口 options.statuses（后端 TASK_STATUSES）为准
  const DEFAULT_STATUS_OPTIONS = ['待处理','处理中','成功','失败'];
  if (statusSel && statusSel.options.length <= 1) {
    DEFAULT_STATUS_OPTIONS.forEach(v => { const opt = document.createElement('option'); opt.value = v; opt.textContent = v; statusSel.appendChild(opt); });
  }

  // ---------- 小工具 ----------
  // HTML 转义统一用 core.js 的全局 escapeHtml（本文件原先复制过一份，两处实现
  // 一旦不同步就是 XSS 缺口）。
  const fmtTs = (v) => {
    if (!v) return '-';
    try {
      const d = new Date(v);
      return !isNaN(d.getTime()) ? d.toLocaleString() : String(v);
    } catch(e) { return String(v); }
  };
  const STATUS_CLASS = { '待处理':'pending', '处理中':'processing', '成功':'success', '失败':'failed' };
  function statusBadge(status){
    const cls = STATUS_CLASS[status] || 'unknown';
    return `<span class="task-status task-status--${cls}">${escapeHtml(status || '-')}</span>`;
  }
  // 参数列结构化：把 code/start_date/end_date 等渲染成可读文本，完整 JSON 留在 title
  function formatParams(params){
    if (params == null || params === '') return '-';
    let obj = params;
    if (typeof params === 'string') {
      try { obj = JSON.parse(params); } catch(e) { return escapeHtml(params); }
    }
    if (obj && typeof obj === 'object') {
      const parts = [];
      if (obj.code) parts.push(`<span class="task-param-chip">${escapeHtml(obj.code)}</span>`);
      if (obj.start_date || obj.end_date) parts.push(`${escapeHtml(obj.start_date || '?')}→${escapeHtml(obj.end_date || '?')}`);
      Object.keys(obj).forEach(k => {
        if (['code','start_date','end_date'].includes(k)) return;
        const v = obj[k];
        if (v === '' || v == null) return;
        parts.push(`${escapeHtml(k)}=${escapeHtml(typeof v === 'object' ? JSON.stringify(v) : v)}`);
      });
      if (parts.length) return parts.join(' · ');
    }
    return escapeHtml(JSON.stringify(obj));
  }

  // ---------- 自定义确认弹层（替代原生 confirm） ----------
  let modal = null;
  function ensureModal(){
    if (modal) return modal;
    const overlay = document.createElement('div');
    overlay.className = 'modal-overlay';
    overlay.style.display = 'none';
    overlay.innerHTML = `
      <div class="modal-card" role="dialog" aria-modal="true">
        <h4 class="modal-title"></h4>
        <p class="modal-message"></p>
        <div class="modal-actions">
          <button type="button" class="btn outline modal-cancel">取消</button>
          <button type="button" class="btn modal-confirm">确定</button>
        </div>
      </div>`;
    document.body.appendChild(overlay);
    modal = {
      overlay,
      title: overlay.querySelector('.modal-title'),
      message: overlay.querySelector('.modal-message'),
      confirm: overlay.querySelector('.modal-confirm'),
      cancel: overlay.querySelector('.modal-cancel'),
    };
    return modal;
  }
  function confirmDialog(message, opts = {}){
    const els = ensureModal();
    els.title.textContent = opts.title || '确认操作';
    els.message.textContent = message;
    els.confirm.textContent = opts.confirmText || '确定';
    els.confirm.classList.toggle('danger-solid', opts.danger !== false);
    els.overlay.style.display = 'flex';
    return new Promise(resolve => {
      const close = (val) => {
        els.overlay.style.display = 'none';
        els.confirm.removeEventListener('click', onOk);
        els.cancel.removeEventListener('click', onCancel);
        els.overlay.removeEventListener('click', onBackdrop);
        document.removeEventListener('keydown', onKey);
        resolve(val);
      };
      const onOk = () => close(true);
      const onCancel = () => close(false);
      const onBackdrop = (e) => { if (e.target === els.overlay) close(false); };
      const onKey = (e) => { if (e.key === 'Escape') close(false); };
      els.confirm.addEventListener('click', onOk);
      els.cancel.addEventListener('click', onCancel);
      els.overlay.addEventListener('click', onBackdrop);
      document.addEventListener('keydown', onKey);
      els.confirm.focus();
    });
  }

  // ---------- 筛选 / 删除按钮状态 ----------
  const hasActiveFilter = () => Boolean(
    (typeSel && typeSel.value) || (statusSel && statusSel.value) || (paramSearch && paramSearch.value.trim())
  );
  function updateDeleteButtons(){
    if (!deleteFilteredBtn) return;
    const active = hasActiveFilter();
    deleteFilteredBtn.disabled = !active;
    if (deleteFilteredHint) deleteFilteredHint.textContent = active ? '删除上方筛选命中的任务' : '需先设置筛选条件';
  }

  function buildUrl(){
    const p = new URLSearchParams();
    const t = (typeSel && typeSel.value) || '';
    const s = (statusSel && statusSel.value) || '';
    const q = (paramSearch && paramSearch.value) || '';
    if (t) p.set('task_type', t);
    if (s) p.set('status', s);
    if (q) p.set('param_contains', q);
    p.set('page', String(page));
    p.set('page_size', String(pageSize));
    const qsStr = p.toString();
    return `${API_BASE}/api/stocks/tasks/list${qsStr ? ('?' + qsStr) : ''}`;
  }

  function render(items){
    const list = items || [];
    if (!list.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="muted" style="text-align:center; padding:18px;">暂无任务</td></tr>';
      return;
    }
    tbody.innerHTML = list.map(it => {
      const desc = it.task_desc || '';
      const paramsRaw = (it.task_params && typeof it.task_params === 'object') ? JSON.stringify(it.task_params) : (it.task_params || '');
      const canRetry = it.status === '失败';
      // 自动重试过的任务标一下：否则列表里只会看到两条相似记录，不知道哪条是重试
      const attempt = Number(it.attempt) || 0;
      const attemptBadge = attempt > 0 ? ` <span class="task-attempt">第 ${attempt} 次重试</span>` : '';
      return `<tr>
        <td>${escapeHtml(it.task_type || '-')}</td>
        <td title="${escapeHtml(desc)}">${escapeHtml(desc) || '-'}${attemptBadge}</td>
        <td title="${escapeHtml(paramsRaw)}">${formatParams(it.task_params)}</td>
        <td>${statusBadge(it.status)}</td>
        <td>${escapeHtml(it.priority ?? 0)}</td>
        <td>${fmtTs(it.created_at)}</td>
        <td>${fmtTs(it.started_at)}</td>
        <td>${fmtTs(it.ended_at)}</td>
        <td class="task-row-actions">
          ${canRetry ? `<button type="button" class="link-btn task-act-retry" data-id="${escapeHtml(it.task_id)}">重试</button>` : ''}
          <button type="button" class="link-btn danger task-act-delete" data-id="${escapeHtml(it.task_id)}">删除</button>
        </td>
      </tr>`;
    }).join('');
  }

  function renderSummary(summary, statuses) {
    const head = qs('#taskSummaryHead');
    const body = qs('#taskSummaryBody');
    if (!head || !body || !summary) return;

    // 状态列与状态下拉同源：以接口 options.statuses（后端 TASK_STATUSES）为准，
    // 接口未返回时回落到默认状态，避免两处各自维护导致列与筛选不一致。
    const STATUSES = (statuses && statuses.length) ? statuses : DEFAULT_STATUS_OPTIONS;
    const types = summary.types || {};

    // 表头：类型 | 总数 | 每种状态
    head.innerHTML = `<th>任务类型</th><th>总数</th>${STATUSES.map(s => `<th>${s}</th>`).join('')}`;

    // 表体：每种类型一行 + 合计行
    let rows = '';
    const entries = Object.entries(types).sort((a,b) => (b[1].total||0) - (a[1].total||0));
    for (const [typeName, counts] of entries) {
      rows += `<tr style="cursor:pointer;" data-filter-type="${escapeHtml(typeName)}">
        <td>${escapeHtml(typeName)}</td>
        <td><strong>${counts.total || 0}</strong></td>
        ${STATUSES.map(s => `<td>${counts[s] || 0}</td>`).join('')}
      </tr>`;
    }
    // 合计行
    const st = summary.status_total || {};
    rows += `<tr style="font-weight:bold; border-top:2px solid var(--border-color,#444);">
      <td>合计</td>
      <td>${summary.total || 0}</td>
      ${STATUSES.map(s => `<td>${st[s] || 0}</td>`).join('')}
    </tr>`;

    body.innerHTML = rows;

    // 点击行快速筛选
    body.querySelectorAll('[data-filter-type]').forEach(tr => {
      tr.addEventListener('click', () => {
        if (typeSel) typeSel.value = tr.dataset.filterType;
        page = 1;
        reload();
      });
    });
  }

  // 类型下拉实时更新（保留当前选中值）
  function syncTypeOptions(types){
    if (!typeSel) return;
    const current = typeSel.value;
    typeSel.innerHTML = ['<option value="">全部类型</option>']
      .concat((types || []).map(v => `<option value="${escapeHtml(v)}">${escapeHtml(v)}</option>`))
      .join('');
    typeSel.value = current;
  }

  // 状态下拉同源：以接口 options.statuses（后端 TASK_STATUSES）为准，保留当前选中
  function syncStatusOptions(statuses){
    if (!statusSel) return;
    const list = (statuses && statuses.length) ? statuses : DEFAULT_STATUS_OPTIONS;
    const current = statusSel.value;
    statusSel.innerHTML = ['<option value="">全部状态</option>']
      .concat(list.map(v => `<option value="${escapeHtml(v)}">${escapeHtml(v)}</option>`))
      .join('');
    statusSel.value = current;
  }

  async function reload(opts = {}){
    const silent = opts.silent === true;
    const loadingEl = document.getElementById('taskLoading');
    if (!silent && loadingEl) loadingEl.style.display = 'flex';
    try {
      const res = await fetch(buildUrl());
      const data = await res.json();
      render(data.items || []);
      if (data.summary) { lastSummary = data.summary; renderSummary(data.summary, data.options?.statuses); }
      syncTypeOptions(data.options?.types || []);
      syncStatusOptions(data.options?.statuses);
      const meta = {
        total: data.total ?? 0,
        page: data.page ?? page,
        page_size: data.page_size ?? pageSize,
        total_pages: data.total_pages ?? Math.max(1, Math.ceil(((data.total ?? 0) / (data.page_size ?? pageSize))))
      };
      page = meta.page;
      if (pageSizeSel && String(meta.page_size) !== pageSizeSel.value) pageSizeSel.value = String(meta.page_size);
      if (pageInfo) pageInfo.textContent = `第 ${meta.page} / ${meta.total_pages} 页`;
      if (listTotalEl) listTotalEl.textContent = `共 ${meta.total} 条`;
      if (pageJumpInput) { pageJumpInput.max = String(meta.total_pages); pageJumpInput.placeholder = `1-${meta.total_pages}`; }
      if (prevBtn) prevBtn.disabled = !(data.has_prev ?? (meta.page > 1));
      if (nextBtn) nextBtn.disabled = !(data.has_next ?? (meta.page < meta.total_pages));
      lastFilteredTotal = meta.total;
      lastAllTotal = (data.summary && data.summary.total) || 0;
      lastLoadedAt = Date.now();
      updateDeleteButtons();
    } catch(e) {
      if (!silent) tbody.innerHTML = '<tr><td colspan="9">加载失败</td></tr>';
    } finally {
      if (!silent && loadingEl) loadingEl.style.display = 'none';
    }
  }

  // ---------- 自动刷新（仅当存在 待处理/处理中 时轮询） ----------
  let autoTimer = null;
  function pendingCount(){
    const st = (lastSummary && lastSummary.status_total) || {};
    return (st['待处理'] || 0) + (st['处理中'] || 0);
  }
  function setAutoRefresh(on){
    if (autoTimer) { clearInterval(autoTimer); autoTimer = null; }
    if (on) {
      autoTimer = setInterval(() => {
        // 只在「计划任务」页签可见时轮询；切走后不再空跑接口
        if (!PageLifecycle.isActive('tasks')) return;
        if (pendingCount() > 0) reload({ silent: true });
      }, 5000);
    }
  }

  // ---------- 事件 ----------
  applyBtn?.addEventListener('click', () => { page = 1; reload(); });

  pageSizeSel?.addEventListener('change', () => {
    pageSize = parseInt(pageSizeSel.value, 10) || 50;
    page = 1; reload();
  });

  function doJump(){
    if (!pageJumpInput) return;
    const n = parseInt(pageJumpInput.value, 10);
    const totalPages = parseInt(pageJumpInput.max, 10) || 1;
    if (!n || n < 1 || n > totalPages) { toast(`请输入 1-${totalPages} 之间的页码`, 'error'); return; }
    page = n; reload();
  }
  pageJumpBtn?.addEventListener('click', doJump);
  pageJumpInput?.addEventListener('keydown', (e) => { if (e.key === 'Enter') doJump(); });

  autoRefreshToggle?.addEventListener('change', () => setAutoRefresh(autoRefreshToggle.checked));

  // 失败重试（全局，只针对失败）
  const retryBtn = qs('#taskRetryFailed');
  retryBtn?.addEventListener('click', async () => {
    try {
      retryBtn.disabled = true;
      retryBtn.textContent = '处理中...';
      // 只重试「失败」的任务；不碰「处理中」，避免把正在执行的任务拉回队列
      // （进程重启后残留的「处理中」由队列启动时 reset_processing_tasks_to_pending 回收）
      const response = await fetch(`${API_BASE}/api/stocks/tasks/retry`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ status: ['失败'] })
      });
      const data = await response.json();
      if (data.success) {
        toast(`成功将 ${data.count || 0} 个任务标记为待处理状态`);
        reload();
      } else {
        toast(`操作失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      retryBtn.disabled = false;
      retryBtn.textContent = '失败重试';
    }
  });

  // 删除所有任务
  const deleteAllBtn = qs('#taskDeleteAll');
  deleteAllBtn?.addEventListener('click', async () => {
    const scope = lastAllTotal ? `（共 ${lastAllTotal} 个）` : '';
    const ok = await confirmDialog(`确定要删除所有任务${scope}吗？此操作不可恢复！`, { title: '删除所有任务', confirmText: '删除全部' });
    if (!ok) return;
    try {
      deleteAllBtn.disabled = true;
      deleteAllBtn.textContent = '处理中...';
      // 删除全部：DELETE /api/stocks/tasks（不带筛选参数）
      const response = await fetch(`${API_BASE}/api/stocks/tasks`, { method: 'DELETE' });
      const data = await response.json();
      if (data.success) {
        toast(`成功删除 ${data.deleted_count ?? data.count ?? 0} 个任务`);
        page = 1;
        reload();
      } else {
        toast(`删除失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      deleteAllBtn.disabled = false;
      deleteAllBtn.textContent = '删除所有任务';
    }
  });

  // 删除当前筛选结果
  deleteFilteredBtn?.addEventListener('click', async () => {
    const t = (typeSel && typeSel.value) || '';
    const s = (statusSel && statusSel.value) || '';
    const q = (paramSearch && paramSearch.value.trim()) || '';
    if (!t && !s && !q) { toast('请先设置筛选条件', 'error'); return; }
    const scope = lastFilteredTotal ? `（共 ${lastFilteredTotal} 个）` : '';
    const ok = await confirmDialog(`确定要删除当前筛选结果${scope}吗？此操作不可恢复！`, { title: '删除筛选结果', confirmText: '删除' });
    if (!ok) return;
    try {
      deleteFilteredBtn.disabled = true;
      deleteFilteredBtn.textContent = '处理中...';
      // 删除筛选结果：DELETE /api/stocks/tasks?<筛选参数>
      const params = new URLSearchParams();
      if (t) params.set('task_type', t);
      if (s) params.set('status', s);
      if (q) params.set('param_contains', q);
      const response = await fetch(`${API_BASE}/api/stocks/tasks?${params.toString()}`, { method: 'DELETE' });
      const data = await response.json();
      if (data.success) {
        toast(`已删除 ${data.deleted_count ?? data.count ?? 0} 个任务`);
        page = 1;
        reload();
      } else {
        toast(`删除失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      deleteFilteredBtn.textContent = '删除当前筛选结果';
      updateDeleteButtons();
    }
  });

  // 行级操作（事件委托）
  async function retryOneTask(taskId){
    if (!taskId) return;
    const ok = await confirmDialog(`确定重试该任务吗？\n${taskId}`, { title: '重试任务', confirmText: '重试', danger: false });
    if (!ok) return;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/tasks/${encodeURIComponent(taskId)}/retry`, { method: 'POST' });
      const data = await res.json();
      if (data.success) { toast('已将该任务标记为待处理'); reload(); }
      else toast(`重试失败: ${data.error || '未知错误'}`, 'error');
    } catch(e) { toast(`网络错误: ${e.message}`, 'error'); }
  }
  async function deleteOneTask(taskId){
    if (!taskId) return;
    const ok = await confirmDialog(`确定删除该任务吗？\n${taskId}`, { title: '删除任务', confirmText: '删除' });
    if (!ok) return;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/tasks/${encodeURIComponent(taskId)}`, { method: 'DELETE' });
      const data = await res.json();
      if (data.success) { toast('已删除该任务'); reload(); }
      else toast(`删除失败: ${data.error || '未知错误'}`, 'error');
    } catch(e) { toast(`网络错误: ${e.message}`, 'error'); }
  }
  tbody.addEventListener('click', (ev) => {
    const retryEl = ev.target.closest('.task-act-retry');
    const delEl = ev.target.closest('.task-act-delete');
    if (retryEl) { retryOneTask(retryEl.dataset.id); }
    else if (delEl) { deleteOneTask(delEl.dataset.id); }
  });

  // 筛选条件变化时同步「删除当前筛选结果」的可用状态
  [typeSel, statusSel, paramSearch].forEach(el => {
    el?.addEventListener('change', updateDeleteButtons);
    el?.addEventListener('input', updateDeleteButtons);
  });
  paramSearch?.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') { page = 1; reload(); } });
  // 切回本页签：短时间内不重复拉取（时效由自动刷新负责）
  tasksTab?.addEventListener('click', () => {
    if (Date.now() - lastLoadedAt < 10000) return;
    page = 1; reload();
  });
  prevBtn?.addEventListener('click', () => { if (page > 1) { page--; reload(); }});
  nextBtn?.addEventListener('click', () => { page++; reload(); });

  // 默认开启自动刷新（仅当有排队任务时才会真正轮询）
  if (autoRefreshToggle) { autoRefreshToggle.checked = true; setAutoRefresh(true); }

  reload();
})();

// 参数配置模块（列表编辑 + 保存）
(function initConfig(){
  const tbody = qs('#configTable');
  const reloadBtn = qs('#configReload');
  const saveBtn = qs('#configSave');
  const addBtn = qs('#configAdd');
  if (!tbody) return;

  // 保存后调度线程会在下一个轮询周期（30 秒）内按新时间重排，所以页面直接展示
  // 后端算好的 next_run，不再需要「立即生效」按钮。
  function formatNextRun(value){
    if (!value) return '-';
    const d = new Date(value);
    if (isNaN(d.getTime())) return '-';
    const pad = n => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth()+1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function render(items){
    tbody.innerHTML = '';
    (items||[]).forEach(it => {
      const tr = document.createElement('tr');
      const id = (it.id||'').trim();
      const name = it.name||'';
      const desc = it.task_desc||'';
      const params = it.params||'';
      const stime = it.schedule_time||'';
      const enabled = (it.enabled===1 || it.enabled===true || String(it.enabled).toLowerCase() in { '1':1, 'true':1, 't':1, 'yes':1, 'y':1 });
      tr.innerHTML = `
        <td><input class="input" value="${escapeHtml(id)}" data-field="id" /></td>
        <td><input class="input" value="${escapeHtml(name)}" data-field="name" /></td>
        <td><input class="input" value="${escapeHtml(desc)}" data-field="task_desc" /></td>
        <td><input class="input" value="${escapeHtml(params)}" data-field="params" /></td>
        <td><input class="input" value="${escapeHtml(stime)}" data-field="schedule_time" placeholder="16:30 或 1970-01-01 16:30:00" /></td>
        <td class="nowrap muted">${formatNextRun(it.next_run)}</td>
        <td style="text-align:center;"><input type="checkbox" ${enabled? 'checked': ''} data-field="enabled" /></td>
        <td><button class="btn outline danger row-del">删除</button></td>
      `;
      tbody.appendChild(tr);
    });
  }

  function addRow(){
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td><input class="input" value="" data-field="id" placeholder="唯一ID" /></td>
      <td><input class="input" value="" data-field="name" placeholder="名称" /></td>
      <td><input class="input" value="" data-field="task_desc" placeholder="描述" /></td>
      <td><input class="input" value='{"market":"CN","adjust":"hfq"}' data-field="params" /></td>
      <td><input class="input" value="16:30" data-field="schedule_time" placeholder="16:30 或 1970-01-01 16:30:00" /></td>
      <td class="nowrap muted">保存后生成</td>
      <td style="text-align:center;"><input type="checkbox" checked data-field="enabled" /></td>
      <td><button class="btn outline danger row-del">删除</button></td>
    `;
    tbody.appendChild(tr);
  }

  // 事件委托：删除行
  tbody.addEventListener('click', (e) => {
    const t = e.target;
    if (t && t.classList && t.classList.contains('row-del')) {
      const tr = t.closest('tr');
      if (tr) {
        tr.remove();
        toast('已删除一行，点击保存同步到数据库');
      }
    }
  });

  // 时间选择器弹窗
  let tpEl = null, tpDate = null, tpTime = null, tpActiveInput = null;
  function ensureTimePicker(){
    if (tpEl) return;
    tpEl = document.createElement('div');
    tpEl.id = 'timePicker';
    tpEl.style.position = 'absolute';
    tpEl.style.background = '#fff';
    tpEl.style.border = '1px solid #ddd';
    tpEl.style.boxShadow = '0 4px 16px rgba(0,0,0,0.12)';
    tpEl.style.padding = '12px';
    tpEl.style.borderRadius = '8px';
    tpEl.style.zIndex = '9999';
    tpEl.style.minWidth = '280px';
    tpEl.style.display = 'none';
    tpEl.innerHTML = `
      <div style="font-weight:600;margin-bottom:8px;">选择时间</div>
      <div style="display:flex;gap:8px;align-items:center;margin-bottom:8px;">
        <label style="width:56px">日期</label>
        <input type="date" id="tpDate" class="input" style="flex:1;" />
      </div>
      <div style="display:flex;gap:8px;align-items:center;margin-bottom:12px;">
        <label style="width:56px">时间</label>
        <input type="time" id="tpTime" class="input" step="60" style="flex:1;" />
      </div>
      <div style="display:flex;gap:8px;justify-content:flex-end;">
        <button class="btn" data-action="now">现在</button>
        <button class="btn outline" data-action="clear">清空</button>
        <button class="btn primary" data-action="ok">确定</button>
        <button class="btn outline" data-action="cancel">取消</button>
      </div>
    `;
    document.body.appendChild(tpEl);
    tpDate = tpEl.querySelector('#tpDate');
    tpTime = tpEl.querySelector('#tpTime');
    tpEl.addEventListener('click', (ev) => {
      const btn = ev.target.closest('button[data-action]');
      if (!btn) return;
      const act = btn.dataset.action;
      if (act === 'now') {
        const d = new Date();
        tpDate.value = d.toISOString().slice(0,10);
        const hh = String(d.getHours()).padStart(2,'0');
        const mm = String(d.getMinutes()).padStart(2,'0');
        tpTime.value = `${hh}:${mm}`;
      } else if (act === 'clear') {
        tpDate.value = '';
        tpTime.value = '';
      } else if (act === 'ok') {
        if (tpActiveInput) {
          const dv = tpDate.value.trim();
          let tv = (tpTime.value||'').trim();
          if (tv && tv.length === 5) tv = tv + ':00';
          if (dv && tv) tpActiveInput.value = `${dv} ${tv}`;
          else if (!dv && tv) tpActiveInput.value = tv.slice(0,5);
          else tpActiveInput.value = '';
        }
        hideTimePicker();
      } else if (act === 'cancel') {
        hideTimePicker();
      }
    });
    document.addEventListener('mousedown', (ev) => {
      if (!tpEl || tpEl.style.display === 'none') return;
      const withinPicker = tpEl.contains(ev.target);
      const onInput = tpActiveInput && (ev.target === tpActiveInput);
      if (!withinPicker && !onInput) hideTimePicker();
    });
  }
  function showTimePicker(input){
    ensureTimePicker();
    tpActiveInput = input;
    const v = (input.value||'').trim();
    tpDate.value = '';
    tpTime.value = '';
    // 解析现有值
    const m1 = v.match(/^(\d{2}:\d{2})(?::\d{2})?$/);
    const m2 = v.match(/^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2})(?::\d{2})?$/);
    if (m2) {
      tpDate.value = m2[1];
      tpTime.value = m2[2];
    } else if (m1) {
      tpTime.value = m1[1];
    }
    // 定位到输入框下方
    const rect = input.getBoundingClientRect();
    tpEl.style.left = (window.scrollX + rect.left) + 'px';
    tpEl.style.top = (window.scrollY + rect.bottom + 4) + 'px';
    tpEl.style.display = 'block';
  }
  function hideTimePicker(){
    if (tpEl) tpEl.style.display = 'none';
    tpActiveInput = null;
  }

  // 点击时间输入时弹窗
  tbody.addEventListener('click', (e) => {
    const input = e.target.closest('input[data-field="schedule_time"]');
    if (input) {
      showTimePicker(input);
    }
  });

  // 配置是否成功加载过。加载失败时整表是空的，而 PUT 是覆盖语义：提交空表
  // 会把所有 CFG_* 删光。所以在没拿到真实数据前必须禁止保存。
  let configLoaded = false;

  async function reload(silent){
    try {
      const res = await fetch(`${API_BASE}/api/configs/schedule`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      if (!data || !Array.isArray(data.items)) {
        throw new Error(data && data.error ? data.error : '响应格式不正确');
      }
      render(data.items);
      configLoaded = true;
      if (saveBtn) saveBtn.disabled = false;
      if (!silent) toast('已加载参数配置');
    } catch(e) {
      configLoaded = false;
      if (saveBtn) saveBtn.disabled = true;
      if (tbody) {
        tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">配置加载失败，已禁止保存（避免把计划删空）</td></tr>';
      }
      toast('加载配置失败：' + (e.message || e));
    }
  }

  function collect(){
    const rows = Array.from(tbody.querySelectorAll('tr'));
    return rows.map(tr => {
      const get = f => tr.querySelector(`[data-field="${f}"]`);
      const id = (get('id').value||'').trim();
      const name = (get('name').value||'').trim();
      const task_desc = (get('task_desc').value||'').trim();
      const params = (get('params').value||'').trim();
      const schedule_time = (get('schedule_time').value||'').trim();
      const enabled = !!get('enabled').checked;
      return { id, name, task_desc, params, schedule_time, enabled };
    }).filter(it => it.id);
  }

  async function save(){
    if (!configLoaded) {
      toast('配置未成功加载，不能保存');
      return;
    }
    const items = collect();
    try {
      const res = await fetch(`${API_BASE}/api/configs/schedule`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ items })
      });
      const data = await res.json();
      if (data.saved) {
        toast(`已保存 ${data.count||items.length} 条配置`);
        // 保存即生效：重新拉一次，把后端算好的「下次运行」显示出来
        await reload(true);
      } else throw new Error(data.error||'未知错误');
    } catch(e) { toast('保存失败：' + (e.message||'')); }
  }

  if (reloadBtn) reloadBtn.addEventListener('click', reload);
  if (saveBtn) saveBtn.addEventListener('click', save);
  if (addBtn) addBtn.addEventListener('click', addRow);
  const cfgTab = document.querySelector('.sidebar .tab[data-target="config"]');
  if (cfgTab) cfgTab.addEventListener('click', reload);
})();

(function initTradingCalendarSync() {
  const syncBtn = qs('#syncTradingCalendar');
  const refreshBtn = qs('#refreshTradingCalendar');
  const messageEl = qs('#calendarTaskMessage');
  const availabilityEl = qs('#calendarAvailability');
  const coverageEl = qs('#calendarCoverage');
  const rowCountEl = qs('#calendarRowCount');
  const openDayCountEl = qs('#calendarOpenDayCount');
  const publishedAtEl = qs('#calendarPublishedAt');
  const taskStateEl = qs('#calendarTaskState');
  const errorEl = qs('#calendarError');
  if (!syncBtn || !refreshBtn || !messageEl) return;

  const endpoint = `${API_BASE}/api/stocks/trading-calendar`;
  const taskLabels = {
    queued: '排队中',
    running: '同步中',
    success: '成功',
    failed: '失败',
  };
  let polling = false;

  function setMessage(message) {
    messageEl.textContent = message;
  }

  function renderCalendar(calendar, calendarError) {
    if (calendar) {
      // 日历到期后不会报错，而是静默降级（依赖日历的检查会跳过），
      // 因此把到期状态直接显示在「日历状态」上，避免无人察觉。
      const expiry = calendar.expiry || {};
      const expiryState = expiry.state;
      if (expiryState === 'expired') {
        availabilityEl.textContent = '已过期';
      } else if (expiryState === 'expiring_soon') {
        availabilityEl.textContent = `即将到期（剩 ${expiry.days_remaining} 天）`;
      } else {
        availabilityEl.textContent = '已就绪';
      }
      coverageEl.textContent = `${calendar.coverage_start} 至 ${calendar.coverage_end}`;
      rowCountEl.textContent = Number(calendar.row_count).toLocaleString();
      openDayCountEl.textContent = Number(calendar.open_day_count).toLocaleString();
      publishedAtEl.textContent = String(calendar.published_at).replace('T', ' ');
      if (expiryState === 'expired' || expiryState === 'expiring_soon') {
        errorEl.textContent = expiry.message || '';
        errorEl.hidden = false;
      } else {
        errorEl.hidden = true;
        errorEl.textContent = '';
      }
    } else {
      availabilityEl.textContent = '尚无快照';
      coverageEl.textContent = '-';
      rowCountEl.textContent = '-';
      openDayCountEl.textContent = '-';
      publishedAtEl.textContent = '-';
      if (calendarError) {
        errorEl.textContent = calendarError;
        errorEl.hidden = false;
      } else {
        errorEl.hidden = true;
      }
    }
  }

  function renderTask(task) {
    if (!task) {
      taskStateEl.textContent = '无同步记录';
      return;
    }
    taskStateEl.textContent = taskLabels[task.status] || task.status;
    if (task.status === 'failed' && task.result) {
      errorEl.textContent = task.result.slice(0, 240);
      errorEl.hidden = false;
    }
  }

  async function requestStatus(taskId) {
    const url = taskId ? `${endpoint}?task_id=${encodeURIComponent(taskId)}` : endpoint;
    const response = await fetch(url, { headers: { Accept: 'application/json' } });
    const data = await response.json();
    if (!response.ok || !data.success) throw new Error(data.message || data.error || `HTTP ${response.status}`);
    renderCalendar(data.calendar, data.calendar_error);
    renderTask(data.task);
    return data;
  }

  const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  async function watchTask(taskId) {
    if (polling) return;
    polling = true;
    syncBtn.disabled = true;
    const deadline = Date.now() + 10 * 60 * 1000;
    const queuedAt = Date.now();
    try {
      while (Date.now() < deadline) {
        const data = await requestStatus(taskId);
        const task = data.task;
        if (task && (task.status === 'success' || task.status === 'failed')) {
          if (task.status === 'success') {
            setMessage('交易日历同步完成');
            toast('交易日历同步完成');
          } else {
            setMessage('交易日历同步失败');
            toast('交易日历同步失败');
          }
          await requestStatus();
          return;
        }
        if (task?.status === 'queued' && Date.now() - queuedAt > 20000) {
          setMessage('任务仍在排队，请确认 Django-Q 工作进程已启动');
        } else {
          setMessage(taskLabels[task?.status] || '同步任务处理中');
        }
        await delay(2500);
      }
      setMessage('任务仍在运行，可稍后刷新状态');
    } catch (error) {
      setMessage('读取同步状态失败');
      errorEl.textContent = error.message || '请检查后端服务';
      errorEl.hidden = false;
    } finally {
      polling = false;
      syncBtn.disabled = false;
    }
  }

  async function loadStatus() {
    try {
      const data = await requestStatus();
      if (data.task && (data.task.status === 'queued' || data.task.status === 'running')) {
        setMessage(taskLabels[data.task.status]);
        watchTask(data.task.id);
      } else if (data.calendar) {
        setMessage('日历状态已更新');
      } else {
        setMessage('尚未同步交易日历');
      }
    } catch (error) {
      availabilityEl.textContent = '无法读取';
      setMessage('无法连接日历服务');
      errorEl.textContent = error.message || '请检查后端服务';
      errorEl.hidden = false;
    }
  }

  syncBtn.addEventListener('click', async () => {
    if (polling) return;
    syncBtn.disabled = true;
    taskStateEl.textContent = '排队中';
    setMessage('正在提交同步任务');
    errorEl.hidden = true;
    try {
      const response = await fetch(endpoint, { method: 'POST', headers: { Accept: 'application/json' } });
      const data = await response.json();
      if (!response.ok || !data.success) throw new Error(data.message || `HTTP ${response.status}`);
      const taskId = data.task_id || data.task?.id;
      if (!taskId) throw new Error('后端未返回任务编号');
      setMessage(data.message || '交易日历同步任务已排队');
      await watchTask(taskId);
    } catch (error) {
      syncBtn.disabled = false;
      setMessage('启动同步失败');
      errorEl.textContent = error.message || '请检查后端服务';
      errorEl.hidden = false;
      taskStateEl.textContent = '启动失败';
    }
  });

  refreshBtn.addEventListener('click', loadStatus);
  loadStatus();
})();
