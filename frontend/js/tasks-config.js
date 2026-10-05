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
  let page = 1;
  const pageSize = 50;
  // 固定状态列表，保证筛选项始终可用
  const STATUS_OPTIONS = ['待处理','处理中','成功','失败','重试中','已取消'];
  if (statusSel && statusSel.options.length <= 1) {
    STATUS_OPTIONS.forEach(v => { const opt = document.createElement('option'); opt.value = v; opt.textContent = v; statusSel.appendChild(opt); });
  }
  const paramSearch = qs('#taskParamSearch');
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
    tbody.innerHTML = '';
    const fmtTs = (v) => {
      if (!v) return '-';
      try {
        const d = new Date(v);
        if (!isNaN(d.getTime())) return d.toLocaleString();
        return String(v);
      } catch(e) { return String(v); }
    };
    (items || []).forEach(it => {
      const tr = document.createElement('tr');
      const desc = it.task_desc || '';
      const params = (it.task_params && typeof it.task_params === 'object') ? JSON.stringify(it.task_params) : (it.task_params || '');
      tr.innerHTML = `<td>${it.task_type||'-'}</td><td title="${desc}">${desc||'-'}</td><td title="${params}">${params||'-'}</td><td>${it.status||'-'}</td><td>${it.priority ?? 0}</td><td>${fmtTs(it.created_at)}</td><td>${fmtTs(it.started_at)}</td><td>${fmtTs(it.ended_at)}</td>`;
      tbody.appendChild(tr);
    });
  }

  function renderSummary(summary) {
    const head = qs('#taskSummaryHead');
    const body = qs('#taskSummaryBody');
    if (!head || !body || !summary) return;

    const STATUSES = ['待处理','处理中','成功','失败','重试中','已取消'];
    const types = summary.types || {};

    // 表头：类型 | 总数 | 每种状态
    head.innerHTML = `<th>任务类型</th><th>总数</th>${STATUSES.map(s => `<th>${s}</th>`).join('')}`;

    // 表体：每种类型一行 + 合计行
    let rows = '';
    const entries = Object.entries(types).sort((a,b) => (b[1].total||0) - (a[1].total||0));
    for (const [typeName, counts] of entries) {
      rows += `<tr style="cursor:pointer;" data-filter-type="${typeName}">
        <td>${typeName}</td>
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

  async function reload(){    try {
      // 显示加载状态
      const loadingEl = document.getElementById('taskLoading');
      if (loadingEl) loadingEl.style.display = 'flex';
      
      const res = await fetch(buildUrl());
      const data = await res.json();
      render(data.items || []);
      // 渲染总览表
      if (data.summary) renderSummary(data.summary);
      if (typeSel && typeSel.options.length <= 1) {
        (data.options?.types || []).forEach(v => { const opt = document.createElement('option'); opt.value = v; opt.textContent = v; typeSel.appendChild(opt); });
      }
      const meta = {
        total: data.total ?? 0,
        page: data.page ?? page,
        page_size: data.page_size ?? pageSize,
        total_pages: data.total_pages ?? Math.max(1, Math.ceil(((data.total ?? 0) / (data.page_size ?? pageSize))))
      };
      page = meta.page;
      if (pageInfo) pageInfo.textContent = `第 ${meta.page} / ${meta.total_pages} 页`;
      if (prevBtn) prevBtn.disabled = !(data.has_prev ?? (meta.page > 1));
      if (nextBtn) nextBtn.disabled = !(data.has_next ?? (meta.page < meta.total_pages));
      // 状态下拉已固定填充，无需依赖后端；如需要可同步后端返回但不覆盖
    } catch(e) {
      tbody.innerHTML = '<tr><td colspan="8">加载失败</td></tr>';
    } finally {
      // 隐藏加载状态
      const loadingEl = document.getElementById('taskLoading');
      if (loadingEl) loadingEl.style.display = 'none';
    }
  }

  applyBtn?.addEventListener('click', () => { page = 1; reload(); });
  
  // 失败重试按钮事件
  const retryBtn = qs('#taskRetryFailed');
  retryBtn?.addEventListener('click', async () => {
    try {
      // 禁用按钮并显示处理中状态
      retryBtn.disabled = true;
      retryBtn.textContent = '处理中...';
      
      // 调用API将失败和处理中的任务改为待处理状态
      const response = await fetch(`${API_BASE}/api/stocks/tasks/retry`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          status: ['失败', '处理中']
        })
      });
      
      const data = await response.json();
      
      // 显示处理结果提示
      if (data.success) {
        toast(`成功将 ${data.count || 0} 个任务标记为待处理状态`);
        // 重新加载任务列表
        reload();
      } else {
        toast(`操作失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      // 恢复按钮状态
      retryBtn.disabled = false;
      retryBtn.textContent = '失败重试';
    }
  });
  
  // 删除所有任务按钮事件
  const deleteAllBtn = qs('#taskDeleteAll');
  deleteAllBtn?.addEventListener('click', async () => {
    try {
      // 显示确认对话框，防止误操作
      if (!confirm('确定要删除所有任务吗？此操作不可恢复！')) {
        return;
      }
      
      // 禁用按钮并显示处理中状态
      deleteAllBtn.disabled = true;
      deleteAllBtn.textContent = '处理中...';
      
      // 调用API删除所有任务
      const response = await fetch(`${API_BASE}/api/stocks/tasks/retry`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          action: 'delete_all'
        })
      });
      
      const data = await response.json();
      
      // 显示处理结果提示
      if (data.success) {
        const deletedCount = data.deleted_count ?? data.count ?? 0;
        if (typeof data.before_count === 'number' && typeof data.after_count === 'number') {
          toast(`删除完成：原有 ${data.before_count} 个，已删除 ${deletedCount} 个，剩余 ${data.after_count} 个`);
        } else {
          toast(`成功删除 ${deletedCount} 个任务`);
        }
        // 重新加载任务列表
        page = 1;
        reload();
      } else {
        toast(`删除失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      // 恢复按钮状态
      deleteAllBtn.disabled = false;
      deleteAllBtn.textContent = '删除所有任务';
    }
  });
  paramSearch?.addEventListener('keydown', (ev) => { if (ev.key === 'Enter') { page = 1; reload(); } });
  tasksTab?.addEventListener('click', () => { page = 1; reload(); });
  prevBtn?.addEventListener('click', () => { if (page > 1) { page--; reload(); }});
  nextBtn?.addEventListener('click', () => { page++; reload(); });
  reload();
})();

// 参数配置模块（列表编辑 + 保存）
(function initConfig(){
  const tbody = qs('#configTable');
  const reloadBtn = qs('#configReload');
  const saveBtn = qs('#configSave');
  const addBtn = qs('#configAdd');
  const applyBtn = qs('#configApply');
  if (!tbody) return;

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
        <td><input class="input" value="${id}" data-field="id" /></td>
        <td><input class="input" value="${name}" data-field="name" /></td>
        <td><input class="input" value="${desc}" data-field="task_desc" /></td>
        <td><input class="input" value='${params.replace(/'/g, "&#39;")}' data-field="params" /></td>
        <td><input class="input" value="${stime}" data-field="schedule_time" placeholder="16:30 或 1970-01-01 16:30:00" /></td>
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
      <td style="text-align:center;"><input type="checkbox" checked data-field="enabled" /></td>
      <td><button class="btn outline danger row-del">删除</button></td>
    `;
    tbody.appendChild(tr);
  }

  // 立即生效按钮点击事件
  applyBtn.addEventListener('click', async () => {
    try {
      // 显示加载状态
      applyBtn.disabled = true;
      applyBtn.textContent = '处理中...';
      
      // 调用API#const 
      const response = await fetch(`${API_BASE}/api/configs/schedule/apply`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json'
        }
      });
      
      const data = await response.json();
      
      // 显示结果提示
      if (data.success) {
        toast(`定时任务配置已更新，共配置 ${data.count || 0} 个任务`);
      } else {
        toast(`操作失败: ${data.error || '未知错误'}`, 'error');
      }
    } catch (error) {
      toast(`网络错误: ${error.message}`, 'error');
    } finally {
      // 恢复按钮状态
      applyBtn.disabled = false;
      applyBtn.textContent = '立即生效';
    }
  });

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

  async function reload(){
    try {
      const res = await fetch(`${API_BASE}/api/configs/schedule`);
      const data = await res.json();
      render(data.items||[]);
      toast('已加载参数配置');
    } catch(e) {
      toast('加载配置失败');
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
    const items = collect();
    try {
      const res = await fetch(`${API_BASE}/api/configs/schedule`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ items })
      });
      const data = await res.json();
      if (data.saved) toast(`已保存 ${data.count||items.length} 条配置`); else throw new Error(data.error||'未知错误');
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

// 备份恢复功能实现
