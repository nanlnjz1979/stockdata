/**
 * 退市证券登记簿。
 *
 * 依赖 core.js 暴露的 API_BASE / escapeHtml / toast，以及 analysis-dashboard.js
 * 暴露的 window.activateStockAnalysisView。页面只做撤销与重新登记，不提供硬删除。
 */
(function initDelistedRegistry() {
  'use strict';

  const ROOT_ID = 'stockAnalysisPanelDelisted';
  const OPERATOR_KEY = 'stockdata.delisted.operator';
  const SEARCH_DELAY = 300;
  const STATUS_META = {
    pending: { label: '待核验', className: 'is-pending' },
    confirmed: { label: '已确认', className: 'is-confirmed' },
    revoked: { label: '已撤销', className: 'is-revoked' },
    unregistered: { label: '未登记', className: 'is-unregistered' }
  };
  const REASON_LABELS = {
    par_value: '面值退市',
    merger: '吸收合并',
    voluntary: '主动退市',
    other: '其他'
  };
  const MARKET_LABELS = { sh: '沪市', sz: '深市', bj: '北交所' };
  const ACTION_LABELS = {
    created: '新建登记',
    updated: '修改登记',
    confirmed: '确认退市',
    revoked: '撤销登记',
    deleted: '删除登记'
  };
  const FIELD_LABELS = {
    name: '证券名称',
    market: '市场',
    status: '状态',
    last_trade_date: '最后交易日',
    delist_date: '退市日期',
    reason: '退市原因',
    note: '核验说明',
    evidence_url: '公告依据',
    updated_by: '操作人'
  };

  const state = {
    open: false,
    activeTab: 'candidates',
    filters: {
      q: '',
      status: '',
      market: '',
      reason: '',
      sort: '-updated_at',
      pageSize: 50
    },
    page: 1,
    total: 0,
    items: [],
    candidates: [],
    summary: null,
    selectedCode: '',
    selectedRecord: null,
    events: [],
    eventsLoading: false,
    eventsError: '',
    loading: false,
    loadedRecords: false,
    loadedCandidates: false,
    loadedSummary: false,
    error: '',
    requestSeq: 0,
    badgeSeq: 0,
    eventsSeq: 0,
    healthContext: null
  };

  const layers = [];
  let searchTimer = null;
  let initialized = false;
  let lastFocusedRecordCode = '';

  class DelistedApiError extends Error {
    constructor(message, options = {}) {
      super(message);
      this.name = 'DelistedApiError';
      this.status = Number(options.status || 0);
      this.code = options.code || '';
      this.details = options.details || {};
    }
  }

  function root() {
    return document.getElementById(ROOT_ID);
  }

  function element(id) {
    return document.getElementById(id);
  }

  function apiPath(path) {
    return `${API_BASE}${path}`;
  }

  async function api(path, options = {}) {
    const request = {
      method: options.method || 'GET',
      headers: { Accept: 'application/json' }
    };
    if (options.body !== undefined) {
      request.headers['Content-Type'] = 'application/json';
      request.body = JSON.stringify(options.body);
    }
    let response;
    try {
      response = await fetch(apiPath(path), request);
    } catch (error) {
      throw new DelistedApiError('无法连接后端服务，请检查服务是否已启动。', {
        status: 0,
        code: 'network_error'
      });
    }
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      throw new DelistedApiError(
        data.message || data.error || data.detail || `请求失败（HTTP ${response.status}）`,
        {
          status: response.status,
          code: data.code || '',
          details: data.details && typeof data.details === 'object' ? data.details : {}
        }
      );
    }
    return data;
  }

  function formatCount(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function formatDateTime(value) {
    if (!value) return '—';
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return String(value);
    return date.toLocaleString('zh-CN', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false
    });
  }

  function formatDate(value) {
    return value ? String(value).slice(0, 10) : '—';
  }

  function statusMeta(status) {
    return STATUS_META[status] || {
      label: status || '未知',
      className: 'is-unknown'
    };
  }

  function statusPill(status) {
    const meta = statusMeta(status);
    return `<span class="delisted-status ${meta.className}"><span aria-hidden="true"></span>${escapeHtml(meta.label)}</span>`;
  }

  function marketLabel(market) {
    return MARKET_LABELS[String(market || '').toLowerCase()] || '其他';
  }

  function reasonLabel(reason) {
    return REASON_LABELS[reason] || reason || '—';
  }

  function sourceLabel(source) {
    return source === 'candidate' ? '候选确认' : '人工登记';
  }

  function inferMarket(code) {
    const value = String(code || '');
    if (value.startsWith('6')) return 'sh';
    if (value.startsWith('0') || value.startsWith('3')) return 'sz';
    if (value.startsWith('4') || value.startsWith('8') || value.startsWith('9')) return 'bj';
    return '';
  }

  function safeHttpUrl(value) {
    try {
      const parsed = new URL(String(value || ''), window.location.href);
      return ['http:', 'https:'].includes(parsed.protocol) ? parsed.href : '';
    } catch (error) {
      return '';
    }
  }

  function evidenceLink(url, label = '查看公告依据') {
    const safeUrl = safeHttpUrl(url);
    if (!safeUrl) return '<span class="delisted-muted">未提供有效链接</span>';
    return `<a class="delisted-evidence-link" href="${escapeHtml(safeUrl)}" target="_blank" rel="noopener noreferrer">${escapeHtml(label)}<i class="ri-external-link-line" aria-hidden="true"></i></a>`;
  }

  function operatorValue() {
    try {
      return window.localStorage.getItem(OPERATOR_KEY) || '';
    } catch (error) {
      return '';
    }
  }

  function rememberOperator(value) {
    try {
      window.localStorage.setItem(OPERATOR_KEY, String(value || '').trim());
    } catch (error) {
      // 隐私模式可能禁用 localStorage，不影响本次提交。
    }
  }

  function updateBadge(counts) {
    const badge = element('delistedCandidateBadge');
    if (!badge) return;
    const count = Number(counts?.candidates || 0);
    badge.textContent = count > 99 ? '99+' : String(count);
    badge.hidden = count <= 0;
    badge.setAttribute('aria-label', `${formatCount(count)} 个待处理候选`);
  }

  function updateTabUi() {
    const candidateCount = Number(state.summary?.counts?.candidates || state.candidates.length || 0);
    const counts = state.summary?.counts || {};
    const recordCount = Number(counts.pending || 0) + Number(counts.confirmed || 0) + Number(counts.revoked || 0);
    const candidateTab = element('delistedCandidatesTab');
    const recordsTab = element('delistedRecordsTab');
    const candidateCountEl = element('delistedCandidatesTabCount');
    const recordCountEl = element('delistedRecordsTabCount');
    if (candidateCountEl) candidateCountEl.textContent = formatCount(candidateCount);
    if (recordCountEl) recordCountEl.textContent = formatCount(recordCount);
    [candidateTab, recordsTab].forEach((tab) => {
      if (!tab) return;
      const active = tab.dataset.delistedTab === state.activeTab;
      tab.setAttribute('aria-selected', String(active));
      tab.tabIndex = active ? 0 : -1;
      tab.classList.toggle('is-active', active);
    });
  }

  function setActiveTab(tab, options = {}) {
    if (!['candidates', 'records'].includes(tab)) return;
    state.activeTab = tab;
    updateTabUi();
    if (options.focus) {
      const target = tab === 'records' ? element('delistedRecordsTab') : element('delistedCandidatesTab');
      target?.focus();
    }
    if (options.render !== false && state.open) renderActiveTab();
  }

  function setBusy(isBusy) {
    const panel = root();
    if (!panel) return;
    panel.setAttribute('aria-busy', String(!!isBusy));
  }

  function setError(message) {
    state.error = String(message || '').trim();
    renderError();
  }

  function renderError() {
    const errorEl = element('delistedRegistryError');
    if (!errorEl) return;
    if (!state.error) {
      errorEl.hidden = true;
      errorEl.innerHTML = '';
      return;
    }
    errorEl.hidden = false;
    errorEl.innerHTML = `
      <i class="ri-error-warning-line" aria-hidden="true"></i>
      <span>${escapeHtml(state.error)}</span>
      <button type="button" class="delisted-inline-btn" data-delisted-action="retry">重试</button>
    `;
  }

  function renderNotice() {
    const notice = element('delistedRegistryNotice');
    if (!notice) return;
    const coverage = state.summary?.latest_coverage || {};
    const markets = ['sh', 'sz', 'bj']
      .map((market) => {
        const value = coverage[market];
        return value ? `${marketLabel(market)} ${formatDate(value)}` : '';
      })
      .filter(Boolean);
    if (!markets.length) {
      notice.innerHTML = '<i class="ri-information-line" aria-hidden="true"></i><span>尚未取得完整的无成交采集覆盖，候选清单暂不可计算。</span>';
    } else {
      notice.innerHTML = `
        <i class="ri-shield-check-line" aria-hidden="true"></i>
        <span>最新完整无成交覆盖：${escapeHtml(markets.join(' · '))}。候选窗口为连续 5 个完整交易日。</span>
      `;
    }
    notice.hidden = false;
  }

  function renderSummary() {
    const container = element('delistedRegistrySummary');
    if (!container) return;
    if (!state.loadedSummary && !state.summary) {
      if (state.loading) {
        container.innerHTML = Array.from({ length: 4 }, () => `
          <div class="delisted-summary-item">
            <span class="delisted-skeleton delisted-skeleton-label"></span>
            <span class="delisted-skeleton delisted-skeleton-value"></span>
          </div>
        `).join('');
      } else {
        container.innerHTML = '<div class="delisted-summary-empty">登记摘要加载失败，请重试。</div>';
      }
      return;
    }
    const counts = state.summary?.counts || {};
    const cards = [
      ['pending', '待核验', counts.pending, '核对公告后确认'],
      ['confirmed', '已确认', counts.confirmed, '已移出可交易统计'],
      ['revoked', '已撤销', counts.revoked, '保留完整审计记录'],
      ['candidates', '待处理候选', counts.candidates, '连续 5 日无成交']
    ];
    const lastVerified = state.summary?.last_verified_at
      ? `最近核验 ${formatDateTime(state.summary.last_verified_at)}`
      : '尚无确认记录';
    container.innerHTML = cards.map(([key, label, value, detail]) => `
      <div class="delisted-summary-item is-${key}">
        <span class="delisted-summary-label">${escapeHtml(label)}</span>
        <strong class="delisted-summary-value">${escapeHtml(formatCount(value))}</strong>
        <span class="delisted-summary-detail">${escapeHtml(detail)}</span>
      </div>
    `).join('') + `<div class="delisted-summary-stamp">${escapeHtml(lastVerified)}</div>`;
    renderNotice();
  }

  function renderSkeleton() {
    const summary = element('delistedRegistrySummary');
    const content = element('delistedRegistryContent');
    if (summary) {
      summary.innerHTML = Array.from({ length: 4 }, () => `
        <div class="delisted-summary-item">
          <span class="delisted-skeleton delisted-skeleton-label"></span>
          <span class="delisted-skeleton delisted-skeleton-value"></span>
          <span class="delisted-skeleton delisted-skeleton-copy"></span>
        </div>
      `).join('');
    }
    if (content) {
      content.innerHTML = `
        <div class="delisted-skeleton-layout" aria-label="正在载入退市登记">
          <div class="delisted-skeleton-panel">
            <span class="delisted-skeleton delisted-skeleton-title"></span>
            ${Array.from({ length: 5 }, () => `
              <div class="delisted-skeleton-row">
                <span class="delisted-skeleton delisted-skeleton-code"></span>
                <span class="delisted-skeleton delisted-skeleton-copy"></span>
                <span class="delisted-skeleton delisted-skeleton-tag"></span>
              </div>
            `).join('')}
          </div>
          <div class="delisted-skeleton-panel">
            <span class="delisted-skeleton delisted-skeleton-title"></span>
            <span class="delisted-skeleton delisted-skeleton-copy"></span>
            <span class="delisted-skeleton delisted-skeleton-copy"></span>
            <span class="delisted-skeleton delisted-skeleton-copy short"></span>
          </div>
        </div>
      `;
    }
  }

  function emptyState(title, description, options = {}) {
    return `
      <div class="delisted-empty ${options.error ? 'is-error' : ''}">
        <i class="${options.icon || 'ri-inbox-archive-line'}" aria-hidden="true"></i>
        <strong>${escapeHtml(title)}</strong>
        <p>${escapeHtml(description)}</p>
        ${options.action ? `<button type="button" class="btn outline" data-delisted-action="${escapeHtml(options.action)}">${escapeHtml(options.actionLabel || '重试')}</button>` : ''}
      </div>
    `;
  }

  function renderCandidates() {
    const content = element('delistedRegistryContent');
    if (!content) return;
    if (!state.loadedCandidates && !state.candidates.length) {
      content.innerHTML = emptyState(
        '候选清单加载失败',
        state.error || '请检查后端服务后重试。',
        { error: true, icon: 'ri-error-warning-line', action: 'retry', actionLabel: '重新加载' }
      );
      return;
    }
    const coverageDate = state.candidates.length
      ? state.candidates[0].observed_through
      : state.summary?.latest_coverage
        ? Object.values(state.summary.latest_coverage).filter(Boolean).sort().pop()
        : '';
    const head = `
      <div class="delisted-section-head">
        <div>
          <h4>连续无成交候选</h4>
          <p>只统计连续 5 个完整覆盖交易日无成交、且尚未确认退市的证券。已有待核验登记时直接继续核验，不重复生成。</p>
        </div>
        <span class="delisted-coverage-mark">${coverageDate ? `覆盖至 ${escapeHtml(formatDate(coverageDate))}` : '等待完整覆盖'}</span>
      </div>
    `;
    if (!state.candidates.length) {
      content.innerHTML = head + emptyState(
        '当前没有待处理候选',
        '候选会随每日无成交采集自动更新；可切换到登记簿查看已有记录。',
        { icon: 'ri-checkbox-circle-line' }
      );
      return;
    }
    const cards = state.candidates.map((candidate) => {
      const pending = candidate.registry_status === 'pending';
      const candidateStatus = pending ? 'pending' : 'unregistered';
      return `
        <article class="delisted-candidate-card" data-candidate-code="${escapeHtml(candidate.code)}">
          <div class="delisted-candidate-main">
            <div class="delisted-security">
              <span class="delisted-security-code">${escapeHtml(candidate.code || '—')}</span>
              <span class="delisted-security-name">${escapeHtml(candidate.name || candidate.code || '—')}</span>
            </div>
            <div class="delisted-candidate-tags">
              <span class="delisted-market-tag">${escapeHtml(marketLabel(candidate.market))}</span>
              ${statusPill(candidateStatus)}
            </div>
          </div>
          <dl class="delisted-candidate-facts">
            <div><dt>连续无成交</dt><dd>${escapeHtml(formatCount(candidate.consecutive_days))} 个交易日</dd></div>
            <div><dt>起始日</dt><dd>${escapeHtml(formatDate(candidate.no_trade_since))}</dd></div>
            <div><dt>最后交易日</dt><dd>${escapeHtml(formatDate(candidate.last_trade_date))}</dd></div>
            <div><dt>观察截至</dt><dd>${escapeHtml(formatDate(candidate.observed_through))}</dd></div>
          </dl>
          <div class="delisted-candidate-foot">
            <span class="delisted-candidate-note">${pending ? '登记簿已有待核验记录，继续补充依据后确认。' : '请先核对交易所公告与最后交易日，再确认退市。'}</span>
            <div class="delisted-row-actions">
              ${pending
                ? `<button type="button" class="btn outline" data-delisted-action="review-candidate" data-code="${escapeHtml(candidate.code)}">继续核验</button>`
                : `<button type="button" class="btn delisted-primary-action" data-delisted-action="confirm-candidate" data-code="${escapeHtml(candidate.code)}">确认退市</button>`}
              <button type="button" class="btn outline" data-delisted-action="ignore-candidate" data-code="${escapeHtml(candidate.code)}">暂时忽略</button>
            </div>
          </div>
        </article>
      `;
    }).join('');
    content.innerHTML = head + `<div class="delisted-candidate-list">${cards}</div>`;
  }

  function option(value, label, selected) {
    return `<option value="${escapeHtml(value)}" ${String(value) === String(selected || '') ? 'selected' : ''}>${escapeHtml(label)}</option>`;
  }

  function recordsPath() {
    const params = new URLSearchParams();
    if (state.filters.q) params.set('q', state.filters.q);
    if (state.filters.status) params.set('status', state.filters.status);
    if (state.filters.market) params.set('market', state.filters.market);
    if (state.filters.reason) params.set('reason', state.filters.reason);
    params.set('sort', state.filters.sort || '-updated_at');
    params.set('page', String(state.page || 1));
    params.set('page_size', String(state.filters.pageSize || 50));
    return `/api/stocks/delisted?${params.toString()}`;
  }

  function captureContentFocus() {
    const content = element('delistedRegistryContent');
    const active = document.activeElement;
    if (!content || !active || !content.contains(active)) return null;
    const focusKey = active.dataset?.delistedFocus || '';
    if (!focusKey) return null;
    return {
      focusKey,
      selectionStart: typeof active.selectionStart === 'number' ? active.selectionStart : null,
      selectionEnd: typeof active.selectionEnd === 'number' ? active.selectionEnd : null
    };
  }

  function restoreContentFocus(focusState) {
    if (!focusState) return;
    const content = element('delistedRegistryContent');
    if (!content) return;
    const target = Array.from(content.querySelectorAll('[data-delisted-focus]'))
      .find((node) => node.dataset.delistedFocus === focusState.focusKey);
    if (!target) return;
    target.focus({ preventScroll: true });
    if (focusState.selectionStart !== null && typeof target.setSelectionRange === 'function') {
      try {
        target.setSelectionRange(focusState.selectionStart, focusState.selectionEnd);
      } catch (error) {
        // 部分 input type 不支持选区，不影响焦点恢复。
      }
    }
  }

  function renderRecordToolbar() {
    return `
      <div class="delisted-record-toolbar" aria-label="登记簿筛选">
        <label class="delisted-filter-field delisted-search-field">
          <span>搜索</span>
          <span class="delisted-search-control">
            <i class="ri-search-line" aria-hidden="true"></i>
            <input class="input" type="search" name="q" value="${escapeHtml(state.filters.q)}" placeholder="代码或名称" autocomplete="off" data-delisted-filter="q" data-delisted-focus="q" />
          </span>
        </label>
        <label class="delisted-filter-field">
          <span>状态</span>
          <select class="input" data-delisted-filter="status" data-delisted-focus="status">
            ${option('', '全部状态', state.filters.status)}
            ${option('pending', '待核验', state.filters.status)}
            ${option('confirmed', '已确认', state.filters.status)}
            ${option('revoked', '已撤销', state.filters.status)}
          </select>
        </label>
        <label class="delisted-filter-field">
          <span>市场</span>
          <select class="input" data-delisted-filter="market" data-delisted-focus="market">
            ${option('', '全部市场', state.filters.market)}
            ${option('sh', '沪市', state.filters.market)}
            ${option('sz', '深市', state.filters.market)}
            ${option('bj', '北交所', state.filters.market)}
          </select>
        </label>
        <label class="delisted-filter-field">
          <span>原因</span>
          <select class="input" data-delisted-filter="reason" data-delisted-focus="reason">
            ${option('', '全部原因', state.filters.reason)}
            ${option('par_value', '面值退市', state.filters.reason)}
            ${option('merger', '吸收合并', state.filters.reason)}
            ${option('voluntary', '主动退市', state.filters.reason)}
            ${option('other', '其他', state.filters.reason)}
          </select>
        </label>
        <label class="delisted-filter-field">
          <span>排序</span>
          <select class="input" data-delisted-filter="sort" data-delisted-focus="sort">
            ${option('-updated_at', '最近更新', state.filters.sort)}
            ${option('updated_at', '最早更新', state.filters.sort)}
          </select>
        </label>
        <button type="button" class="delisted-toolbar-refresh" data-delisted-action="refresh-records" aria-label="刷新登记簿" title="刷新登记簿">
          <i class="ri-refresh-line" aria-hidden="true"></i>
        </button>
      </div>
    `;
  }

  function renderRecordRows() {
    return state.items.map((item) => `
      <tr class="delisted-record-row ${state.selectedCode === item.code ? 'is-selected' : ''}" data-record-code="${escapeHtml(item.code)}" tabindex="0" aria-label="查看 ${escapeHtml(item.code)} ${escapeHtml(item.name)} 的登记详情">
        <td data-label="证券">
          <span class="delisted-security-code">${escapeHtml(item.code)}</span>
          <span class="delisted-security-name">${escapeHtml(item.name)}</span>
        </td>
        <td data-label="状态">${statusPill(item.status)}</td>
        <td data-label="最后交易日">${escapeHtml(formatDate(item.last_trade_date))}</td>
        <td data-label="退市日期">${escapeHtml(formatDate(item.delist_date))}</td>
        <td data-label="退市原因">${escapeHtml(reasonLabel(item.reason))}</td>
        <td data-label="最近更新">
          <span>${escapeHtml(formatDateTime(item.updated_at))}</span>
          <small>${escapeHtml(item.updated_by || item.created_by || '—')}</small>
        </td>
        <td data-label="操作">
          <button type="button" class="delisted-row-open" data-delisted-action="open-record" data-code="${escapeHtml(item.code)}">查看</button>
        </td>
      </tr>
    `).join('');
  }

  function inspectorPlaceholder() {
    return `
      <div class="delisted-inspector-placeholder">
        <span class="delisted-inspector-glyph" aria-hidden="true"><i class="ri-file-list-3-line"></i></span>
        <strong>选择一条登记记录</strong>
        <p>右侧会显示公告依据、最近操作与完整审计时间线。</p>
      </div>
    `;
  }

  function renderInspector() {
    if (!state.selectedCode || !state.selectedRecord) return inspectorPlaceholder();
    const record = state.selectedRecord;
    const canEdit = record.status === 'pending' || record.status === 'revoked';
    const actionButtons = [];
    if (record.status === 'pending') {
      actionButtons.push('<button type="button" class="btn outline" data-delisted-action="edit-record" data-code="' + escapeHtml(record.code) + '">编辑</button>');
      actionButtons.push('<button type="button" class="btn delisted-primary-action" data-delisted-action="confirm-record" data-code="' + escapeHtml(record.code) + '">确认退市</button>');
    }
    if (record.status === 'confirmed' || record.status === 'pending') {
      actionButtons.push('<button type="button" class="btn outline danger" data-delisted-action="revoke-record" data-code="' + escapeHtml(record.code) + '">撤销登记</button>');
    }
    if (record.status === 'revoked' && canEdit) {
      actionButtons.push('<button type="button" class="btn delisted-primary-action" data-delisted-action="reregister-record" data-code="' + escapeHtml(record.code) + '">重新登记</button>');
    }
    return `
      <button type="button" class="delisted-inspector-backdrop" data-delisted-action="close-inspector" aria-label="关闭登记详情"></button>
      <aside class="delisted-inspector" aria-labelledby="delistedInspectorTitle">
        <div class="delisted-inspector-head">
          <div>
            <span class="delisted-inspector-kicker">登记详情</span>
            <div class="delisted-security">
              <span class="delisted-security-code">${escapeHtml(record.code)}</span>
              <h4 id="delistedInspectorTitle">${escapeHtml(record.name)}</h4>
            </div>
            <div class="delisted-inspector-subline">${statusPill(record.status)}<span>${escapeHtml(marketLabel(record.market))}</span><span>${escapeHtml(sourceLabel(record.source))}</span></div>
          </div>
          <button type="button" class="delisted-icon-btn" data-delisted-action="close-inspector" aria-label="关闭登记详情" title="关闭详情">
            <i class="ri-close-line" aria-hidden="true"></i>
          </button>
        </div>
        <div class="delisted-inspector-actions">${actionButtons.join('')}</div>
        <dl class="delisted-detail-grid">
          <div><dt>最后交易日</dt><dd>${escapeHtml(formatDate(record.last_trade_date))}</dd></div>
          <div><dt>退市日期</dt><dd>${escapeHtml(formatDate(record.delist_date))}</dd></div>
          <div><dt>退市原因</dt><dd>${escapeHtml(reasonLabel(record.reason))}</dd></div>
          <div><dt>最近更新</dt><dd>${escapeHtml(formatDateTime(record.updated_at))}</dd></div>
          <div><dt>创建人</dt><dd>${escapeHtml(record.created_by || '—')}</dd></div>
          <div><dt>更新人</dt><dd>${escapeHtml(record.updated_by || '—')}</dd></div>
        </dl>
        <section class="delisted-inspector-section">
          <h5>核验说明</h5>
          <p class="delisted-note">${escapeHtml(record.note || '未填写说明')}</p>
        </section>
        <section class="delisted-inspector-section">
          <h5>公告依据</h5>
          ${evidenceLink(record.evidence_url)}
        </section>
        <section class="delisted-inspector-section delisted-timeline-section">
          <div class="delisted-section-title-row">
            <h5>审计时间线</h5>
            <button type="button" class="delisted-text-btn" data-delisted-action="reload-events">刷新</button>
          </div>
          ${renderTimeline()}
        </section>
      </aside>
    `;
  }

  function renderTimeline() {
    if (state.eventsLoading) {
      return `
        <div class="delisted-timeline-loading" aria-label="正在加载审计时间线">
          <span class="delisted-skeleton delisted-skeleton-copy"></span>
          <span class="delisted-skeleton delisted-skeleton-copy short"></span>
          <span class="delisted-skeleton delisted-skeleton-copy"></span>
        </div>
      `;
    }
    if (state.eventsError) {
      return `
        <div class="delisted-timeline-error">
          <span>${escapeHtml(state.eventsError)}</span>
          <button type="button" class="delisted-text-btn" data-delisted-action="reload-events">重试</button>
        </div>
      `;
    }
    if (!state.events.length) return '<p class="delisted-muted">暂无审计事件。</p>';
    return `
      <ol class="delisted-timeline">
        ${state.events.map((event) => {
          const changedFields = event.changed_fields && typeof event.changed_fields === 'object'
            ? Object.keys(event.changed_fields)
              .filter((key) => FIELD_LABELS[key])
              .map((key) => FIELD_LABELS[key])
            : [];
          return `
            <li class="delisted-timeline-item">
              <span class="delisted-timeline-dot" aria-hidden="true"></span>
              <div class="delisted-timeline-card">
                <div class="delisted-timeline-head">
                  <strong>${escapeHtml(ACTION_LABELS[event.action] || event.action || '变更')}</strong>
                  <time datetime="${escapeHtml(event.created_at || '')}">${escapeHtml(formatDateTime(event.created_at))}</time>
                </div>
                <div class="delisted-timeline-meta">
                  <span>${escapeHtml(event.operator || '未知操作人')}</span>
                  ${event.from_status || event.to_status
                    ? `<span>${escapeHtml(statusMeta(event.from_status).label)} → ${escapeHtml(statusMeta(event.to_status).label)}</span>`
                    : ''}
                </div>
                ${event.note ? `<p>${escapeHtml(event.note)}</p>` : ''}
                ${changedFields.length ? `<span class="delisted-changed-fields">变更：${escapeHtml(changedFields.join('、'))}</span>` : ''}
                ${event.evidence_url ? `<div class="delisted-timeline-evidence">${evidenceLink(event.evidence_url, '当时的公告依据')}</div>` : ''}
              </div>
            </li>
          `;
        }).join('')}
      </ol>
    `;
  }

  function renderInspectorHost() {
    const host = element('delistedInspectorHost');
    if (!host) return;
    host.innerHTML = renderInspector();
  }

  function renderRecords() {
    const content = element('delistedRegistryContent');
    if (!content) return;
    const focusState = captureContentFocus();
    if (!state.loadedRecords && !state.items.length) {
      content.innerHTML = emptyState(
        '登记簿加载失败',
        state.error || '请检查后端服务后重试。',
        { error: true, icon: 'ri-error-warning-line', action: 'retry', actionLabel: '重新加载' }
      );
      return;
    }
    const totalPages = Math.max(1, Math.ceil(state.total / state.filters.pageSize));
    if (state.page > totalPages) state.page = totalPages;
    const start = state.total ? (state.page - 1) * state.filters.pageSize + 1 : 0;
    const end = state.total ? Math.min(state.page * state.filters.pageSize, state.total) : 0;
    const table = state.items.length
      ? `
        <div class="delisted-table-wrap">
          <table class="delisted-table">
            <thead>
              <tr><th>证券</th><th>状态</th><th>最后交易日</th><th>退市日期</th><th>退市原因</th><th>最近更新</th><th>操作</th></tr>
            </thead>
            <tbody>${renderRecordRows()}</tbody>
          </table>
        </div>
      `
      : emptyState(
        '没有匹配的登记记录',
        '调整筛选条件，或新建一条人工登记。',
        { icon: 'ri-file-search-line' }
      );
    content.innerHTML = `
      <div class="delisted-records-layout ${state.selectedCode ? 'has-selection' : ''}">
        <section class="delisted-ledger" aria-label="退市登记列表">
          ${renderRecordToolbar()}
          ${table}
          <div class="delisted-pager">
            <span>${state.total ? `第 ${escapeHtml(formatCount(start))}-${escapeHtml(formatCount(end))} 条，共 ${escapeHtml(formatCount(state.total))} 条` : '共 0 条'}</span>
            <div class="delisted-pager-actions">
              <label class="delisted-page-size">每页
                <select class="input" data-delisted-page-size data-delisted-focus="page-size">
                  ${option('20', '20', state.filters.pageSize)}
                  ${option('50', '50', state.filters.pageSize)}
                  ${option('100', '100', state.filters.pageSize)}
                </select>
              </label>
              <button type="button" class="btn outline" data-delisted-action="page-prev" ${state.page <= 1 ? 'disabled' : ''}>上一页</button>
              <span class="delisted-page-info">第 ${escapeHtml(String(state.page))} / ${escapeHtml(String(totalPages))} 页</span>
              <button type="button" class="btn outline" data-delisted-action="page-next" ${state.page >= totalPages ? 'disabled' : ''}>下一页</button>
            </div>
          </div>
        </section>
        <div id="delistedInspectorHost" class="delisted-inspector-host">${renderInspector()}</div>
      </div>
    `;
    restoreContentFocus(focusState);
  }

  function renderActiveTab() {
    updateTabUi();
    if (state.activeTab === 'candidates') renderCandidates();
    else renderRecords();
  }

  function renderAll() {
    renderSummary();
    renderError();
    renderActiveTab();
  }

  async function loadAll(options = {}) {
    const requestId = ++state.requestSeq;
    const firstLoad = !state.loadedRecords && !state.loadedCandidates;
    state.loading = true;
    state.error = '';
    setBusy(true);
    if (firstLoad) renderSkeleton();

    const [summaryResult, candidatesResult, recordsResult] = await Promise.allSettled([
      api('/api/stocks/delisted/summary'),
      api('/api/stocks/delisted/candidates'),
      api(recordsPath())
    ]);
    if (requestId !== state.requestSeq) return;

    const failures = [];
    if (summaryResult.status === 'fulfilled') {
      state.summary = summaryResult.value;
      state.loadedSummary = true;
      updateBadge(state.summary.counts);
    } else {
      failures.push(`摘要：${summaryResult.reason?.message || '加载失败'}`);
    }

    if (candidatesResult.status === 'fulfilled') {
      state.candidates = Array.isArray(candidatesResult.value.items) ? candidatesResult.value.items : [];
      state.loadedCandidates = true;
    } else {
      failures.push(`候选：${candidatesResult.reason?.message || '加载失败'}`);
    }

    if (recordsResult.status === 'fulfilled') {
      const data = recordsResult.value;
      state.items = Array.isArray(data.items) ? data.items : [];
      state.total = Number(data.page?.total || 0);
      const requestedPage = Number(data.page?.number || state.page || 1);
      const pageSize = Number(data.page?.size || state.filters.pageSize || 50);
      const totalPages = Math.max(1, Math.ceil(state.total / pageSize));
      if (!options.clampRetry && requestedPage > totalPages) {
        state.page = totalPages;
        state.loading = false;
        setBusy(false);
        return loadAll({ clampRetry: true });
      }
      state.page = requestedPage;
      state.filters.pageSize = Number(data.page?.size || state.filters.pageSize || 50);
      if (data.counts) {
        state.summary = { ...(state.summary || {}), counts: data.counts };
        state.loadedSummary = true;
        updateBadge(data.counts);
      }
      state.loadedRecords = true;
      if (state.selectedCode) {
        state.selectedRecord = state.items.find((item) => item.code === state.selectedCode) || state.selectedRecord;
      }
    } else {
      failures.push(`登记簿：${recordsResult.reason?.message || '加载失败'}`);
    }

    state.loading = false;
    setBusy(false);
    state.error = failures.length ? `部分数据加载失败。${failures.join('；')}` : '';
    renderAll();
  }

  async function refreshBadge() {
    const requestId = ++state.badgeSeq;
    try {
      const data = await api('/api/stocks/delisted/summary');
      if (requestId !== state.badgeSeq) return;
      state.summary = { ...(state.summary || {}), ...data };
      state.loadedSummary = true;
      updateBadge(data.counts);
      if (state.open) {
        renderSummary();
        updateTabUi();
      }
    } catch (error) {
      // 徽标是辅助信息；请求失败时保留上一次计数，不打断健康看板。
      console.warn('退市候选徽标刷新失败:', error);
    }
  }

  async function fetchRecordByCode(code) {
    const data = await api(`/api/stocks/delisted?q=${encodeURIComponent(code)}&page_size=20`);
    const item = (data.items || []).find((record) => record.code === code);
    if (!item) throw new DelistedApiError('登记记录不存在或已不可见。', { status: 404, code: 'not_found' });
    if (data.counts) {
      state.summary = { ...(state.summary || {}), counts: data.counts };
      updateBadge(data.counts);
    }
    return item;
  }

  async function loadEvents() {
    const code = state.selectedCode;
    if (!code) return;
    const requestId = ++state.eventsSeq;
    state.eventsLoading = true;
    state.eventsError = '';
    renderInspectorHost();
    try {
      const data = await api(`/api/stocks/delisted/${encodeURIComponent(code)}/events`);
      if (requestId !== state.eventsSeq || code !== state.selectedCode) return;
      state.events = Array.isArray(data.items) ? data.items : [];
    } catch (error) {
      if (requestId !== state.eventsSeq || code !== state.selectedCode) return;
      state.events = [];
      state.eventsError = error.message || '审计时间线加载失败';
    } finally {
      if (requestId === state.eventsSeq && code === state.selectedCode) {
        state.eventsLoading = false;
        renderInspectorHost();
      }
    }
  }

  async function selectRecord(code, options = {}) {
    if (!code) return;
    const selectionId = ++state.eventsSeq;
    state.selectedCode = code;
    state.selectedRecord = options.record || state.items.find((item) => item.code === code) || null;
    state.events = [];
    state.eventsLoading = true;
    state.eventsError = '';
    lastFocusedRecordCode = code;
    renderRecords();
    if (!state.selectedRecord || options.forceFetch) {
      try {
        state.selectedRecord = await fetchRecordByCode(code);
      } catch (error) {
        if (selectionId !== state.eventsSeq) return;
        state.eventsLoading = false;
        state.eventsError = error.message || '登记详情加载失败';
        renderInspectorHost();
        toast(state.eventsError, 'error');
        return;
      }
    }
    if (selectionId !== state.eventsSeq || state.selectedCode !== code) return;
    renderInspectorHost();
    loadEvents();
    if (options.focus !== false) {
      requestAnimationFrame(() => {
        root()?.querySelector('.delisted-inspector .delisted-icon-btn')?.focus({ preventScroll: true });
      });
    }
  }

  function closeInspector() {
    state.selectedCode = '';
    state.selectedRecord = null;
    state.events = [];
    state.eventsError = '';
    state.eventsLoading = false;
    state.eventsSeq += 1;
    renderRecords();
    if (lastFocusedRecordCode) {
      requestAnimationFrame(() => {
        const row = root()?.querySelector(`[data-record-code="${CSS.escape(lastFocusedRecordCode)}"]`);
        row?.focus({ preventScroll: true });
      });
    }
  }

  function healthContext() {
    return {
      scrollY: window.scrollY || window.pageYOffset || 0,
      statusFilter: element('heatmapStatusFilter')?.value || '',
      period: element('heatmapPeriod')?.value || '10'
    };
  }

  function openRegistry() {
    if (state.open) return;
    state.open = true;
    document.body.classList.add('delisted-registry-mode');
    state.healthContext = healthContext();
    if (typeof window.activateStockAnalysisView === 'function') {
      window.activateStockAnalysisView('delisted');
    } else {
      const health = element('stockAnalysisPanelHealth');
      const registry = root();
      if (health) health.hidden = true;
      if (registry) {
        registry.hidden = false;
        registry.classList.add('active');
      }
    }
    updateTabUi();
    if (!state.loadedRecords && !state.loadedCandidates) renderSkeleton();
    else renderAll();
    loadAll();
    requestAnimationFrame(() => element('delistedRegistryBack')?.focus({ preventScroll: true }));
  }

  function closeRegistry(options = {}) {
    if (!state.open) return;
    const context = state.healthContext;
    state.open = false;
    document.body.classList.remove('delisted-registry-mode');
    closeAllLayers();
    if (!options.fromNavigation) {
      if (context) {
        const status = element('heatmapStatusFilter');
        const period = element('heatmapPeriod');
        if (status) status.value = context.statusFilter;
        if (period) period.value = context.period;
      }
      if (typeof window.activateStockAnalysisView === 'function') {
        window.activateStockAnalysisView('health');
      } else {
        const health = element('stockAnalysisPanelHealth');
        const registry = root();
        if (registry) {
          registry.hidden = true;
          registry.classList.remove('active');
        }
        if (health) {
          health.hidden = false;
          health.classList.add('active');
        }
      }
      if (context) {
        requestAnimationFrame(() => window.scrollTo({ top: context.scrollY, behavior: 'auto' }));
      }
    }
    state.healthContext = null;
  }

  function openLayer(layer, options = {}) {
    const trigger = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    const entry = {
      layer,
      trigger,
      busy: false,
      onClose: typeof options.onClose === 'function' ? options.onClose : null
    };
    layers.push(entry);
    document.body.appendChild(layer);
    document.body.classList.add('delisted-layer-open');
    requestAnimationFrame(() => {
      const target = layer.querySelector('[autofocus], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), button:not([disabled])');
      target?.focus({ preventScroll: true });
    });
    return entry;
  }

  function closeLayer(layer) {
    const index = layers.findIndex((entry) => entry.layer === layer);
    if (index < 0) return;
    const [entry] = layers.splice(index, 1);
    entry.layer.remove();
    if (!layers.length) document.body.classList.remove('delisted-layer-open');
    try {
      entry.onClose?.();
    } catch (error) {
      console.warn('关闭退市登记弹层时出错:', error);
    }
    if (entry.trigger?.isConnected && layers.length === 0) {
      requestAnimationFrame(() => entry.trigger.focus({ preventScroll: true }));
    }
  }

  function closeAllLayers() {
    while (layers.length) {
      const entry = layers[layers.length - 1];
      closeLayer(entry.layer);
    }
  }

  function trapTopLayer(event) {
    if (event.key === 'Escape' && !layers.length && state.selectedCode) {
      event.preventDefault();
      closeInspector();
      return;
    }
    if (!layers.length) return;
    const top = layers[layers.length - 1];
    if (event.key === 'Escape') {
      if (!top.busy) {
        event.preventDefault();
        closeLayer(top.layer);
      }
      return;
    }
    if (event.key !== 'Tab') return;
    const focusable = Array.from(top.layer.querySelectorAll(
      'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'
    )).filter((node) => node.offsetParent !== null || node === document.activeElement);
    if (!focusable.length) return;
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus();
    }
  }

  function layerShell(className, title, body, footer, options = {}) {
    const layer = document.createElement('div');
    layer.className = `delisted-dialog-overlay ${className}`;
    layer.innerHTML = `
      <section class="delisted-dialog" role="${options.role || 'dialog'}" aria-modal="true" aria-labelledby="${escapeHtml(options.titleId || 'delistedDialogTitle')}">
        <header class="delisted-dialog-head">
          <div>
            <span class="delisted-dialog-kicker">${escapeHtml(options.kicker || '退市登记')}</span>
            <h3 id="${escapeHtml(options.titleId || 'delistedDialogTitle')}">${escapeHtml(title)}</h3>
          </div>
          <button type="button" class="delisted-icon-btn" data-layer-close aria-label="关闭" title="关闭"><i class="ri-close-line" aria-hidden="true"></i></button>
        </header>
        ${body}
        ${footer || ''}
      </section>
    `;
    layer.addEventListener('click', (event) => {
      if (event.target === layer) closeLayer(layer);
    });
    layer.querySelector('[data-layer-close]')?.addEventListener('click', () => closeLayer(layer));
    return layer;
  }

  function formFieldError(field) {
    return `<span class="delisted-field-error" data-error-for="${escapeHtml(field)}" aria-live="polite"></span>`;
  }

  function setFieldError(form, field, message) {
    if (!form || !field) return;
    const input = form.elements.namedItem(field);
    const errorEl = form.querySelector(`[data-error-for="${CSS.escape(field)}"]`);
    if (errorEl) errorEl.textContent = message || '';
    if (input && typeof input.setAttribute === 'function') {
      input.setAttribute('aria-invalid', message ? 'true' : 'false');
      if (message) {
        input.setAttribute('aria-describedby', `delisted-error-${field}`);
        if (errorEl) errorEl.id = `delisted-error-${field}`;
      }
    }
  }

  function clearFormError(form) {
    if (!form) return;
    const banner = form.querySelector('.delisted-form-error');
    if (banner) {
      banner.hidden = true;
      banner.innerHTML = '';
    }
    form.querySelectorAll('[data-error-for]').forEach((node) => { node.textContent = ''; });
    form.querySelectorAll('[aria-invalid="true"]').forEach((node) => node.setAttribute('aria-invalid', 'false'));
  }

  function setFormError(form, message, options = {}) {
    if (!form) return;
    const banner = form.querySelector('.delisted-form-error');
    if (!banner) return;
    banner.hidden = false;
    banner.innerHTML = `<i class="ri-error-warning-line" aria-hidden="true"></i><span>${escapeHtml(message || '操作失败，请重试。')}</span>`;
    if (options.action && options.actionLabel) {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'delisted-inline-btn';
      button.textContent = options.actionLabel;
      button.addEventListener('click', () => {
        Promise.resolve(options.action()).catch((error) => toast(error.message || '刷新失败', 'error'));
      });
      banner.appendChild(button);
    }
  }

  function setFormBusy(form, busy) {
    if (!form) return;
    form.setAttribute('aria-busy', String(!!busy));
    const submit = form.querySelector('[type="submit"]');
    if (submit) {
      submit.disabled = !!busy;
      submit.classList.toggle('is-loading', !!busy);
    }
  }

  function formInput(name, label, value, options = {}) {
    const type = options.type || 'text';
    const required = options.required ? 'required' : '';
    const readonly = options.readonly ? 'readonly' : '';
    const autofocus = options.autofocus ? 'autofocus' : '';
    const placeholder = options.placeholder ? `placeholder="${escapeHtml(options.placeholder)}"` : '';
    const min = options.min ? `min="${escapeHtml(options.min)}"` : '';
    const max = options.max ? `max="${escapeHtml(options.max)}"` : '';
    const pattern = options.pattern ? `pattern="${escapeHtml(options.pattern)}"` : '';
    const inputmode = options.inputmode ? `inputmode="${escapeHtml(options.inputmode)}"` : '';
    return `
      <label class="delisted-form-field ${options.wide ? 'is-wide' : ''}">
        <span>${escapeHtml(label)}${options.required ? '<b aria-hidden="true">*</b>' : ''}</span>
        <input class="input" type="${escapeHtml(type)}" name="${escapeHtml(name)}" value="${escapeHtml(value ?? '')}" ${required} ${readonly} ${autofocus} ${placeholder} ${min} ${max} ${pattern} ${inputmode} data-delisted-field="${escapeHtml(name)}" />
        ${formFieldError(name)}
      </label>
    `;
  }

  function formSelect(name, label, value, options, settings = {}) {
    return `
      <label class="delisted-form-field ${settings.wide ? 'is-wide' : ''}">
        <span>${escapeHtml(label)}${settings.required ? '<b aria-hidden="true">*</b>' : ''}</span>
        <select class="input" name="${escapeHtml(name)}" ${settings.required ? 'required' : ''} data-delisted-field="${escapeHtml(name)}">
          ${options.map(([optionValue, optionLabel]) => option(optionValue, optionLabel, value)).join('')}
        </select>
        ${formFieldError(name)}
      </label>
    `;
  }

  function formTextarea(name, label, value, settings = {}) {
    return `
      <label class="delisted-form-field is-wide">
        <span>${escapeHtml(label)}${settings.required ? '<b aria-hidden="true">*</b>' : ''}</span>
        <textarea class="input" name="${escapeHtml(name)}" rows="${escapeHtml(String(settings.rows || 4))}" ${settings.required ? 'required' : ''} placeholder="${escapeHtml(settings.placeholder || '')}" data-delisted-field="${escapeHtml(name)}">${escapeHtml(value ?? '')}</textarea>
        ${formFieldError(name)}
      </label>
    `;
  }

  function formReadonly(name, label, displayValue, value, settings = {}) {
    return `
      <div class="delisted-form-field delisted-form-readonly ${settings.wide ? 'is-wide' : ''}">
        <span>${escapeHtml(label)}</span>
        <input type="hidden" name="${escapeHtml(name)}" value="${escapeHtml(value ?? '')}" />
        <span class="delisted-readonly-value">${escapeHtml(displayValue || '—')}</span>
        ${formFieldError(name)}
      </div>
    `;
  }

  function formFooter(submitLabel, cancelLabel = '取消') {
    return `
      <footer class="delisted-dialog-actions">
        <button type="button" class="btn outline" data-layer-cancel>${escapeHtml(cancelLabel)}</button>
        <button type="submit" class="btn delisted-primary-action">${escapeHtml(submitLabel)}</button>
      </footer>
    `;
  }

  function recordFormContext(record) {
    return record?.status === 'revoked' ? 'reregister' : 'edit';
  }

  function openRecordForm(options = {}) {
    const mode = options.mode || 'create';
    const record = options.record || null;
    const candidate = options.candidate || null;
    const source = record || candidate || {};
    const isConfirmCandidate = mode === 'confirm-candidate';
    const isConfirmRecord = mode === 'confirm-record';
    const isCreate = mode === 'create';
    const isReregister = mode === 'reregister';
    const readonlyIdentity = !isCreate;
    const readonlyIdentityDetails = isConfirmCandidate || isConfirmRecord;
    const title = isCreate
      ? '新建退市登记'
      : isConfirmCandidate
        ? '核对候选并确认退市'
        : isConfirmRecord
          ? '核对并确认退市'
          : isReregister
            ? '重新登记'
            : '编辑待核验登记';
    const submitLabel = isConfirmCandidate || isConfirmRecord ? '继续确认' : isReregister ? '重新提交核验' : isCreate ? '保存待核验登记' : '保存修改';
    const kicker = isConfirmCandidate ? '候选核验' : isConfirmRecord ? '最终核验' : '登记表单';
    const intro = isConfirmCandidate
      ? '系统检测到连续 5 个完整交易日无成交。请核对交易所公告与最后交易日；下一步还会再次确认。'
      : isConfirmRecord
        ? '确认后会立即移出健康看板的可交易统计。请逐项核对日期、原因和公告链接。'
        : isReregister
          ? '重新登记会保留原审计链路，并把记录状态改为待核验。'
          : '登记先进入待核验状态，确认退市后才从健康看板的可交易统计中移出。';
    const body = `
      <form class="delisted-dialog-form" novalidate>
        <div class="delisted-dialog-body">
          <div class="delisted-form-intro">
            <i class="ri-shield-check-line" aria-hidden="true"></i>
            <span>${escapeHtml(intro)}</span>
          </div>
          <div class="delisted-form-error" role="alert" hidden></div>
          <div class="delisted-form-grid">
            ${formInput('code', '证券代码', source.code || '', { required: true, readonly: readonlyIdentity, placeholder: '6 位数字', pattern: '[0-9]{6}', inputmode: 'numeric', autofocus: isCreate })}
            ${readonlyIdentityDetails
              ? formReadonly('name', '证券名称', source.name || '—', source.name || '')
              : formInput('name', '证券名称', source.name || '', { required: true, placeholder: '交易所证券简称', autofocus: !isCreate })}
            ${readonlyIdentityDetails
              ? formReadonly('market', '市场', marketLabel(source.market || inferMarket(source.code)), source.market || inferMarket(source.code))
              : formSelect('market', '市场', source.market || inferMarket(source.code), [
                ['sh', '沪市'], ['sz', '深市'], ['bj', '北交所']
              ], { required: true })}
            ${formInput('last_trade_date', '最后交易日', source.last_trade_date || '', { required: true, type: 'date', autofocus: readonlyIdentityDetails })}
            ${formInput('delist_date', '退市日期', source.delist_date || '', { type: 'date' })}
            ${formSelect('reason', '退市原因', source.reason || '', [
              ['', '请选择退市原因'],
              ['par_value', '面值退市'],
              ['merger', '吸收合并'],
              ['voluntary', '主动退市'],
              ['other', '其他']
            ], { required: true })}
            ${formInput('evidence_url', '公告依据', source.evidence_url || '', { required: true, type: 'url', wide: true, placeholder: 'https://…（交易所或公司公告）' })}
            ${formTextarea('note', '核验说明', source.note || (isConfirmCandidate ? '连续 5 个完整交易日无成交，需核对退市公告。' : ''), { required: true, rows: 4, placeholder: '写明核验结论、公告日期和关键依据' })}
            ${formInput('operator', '操作人', operatorValue(), { required: true, placeholder: '姓名或账号' })}
          </div>
          <input type="hidden" name="expected_updated_at" value="${escapeHtml(record?.updated_at || '')}" />
          <input type="hidden" name="candidate_token" value="${escapeHtml(candidate?.candidate_token || '')}" />
        </div>
        ${formFooter(submitLabel)}
      </form>
    `;
    const layer = layerShell('delisted-form-layer', title, body, '', {
      titleId: 'delistedRecordFormTitle',
      kicker
    });
    const form = layer.querySelector('form');
    form.dataset.mode = mode;
    form._delistedContext = { mode, record, candidate };
    const cancel = layer.querySelector('[data-layer-cancel]');
    cancel?.addEventListener('click', () => closeLayer(layer));
    form.addEventListener('input', (event) => {
      const field = event.target.dataset?.delistedField;
      if (field) setFieldError(form, field, '');
      if (isCreate && event.target.name === 'code' && event.target.value.length === 6) {
        const market = form.elements.namedItem('market');
        const inferred = inferMarket(event.target.value);
        if (market && inferred && !market.dataset.userChanged) market.value = inferred;
      }
    });
    form.elements.namedItem('market')?.addEventListener('change', (event) => {
      event.target.dataset.userChanged = 'true';
    });
    form.addEventListener('submit', (event) => handleRecordSubmit(event, layer));
    openLayer(layer, { onClose: () => { form._delistedContext = null; } });
    return layer;
  }

  function readRecordForm(form) {
    const data = Object.fromEntries(new FormData(form).entries());
    ['code', 'name', 'market', 'last_trade_date', 'delist_date', 'reason', 'evidence_url', 'note', 'operator'].forEach((key) => {
      data[key] = String(data[key] || '').trim();
    });
    return data;
  }

  function validateRecordData(form, data) {
    clearFormError(form);
    if (!/^\d{6}$/.test(data.code)) return { field: 'code', message: '证券代码必须是 6 位数字。' };
    if (!data.name) return { field: 'name', message: '请填写证券名称。' };
    if (!['sh', 'sz', 'bj'].includes(data.market)) return { field: 'market', message: '请选择市场。' };
    if (!data.last_trade_date) return { field: 'last_trade_date', message: '请选择最后交易日。' };
    if (!data.reason) return { field: 'reason', message: '请选择退市原因。' };
    if (!safeHttpUrl(data.evidence_url)) return { field: 'evidence_url', message: '公告依据必须是有效的 http/https 链接。' };
    if (!data.note) return { field: 'note', message: '请填写核验说明。' };
    if (!data.operator) return { field: 'operator', message: '请填写操作人。' };
    return null;
  }

  async function handleRecordSubmit(event, layer) {
    event.preventDefault();
    const form = event.currentTarget;
    const context = form._delistedContext;
    if (!context) return;
    if (!form.reportValidity()) return;
    const data = readRecordForm(form);
    const validation = validateRecordData(form, data);
    if (validation) {
      setFieldError(form, validation.field, validation.message);
      form.elements.namedItem(validation.field)?.focus();
      return;
    }
    clearFormError(form);
    rememberOperator(data.operator);

    if (context.mode === 'confirm-record' || context.mode === 'confirm-candidate') {
      openFinalConfirmation({
        code: data.code,
        name: data.name,
        sourceLabel: context.mode === 'confirm-candidate' ? '连续无成交候选' : '待核验登记',
        onConfirm: async () => {
          const payload = {
            ...data,
            acknowledged: true
          };
          if (context.mode === 'confirm-record') {
            payload.expected_updated_at = form.elements.namedItem('expected_updated_at')?.value || '';
          } else {
            payload.candidate_token = form.elements.namedItem('candidate_token')?.value || '';
          }
          const result = await api(`/api/stocks/delisted/${encodeURIComponent(data.code)}/confirm`, {
            method: 'POST',
            body: payload
          });
          await afterMutation('退市登记已确认', result.item?.code || data.code, { tab: 'records' });
        },
        onError: (error) => handleFormApiError(form, error, context)
      });
      return;
    }

    setFormBusy(form, true);
    try {
      let result;
      if (context.mode === 'create') {
        result = await api('/api/stocks/delisted', { method: 'POST', body: data });
        await afterMutation('已保存待核验登记', result.item?.code || data.code, { tab: 'records' });
      } else {
        const payload = {
          ...data,
          expected_updated_at: form.elements.namedItem('expected_updated_at')?.value || ''
        };
        result = await api(`/api/stocks/delisted/${encodeURIComponent(data.code)}`, {
          method: 'PATCH',
          body: payload
        });
        const message = context.mode === 'reregister' ? '已重新提交核验' : '登记内容已更新';
        await afterMutation(message, result.item?.code || data.code, { tab: 'records' });
      }
    } catch (error) {
      handleFormApiError(form, error, context);
    } finally {
      if (form.isConnected) setFormBusy(form, false);
    }
  }

  function openFinalConfirmation(options) {
    const body = `
      <div class="delisted-confirm-body">
        <div class="delisted-confirm-security">
          <span class="delisted-security-code">${escapeHtml(options.code)}</span>
          <strong>${escapeHtml(options.name)}</strong>
          <span>${escapeHtml(options.sourceLabel || '退市登记')}</span>
        </div>
        <div class="delisted-confirm-copy">
          <i class="ri-alert-line" aria-hidden="true"></i>
          <p>确认后将立即从健康看板的「可评估可交易」统计中排除，并写入审计时间线。此操作可以撤销，但不会删除历史。</p>
        </div>
      </div>
    `;
    const footer = `
      <footer class="delisted-dialog-actions">
        <button type="button" class="btn outline" data-confirm-cancel>返回核对</button>
        <button type="button" class="btn delisted-danger-action" data-confirm-submit>确认退市</button>
      </footer>
    `;
    const layer = layerShell('delisted-confirm-layer', '确认移出可交易统计？', body, footer, {
      titleId: 'delistedConfirmTitle',
      kicker: '二次确认',
      role: 'alertdialog'
    });
    const entry = openLayer(layer);
    const submit = layer.querySelector('[data-confirm-submit]');
    const cancel = layer.querySelector('[data-confirm-cancel]');
    const closeButton = layer.querySelector('[data-layer-close]');
    cancel?.addEventListener('click', () => closeLayer(layer));
    closeButton?.addEventListener('click', () => closeLayer(layer));
    submit?.addEventListener('click', async () => {
      if (entry.busy) return;
      entry.busy = true;
      submit.disabled = true;
      cancel.disabled = true;
      closeButton.disabled = true;
      submit.classList.add('is-loading');
      try {
        await options.onConfirm();
      } catch (error) {
        if (layer.isConnected) closeLayer(layer);
        if (typeof options.onError === 'function') options.onError(error);
        else toast(error.message || '确认失败，请重试。', 'error');
      } finally {
        if (layer.isConnected) {
          entry.busy = false;
          submit.disabled = false;
          cancel.disabled = false;
          closeButton.disabled = false;
          submit.classList.remove('is-loading');
        }
      }
    });
    return layer;
  }

  function handleFormApiError(form, error, context) {
    if (!(error instanceof DelistedApiError)) {
      setFormError(form, error.message || '操作失败，请重试。');
      return;
    }
    const message = error.message || '操作失败，请重试。';
    const field = error.details?.field;
    if (field) setFieldError(form, field, message);
    const options = {};
    if (error.code === 'stale_record') {
      options.actionLabel = '重新载入最新记录';
      options.action = () => reloadLatestRecord(context?.record?.code || form.elements.namedItem('code')?.value);
    } else if (error.code === 'candidate_stale') {
      options.actionLabel = '刷新候选清单';
      options.action = async () => {
        closeAllLayers();
        setActiveTab('candidates');
        await loadAll();
      };
    } else if (error.code === 'duplicate_code') {
      options.actionLabel = '查找已有记录';
      options.action = async () => {
        const code = form.elements.namedItem('code')?.value || '';
        closeAllLayers();
        state.filters.q = code;
        state.page = 1;
        setActiveTab('records');
        await loadAll();
      };
    }
    setFormError(form, message, options);
  }

  async function reloadLatestRecord(code) {
    if (!code) return;
    closeAllLayers();
    await loadAll();
    let record = state.items.find((item) => item.code === code) || null;
    if (!record) record = await fetchRecordByCode(code);
    state.selectedCode = code;
    state.selectedRecord = record;
    setActiveTab('records', { render: false });
    renderRecords();
    await loadEvents();
    toast('已重新载入最新记录，请核对后继续。');
  }

  function openRevokeForm(record) {
    const body = `
      <form class="delisted-dialog-form" novalidate>
        <div class="delisted-dialog-body">
          <div class="delisted-form-intro is-warning">
            <i class="ri-arrow-go-back-line" aria-hidden="true"></i>
            <span>撤销不会删除记录或历史。该证券会退出已确认退市集合，并重新进入健康统计。</span>
          </div>
          <div class="delisted-security-summary">
            <span class="delisted-security-code">${escapeHtml(record.code)}</span>
            <strong>${escapeHtml(record.name)}</strong>
            ${statusPill(record.status)}
          </div>
          <div class="delisted-form-error" role="alert" hidden></div>
          <div class="delisted-form-grid">
            ${formTextarea('note', '撤销原因', '', { required: true, rows: 4, placeholder: '说明为什么撤销，例如公告核验结论变化、登记对象错误等' })}
            ${formInput('operator', '操作人', operatorValue(), { required: true, placeholder: '姓名或账号' })}
          </div>
          <input type="hidden" name="expected_updated_at" value="${escapeHtml(record.updated_at || '')}" />
        </div>
        ${formFooter('确认撤销', '返回')}
      </form>
    `;
    const layer = layerShell('delisted-form-layer', '撤销退市登记', body, '', {
      titleId: 'delistedRevokeTitle',
      kicker: '撤销登记'
    });
    const form = layer.querySelector('form');
    layer.querySelector('[data-layer-cancel]')?.addEventListener('click', () => closeLayer(layer));
    form.addEventListener('input', (event) => {
      if (event.target.dataset?.delistedField) setFieldError(form, event.target.dataset.delistedField, '');
    });
    form.addEventListener('submit', async (event) => {
      event.preventDefault();
      clearFormError(form);
      if (!form.reportValidity()) return;
      const data = Object.fromEntries(new FormData(form).entries());
      const note = String(data.note || '').trim();
      const operator = String(data.operator || '').trim();
      if (!note) {
        setFieldError(form, 'note', '请填写撤销原因。');
        form.elements.namedItem('note')?.focus();
        return;
      }
      if (!operator) {
        setFieldError(form, 'operator', '请填写操作人。');
        form.elements.namedItem('operator')?.focus();
        return;
      }
      rememberOperator(operator);
      setFormBusy(form, true);
      try {
        const result = await api(`/api/stocks/delisted/${encodeURIComponent(record.code)}/revoke`, {
          method: 'POST',
          body: {
            note,
            operator,
            expected_updated_at: data.expected_updated_at
          }
        });
        await afterMutation('退市登记已撤销', result.item?.code || record.code, { tab: 'records' });
      } catch (error) {
        handleFormApiError(form, error, { mode: 'revoke', record });
      } finally {
        if (form.isConnected) setFormBusy(form, false);
      }
    });
    openLayer(layer);
    return layer;
  }

  function openIgnoreForm(candidate) {
    const body = `
      <form class="delisted-dialog-form" novalidate>
        <div class="delisted-dialog-body">
          <div class="delisted-form-intro">
            <i class="ri-eye-off-line" aria-hidden="true"></i>
            <span>忽略只影响候选提醒，不会创建或修改退市登记；到期后若仍连续无成交，候选会再次出现。</span>
          </div>
          <div class="delisted-security-summary">
            <span class="delisted-security-code">${escapeHtml(candidate.code)}</span>
            <strong>${escapeHtml(candidate.name || candidate.code)}</strong>
            <span class="delisted-market-tag">${escapeHtml(marketLabel(candidate.market))}</span>
          </div>
          <div class="delisted-form-error" role="alert" hidden></div>
          <div class="delisted-form-grid">
            ${formSelect('days', '忽略时长', '30', [['7', '7 天'], ['30', '30 天'], ['90', '90 天']], { required: true })}
            ${formInput('operator', '操作人', operatorValue(), { required: true, placeholder: '姓名或账号' })}
            ${formTextarea('note', '忽略原因', '', { required: true, rows: 4, placeholder: '例如：已核对停牌公告，等待复牌' })}
          </div>
        </div>
        ${formFooter('确认忽略', '取消')}
      </form>
    `;
    const layer = layerShell('delisted-form-layer', '暂时忽略候选', body, '', {
      titleId: 'delistedIgnoreTitle',
      kicker: '候选提醒'
    });
    const form = layer.querySelector('form');
    layer.querySelector('[data-layer-cancel]')?.addEventListener('click', () => closeLayer(layer));
    form.addEventListener('input', (event) => {
      if (event.target.dataset?.delistedField) setFieldError(form, event.target.dataset.delistedField, '');
    });
    form.addEventListener('submit', async (event) => {
      event.preventDefault();
      clearFormError(form);
      if (!form.reportValidity()) return;
      const data = Object.fromEntries(new FormData(form).entries());
      const note = String(data.note || '').trim();
      const operator = String(data.operator || '').trim();
      if (!note) {
        setFieldError(form, 'note', '请填写忽略原因。');
        form.elements.namedItem('note')?.focus();
        return;
      }
      if (!operator) {
        setFieldError(form, 'operator', '请填写操作人。');
        form.elements.namedItem('operator')?.focus();
        return;
      }
      rememberOperator(operator);
      setFormBusy(form, true);
      try {
        await api(`/api/stocks/delisted/candidates/${encodeURIComponent(candidate.code)}/ignore`, {
          method: 'POST',
          body: { days: Number(data.days), note, operator }
        });
        await afterMutation(`候选已忽略 ${data.days} 天`, '', { tab: 'candidates' });
      } catch (error) {
        handleFormApiError(form, error, { mode: 'ignore', candidate });
      } finally {
        if (form.isConnected) setFormBusy(form, false);
      }
    });
    openLayer(layer);
    return layer;
  }

  async function afterMutation(message, code, options = {}) {
    if (options.tab) state.activeTab = options.tab;
    toast(message);
    closeAllLayers();
    if (code) {
      state.selectedCode = code;
      state.selectedRecord = null;
    }
    await loadAll();
    if (code) await selectRecord(code, { forceFetch: true, focus: false });
    refreshHealthAfterMutation();
  }

  function refreshHealthAfterMutation() {
    const healthContainer = element('heatmapContainer');
    const hasHealthData = !!healthContainer?.querySelector('.health-table-wrap, .health-empty');
    if (hasHealthData && typeof window.refreshHealthBoard === 'function') {
      window.refreshHealthBoard({ preservePage: true, silent: true });
    } else {
      refreshBadge();
    }
  }

  function candidateByCode(code) {
    return state.candidates.find((item) => item.code === code) || null;
  }

  function recordByCode(code) {
    if (state.selectedRecord?.code === code) return state.selectedRecord;
    return state.items.find((item) => item.code === code) || null;
  }

  async function handleAction(action, trigger) {
    const code = trigger.dataset.code || '';
    switch (action) {
      case 'retry':
      case 'refresh-records':
        await loadAll();
        break;
      case 'open-record':
        await selectRecord(code);
        break;
      case 'close-inspector':
        closeInspector();
        break;
      case 'reload-events':
        await loadEvents();
        break;
      case 'review-candidate': {
        const candidate = candidateByCode(code);
        if (!candidate) {
          toast('候选已失效，请刷新后重试。', 'error');
          await loadAll();
          return;
        }
        // 直接切到登记簿并限定到该证券，避免内容区显示详情但 Tab 仍停在候选页。
        state.filters.q = code;
        state.filters.status = '';
        state.filters.market = '';
        state.filters.reason = '';
        state.page = 1;
        setActiveTab('records', { render: false });
        await loadAll();
        await selectRecord(code);
        break;
      }
      case 'confirm-candidate': {
        const candidate = candidateByCode(code);
        if (!candidate) {
          toast('候选已失效，请刷新后重试。', 'error');
          await loadAll();
          return;
        }
        openRecordForm({ mode: 'confirm-candidate', candidate });
        break;
      }
      case 'ignore-candidate': {
        const candidate = candidateByCode(code);
        if (!candidate) {
          toast('候选已失效，请刷新后重试。', 'error');
          await loadAll();
          return;
        }
        openIgnoreForm(candidate);
        break;
      }
      case 'edit-record': {
        const record = recordByCode(code) || await fetchRecordByCode(code);
        openRecordForm({ mode: 'edit', record });
        break;
      }
      case 'confirm-record': {
        const record = recordByCode(code) || await fetchRecordByCode(code);
        if (record.status !== 'pending') {
          toast('该记录已不是待核验状态，请刷新。', 'error');
          await loadAll();
          return;
        }
        openRecordForm({ mode: 'confirm-record', record });
        break;
      }
      case 'revoke-record': {
        const record = recordByCode(code) || await fetchRecordByCode(code);
        openRevokeForm(record);
        break;
      }
      case 'reregister-record': {
        const record = recordByCode(code) || await fetchRecordByCode(code);
        openRecordForm({ mode: 'reregister', record });
        break;
      }
      case 'page-prev':
        if (state.page > 1) {
          state.page -= 1;
          await loadAll();
        }
        break;
      case 'page-next': {
        const totalPages = Math.max(1, Math.ceil(state.total / state.filters.pageSize));
        if (state.page < totalPages) {
          state.page += 1;
          await loadAll();
        }
        break;
      }
      default:
        break;
    }
  }

  function bindPanelEvents() {
    const panel = root();
    if (!panel) return;
    element('delistedRegistryOpen')?.addEventListener('click', openRegistry);
    element('delistedRegistryBack')?.addEventListener('click', () => closeRegistry());
    element('delistedRegistryNew')?.addEventListener('click', () => openRecordForm({ mode: 'create' }));
    element('delistedCandidatesTab')?.addEventListener('click', () => setActiveTab('candidates'));
    element('delistedRecordsTab')?.addEventListener('click', () => setActiveTab('records'));

    panel.addEventListener('click', (event) => {
      const actionTrigger = event.target.closest('[data-delisted-action]');
      if (actionTrigger) {
        event.preventDefault();
        Promise.resolve(handleAction(actionTrigger.dataset.delistedAction, actionTrigger))
          .catch((error) => toast(error.message || '操作失败，请重试。', 'error'));
        return;
      }
      const row = event.target.closest('[data-record-code]');
      if (row && state.activeTab === 'records') selectRecord(row.dataset.recordCode);
    });

    panel.addEventListener('input', (event) => {
      const field = event.target.closest('[data-delisted-filter]');
      if (!field || field.dataset.delistedFilter !== 'q') return;
      state.filters.q = field.value;
      state.page = 1;
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => {
        loadAll().catch((error) => toast(error.message || '搜索失败', 'error'));
      }, SEARCH_DELAY);
    });

    panel.addEventListener('change', (event) => {
      const filter = event.target.closest('[data-delisted-filter]');
      if (filter && filter.dataset.delistedFilter !== 'q') {
        state.filters[filter.dataset.delistedFilter] = filter.value;
        state.page = 1;
        loadAll().catch((error) => toast(error.message || '筛选失败', 'error'));
        return;
      }
      if (event.target.matches('[data-delisted-page-size]')) {
        state.filters.pageSize = Number(event.target.value) || 50;
        state.page = 1;
        loadAll().catch((error) => toast(error.message || '分页设置失败', 'error'));
      }
    });

    panel.addEventListener('keydown', (event) => {
      const tab = event.target.closest('[data-delisted-tab]');
      if (tab && ['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) {
        event.preventDefault();
        const next = event.key === 'ArrowLeft' || event.key === 'Home' ? 'candidates' : 'records';
        setActiveTab(next, { focus: true });
        return;
      }
      const row = event.target.closest('[data-record-code]');
      if (row && (event.key === 'Enter' || event.key === ' ')) {
        event.preventDefault();
        selectRecord(row.dataset.recordCode);
      }
    });
  }

  function initialize() {
    if (initialized) return;
    initialized = true;
    bindPanelEvents();
    document.addEventListener('keydown', trapTopLayer);
    updateTabUi();
    refreshBadge();
  }

  window.DelistedRegistry = {
    open: openRegistry,
    close: closeRegistry,
    refreshBadge
  };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initialize, { once: true });
  } else {
    initialize();
  }
})();
