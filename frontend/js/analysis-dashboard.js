/**
 * 「分析」页仪表盘模块。
 *
 * 管理五个子面板（市场概览 / 行业排行 / 风格指数 / 数据健康 / 个股详情）的切换与按需加载：
 * 进入面板只显示占位提示，真正抓数由各面板右上角刷新按钮触发；加载成功后记入
 * loaded 集合，切回面板时保留已加载数据、不重复请求（进面板不自动请求是刻意设计）。
 * 「个股详情」同时承载复权日线与财务指标图表，并把原「查询→历史行情」明细表并入此处。
 *
 * 依赖全局：API_BASE、echarts；数据健康面板的空态由 market-data.js 暴露的
 * window.showHealthIdle 提供。
 */
(function initStockAnalysisDashboard() {
  const root = document.getElementById('analysis');
  if (!root) return;

  const viewButtons = [...root.querySelectorAll('[data-analysis-view]')];
  const panels = [...root.querySelectorAll('[data-analysis-panel]')];
  const loaded = new Set();
  const selected = { industryCode: '', stockCode: '' };
  const charts = { price: null, financial: null, style: null, etf: null };
  // 风格指数面板：items 保存列表快照（右侧指标卡直接用），points 保存当前走势，
  // 主题切换时据此重绘，避免暗色下图表仍是浅色主题。
  const stylePanel = { items: new Map(), selectedCode: '', selectedName: '', points: [] };
  let financialRecords = [];
  let priceRows = [];
  // 请求序号：连续查询 A→B 时，A 的旧响应可能在 B 之后返回并覆盖新图表/明细。
  // 每次发起查询自增，回调前比对，过期响应直接丢弃。
  let stockLoadToken = 0;
  let detailLoadToken = 0;

  // 财务指标元数据：code -> [中文名, 单位]。单位决定 Y 轴/提示的格式。
  // 与后端 backend/views/analysis_views.py 的 FINANCIAL_FIELDS 保持一致。
  const METRICS = {
    CM_NPAS: ['归母净利润', 'money'], CM_TOR: ['营业总收入', 'money'], CM_OC: ['营业成本', 'money'],
    CM_NP: ['净利润', 'money'], CM_NRNP: ['扣非净利润', 'money'], CM_TSE_NA: ['股东权益合计(净资产)', 'money'],
    CM_GW: ['商誉', 'money'], CM_NOCF: ['经营现金流量净额', 'money'], CM_BEPS: ['基本每股收益', 'perShare'],
    CM_NAPS: ['每股净资产', 'perShare'], CM_CFPS: ['每股现金流', 'perShare'], CM_ROE: ['净资产收益率(ROE)', 'percent'],
    CM_ROA: ['总资产报酬率(ROA)', 'percent'], CM_GM: ['毛利率', 'percent'], CM_NPM: ['销售净利率', 'percent'],
    CM_PER: ['期间费用率', 'percent'], CM_ALR: ['资产负债率', 'percent'],
    PSI_BEPS: ['每股收益(基本)', 'perShare'], PSI_DEPS: ['每股收益(稀释)', 'perShare'], PSI_DEPS_LSC: ['摊薄每股收益(最新股数)', 'perShare'],
    PSI_DNAPS_PSC: ['摊薄每股净资产(期末股数)', 'perShare'], PSI_ANAPS_PSC: ['调整每股净资产(期末股数)', 'perShare'], PSI_NAPS_LSC: ['每股净资产(最新股数)', 'perShare'],
    PSI_OCFPS: ['每股经营现金流', 'perShare'], PSI_NCFPS: ['每股现金流量净额', 'perShare'], PSI_FCFFPS: ['每股企业自由现金流', 'perShare'],
    PSI_FCFEPS: ['每股股东自由现金流', 'perShare'], PSI_UPPS: ['每股未分配利润', 'perShare'], PSI_CRPS: ['每股资本公积金', 'perShare'],
    PSI_SRPS: ['每股盈余公积金', 'perShare'], PSI_REPS: ['每股留存收益', 'perShare'], PSI_ORPS: ['每股营业收入', 'perShare'],
    PSI_TORPS: ['每股营业总收入', 'perShare'], PSI_EBITPS: ['每股息税前利润', 'perShare'],
    PCP_ROE: ['净资产收益率(平均)', 'percent'], PCP_DROE: ['摊薄净资产收益率', 'percent'], PCP_AROE: ['净资产收益率(平均)', 'percent'],
    PCP_AROE_ENR: ['净资产收益率(平均,扣非)', 'percent'], PCP_DROE_ENR: ['摊薄净资产收益率(扣非)', 'percent'], PCP_EBITM: ['息税前利润率', 'percent'],
    PCP_ROA: ['总资产报酬率', 'percent'], PCP_ROTC: ['总资本回报率', 'percent'], PCP_ROIC: ['投入资本回报率', 'percent'],
    PCP_AROAAt_EI: ['息前税后总资产报酬率(平均)', 'percent'], PCP_GM: ['毛利率', 'percent'], PCP_NPM: ['销售净利率', 'percent'],
    PCP_CEPR: ['成本费用利润率', 'percent'], PCP_OPM: ['营业利润率', 'percent'], PCP_ANPMTA: ['总资产净利率(平均)', 'percent'],
    PCP_ANPMTA_IMI: ['总资产净利率(平均,含少数股东)', 'percent'],
    GCP_NPAS: ['归母净利润(成长)', 'money'], GCP_TOR: ['营业总收入(成长)', 'money'], GCP_NP: ['净利润(成长)', 'money'],
    GCP_NRNP: ['扣非净利润(成长)', 'money'], GCP_TORGR: ['营业总收入增长率', 'percent'], GCP_GRNPAPC: ['归母净利润增长率', 'percent'],
    EQL_NOCF_SR: ['经营净现金/销售收入', 'percent'], EQL_NOCF_TOR: ['经营现金净流量/营业总收入', 'percent'], EQL_CER: ['成本费用率', 'percent'],
    EQL_PER: ['期间费用率', 'percent'], EQL_CSR: ['销售成本率', 'percent'], EQL_NOCF_NPAPC: ['经营净现金/归母净利润', 'percent'],
    EQL_IT_TP: ['所得税/利润总额', 'percent'],
    FR_CR: ['流动比率', 'ratio'], FR_QR: ['速动比率', 'ratio'], FR_CQR: ['保守速动比率', 'ratio'],
    FR_ALR: ['资产负债率', 'percent'], FR_EM: ['权益乘数', 'ratio'], FR_EM_IMINA: ['权益乘数(含少数股权)', 'ratio'],
    FR_DER: ['产权比率', 'ratio'], FR_CashR: ['现金比率', 'ratio'],
    OCP_ART: ['应收账款周转率', 'ratio'], OCP_ARTD: ['应收账款周转天数', 'days'], OCP_IT: ['存货周转率', 'ratio'],
    OCP_ITD: ['存货周转天数', 'days'], OCP_TAT: ['总资产周转率', 'ratio'], OCP_TATD: ['总资产周转天数', 'days'],
    OCP_CAT: ['流动资产周转率', 'ratio'], OCP_CATD: ['流动资产周转天数', 'days'], OCP_APT: ['应付账款周转率', 'ratio']
  };

  // 下拉分组（按指标族）
  const METRIC_GROUPS = [
    ['常用指标', ['CM_NPAS', 'CM_TOR', 'CM_OC', 'CM_NP', 'CM_NRNP', 'CM_TSE_NA', 'CM_GW', 'CM_NOCF', 'CM_BEPS', 'CM_NAPS', 'CM_CFPS', 'CM_ROE', 'CM_ROA', 'CM_GM', 'CM_NPM', 'CM_PER', 'CM_ALR']],
    ['每股指标', ['PSI_BEPS', 'PSI_DEPS', 'PSI_DEPS_LSC', 'PSI_DNAPS_PSC', 'PSI_ANAPS_PSC', 'PSI_NAPS_LSC', 'PSI_OCFPS', 'PSI_NCFPS', 'PSI_FCFFPS', 'PSI_FCFEPS', 'PSI_UPPS', 'PSI_CRPS', 'PSI_SRPS', 'PSI_REPS', 'PSI_ORPS', 'PSI_TORPS', 'PSI_EBITPS']],
    ['盈利能力', ['PCP_ROE', 'PCP_DROE', 'PCP_AROE', 'PCP_AROE_ENR', 'PCP_DROE_ENR', 'PCP_EBITM', 'PCP_ROA', 'PCP_ROTC', 'PCP_ROIC', 'PCP_AROAAt_EI', 'PCP_GM', 'PCP_NPM', 'PCP_CEPR', 'PCP_OPM', 'PCP_ANPMTA', 'PCP_ANPMTA_IMI']],
    ['成长能力', ['GCP_NPAS', 'GCP_TOR', 'GCP_NP', 'GCP_NRNP', 'GCP_TORGR', 'GCP_GRNPAPC']],
    ['收益质量', ['EQL_NOCF_SR', 'EQL_NOCF_TOR', 'EQL_CER', 'EQL_PER', 'EQL_CSR', 'EQL_NOCF_NPAPC', 'EQL_IT_TP']],
    ['财务风险', ['FR_CR', 'FR_QR', 'FR_CQR', 'FR_ALR', 'FR_EM', 'FR_EM_IMINA', 'FR_DER', 'FR_CashR']],
    ['营运能力', ['OCP_ART', 'OCP_ARTD', 'OCP_IT', 'OCP_ITD', 'OCP_TAT', 'OCP_TATD', 'OCP_CAT', 'OCP_CATD', 'OCP_APT']]
  ];

  function metricLabel(code) { return (METRICS[code] && METRICS[code][0]) || code; }
  function metricUnit(code) { return (METRICS[code] && METRICS[code][1]) || 'ratio'; }

  function formatMetricValue(value, unit) {
    const n = Number(value);
    if (!Number.isFinite(n)) return '';
    if (unit === 'money') return `${(n / 100000000).toFixed(2)} 亿`;
    if (unit === 'percent') return `${n.toFixed(2)}%`;
    if (unit === 'perShare') return `${n.toFixed(2)} 元`;
    if (unit === 'days') return `${n.toFixed(0)} 天`;
    return n.toFixed(2);
  }

  function buildMetricSelect() {
    const select = document.getElementById('stockFinancialMetric');
    if (!select) return;
    select.replaceChildren(...METRIC_GROUPS.map(([group, codes]) => {
      const og = document.createElement('optgroup');
      og.label = group;
      codes.forEach((code) => {
        if (!METRICS[code]) return;
        const opt = document.createElement('option');
        opt.value = code;
        opt.textContent = METRICS[code][0];
        og.append(opt);
      });
      return og;
    }));
  }

  function setState(element, message, kind = '') {
    if (!element) return;
    element.textContent = message || '';
    element.classList.toggle('is-error', kind === 'error');
    element.classList.toggle('is-empty', kind === 'empty');
  }

  async function getJson(path) {
    const response = await fetch(`${API_BASE}${path}`);
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body.error || `请求失败 (${response.status})`);
    return body;
  }

  function activateView(name) {
    if (name !== 'health' && name !== 'delisted') {
      window.DelistedRegistry?.close?.({ fromNavigation: true });
    }
    if (name === 'health') {
      window.DelistedRegistry?.refreshBadge?.();
    }
    viewButtons.forEach((button) => {
      const active = button.dataset.analysisView === name;
      button.classList.toggle('active', active);
      button.setAttribute('aria-selected', String(active));
      button.tabIndex = active ? 0 : -1;
    });
    panels.forEach((panel) => {
      const active = panel.dataset.analysisPanel === name;
      panel.classList.toggle('active', active);
      panel.hidden = !active;
    });

    // 进入面板不自动请求，只显示「点击刷新」占位；加载由右上角刷新按钮触发。
    // loaded 由各 loader 在成功后写入，故已加载过的面板切回来仍保留数据。
    if (!loaded.has(name)) {
      if (name === 'market') showMarketIdle();
      if (name === 'industries') showIndustryIdle();
      if (name === 'styles') showStyleIdle();
      if (name === 'etf') showEtfIdle();
      if (name === 'health') window.showHealthIdle?.();
      if (name === 'stock') showStockIdle();
    }
    if (name === 'stock') {
      charts.price?.resize();
      charts.financial?.resize();
    }
    if (name === 'styles') charts.style?.resize();
    if (name === 'etf') charts.etf?.resize();
  }

  function metricCard(label, value, detail = '', tone = '') {
    const card = document.createElement('div');
    card.className = 'stock-analysis-metric';
    const heading = document.createElement('span');
    heading.className = 'stock-analysis-metric-label';
    heading.textContent = label;
    const number = document.createElement('strong');
    number.className = `stock-analysis-metric-value ${tone}`.trim();
    number.textContent = value;
    const footnote = document.createElement('span');
    footnote.className = 'stock-analysis-metric-detail';
    footnote.textContent = detail;
    card.append(heading, number, footnote);
    return card;
  }

  function formatCount(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function formatAmount(value) {
    if (!Number.isFinite(Number(value))) return '--';
    return `${(Number(value) / 100000000).toLocaleString('zh-CN', { maximumFractionDigits: 2 })} 亿`;
  }

  // 成交量刻度：自适应 万/亿，避免百万级量级全被格式化成 "0.0 亿" 而重叠
  function formatVolumeTick(value) {
    const v = Number(value);
    if (!Number.isFinite(v)) return '';
    if (v >= 100000000) return `${(v / 100000000).toFixed(1)} 亿`;
    if (v >= 10000) return `${(v / 10000).toFixed(0)} 万`;
    return String(v);
  }

  // 指数/价格：固定两位小数，避免 "2,011.3" 这类丢尾零
  function formatPrice(value) {
    if (value == null || value === '') return '--';
    const n = Number(value);
    if (!Number.isFinite(n)) return '--';
    return n.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  // ---- 加载骨架 / 未加载占位 ----
  function skeletonBlock(width, height, extra = '') {
    return `<span class="stock-skeleton" style="width:${width};height:${height};${extra}"></span>`;
  }

  function fillSkeletons(container, count, className, blocks) {
    if (!container) return;
    container.replaceChildren(...Array.from({ length: count }, () => {
      const row = document.createElement('div');
      row.className = className;
      row.innerHTML = blocks;
      return row;
    }));
  }

  // 进入面板不自动加载，用占位提示用户点刷新
  function showPlaceholder(container, message) {
    if (!container) return;
    container.className = 'stock-analysis-placeholder';
    container.innerHTML = `<i class="ri-refresh-line"></i><span>${message}</span>`;
  }

  function renderMarketSkeleton() {
    const metrics = document.getElementById('stockMarketMetrics');
    if (metrics) metrics.className = 'stock-analysis-metrics';
    fillSkeletons(metrics, 5, 'stock-analysis-metric',
      skeletonBlock('42%', '12px') + skeletonBlock('64%', '22px', 'margin-top:10px'));
    fillSkeletons(document.getElementById('stockIndexList'), 6, 'stock-index-row',
      skeletonBlock('45%', '14px') + skeletonBlock('32%', '14px'));
  }

  function renderIndustrySkeleton() {
    const list = document.getElementById('stockIndustryList');
    if (list) list.className = 'stock-industry-list';
    fillSkeletons(list, 9, 'stock-industry-row',
      skeletonBlock('26px', '14px') + skeletonBlock('30%', '14px') + skeletonBlock('16%', '14px') + skeletonBlock('18%', '14px'));
  }

  function showMarketIdle() {
    document.getElementById('stockMarketDate').textContent = '尚未加载';
    setState(document.getElementById('stockMarketState'), '');
    showPlaceholder(document.getElementById('stockMarketMetrics'), '点击右上角 ↻ 加载市场概览');
    const head = document.getElementById('stockIndexSectionHead');
    if (head) head.hidden = true;
    const list = document.getElementById('stockIndexList');
    if (list) list.replaceChildren();
  }

  function showIndustryIdle() {
    document.getElementById('stockIndustryDate').textContent = '尚未加载';
    setState(document.getElementById('stockIndustryState'), '');
    showPlaceholder(document.getElementById('stockIndustryList'), '点击右上角 ↻ 加载行业排行');
  }

  function showStyleIdle() {
    document.getElementById('stockStyleDate').textContent = '尚未加载';
    setState(document.getElementById('stockStyleState'), '');
    showPlaceholder(document.getElementById('stockStyleList'), '点击右上角 ↻ 加载风格指数');
    document.getElementById('stockStyleTitle').textContent = '选择风格指数查看走势';
    const facts = document.getElementById('stockStyleFacts');
    if (facts) facts.hidden = true;
    const chart = document.getElementById('stockStyleChart');
    if (chart && !charts.style) {
      chart.innerHTML = '<div class="stock-analysis-placeholder"><i class="ri-line-chart-line"></i><span>选择左侧指数后显示走势</span></div>';
    }
  }

  function renderStyleSkeleton() {
    const list = document.getElementById('stockStyleList');
    if (list) list.className = 'stock-industry-list';
    fillSkeletons(list, 8, 'stock-industry-row',
      skeletonBlock('52px', '13px') + skeletonBlock('34%', '14px') + skeletonBlock('18%', '14px'));
  }

  function showStockIdle() {
    setState(document.getElementById('stockDetailState'), '输入 6 位股票代码后点击「查询」');
    setState(document.getElementById('stockFinancialState'), '');
    const price = document.getElementById('stockPriceChart');
    if (price && !charts.price) {
      price.innerHTML = '<div class="stock-analysis-placeholder"><i class="ri-search-line"></i><span>查询后显示复权日线</span></div>';
    }
    const fin = document.getElementById('stockFinancialChart');
    if (fin && !charts.financial) {
      fin.innerHTML = '<div class="stock-analysis-placeholder"><i class="ri-search-line"></i><span>查询后显示财务指标</span></div>';
    }
  }

  async function loadMarketOverview(force = false) {
    if (!force && loaded.has('market')) return;
    const state = document.getElementById('stockMarketState');
    const cards = document.getElementById('stockMarketMetrics');
    const indexList = document.getElementById('stockIndexList');
    const indexHead = document.getElementById('stockIndexSectionHead');
    if (indexHead) indexHead.hidden = false;
    setState(state, '加载中...');
    renderMarketSkeleton();
    try {
      const data = await getJson('/api/stocks/analysis/market-overview');
      loaded.add('market');
      document.getElementById('stockMarketDate').textContent = data.date
        ? `统计日期：${data.date}`
        : '暂无可用交易日';
      cards.replaceChildren(
        metricCard('上涨', formatCount(data.advancers), '较上一有效交易日收盘', 'stock-market-up'),
        metricCard('下跌', formatCount(data.decliners), '较上一有效交易日收盘', 'stock-market-down'),
        metricCard('平盘', formatCount(data.unchanged), '两日收盘价相同'),
        metricCard('有效样本', formatCount(data.sample_count), '仅计入两日数据齐全的股票'),
        metricCard('成交额', data.sample_count ? formatAmount(data.amount) : '--', '按有效统计样本合计')
      );
      indexList.replaceChildren();
      (data.indices || []).forEach((index) => {
        const row = document.createElement('div');
        row.className = 'stock-index-row';
        const name = document.createElement('span');
        name.className = 'stock-index-name';
        name.textContent = index.name || index.code;
        const close = document.createElement('span');
        close.className = 'stock-index-meta';
        close.textContent = `${index.close == null ? '--' : formatPrice(index.close)} · ${index.date || '--'}`;
        row.append(name, close);
        indexList.append(row);
      });
      if (!data.sample_count && !data.indices?.length) {
        setState(state, data.note || '当前没有可展示的市场数据。', 'empty');
      } else {
        setState(state, data.note || '');
      }
      if (!data.indices?.length) indexList.textContent = '暂无已入库指数数据';
    } catch (error) {
      setState(state, `${error.message}。点击刷新重试。`, 'error');
    }
  }

  function industryButton(industry, index) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'stock-industry-row';
    button.dataset.industryCode = industry.industry_code;
    button.setAttribute('aria-pressed', String(industry.industry_code === selected.industryCode));
    const rank = document.createElement('span');
    rank.className = 'stock-industry-rank';
    rank.textContent = String(index + 1).padStart(2, '0');
    const name = document.createElement('span');
    name.className = 'stock-industry-name';
    name.textContent = industry.name;
    const count = document.createElement('span');
    count.className = 'stock-industry-count';
    count.textContent = `${formatCount(industry.component_count)} 只`;
    const change = document.createElement('strong');
    change.className = `stock-industry-change ${industry.change_percent >= 0 ? 'stock-market-up' : 'stock-market-down'}`;
    change.textContent = `${industry.change_percent > 0 ? '+' : ''}${Number(industry.change_percent).toFixed(2)}%`;
    button.append(rank, name, count, change);
    button.addEventListener('click', () => loadIndustryStocks(industry.industry_code, industry.name));
    return button;
  }

  async function loadIndustries(force = false) {
    if (!force && loaded.has('industries')) return;
    const state = document.getElementById('stockIndustryState');
    const list = document.getElementById('stockIndustryList');
    setState(state, '加载中...');
    renderIndustrySkeleton();
    try {
      const data = await getJson('/api/stocks/analysis/industries');
      loaded.add('industries');
      document.getElementById('stockIndustryDate').textContent = data.date
        ? `统计日期：${data.date} · 按涨跌幅排序`
        : '暂无可用交易日';
      list.replaceChildren();
      (data.industries || []).forEach((industry, index) => list.append(industryButton(industry, index)));
      if (!data.industries?.length) {
        setState(state, data.note || '暂无可比较的行业行情。', 'empty');
      } else {
        // note 由后端按真实原因给出（代码不匹配 / 缺观察日），并已包含被排除的行业数，
        // 前端不再自行拼接，避免把两种原因混成一句。
        setState(state, data.note);
      }
    } catch (error) {
      setState(state, `${error.message}。点击刷新重试。`, 'error');
    }
  }

  async function loadIndustryStocks(code, name, force = false) {
    selected.industryCode = code;
    document.getElementById('stockConstituentTitle').textContent = `${name}成分股`;
    const refreshButton = document.getElementById('stockConstituentRefresh');
    refreshButton.disabled = false;
    const state = document.getElementById('stockConstituentState');
    const list = document.getElementById('stockConstituentList');
    root.querySelectorAll('.stock-industry-row').forEach((button) => {
      button.setAttribute('aria-pressed', String(button.dataset.industryCode === code));
    });
    setState(state, '加载中...');
    list.replaceChildren();
    try {
      const data = await getJson(`/api/stocks/analysis/industries/${encodeURIComponent(code)}/stocks`);
      document.getElementById('stockConstituentTitle').textContent = `${data.industry_name || name}成分股`;
      (data.stocks || []).forEach((stock) => {
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'stock-constituent-row';
        const codeLabel = document.createElement('span');
        codeLabel.className = 'stock-constituent-code';
        codeLabel.textContent = stock.code;
        const stockName = document.createElement('span');
        stockName.className = 'stock-constituent-name';
        stockName.textContent = stock.name || stock.code;
        button.append(codeLabel, stockName);
        button.addEventListener('click', () => openStock(stock.code));
        list.append(button);
      });
      setState(state, data.stocks?.length ? `共 ${formatCount(data.stocks.length)} 只` : '暂无已入库的成分股。', data.stocks?.length ? '' : 'empty');
    } catch (error) {
      setState(state, `${error.message}。点击刷新重试。`, 'error');
    }
  }

  // ---------- 风格指数（规模 / 估值 / 股价 / 业绩） ----------
  function styleFact(label, value, tone = '') {
    const cell = document.createElement('div');
    cell.className = 'stock-style-fact';
    const heading = document.createElement('span');
    heading.textContent = label;
    const number = document.createElement('strong');
    number.className = tone;
    number.textContent = value;
    cell.append(heading, number);
    return cell;
  }

  function styleRow(item) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'stock-industry-row';
    button.dataset.styleCode = item.code;
    button.setAttribute('aria-pressed', String(item.code === stylePanel.selectedCode));
    const code = document.createElement('span');
    code.className = 'stock-industry-count';
    code.textContent = item.code;
    const name = document.createElement('span');
    name.className = 'stock-industry-name';
    name.textContent = item.name;
    const change = document.createElement('strong');
    change.className = 'stock-industry-change';
    const pct = item.change_percent;
    if (pct == null) {
      change.textContent = '--';
    } else {
      change.classList.add(pct >= 0 ? 'stock-market-up' : 'stock-market-down');
      change.textContent = `${pct > 0 ? '+' : ''}${Number(pct).toFixed(2)}%`;
    }
    button.append(code, name, change);
    button.addEventListener('click', () => loadStyleSeries(item.code, item.name));
    return button;
  }

  async function loadStyles(force = false) {
    if (!force && loaded.has('styles')) return;
    const state = document.getElementById('stockStyleState');
    const list = document.getElementById('stockStyleList');
    const previous = stylePanel.selectedCode; // 刷新时保留当前选中，避免跳回第一个
    setState(state, '加载中...');
    renderStyleSkeleton();
    try {
      const data = await getJson('/api/stocks/analysis/style-indices');
      loaded.add('styles');
      stylePanel.items = new Map();
      list.replaceChildren();
      let first = null;
      (data.groups || []).forEach((group) => {
        const title = document.createElement('div');
        title.className = 'stock-style-group-title';
        title.textContent = group.name;
        list.append(title);
        (group.items || []).forEach((item) => {
          stylePanel.items.set(item.code, item);
          if (!first) first = item;
          list.append(styleRow(item));
        });
      });
      const total = stylePanel.items.size;
      document.getElementById('stockStyleDate').textContent = data.date
        ? `统计日期：${data.date} · 共 ${total} 个风格指数`
        : '暂无可用交易日';
      const excluded = (data.excluded || []).map((item) => `${item.name}（${item.code}）：${item.reason}`);
      document.getElementById('stockStyleNote').textContent = excluded.length
        ? `未展示：${excluded.join('；')}`
        : '';
      if (!total) {
        setState(state, data.note || '风格指数尚未入库。', 'empty');
        showChartEmpty(document.getElementById('stockStyleChart'), '暂无风格指数数据');
        return;
      }
      setState(state, data.note || '');
      // 刷新后优先保留原选中项；首次加载则默认选第一个，右侧走势图不留空
      if (previous && stylePanel.items.has(previous)) {
        loadStyleSeries(previous, stylePanel.items.get(previous).name);
      } else if (first) {
        loadStyleSeries(first.code, first.name);
      }
    } catch (error) {
      setState(state, `${error.message}。点击刷新重试。`, 'error');
    }
  }

  async function loadStyleSeries(code, name) {
    stylePanel.selectedCode = code;
    stylePanel.selectedName = name;
    root.querySelectorAll('[data-style-code]').forEach((button) => {
      button.setAttribute('aria-pressed', String(button.dataset.styleCode === code));
    });
    document.getElementById('stockStyleTitle').textContent = `${name}（${code}）走势`;
    const item = stylePanel.items.get(code) || {};
    const facts = document.getElementById('stockStyleFacts');
    if (facts) {
      const pct = item.change_percent;
      facts.hidden = false;
      facts.replaceChildren(
        styleFact('最新收盘', formatPrice(item.close)),
        styleFact('当日涨跌', pct == null ? '--' : `${pct > 0 ? '+' : ''}${Number(pct).toFixed(2)}%`,
          pct == null ? '' : (pct >= 0 ? 'stock-market-up' : 'stock-market-down')),
        styleFact('市盈率', fmtNum(item.pe)),
        styleFact('市净率', fmtNum(item.pb)),
        styleFact('换手率', item.turnover_rate == null ? '--' : `${fmtNum(item.turnover_rate)}%`),
        styleFact('股息率', item.dividend_yield == null ? '--' : `${fmtNum(item.dividend_yield)}%`)
      );
    }
    try {
      const data = await getJson(`/api/stocks/analysis/style-indices/${encodeURIComponent(code)}?days=250`);
      if (stylePanel.selectedCode !== code) return; // 连续点击时丢弃过期响应
      stylePanel.points = data.points || [];
      renderStyleChart(stylePanel.points, name);
      setState(document.getElementById('stockStyleState'), `${name} · ${stylePanel.points.length} 个交易日`);
    } catch (error) {
      if (stylePanel.selectedCode !== code) return;
      stylePanel.points = [];
      showChartEmpty(document.getElementById('stockStyleChart'), '走势加载失败');
      setState(document.getElementById('stockStyleState'), `${error.message}。请重试。`, 'error');
    }
  }

  function renderStyleChart(points, name) {
    const element = document.getElementById('stockStyleChart');
    if (!points.length) {
      if (charts.style) charts.style.clear();
      else showChartEmpty(element, '该指数暂无可展示的走势');
      return;
    }
    if (!charts.style) { element.replaceChildren(); charts.style = echarts.init(element); }
    const theme = chartTheme();
    charts.style.setOption({
      animation: false,
      color: [theme.line],
      grid: { left: 64, right: 24, top: 24, bottom: 34 },
      tooltip: { trigger: 'axis', valueFormatter: (value) => formatPrice(value) },
      xAxis: {
        type: 'category', data: points.map((point) => point[0]), boundaryGap: false,
        axisLabel: { color: theme.text, hideOverlap: true },
        axisLine: { lineStyle: { color: theme.border } }
      },
      yAxis: {
        type: 'value', scale: true,
        axisLabel: { color: theme.text, formatter: (value) => formatPrice(value) },
        splitLine: { lineStyle: { color: theme.border } }
      },
      dataZoom: [{ type: 'inside', start: Math.max(0, 100 - 12000 / points.length) }],
      series: [{ name, type: 'line', showSymbol: false, data: points.map((point) => point[1]) }]
    }, true);
  }

  // ---- ETF 行情 ----
  // 列表一次取全量（约 1700 只），筛选/排序在前端做；渲染按页增量追加，
  // 避免一上来就塞几千个 DOM 节点。走势按需请求，只取近一年。
  const ETF_PAGE_SIZE = 80;
  const etfPanel = {
    items: [],          // 接口返回的全量 ETF
    filtered: [],       // 当前筛选+排序后的结果
    selectedCode: '',
    selectedName: '',
    points: [],
    query: '',
    market: '',
    sort: 'amount',
    visible: 0,
  };

  // 成交额在列表里从几十万到上百亿都有，固定「亿」会把小 ETF 全显示成 0
  function formatAmountCompact(value) {
    const n = Number(value);
    if (!Number.isFinite(n) || n <= 0) return '--';
    if (n >= 100000000) return `${(n / 100000000).toFixed(2)} 亿`;
    if (n >= 10000) return `${(n / 10000).toFixed(0)} 万`;
    return n.toFixed(0);
  }

  function etfMarketLabel(market) {
    if (market === 'SH') return '沪';
    if (market === 'SZ') return '深';
    return market || '';
  }

  function showEtfIdle() {
    document.getElementById('stockEtfDate').textContent = '全部 ETF 的当日行情与近一年走势';
    setState(document.getElementById('stockEtfState'), '');
    const metrics = document.getElementById('stockEtfMetrics');
    if (metrics) {
      metrics.className = 'stock-analysis-metrics';
      metrics.replaceChildren();
    }
    showPlaceholder(document.getElementById('stockEtfList'), '点击右上角 ↻ 加载 ETF 行情');
    document.getElementById('stockEtfTitle').textContent = '选择 ETF 查看走势';
    const facts = document.getElementById('stockEtfFacts');
    if (facts) facts.hidden = true;
    document.getElementById('stockEtfNote').textContent = '';
    const more = document.getElementById('stockEtfMore');
    if (more) more.hidden = true;
    const count = document.getElementById('stockEtfCount');
    if (count) count.textContent = '';
    if (!charts.etf) {
      showChartEmpty(document.getElementById('stockEtfChart'), '选择左侧 ETF 后显示走势');
    }
  }

  function renderEtfSkeleton() {
    const list = document.getElementById('stockEtfList');
    if (!list) return;
    list.className = 'stock-industry-list stock-etf-list';
    fillSkeletons(list, 10, 'stock-etf-row',
      skeletonBlock('70%', '13px') + skeletonBlock('52px', '13px') +
      skeletonBlock('52px', '13px') + skeletonBlock('62px', '13px'));
  }

  function etfComparator() {
    if (etfPanel.sort === 'code') {
      return (a, b) => String(a.code).localeCompare(String(b.code));
    }
    if (etfPanel.sort === 'pct_desc' || etfPanel.sort === 'pct_asc') {
      const direction = etfPanel.sort === 'pct_desc' ? -1 : 1;
      return (a, b) => {
        const left = a.pct_change;
        const right = b.pct_change;
        // 没有日线的 ETF 没有涨跌幅，统一排到最后，别混在涨跌榜里
        if (left == null && right == null) return 0;
        if (left == null) return 1;
        if (right == null) return -1;
        return (Number(left) - Number(right)) * direction;
      };
    }
    return (a, b) => Number(b.amount || 0) - Number(a.amount || 0);
  }

  function etfRow(item) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'stock-etf-row';
    button.dataset.etfCode = item.code;
    button.setAttribute('aria-pressed', String(item.code === etfPanel.selectedCode));

    const main = document.createElement('span');
    main.className = 'stock-etf-main';
    const name = document.createElement('span');
    name.className = 'stock-etf-name';
    name.textContent = item.name || item.code;
    const code = document.createElement('span');
    code.className = 'stock-etf-code';
    code.textContent = `${item.code} · ${etfMarketLabel(item.market)}`;
    main.append(name, code);

    const price = document.createElement('span');
    price.className = 'stock-etf-num';
    price.textContent = formatPrice(item.price);

    const change = document.createElement('span');
    change.className = 'stock-etf-num';
    if (item.pct_change == null) {
      change.textContent = '--';
      change.classList.add('stock-etf-muted');
    } else {
      const pct = Number(item.pct_change);
      change.textContent = `${pct > 0 ? '+' : ''}${pct.toFixed(2)}%`;
      change.classList.add(pct >= 0 ? 'stock-market-up' : 'stock-market-down');
    }

    const amount = document.createElement('span');
    amount.className = 'stock-etf-num stock-etf-muted';
    amount.textContent = formatAmountCompact(item.amount);

    button.append(main, price, change, amount);
    button.addEventListener('click', () => loadEtfSeries(item.code, item.name));
    return button;
  }

  function renderEtfList() {
    const list = document.getElementById('stockEtfList');
    if (!list) return;
    list.className = 'stock-industry-list stock-etf-list';
    const rows = etfPanel.filtered;
    const more = document.getElementById('stockEtfMore');
    const count = document.getElementById('stockEtfCount');

    if (!rows.length) {
      showPlaceholder(list, '没有匹配的 ETF');
      if (more) more.hidden = true;
      if (count) count.textContent = '';
      return;
    }
    if (etfPanel.visible <= 0) etfPanel.visible = Math.min(ETF_PAGE_SIZE, rows.length);
    list.replaceChildren(...rows.slice(0, etfPanel.visible).map(etfRow));
    if (count) count.textContent = `显示 ${Math.min(etfPanel.visible, rows.length)} / ${rows.length} 只`;
    if (more) more.hidden = etfPanel.visible >= rows.length;
  }

  function applyEtfFilters(reset = false) {
    const query = etfPanel.query.trim().toLowerCase();
    const rows = etfPanel.items.filter((item) => {
      if (etfPanel.market && item.market !== etfPanel.market) return false;
      if (!query) return true;
      return String(item.code).includes(query) ||
        String(item.name || '').toLowerCase().includes(query);
    });
    etfPanel.filtered = rows.sort(etfComparator());
    if (reset) etfPanel.visible = 0;
    renderEtfList();
  }

  function renderEtfFacts(item) {
    const facts = document.getElementById('stockEtfFacts');
    if (!facts) return;
    const pct = item.pct_change;
    facts.hidden = false;
    facts.replaceChildren(
      styleFact('最新价', formatPrice(item.price)),
      styleFact('最近交易日涨跌', pct == null ? '--' : `${Number(pct) > 0 ? '+' : ''}${Number(pct).toFixed(2)}%`,
        pct == null ? '' : (Number(pct) >= 0 ? 'stock-market-up' : 'stock-market-down')),
      styleFact('成交额', formatAmountCompact(item.amount)),
      styleFact('总市值', Number(item.total_mv) > 0 ? formatAmount(item.total_mv) : '--'),
      styleFact('数据日期', item.date || '--'),
      styleFact('日线截止', item.last_date || '--')
    );
  }

  function showEtfChartEmpty(message) {
    if (charts.etf) {
      charts.etf.dispose();
      charts.etf = null;
    }
    showChartEmpty(document.getElementById('stockEtfChart'), message);
  }

  async function loadEtfSeries(code, name) {
    etfPanel.selectedCode = code;
    etfPanel.selectedName = name;
    root.querySelectorAll('[data-etf-code]').forEach((button) => {
      button.setAttribute('aria-pressed', String(button.dataset.etfCode === code));
    });
    document.getElementById('stockEtfTitle').textContent = `${name}（${code}）`;
    const item = etfPanel.items.find((row) => row.code === code) || {};
    renderEtfFacts(item);

    if (!item.has_history) {
      etfPanel.points = [];
      document.getElementById('stockEtfNote').textContent =
        '该 ETF 暂无历史日线，仅显示当日快照；补齐日线后这里会显示走势。';
      showEtfChartEmpty('暂无历史日线');
      setState(document.getElementById('stockEtfState'), `${name} · 仅当日行情`);
      return;
    }

    document.getElementById('stockEtfNote').textContent = '';
    try {
      // 近一年：按自然日回溯 365 天，交易日数量交给后端按实际数据返回
      const start = new Date(Date.now() - 365 * 24 * 3600 * 1000).toISOString().slice(0, 10);
      const rows = await getJson(`/api/stocks/etf/daily?code=${encodeURIComponent(code)}&start_date=${start}`);
      if (etfPanel.selectedCode !== code) return; // 连续点击时丢弃过期响应
      etfPanel.points = Array.isArray(rows) ? rows : [];
      if (!etfPanel.points.length) {
        showEtfChartEmpty('近一年暂无成交数据');
        setState(document.getElementById('stockEtfState'), `${name} · 近一年无数据`, 'empty');
        return;
      }
      renderEtfChart(etfPanel.points, name);
      setState(document.getElementById('stockEtfState'), `${name} · ${etfPanel.points.length} 个交易日`);
    } catch (error) {
      if (etfPanel.selectedCode !== code) return;
      etfPanel.points = [];
      showEtfChartEmpty('走势加载失败');
      setState(document.getElementById('stockEtfState'), `${error.message}。请重试。`, 'error');
    }
  }

  function renderEtfChart(points, name) {
    const element = document.getElementById('stockEtfChart');
    if (!points.length) {
      showEtfChartEmpty('该 ETF 暂无可展示的走势');
      return;
    }
    if (!charts.etf) {
      element.replaceChildren();
      charts.etf = echarts.init(element);
    }
    const theme = chartTheme();
    const dates = points.map((point) => point[0]);
    const closes = points.map((point) => point[4]);
    const volumes = points.map((point) => point[5]);
    charts.etf.setOption({
      animation: false,
      color: [theme.line],
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'cross' },
        formatter: (params) => {
          const index = params && params[0] ? params[0].dataIndex : null;
          if (index == null) return '';
          const row = points[index];
          return `${row[0]}<br/>收盘 ${formatPrice(row[4])}<br/>成交额 ${formatAmountCompact(row[6])}`;
        },
      },
      grid: [
        { left: 58, right: 20, top: 20, bottom: 74 },
        { left: 58, right: 20, height: 42, bottom: 22 },
      ],
      xAxis: [
        {
          type: 'category', data: dates, boundaryGap: false,
          axisLabel: { show: false }, axisTick: { show: false },
          axisLine: { lineStyle: { color: theme.border } },
        },
        {
          type: 'category', gridIndex: 1, data: dates, boundaryGap: false,
          axisLabel: { color: theme.text, hideOverlap: true },
          axisLine: { lineStyle: { color: theme.border } },
        },
      ],
      yAxis: [
        {
          type: 'value', scale: true,
          axisLabel: { color: theme.text, formatter: (value) => formatPrice(value) },
          splitLine: { lineStyle: { color: theme.border } },
        },
        { type: 'value', gridIndex: 1, axisLabel: { show: false }, splitLine: { show: false } },
      ],
      series: [
        { name: `${name} 收盘`, type: 'line', data: closes, showSymbol: false, lineStyle: { width: 1.6 } },
        { name: '成交量', type: 'bar', data: volumes, xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 6, itemStyle: { opacity: 0.5 } },
      ],
    }, true);
  }

  async function loadEtfs(force = false) {
    if (!force && loaded.has('etf')) return;
    const state = document.getElementById('stockEtfState');
    const previous = etfPanel.selectedCode;
    setState(state, '加载中...');
    renderEtfSkeleton();
    try {
      const data = await getJson('/api/stocks/etf/list');
      loaded.add('etf');
      etfPanel.items = Array.isArray(data.etfs) ? data.etfs : [];

      const metrics = document.getElementById('stockEtfMetrics');
      metrics.className = 'stock-analysis-metrics';
      const date = etfPanel.items[0] ? etfPanel.items[0].date : '';
      metrics.replaceChildren(
        metricCard('ETF 数量', formatCount(data.count), '沪深全部 ETF'),
        metricCard('有日线数据', formatCount(data.with_history), '其余仅有当日快照'),
        metricCard('当日成交额', data.count ? formatAmount(data.amount_total) : '--', '全部 ETF 合计'),
        metricCard('数据日期', date || '--', '当日快照日期')
      );
      document.getElementById('stockEtfDate').textContent = data.count
        ? `共 ${formatCount(data.count)} 只 · 当日快照 ${date || '--'}`
        : '暂无 ETF 数据';

      if (!etfPanel.items.length) {
        setState(state, 'ETF 数据尚未入库。', 'empty');
        document.getElementById('stockEtfList').className = 'stock-industry-list stock-etf-list';
        document.getElementById('stockEtfList').replaceChildren();
        return;
      }
      setState(state, '');
      applyEtfFilters(true);

      // 默认选中：刷新前选过的优先，其次是第一只有日线的（保证首屏有图），最后兜底第一只
      const preferred = etfPanel.items.some((item) => item.code === previous)
        ? previous
        : (etfPanel.items.find((item) => item.has_history) || etfPanel.items[0]).code;
      const item = etfPanel.items.find((row) => row.code === preferred);
      if (item) loadEtfSeries(item.code, item.name);
    } catch (error) {
      setState(state, `${error.message}。点击刷新重试。`, 'error');
    }
  }

  function chartTheme() {
    const dark = document.documentElement.dataset.theme === 'dark';
    return {
      text: dark ? '#cbd5e1' : '#667085',
      border: dark ? '#334155' : '#e5e7eb',
      // 折线统一用应用主色（与导航/按钮一致），成交量用同色系浅一档
      line: dark ? '#62a0ff' : '#1677ff',
      bar: dark ? '#3b82f6' : '#53c1de'
    };
  }

  // 图表无数据时：清掉「查询后显示…」占位，换成空态提示
  function showChartEmpty(element, message) {
    if (!element) return;
    element.innerHTML = `<div class="stock-analysis-placeholder"><i class="ri-line-chart-line"></i><span>${message}</span></div>`;
  }

  function setPriceChart(rows) {
    priceRows = rows || [];
    const element = document.getElementById('stockPriceChart');
    if (!rows.length) {
      if (charts.price) charts.price.clear();
      else showChartEmpty(element, '暂无可展示的复权日线');
      setState(document.getElementById('stockDetailState'), '该股票暂无可展示的复权日线。', 'empty');
      return;
    }
    if (!charts.price) { element.replaceChildren(); charts.price = echarts.init(element); }
    const theme = chartTheme();
    charts.price.setOption({
      animation: false,
      color: [theme.line, theme.bar],
      grid: [{ left: 64, right: 54, top: 24, height: '55%' }, { left: 64, right: 54, top: '72%', height: '16%' }],
      tooltip: { trigger: 'axis' },
      xAxis: [
        { type: 'category', data: rows.map((row) => row[0]), boundaryGap: false, axisLabel: { color: theme.text, hideOverlap: true }, axisLine: { lineStyle: { color: theme.border } } },
        { type: 'category', gridIndex: 1, data: rows.map((row) => row[0]), boundaryGap: false, axisLabel: { show: false }, axisLine: { lineStyle: { color: theme.border } } }
      ],
      yAxis: [
        { type: 'value', scale: true, axisLabel: { color: theme.text }, splitLine: { lineStyle: { color: theme.border } } },
        { type: 'value', gridIndex: 1, splitNumber: 2, axisLabel: { color: theme.text, formatter: formatVolumeTick }, splitLine: { show: false } }
      ],
      dataZoom: [{ type: 'inside', xAxisIndex: [0, 1], start: Math.max(0, 100 - 12000 / rows.length) }],
      series: [
        { name: '收盘价', type: 'line', showSymbol: false, smooth: false, data: rows.map((row) => row[4]), xAxisIndex: 0, yAxisIndex: 0 },
        { name: '成交量', type: 'bar', data: rows.map((row) => row[5]), xAxisIndex: 1, yAxisIndex: 1, itemStyle: { opacity: 0.6 } }
      ]
    }, true);
  }

  function renderFinancialChart() {
    const element = document.getElementById('stockFinancialChart');
    const state = document.getElementById('stockFinancialState');
    const field = document.getElementById('stockFinancialMetric').value;
    const series = financialRecords
      .filter((record) => record.metrics?.[field] !== null && record.metrics?.[field] !== undefined)
      .sort((a, b) => a.date.localeCompare(b.date));
    if (!series.length) {
      if (charts.financial) charts.financial.clear();
      else showChartEmpty(element, `暂无「${metricLabel(field)}」数据`);
      setState(state, `暂无「${metricLabel(field)}」历史数据。`, 'empty');
      return;
    }
    setState(state, `${metricLabel(field)} · ${series.length} 个报告期`);
    if (!charts.financial) { element.replaceChildren(); charts.financial = echarts.init(element); }
    const theme = chartTheme();
    const unit = metricUnit(field);
    charts.financial.setOption({
      animation: false,
      color: [theme.line],
      grid: { left: 72, right: 24, top: 24, bottom: 34 },
      tooltip: { trigger: 'axis', valueFormatter: (value) => formatMetricValue(value, unit) },
      xAxis: { type: 'category', data: series.map((record) => record.date), axisLabel: { color: theme.text, hideOverlap: true }, axisLine: { lineStyle: { color: theme.border } } },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { color: theme.text, formatter: (value) => formatMetricValue(value, unit) },
        splitLine: { lineStyle: { color: theme.border } }
      },
      series: [{ name: metricLabel(field), type: 'line', showSymbol: true, data: series.map((record) => record.metrics[field]) }]
    }, true);
  }

  function openStock(code) {
    selected.stockCode = code;
    document.getElementById('stockDetailCode').value = code;
    activateView('stock');
    loadStock(code);
  }

  async function loadStock(code) {
    const token = ++stockLoadToken; // 本次请求序号；过期响应据此丢弃
    const detailState = document.getElementById('stockDetailState');
    const financialState = document.getElementById('stockFinancialState');
    document.getElementById('stockDetailSubtitle').textContent = `${code} · 前复权日线、财务指标与历史行情明细`;
    loaded.add('stock');
    setState(detailState, '加载日线中...');
    setState(financialState, '加载财务数据中...');
    const end = new Date();
    const start = new Date(end);
    start.setFullYear(start.getFullYear() - 2);
    const formatDate = (date) => [date.getFullYear(), String(date.getMonth() + 1).padStart(2, '0'), String(date.getDate()).padStart(2, '0')].join('');
    const dailyPath = `/api/stocks/data/daily?code=${code}&adjust=qfq&data_source=database&start_date=${formatDate(start)}&end_date=${formatDate(end)}`;

    const dailyRequest = getJson(dailyPath).then((rows) => {
      if (token !== stockLoadToken) return; // 已被更新的查询取代，丢弃
      if (!Array.isArray(rows)) throw new Error(rows.error || '日线响应格式不正确');
      setPriceChart(rows);
      if (rows.length) setState(detailState, `日线 ${rows[0][0]} 至 ${rows[rows.length - 1][0]} · ${rows.length} 个交易日`);
    }).catch((error) => {
      if (token !== stockLoadToken) return;
      setState(detailState, `${error.message}。请重试。`, 'error');
    });

    const financialRequest = getJson(`/api/stocks/analysis/stocks/${code}/financials`).then((data) => {
      if (token !== stockLoadToken) return; // 已被更新的查询取代，丢弃
      financialRecords = data.records || [];
      renderFinancialChart();
    }).catch((error) => {
      if (token !== stockLoadToken) return;
      setState(financialState, `${error.message}。请重试。`, 'error');
    });

    await Promise.all([dailyRequest, financialRequest, loadDetailTable(code)]);
    if (token !== stockLoadToken) return;
    charts.price?.resize();
    charts.financial?.resize();
  }

  // ---------- 行情明细表（原「查询 → 历史行情查询」并入此处） ----------
  // 后端按日期升序返回；页面默认倒序，第一页就能看到最近的交易日。
  const detailTable = { rows: [], page: 1, pageSize: 20, sortDir: 'desc' };

  function sortedDetailRows() {
    const direction = detailTable.sortDir === 'asc' ? 1 : -1;
    return detailTable.rows
      .slice()
      .sort((a, b) => String(a[0] ?? '').localeCompare(String(b[0] ?? '')) * direction);
  }

  function fmtNum(v, digits = 2) {
    if (v == null || v === '') return '--';
    const n = Number(v);
    if (!Number.isFinite(n)) return String(v);
    return n.toLocaleString('zh-CN', { minimumFractionDigits: digits, maximumFractionDigits: digits });
  }

  function setDefaultDetailDates() {
    const end = new Date();
    const start = new Date();
    start.setMonth(start.getMonth() - 6);
    const toVal = (d) => [d.getFullYear(), String(d.getMonth() + 1).padStart(2, '0'), String(d.getDate()).padStart(2, '0')].join('-');
    const s = document.getElementById('stockDetailStartDate');
    const e = document.getElementById('stockDetailEndDate');
    if (s && !s.value) s.value = toVal(start);
    if (e && !e.value) e.value = toVal(end);
  }

  function renderDetailTable() {
    const body = document.getElementById('stockDetailTable');
    if (!body) return;
    const rows = sortedDetailRows();
    const size = detailTable.pageSize;
    const totalPages = Math.max(1, Math.ceil(rows.length / size));
    const page = Math.min(Math.max(1, detailTable.page), totalPages);
    detailTable.page = page;
    const slice = rows.slice((page - 1) * size, page * size);
    if (!slice.length) {
      body.innerHTML = '<tr><td colspan="8" class="muted" style="text-align:center; padding:18px;">暂无数据</td></tr>';
    } else {
      // 后端行序：[date, open, high, low, close, volume, amount, turnover]
      body.innerHTML = slice.map((row) => {
        const [date, open, high, low, close, volume, amount, turnover] = row;
        return `<tr>
          <td>${date ?? '-'}</td>
          <td>${fmtNum(open)}</td>
          <td>${fmtNum(high)}</td>
          <td>${fmtNum(low)}</td>
          <td>${fmtNum(close)}</td>
          <td>${fmtNum(volume, 0)}</td>
          <td>${fmtNum(amount)}</td>
          <td>${fmtNum(turnover)}</td>
        </tr>`;
      }).join('');
    }
    const totalEl = document.getElementById('stockDetailListTotal');
    const infoEl = document.getElementById('stockDetailPageInfo');
    const prevBtn = document.getElementById('stockDetailPrev');
    const nextBtn = document.getElementById('stockDetailNext');
    const sizeSel = document.getElementById('stockDetailPageSize');
    if (totalEl) totalEl.textContent = `共 ${rows.length} 条`;
    if (infoEl) infoEl.textContent = `第 ${page} / ${totalPages} 页`;
    if (prevBtn) prevBtn.disabled = page <= 1;
    if (nextBtn) nextBtn.disabled = page >= totalPages;
    if (sizeSel && String(size) !== sizeSel.value) sizeSel.value = String(size);
  }

  async function loadDetailTable(code = selected.stockCode) {
    const token = ++detailLoadToken; // 本次请求序号；过期响应据此丢弃
    const body = document.getElementById('stockDetailTable');
    const stateEl = document.getElementById('stockDetailTableState');
    if (!body) return;
    if (!code) {
      detailTable.rows = [];
      renderDetailTable();
      setState(stateEl, '请先在上方输入股票代码。', 'empty');
      return;
    }
    const start = document.getElementById('stockDetailStartDate')?.value || '';
    const end = document.getElementById('stockDetailEndDate')?.value || '';
    const adjust = document.getElementById('stockDetailAdjust')?.value || 'qfq';
    const params = new URLSearchParams({ code, adjust, data_source: 'database' });
    if (start) params.set('start_date', start);
    if (end) params.set('end_date', end);
    setState(stateEl, '加载行情明细中...');
    try {
      const rows = await getJson(`/api/stocks/data/daily?${params.toString()}`);
      if (token !== detailLoadToken) return; // 已被更新的查询取代，丢弃
      if (!Array.isArray(rows)) throw new Error(rows.error || '行情明细响应格式不正确');
      detailTable.rows = rows;
      detailTable.page = 1;
      renderDetailTable();
      setState(stateEl, rows.length ? `共 ${rows.length} 个交易日` : '该区间暂无行情数据。', rows.length ? '' : 'empty');
    } catch (error) {
      if (token !== detailLoadToken) return; // 过期响应的错误也不展示
      detailTable.rows = [];
      renderDetailTable();
      setState(stateEl, `${error.message}。请重试。`, 'error');
    }
  }

  viewButtons.forEach((button) => button.addEventListener('click', () => activateView(button.dataset.analysisView)));
  root.querySelector('[role="tablist"]')?.addEventListener('keydown', (event) => {
    const currentIndex = viewButtons.indexOf(document.activeElement);
    if (currentIndex < 0 || !['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return;
    event.preventDefault();
    const nextIndex = event.key === 'Home' ? 0
      : event.key === 'End' ? viewButtons.length - 1
        : (currentIndex + (event.key === 'ArrowRight' ? 1 : -1) + viewButtons.length) % viewButtons.length;
    viewButtons[nextIndex].focus();
    activateView(viewButtons[nextIndex].dataset.analysisView);
  });
  document.getElementById('stockMarketRefresh')?.addEventListener('click', () => loadMarketOverview(true));
  document.getElementById('stockIndustryRefresh')?.addEventListener('click', () => loadIndustries(true));
  document.getElementById('stockStyleRefresh')?.addEventListener('click', () => loadStyles(true));
  document.getElementById('stockEtfRefresh')?.addEventListener('click', () => loadEtfs(true));
  document.getElementById('stockEtfSearch')?.addEventListener('input', (event) => {
    etfPanel.query = event.target.value || '';
    applyEtfFilters(true);
  });
  document.getElementById('stockEtfSort')?.addEventListener('change', (event) => {
    etfPanel.sort = event.target.value || 'amount';
    applyEtfFilters(true);
  });
  document.querySelectorAll('[data-etf-market]').forEach((chip) => {
    chip.addEventListener('click', () => {
      etfPanel.market = chip.dataset.etfMarket || '';
      document.querySelectorAll('[data-etf-market]').forEach((other) => {
        other.classList.toggle('is-active', other === chip);
      });
      applyEtfFilters(true);
    });
  });
  document.getElementById('stockEtfMore')?.addEventListener('click', () => {
    etfPanel.visible += ETF_PAGE_SIZE;
    renderEtfList();
  });
  document.getElementById('stockConstituentRefresh')?.addEventListener('click', () => {
    const row = root.querySelector(`[data-industry-code="${CSS.escape(selected.industryCode)}"]`);
    if (selected.industryCode) loadIndustryStocks(selected.industryCode, row?.querySelector('.stock-industry-name')?.textContent || selected.industryCode, true);
  });
  document.getElementById('stockDetailForm')?.addEventListener('submit', (event) => {
    event.preventDefault();
    const code = document.getElementById('stockDetailCode').value.trim();
    if (!/^\d{6}$/.test(code)) {
      setState(document.getElementById('stockDetailState'), '请输入 6 位数字股票代码。', 'error');
      return;
    }
    selected.stockCode = code;
    loadStock(code);
  });
  document.getElementById('stockFinancialMetric')?.addEventListener('change', renderFinancialChart);
  document.getElementById('stockDetailTableQuery')?.addEventListener('click', () => loadDetailTable());
  document.getElementById('stockDetailAdjust')?.addEventListener('change', () => loadDetailTable());
  document.getElementById('stockDetailStartDate')?.addEventListener('change', () => loadDetailTable());
  document.getElementById('stockDetailEndDate')?.addEventListener('change', () => loadDetailTable());
  document.getElementById('stockDetailPageSize')?.addEventListener('change', (event) => {
    detailTable.pageSize = parseInt(event.target.value, 10) || 20;
    detailTable.page = 1;
    renderDetailTable();
  });
  document.getElementById('stockDetailPrev')?.addEventListener('click', () => { detailTable.page -= 1; renderDetailTable(); });
  document.getElementById('stockDetailNext')?.addEventListener('click', () => { detailTable.page += 1; renderDetailTable(); });
  document.getElementById('stockDetailDateSort')?.addEventListener('click', (event) => {
    const header = event.currentTarget;
    detailTable.sortDir = detailTable.sortDir === 'desc' ? 'asc' : 'desc';
    detailTable.page = 1;
    const ascending = detailTable.sortDir === 'asc';
    header.setAttribute('aria-sort', ascending ? 'ascending' : 'descending');
    const caret = header.querySelector('.sort-caret');
    if (caret) caret.className = `sort-caret ${ascending ? 'ri-arrow-up-s-line' : 'ri-arrow-down-s-line'}`;
    renderDetailTable();
  });
  window.addEventListener('resize', () => {
    charts.price?.resize();
    charts.financial?.resize();
    charts.style?.resize();
    charts.etf?.resize();
  });
  // 主题切换（data-theme）时按新配色重绘图表，避免暗色下图表仍是浅色主题
  new MutationObserver(() => {
    if (priceRows.length) setPriceChart(priceRows);
    if (financialRecords.length) renderFinancialChart();
    if (stylePanel.points.length) renderStyleChart(stylePanel.points, stylePanel.selectedName);
    if (etfPanel.points.length) renderEtfChart(etfPanel.points, etfPanel.selectedName);
  }).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });

  buildMetricSelect();
  setDefaultDetailDates();
  window.activateStockAnalysisView = activateView;
  activateView('market');
})();
