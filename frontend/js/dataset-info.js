/**
 * 数据说明浮窗：卡片标题旁的「?」图标，点击后弹出这块数据到底是什么。
 *
 * 为什么不用浏览器原生 title：原生提示只能显示一行文字、不能换行、样式不可控，
 * 且在触屏上根本触发不了。这里的说明是结构化的（内容 / 表 / 字段 / 数据源 / 频率），
 * 用浮层呈现，长文本可读，也能在窄屏上滚动。
 *
 * 说明内容集中在本文件的 DATASET_INFO 里，与页面上的图标通过 data-info-key 关联。
 * 事实来源：backend/db/sql/*.sql（表结构）、stocks/tasks/*（抓取链路）、
 * global_config/data_fetch.py（数据源与降级顺序）。
 */
(function initDatasetInfo() {
  const DATASET_INFO = {
    stock_daily: {
      title: '股票日线',
      summary: 'A 股全部上市股票的开盘价、收盘价、最高最低价、成交量额与换手率，按交易日一条记录。这是全系统的基础行情表，复权视图、财务分析与数据集发布都以它为底。',
      rows: [
        ['存放表', 'stock_daily'],
        ['字段', 'code、date、open、close、high、low、volume、amount、turnover'],
        ['数据源', '东财 clist 全市场分页快照（主，一次取完约 5500 只）；逐股兜底仍走新浪 stock_zh_a_daily（主）/ 东财 stock_zh_a_hist / 腾讯，按权重随机排序逐个降级'],
        ['覆盖', '约 5577 只在市 A 股（沪 2318 / 深 2905 / 北 354），已确认退市的除外'],
        ['更新方式', '15:45 全市场快照写入独立批次并装载；16:30 逐股增量保持开启，只补快照没覆盖到的缺口'],
        ['复权', 'stock_daily_qfq_v / stock_daily_hfq_v 两个视图按 fq_factor 表做 ASOF 换算，不另存一份'],
      ],
    },
    index_daily: {
      title: '指数日线',
      summary: '上证、深证、北交所等市场指数的日线行情。注意与「申万指数」不同：这里存的是交易所发布的市场指数，不是行业指数。',
      rows: [
        ['存放表', 'index_daily'],
        ['字段', 'code、name、date、open、close、high、low、volume'],
        ['数据源', '新浪 stock_zh_index_spot_sina 取指数目录，stock_zh_index_daily 取日线'],
        ['特点', '新浪一次返回全部历史，本地按每个指数已有的最新日期截断后再写，已入库的区间不重复抓'],
        ['更新方式', '每天 16:40 生成增量任务；队列跑空后装载进 ClickHouse'],
      ],
    },
    etf_daily: {
      title: 'ETF 日线',
      summary: '场内基金（ETF）的日线行情，含涨跌幅与振幅。字段口径与股票日线略有差异——这里没有换手率，多了振幅和涨跌幅。',
      rows: [
        ['存放表', 'etf_daily'],
        ['字段', 'code、date、open、close、high、low、volume、amount、amplitude、pct_change'],
        ['数据源', '新浪 fund_etf_hist_sina（主），东财 fund_etf_hist_em（兜底）'],
        ['覆盖', '1710 余只，逐只抓取'],
        ['更新方式', '每天 18:30 生成增量任务；「全量回填」则从指定起点重拉全部历史'],
      ],
    },
    fq_factor: {
      title: '复权因子',
      summary: '分红送转前后价格的换算系数。前复权因子把历史价拉到当前价可比，后复权因子反过来把当前价拉到历史价可比。复权日线视图靠它做换算，原始行情表本身不被改动。',
      rows: [
        ['存放表', '股票 fq_factor；ETF etf_fq_factor'],
        ['字段', 'code、date、qfq、hfq'],
        ['数据源', '股票：新浪 stock_zh_a_daily 的 qfq-factor / hfq-factor 参数（V8 解密链路，跑在 spawn 子进程池里隔离）'],
        ['ETF 算法', '优先用新浪 qfq.js / hfq.js 的 s/u 事件直接算因子，新浪失败才回退东财复权行情换算'],
        ['口径', 'qfq = 不复权收盘 ÷ 前复权收盘，hfq = 后复权收盘 ÷ 不复权收盘；换算在视图里做'],
        ['更新方式', '股票因子每周六或过期时刷新；ETF 因子每周六 19:30 自动刷新'],
      ],
    },
    stock_fin: {
      title: '财务数据',
      summary: '个股财务指标（营收、利润、每股指标、现金流、资产负债等 80 个字段），按报告期一条记录。数据源是新浪三大报表与关键指标摘要，并记录每期报告的可见交易日。',
      rows: [
        ['存放表', 'stock_fin'],
        ['字段', 'code、date，加 80 个指标列：CM_（主要指标）17 个、PSI_（每股指标）17 个、FR_（盈利能力）8 个、PCP_（营运能力）16 个、GCP_（成长能力）6 个、OCP_（偿债能力）9 个、EQL_（估值）7 个；另有 raw_ 开头的三大报表原始科目 4 个，以及 visible_date、pit_status、source_updated_at、source_publish_date 四列'],
        ['主键', '(code, date)，按 toYYYYMM(date) 分区'],
        ['数据源', 'akshare stock_financial_report_sina（新浪三大报表）+ stock_financial_abstract（关键指标摘要），逐只抓取'],
        ['可见时点', 'visible_date 是该期报告可用于交易信号的最早交易日，取「法定最后披露日」与「年差修正后的新浪更新日期」中更早者，再顺延到下一个交易日；pit_status 标记可信度（verified / approx / unverifiable）。新浪的公告日期已知按财年循环错位，不参与计算'],
        ['缺失值', '指标列均为 Nullable，缺失是 NULL 而不是 0 —— 早期版本把缺失落成 0，导致「没有披露数据」与「数值为零」无法区分'],
        ['更新方式', '手动触发。财务一季更新一次，不做每日调度；界面「财务数据更新」卡片提供「增量刷新」（只抓报告期落后的股票）与「全量重抓」两个入口'],
      ],
    },
    stock_index: {
      title: '指数成份',
      summary: '指数与其成分股的对应关系，一个指数有多只成分股。分析页的行业/指数成分股列表读的是这张表。',
      rows: [
        ['存放表', 'stock_index'],
        ['字段', 'code（成分股代码）、name（成分股名称）、index_code（指数代码）、index_name（指数名称）'],
        ['数据源', 'akshare index_stock_cons_csindex（中证），失败回退 index_stock_cons'],
        ['更新方式', '每天 20:30 生成补缺任务，默认只补本地缺失的指数；勾选「强制刷新」则重抓全部'],
      ],
    },
    dataset_publish: {
      title: '数据集发布',
      summary: '把行情、指数、行业、维表和财务数据发布为不可变的 Manifest 版本。发布前统一执行覆盖与质量门禁，失败项可在数据集中心定向重试。',
      rows: [
        ['产出', '6 个发布数据集：A股日线、ETF 日线、股票基础维度、申万行业、指数日线、财务数据'],
        ['版本号', '取最新完整交易日（YYYY-MM-DD）。同一天重复运行视为已发布，直接跳过'],
        ['内容', '覆盖区间、行数（rowCounts）、质量状态（qualityStatus）、DDL 摘要哈希、各复权方式对应的表名'],
        ['质量检查', '校验行数、字段投影与覆盖区间，不达标时拒绝发布并抛错'],
        ['更新方式', '每天 07:00 自动发布；数据集中心手动发布与自动发布共用同一条链路'],
      ],
    },
    stock_daily_full: {
      title: '股票日线 · 全量重建',
      summary: '把全部股票的日线重新抓一遍入队，不判断本地有没有缺口。只在首次建库或数据损坏后使用。',
      rows: [
        ['与增量的区别', '增量只补缺口；全量重建对每只股票重抓全部历史'],
        ['耗时', '4800 余只全量重抓，耗时很长'],
        ['注意', '只入队不执行；要到「任务队列更新」里启动队列才开始抓'],
      ],
    },
    index_daily_full: {
      title: '指数日线 · 全量重建',
      summary: '把全部指数日线重新抓一遍入队。因为新浪一次返回全部历史，通常几分钟内完成。',
      rows: [
        ['与增量的区别', '增量按每个指数已有的最新日期截断；全量重建无视本地状态'],
        ['落地方式', '写 CSV 后由队列跑空时自动装载进 index_daily'],
        ['注意', '只入队不执行'],
      ],
    },
  };

  let currentPopup = null;

  function closePopup() {
    if (currentPopup) {
      currentPopup.remove();
      currentPopup = null;
    }
  }

  function buildPopup(anchor, info) {
    const popup = document.createElement('div');
    popup.className = 'dataset-info-popup';
    popup.setAttribute('role', 'dialog');
    popup.setAttribute('aria-label', `${info.title}说明`);

    const rows = (info.rows || [])
      .map(([label, value]) => `
        <div class="dataset-info-row">
          <dt>${escapeHtml(label)}</dt>
          <dd>${escapeHtml(value)}</dd>
        </div>`)
      .join('');

    popup.innerHTML = `
      <div class="dataset-info-head">
        <strong>${escapeHtml(info.title)}</strong>
        <button class="dataset-info-close" type="button" aria-label="关闭">&times;</button>
      </div>
      <p class="dataset-info-summary">${escapeHtml(info.summary)}</p>
      <dl class="dataset-info-rows">${rows}</dl>`;

    popup.querySelector('.dataset-info-close').addEventListener('click', closePopup);
    return popup;
  }

  function openPopup(anchor) {
    const key = anchor.dataset.infoKey;
    const info = DATASET_INFO[key];
    if (!info) return;
    closePopup();

    const popup = buildPopup(anchor, info);
    document.body.appendChild(popup);
    currentPopup = popup;

    // 贴着图标定位；贴近视口边缘时收回，避免被裁掉。
    const rect = anchor.getBoundingClientRect();
    const popupRect = popup.getBoundingClientRect();
    const margin = 8;
    let left = rect.left;
    let top = rect.bottom + 6;
    if (left + popupRect.width > window.innerWidth - margin) {
      left = Math.max(margin, window.innerWidth - popupRect.width - margin);
    }
    if (top + popupRect.height > window.innerHeight - margin) {
      top = Math.max(margin, window.innerHeight - popupRect.height - margin);
    }
    popup.style.left = `${left + window.scrollX}px`;
    popup.style.top = `${top + window.scrollY}px`;

    popup.querySelector('.dataset-info-close').focus();
  }

  // 事件委托：卡片是动态渲染的，直接绑在图标上会漏。
  document.addEventListener('click', (event) => {
    const anchor = event.target.closest('[data-info-key]');
    if (anchor) {
      event.preventDefault();
      event.stopPropagation();
      openPopup(anchor);
      return;
    }
    if (currentPopup && !currentPopup.contains(event.target)) closePopup();
  });

  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') closePopup();
  });

  window.addEventListener('resize', closePopup);
  // 滚动时关闭：浮窗是 fixed 定位，滚动后会与图标脱节。
  window.addEventListener('scroll', closePopup, true);
})();
