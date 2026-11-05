/**
 * 市场数据页模块（按 IIFE 分段，各段独立初始化）。
 *
 * 分段：申万分类/指数更新(initSwData)、更新健康热力图(initHeatmap)、
 * 侧栏标签导航(initTabs)、任务监控(initTaskMonitor)。
 *
 * 对外暴露（供 analysis-dashboard.js 调用）：window.exportHeatmap、
 * window.refreshHealthBoard、window.showHealthIdle。
 * 依赖全局：API_BASE、qs/qsa、toast、MemoryManager、escapeHtml、
 * window.showConfirmDialog、echarts；数据更新进度刷新依赖 status-update.js
 * 暴露的 window.pollProgress。
 */

// 申万数据功能实现
(function initSwData() {
  console.log('初始化申万数据功能');
  
  // 选项卡切换逻辑
  const swTabs = document.querySelectorAll('#sw_data .tab-btn');
  swTabs.forEach(tab => {
    tab.addEventListener('click', () => {
      const tabId = tab.getAttribute('data-tab');
      
      // 移除所有选项卡和内容的active类
      swTabs.forEach(t => t.classList.remove('active'));
      document.querySelectorAll('#sw_data .tab-content').forEach(content => {
        content.classList.remove('active');
      });
      
      // 添加当前选项卡和内容的active类
      tab.classList.add('active');
      const contentEl = document.getElementById(tabId);
      if (contentEl) {
        contentEl.classList.add('active');
        console.log(`切换到选项卡: ${tabId}`);
      } else {
        console.error(`未找到选项卡内容: ${tabId}`);
      }
    });
  });
  
  // 申万指数更新（akshare）：开始 / 停止 / 状态轮询
  (function initSwIndexUpdate() {
    const startBtn = qs('#swIndexStartBtn');
    if (!startBtn) return;
    const stopBtn = qs('#swIndexStopBtn');
    const refreshBtn = qs('#swIndexRefreshBtn');
    const msgEl = qs('#swIndexMessage');
    const progressEl = qs('#swIndexProgress');
    const barEl = qs('#swIndexProgressBar');
    const textEl = qs('#swIndexProgressText');
    let timer = null;

    function applyState(s) {
      const total = s.total || 0, done = s.done || 0;
      barEl.style.width = total ? `${Math.round(done / total * 100)}%` : '0%';
      const range = s.start_date && s.end_date ? `${s.start_date} ~ ${s.end_date}` : '';
      const failed = Array.isArray(s.failed) && s.failed.length ? `  失败层级: ${s.failed.join('、')}` : '';
      textEl.textContent = `${done}/${total}  已写 ${s.rows || 0} 行  ${s.current || ''}  ${range}${failed}`;
      msgEl.textContent = s.message || '';
      startBtn.disabled = !!s.running;
      stopBtn.disabled = !s.running;
      progressEl.style.display = (s.running || s.started_at) ? 'block' : 'none';
    }

    function schedule() {
      if (timer) clearTimeout(timer);
      timer = setTimeout(refresh, 1500);
    }

    async function refresh() {
      try {
        const res = await fetch(`${API_BASE}/api/stocks/sw/index/status`);
        const data = await res.json();
        const s = data.data || {};
        applyState(s);
        if (s.running) schedule();
        return s;
      } catch (e) { return {}; }
    }

    startBtn.addEventListener('click', async () => {
      startBtn.disabled = true;
      try {
        // 起点放查询串：不带请求体 → 浏览器按「简单请求」处理，不触发 CORS 预检。
        // 留空则沿用增量口径（各指数从自己已有的最新日期继续）。
        let endpoint = `${API_BASE}/api/stocks/sw/index/update`;
        const startDate = qs('#swIndexStartDate')?.value;
        if (startDate) endpoint += `?start=${encodeURIComponent(startDate)}`;
        const res = await fetch(endpoint, { method: 'POST' });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const data = await res.json();
        msgEl.textContent = data.message || '';
        if (data.started) { progressEl.style.display = 'block'; schedule(); }
        else startBtn.disabled = false;
      } catch (e) {
        msgEl.textContent = `启动失败: ${e.message}`;
        startBtn.disabled = false;
      }
    });

    stopBtn.addEventListener('click', async () => {
      stopBtn.disabled = true;
      try { await fetch(`${API_BASE}/api/stocks/sw/index/stop`, { method: 'POST' }); } catch (e) {}
      refresh();
    });
    refreshBtn?.addEventListener('click', refresh);

    refresh();  // 进入页面时恢复进度
  })();

  // 生成申万分类数据
  qs('#generateSwClassification')?.addEventListener('click', async (event) => {
    const button = event.currentTarget;
    const resultEl = qs('#swClassificationResult');
    button.disabled = true;
    let step = '分类数据更新';
    try {
      resultEl.textContent = '步骤 1/2：正在更新行业分类与估值...';
      const generateResponse = await fetch(`${API_BASE}/api/stocks/sw/generate`, {
        method: 'POST'
      });
      if (!generateResponse.ok) {
        throw new Error(`分类更新接口返回 HTTP ${generateResponse.status}`);
      }
      const generated = await generateResponse.json();
      if (generated.success === false) {
        throw new Error(generated.message || '分类数据更新失败');
      }

      step = '股票行业归属同步';
      resultEl.textContent = '步骤 1/2：分类与估值已更新。步骤 2/2：正在同步股票行业归属...';
      const syncResponse = await fetch(`${API_BASE}/api/stocks/sw/sync_industry_stocks`, {
        method: 'POST'
      });
      if (!syncResponse.ok) {
        throw new Error(`行业归属同步接口返回 HTTP ${syncResponse.status}`);
      }
      const synced = await syncResponse.json();
      if (!synced.success) {
        throw new Error(synced.message || '股票行业归属同步失败');
      }

      const counts = synced.data || {};
      resultEl.replaceChildren();
      [
        `步骤 1/2：${generated.message || '行业分类与估值已更新'}`,
        `步骤 2/2：行业 ${counts.industry_count ?? '-'} 个，股票 ${counts.stock_count ?? 0} 只，重复 ${counts.duplicate_count ?? 0} 只，失败行业 ${counts.failed_count ?? 0} 个`
      ].forEach((message) => {
        const line = document.createElement('div');
        line.textContent = message;
        resultEl.appendChild(line);
      });
    } catch (error) {
      console.error(`${step}失败:`, error);
      resultEl.textContent = `${step}失败: ${error.message}`;
    } finally {
      button.disabled = false;
    }
  });
  
  // 查询申万分类数据
  qs('#querySwClassification')?.addEventListener('click', async () => {
    try {
      const resultEl = qs('#swClassificationResult');
      resultEl.textContent = '正在查询分类数据...';
      
      const response = await fetch(`${API_BASE}/api/stocks/sw/classification`);
      
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      
      const responseData = await response.json();
      // 处理数据并渲染树形结构
      if (responseData && Array.isArray(responseData.data)) {
        console.log('查询到分类数据:', responseData.data.length, '条');
        // 创建树形结构
        const treeData = buildSwClassificationTree(responseData.data);
          
        // 提取三级行业编号代码
        const thirdLevelIndustries = extractThirdLevelIndustries(treeData);
        console.log('提取的三级行业编号:', thirdLevelIndustries);
          
          // 默认收起查询结果，避免一次性铺开大量分类节点。
          renderSwClassificationResult(resultEl, treeData, thirdLevelIndustries, responseData.data.length);
      } else {
        resultEl.textContent = JSON.stringify(responseData, null, 2);
      }
    } catch (error) {
      console.error('查询分类数据失败:', error);
      qs('#swClassificationResult').textContent = `查询失败: ${error.message}`;
    }
  });

  // 提取三级行业编号代码
  function extractThirdLevelIndustries(treeData) {
    const thirdLevelCodes = [];
    
    // 遍历树形结构，找出三级行业
    function traverse(node, level = 0) {
      // 申万分类通常为三级结构，这里假设没有子节点的节点是三级行业
      // 或者可以通过行业代码格式来判断
      const isThirdLevel = !node.children || node.children.length === 0;
      
      if (isThirdLevel && level === 2) {
        thirdLevelCodes.push(node.id);
      }
      
      // 继续遍历子节点
      if (node.children && node.children.length > 0) {
        node.children.forEach(child => traverse(child, level + 1));
      }
    }
    
    // 从根节点开始遍历
    treeData.forEach(node => traverse(node));
    return thirdLevelCodes;
  }

  function renderSwClassificationResult(resultEl, treeData, thirdLevelIndustries, totalCount) {
    resultEl.innerHTML = '';

    const resultCard = document.createElement('div');
    resultCard.className = 'sw-classification-result-card';

    const headerEl = document.createElement('div');
    headerEl.className = 'sw-classification-result-header';

    const summaryEl = document.createElement('div');
    summaryEl.innerHTML = `
      <strong>查询完成</strong>
      <span>分类 ${totalCount} 条，三级行业 ${thirdLevelIndustries.length} 个</span>
    `;

    const toggleBtn = document.createElement('button');
    toggleBtn.className = 'btn outline sw-classification-toggle';
    toggleBtn.type = 'button';
    toggleBtn.textContent = '展开分类明细';

    headerEl.appendChild(summaryEl);
    headerEl.appendChild(toggleBtn);
    resultCard.appendChild(headerEl);

    const bodyEl = document.createElement('div');
    bodyEl.className = 'sw-classification-result-body collapsed';
    bodyEl.innerHTML = renderSwClassificationTree(treeData);
    resultCard.appendChild(bodyEl);
    resultEl.appendChild(resultCard);

    addTreeToggleFunctionality(bodyEl);
    showThirdLevelIndustries(thirdLevelIndustries);

    toggleBtn.addEventListener('click', () => {
      const isCollapsed = bodyEl.classList.toggle('collapsed');
      toggleBtn.textContent = isCollapsed ? '展开分类明细' : '收起分类明细';
    });
  }
  
  // 显示三级行业编号
  function showThirdLevelIndustries(industryCodes) {
    const resultEl = qs('#swClassificationResult');
    const previewCount = 24;
    const previewCodes = industryCodes.slice(0, previewCount);
    const hiddenCount = Math.max(0, industryCodes.length - previewCodes.length);
    
    // 创建一个容器来显示三级行业编号
    const thirdLevelContainer = document.createElement('div');
    thirdLevelContainer.className = 'third-level-industries';
    thirdLevelContainer.style.marginTop = '20px';
    thirdLevelContainer.style.padding = '15px';
    thirdLevelContainer.style.backgroundColor = 'var(--panel)';
    thirdLevelContainer.style.borderRadius = '4px';
    
    // 添加标题
    const titleEl = document.createElement('h3');
    titleEl.textContent = `三级行业编号代码（共 ${industryCodes.length} 个）`;
    titleEl.style.marginTop = '0';
    thirdLevelContainer.appendChild(titleEl);

    const hintEl = document.createElement('div');
    hintEl.className = 'third-level-industries-hint';
    hintEl.textContent = hiddenCount > 0
      ? `默认展示前 ${previewCodes.length} 个，剩余 ${hiddenCount} 个可展开查看。`
      : '已展示全部三级行业编号。';
    thirdLevelContainer.appendChild(hintEl);
    
    // 添加编号列表
    const codesListEl = document.createElement('div');
    codesListEl.className = 'third-level-code-list';
    const renderCodes = (codes) => {
      codesListEl.innerHTML = '';
      codes.forEach(code => {
        const codeEl = document.createElement('span');
        codeEl.className = 'third-level-code-chip';
        codeEl.textContent = code;
        codesListEl.appendChild(codeEl);
      });
    };
    renderCodes(previewCodes);
    thirdLevelContainer.appendChild(codesListEl);

    if (hiddenCount > 0) {
      const toggleCodesBtn = document.createElement('button');
      toggleCodesBtn.className = 'btn outline third-level-toggle';
      toggleCodesBtn.type = 'button';
      toggleCodesBtn.textContent = `显示全部 ${industryCodes.length} 个编号`;
      toggleCodesBtn.style.marginTop = '10px';
      let expanded = false;
      toggleCodesBtn.addEventListener('click', () => {
        expanded = !expanded;
        renderCodes(expanded ? industryCodes : previewCodes);
        toggleCodesBtn.textContent = expanded ? '收起编号列表' : `显示全部 ${industryCodes.length} 个编号`;
      });
      thirdLevelContainer.appendChild(toggleCodesBtn);
    }
    
    // 添加同步按钮
    const callApiBtn = document.createElement('button');
    callApiBtn.className = 'btn primary';
    callApiBtn.textContent = '同步股票行业归属';
    callApiBtn.style.marginTop = '15px';
    callApiBtn.onclick = async () => {
      // 禁用按钮防止重复点击
      callApiBtn.disabled = true;
      callApiBtn.textContent = '同步中...';
      
      // 创建结果显示区域
      const resultsContainer = document.createElement('div');
      resultsContainer.className = 'api-results';
      resultsContainer.style.marginTop = '15px';
      resultsContainer.style.padding = '10px';
      resultsContainer.style.backgroundColor = 'var(--surface)';
      resultsContainer.style.borderRadius = '4px';
      resultsContainer.style.border = '1px solid var(--border)';
      
      // 添加进度条容器
      const progressContainer = createProgressBar();
      resultsContainer.appendChild(progressContainer);
      
      // 添加结果标题
      const resultsTitle = document.createElement('h4');
      resultsTitle.textContent = '申万三级股票分类同步结果：';
      resultsTitle.style.marginTop = '15px';
      resultsContainer.appendChild(resultsTitle);
      
      // 添加结果列表容器
      const resultsList = document.createElement('div');
      resultsList.style.maxHeight = '300px';
      resultsList.style.overflowY = 'auto';
      resultsContainer.appendChild(resultsList);
      
      // 添加到容器
      thirdLevelContainer.appendChild(resultsContainer);
      
      try {
        // 触发后端统一同步到 sw_industry_stocks
        await syncSwIndustryStocks(industryCodes, resultsList, progressContainer);
        
        // 调用完成后更新按钮状态
        callApiBtn.textContent = '同步完成';
        callApiBtn.style.backgroundColor = 'var(--success-solid)';
      } catch (error) {
        console.error('申万三级股票分类同步失败:', error);
        callApiBtn.textContent = '同步失败，请重试';
        callApiBtn.style.backgroundColor = 'var(--danger-solid)';
        
        // 显示错误信息
        const errorEl = document.createElement('div');
        errorEl.style.color = 'red';
        errorEl.textContent = `错误: ${error.message}`;
        resultsList.appendChild(errorEl);
      } finally {
        // 允许再次点击
        setTimeout(() => {
          callApiBtn.disabled = false;
          callApiBtn.textContent = '重新同步分类';
          callApiBtn.style.backgroundColor = '';
        }, 1000);
      }
    };
    thirdLevelContainer.appendChild(callApiBtn);
    
    // 添加到结果区域
    resultEl.appendChild(thirdLevelContainer);
  }
  
  // 创建进度条
  function createProgressBar() {
    const container = document.createElement('div');
    container.className = 'progress-container';
    container.style.width = '100%';
    container.style.backgroundColor = 'var(--seg-track)';
    container.style.borderRadius = '4px';
    container.style.overflow = 'hidden';
    
    const progressBar = document.createElement('div');
    progressBar.className = 'progress-bar';
    progressBar.style.width = '0%';
    progressBar.style.height = '20px';
    progressBar.style.backgroundColor = 'var(--primary)';
    progressBar.style.transition = 'width 0.3s ease';
    
    const progressText = document.createElement('div');
    progressText.className = 'progress-text';
    progressText.style.position = 'absolute';
    progressText.style.width = '100%';
    progressText.style.textAlign = 'center';
    progressText.style.lineHeight = '20px';
    progressText.style.fontSize = '12px';
    progressText.style.color = 'var(--text)';
    progressText.textContent = '0%';
    
    container.style.position = 'relative';
    container.appendChild(progressBar);
    container.appendChild(progressText);
    
    // 保存引用以便后续更新
    container.progressBar = progressBar;
    container.progressText = progressText;
    
    return container;
  }
  
  // 更新进度条
  function updateProgressBar(progressContainer, current, total) {
    const percent = Math.round((current / total) * 100);
    progressContainer.progressBar.style.width = `${percent}%`;
    progressContainer.progressText.textContent = `${percent}% (${current}/${total})`;
  }
  
  // 统一同步申万三级股票分类到 sw_industry_stocks
  async function syncSwIndustryStocks(industryCodes, resultsList, progressContainer) {
    updateProgressBar(progressContainer, 0, 1);

    const statusEl = document.createElement('div');
    statusEl.style.marginBottom = '8px';
    statusEl.style.padding = '8px';
    statusEl.style.backgroundColor = 'var(--panel)';
    statusEl.style.borderRadius = '4px';
    statusEl.innerHTML = `<strong>同步股票行业归属</strong> - 正在处理 ${industryCodes.length} 个三级行业...`;
    resultsList.appendChild(statusEl);

    const response = await fetch(`${API_BASE}/api/stocks/sw/sync_industry_stocks`, {
      method: 'POST'
    });

    if (!response.ok) {
      throw new Error(`同步接口调用失败，状态码: ${response.status}`);
    }

    const data = await response.json();
    if (!data.success) {
      throw new Error(data.message || '同步失败');
    }

    updateProgressBar(progressContainer, 1, 1);
    statusEl.style.backgroundColor = 'var(--success-bg)';
    statusEl.innerHTML = `
      <strong>同步完成</strong><br>
      行业数量: ${data.data?.industry_count ?? industryCodes.length}<br>
      写入股票: ${data.data?.stock_count ?? 0}<br>
      重复股票: ${data.data?.duplicate_count ?? 0}<br>
      失败行业: ${data.data?.failed_count ?? 0}
    `;

    const dataEl = document.createElement('pre');
    dataEl.style.marginTop = '5px';
    dataEl.style.padding = '5px';
    dataEl.style.backgroundColor = 'var(--surface)';
    dataEl.style.border = '1px solid var(--border)';
    dataEl.style.borderRadius = '3px';
    dataEl.style.fontSize = '12px';
    dataEl.style.overflow = 'auto';
    dataEl.textContent = JSON.stringify(data, null, 2);
    statusEl.appendChild(dataEl);

    return data;
  }
  
  // 构建申万分类树结构
  function buildSwClassificationTree(data) {
    // 健壮性检查
    if (!Array.isArray(data) || data.length === 0) {
      console.warn('无效的分类数据:', data);
      return [];
    }
    
    const root = [];
    const nodeMap = {};
    
    // 首先创建所有节点的映射
    data.forEach(item => {
      const node = {
        id: item.industry_code,
        name: item.industry_name,
        children: [],
        data: item // 保存原始数据
      };
      nodeMap[node.id] = node;
      
      // 如果没有上级行业或上级行业为空字符串，认为是一级节点
      if (!item.parent_industry || item.parent_industry === '') {
        root.push(node);
      }
    });
    
    // 然后构建父子关系
    data.forEach(item => {
      const parentName = item.parent_industry;
      if (parentName && parentName !== '') {
        // 查找父节点（通过行业名称匹配）
        const parentNode = Object.values(nodeMap).find(node => node.name === parentName);
        const currentNode = nodeMap[item.industry_code];
        
        if (parentNode && currentNode) {
          parentNode.children.push(currentNode);
        }
      }
    });
    
    return root;
  }
  
  // 渲染申万分类树结构
  function renderSwClassificationTree(treeData) {
    const treeContainer = document.createElement('div');
    treeContainer.className = 'sw-classification-tree';
    
    // 处理空数据情况
    if (!treeData || treeData.length === 0) {
      treeContainer.innerHTML = '<div class="tree-empty">暂无分类数据</div>';
      return treeContainer.outerHTML;
    }
    
    function renderNode(node, level = 0) {
      const nodeEl = document.createElement('div');
      nodeEl.className = `tree-node level-${level}`;
      nodeEl.style.marginLeft = `${level * 24}px`;
      
      // 创建节点内容
      const contentEl = document.createElement('div');
      contentEl.className = 'tree-node-content';
      
      // 如果有子节点，添加展开/折叠按钮
      if (node.children && node.children.length > 0) {
        const toggleBtn = document.createElement('span');
        toggleBtn.className = 'tree-toggle-btn';
        toggleBtn.innerHTML = '▶';
        toggleBtn.setAttribute('data-level', level);
        toggleBtn.setAttribute('aria-expanded', 'false');
        contentEl.appendChild(toggleBtn);
      } else {
        // 没有子节点时添加占位符
        const placeholder = document.createElement('span');
        placeholder.style.display = 'inline-block';
        placeholder.style.width = '20px';
        contentEl.appendChild(placeholder);
      }
      
      // 添加节点文本和统计信息
      const textEl = document.createElement('span');
      textEl.className = 'tree-node-text';
      
      // 构建显示文本，包含行业名称和所有统计信息
      // 名称/代码/估值都来自接口，拼进 innerHTML 前必须转义
      let nodeText = escapeHtml(node.name);

      // 行业代码
      nodeText += ` <span class="node-metric">${escapeHtml(node.id)}</span>`;

      // 计算下一级分类个数
      const subCategoryCount = node.children ? node.children.length : 0;
      if (subCategoryCount > 0) {
        nodeText += ` <span class="sub-category-count">(子分类:${subCategoryCount})</span>`;
      }

      // 统计信息
      const stats = [];

      // 显示成份个数
      if (node.data.component_count) {
        stats.push(`成份: ${escapeHtml(node.data.component_count)}`);
      }

      // 显示TTM市盈率
      const pe = node.data.ttm_pe;
      if (pe) {
        const peClass = parseFloat(pe) > 0 && parseFloat(pe) < 30 ? 'positive' : 'negative';
        stats.push(`市盈率: <span class="node-metric ${peClass}">${escapeHtml(pe)}</span>`);
      }

      // 显示市净率
      if (node.data.pb_ratio) {
        stats.push(`市净率: ${escapeHtml(node.data.pb_ratio)}`);
      }

      // 显示股息率
      const dividend = node.data.static_dividend_yield;
      if (dividend) {
        const dividendClass = parseFloat(dividend) > 2 ? 'positive' : '';
        stats.push(`股息率: <span class="node-metric ${dividendClass}">${escapeHtml(dividend)}%</span>`);
      }
      
      // 将统计信息添加到文本中
      if (stats.length > 0) {
        nodeText += ` ${stats.join(' ')}`;
      }
      
      textEl.innerHTML = nodeText;
      contentEl.appendChild(textEl);
      nodeEl.appendChild(contentEl);
      // 移除单独的infoEl元素
      
      // 渲染子节点
      if (node.children && node.children.length > 0) {
        const childrenEl = document.createElement('div');
        childrenEl.className = 'tree-children';
        childrenEl.style.display = 'none';
        
        // 对子节点进行排序
        const sortedChildren = [...node.children].sort((a, b) => {
          // 优先按成份个数排序
          const countA = a.data.component_count || 0;
          const countB = b.data.component_count || 0;
          return countB - countA;
        });
        
        sortedChildren.forEach(child => {
          childrenEl.appendChild(renderNode(child, level + 1));
        });
        
        nodeEl.appendChild(childrenEl);
      }
      
      return nodeEl;
    }
    
    // 渲染所有根节点，并按成份个数排序
    const sortedRootNodes = [...treeData].sort((a, b) => {
      const countA = a.data.component_count || 0;
      const countB = b.data.component_count || 0;
      return countB - countA;
    });
    
    sortedRootNodes.forEach(node => {
      treeContainer.appendChild(renderNode(node));
    });
    
    return treeContainer.outerHTML;
  }
  
  // 添加树形结构展开/折叠功能
  function addTreeToggleFunctionality(root = document) {
    const toggleButtons = root.querySelectorAll('.tree-toggle-btn');
    
    // 添加展开/折叠按钮事件
    toggleButtons.forEach(btn => {
      btn.addEventListener('click', function(event) {
        event.stopPropagation(); // 防止事件冒泡
        
        const nodeEl = this.closest('.tree-node');
        const childrenEl = nodeEl.querySelector('.tree-children');
        
        if (childrenEl) {
          const isExpanded = childrenEl.style.display !== 'none';
          
          if (isExpanded) {
            // 折叠节点
            childrenEl.style.display = 'none';
            this.innerHTML = '▶';
            this.setAttribute('aria-expanded', 'false');
          } else {
            // 展开节点
            childrenEl.style.display = 'block';
            this.innerHTML = '▼';
            this.setAttribute('aria-expanded', 'true');
          }
          
          // 添加动画效果
          childrenEl.style.transition = 'all 0.3s ease';
        }
      });
    });
    
    // 添加节点点击事件，可点击节点文本展开/折叠
    root.querySelectorAll('.tree-node-content').forEach(content => {
      content.addEventListener('click', function(event) {
        // 如果点击的是展开/折叠按钮，不处理
        if (event.target.closest('.tree-toggle-btn')) {
          return;
        }
        
        const toggleBtn = this.querySelector('.tree-toggle-btn');
        if (toggleBtn) {
          toggleBtn.click(); // 触发展开/折叠按钮的点击事件
        }
      });
    });
    
    // 添加键盘导航支持
    toggleButtons.forEach(btn => {
      btn.setAttribute('tabindex', '0');
      btn.setAttribute('role', 'button');
      btn.setAttribute('aria-label', '展开/折叠节点');
      
      btn.addEventListener('keydown', function(event) {
        if (event.key === 'Enter' || event.key === ' ') {
          event.preventDefault();
          this.click();
        }
      });
    });
  }
  

  

  
})();


// 热力图分析模块
(function initHeatmap() {
  const PAGE_SIZE = 50;
  let heatmapData = null;
  let backendCounts = null;
  let backendCoverage = null;

  const STATUS_META = {
    fresh:               { cls: 'health-status-fresh',             color: '#2f9e44' },
    good:                { cls: 'health-status-good',              color: '#2f9e7d' },
    recent:              { cls: 'health-status-recent',            color: '#b78300' },
    stale:               { cls: 'health-status-stale',             color: '#c96b20' },
    lagged:              { cls: 'health-status-lagged',            color: '#cf4f36' },
    gap:                 { cls: 'health-status-gap',               color: '#d9485f' },
    suspended:           { cls: 'health-status-suspended',         color: '#2d6cdf' },
    suspended_observed:  { cls: 'health-status-suspended-observed',color: '#b26a00' },
    suspension_unknown:  { cls: 'health-status-suspension-unknown',color: '#9a6700' },
    delisted:            { cls: 'health-status-delisted',          color: '#667085' },
    unknown:             { cls: 'health-status-unknown',           color: '#7a8d9c' }
  };

  let currentHeatmapPage = 1;
  let heatmapTotalPages = 1;
  let meta = null;

  function getStatusMeta(status) {
    return STATUS_META[status] || STATUS_META.unknown;
  }

  function inferMarket(item) {
    const raw = String(item?.market || '').trim().toLowerCase();
    if (['sh', 'sz', 'bj'].includes(raw)) return raw;
    const code = String(item?.code || '');
    if (code.startsWith('6')) return 'sh';
    if (code.startsWith('0') || code.startsWith('3')) return 'sz';
    if (code.startsWith('4') || code.startsWith('8') || code.startsWith('9')) return 'bj';
    return '';
  }

  function getMarketLabel(item) {
    return { sh: '沪市', sz: '深市', bj: '北交所' }[inferMarket(item)] || '其他';
  }

  async function fetchHeatmapData() {
    const period = document.getElementById('heatmapPeriod')?.value || '10';
    const response = await fetch(`${API_BASE}/api/stocks/data/heatmap?period=${encodeURIComponent(period)}&limit=50000`);
    const backendData = await response.json().catch(() => ({}));
    if (!response.ok) {
      throw new Error(backendData.error || `HTTP ${response.status}`);
    }

    const rawData = Array.isArray(backendData.data) ? backendData.data : [];
    meta = {
      referenceDate: backendData.reference_date || null,
      referenceIsToday: !!backendData.reference_is_today,
      dataUpdateTime: backendData.data_update_time || '16:30',
      laggedThreshold: backendData.lagged_threshold ?? null,
      calendarAvailable: backendData.calendar_available !== false,
      generatedAt: backendData.generated_at || null
    };
    backendCounts = backendData.counts && typeof backendData.counts === 'object'
      ? backendData.counts
      : null;
    backendCoverage = backendData.coverage && typeof backendData.coverage === 'object'
      ? backendData.coverage
      : null;
    heatmapData = { raw: rawData, period: parseInt(period, 10), meta };
    return rawData;
  }

  function calculateStatistics(items) {
    const stats = {
      total: items.length,
      fresh: 0, good: 0, recent: 0, stale: 0, lagged: 0, gap: 0,
      suspended: 0, suspended_observed: 0, suspension_unknown: 0,
      delisted: 0, unknown: 0
    };
    items.forEach(item => {
      const status = item.status || 'unknown';
      if (stats[status] === undefined) stats.unknown += 1;
      else stats[status] += 1;
    });
    const covered = stats.total;
    const evaluable = stats.fresh + stats.good + stats.recent + stats.stale + stats.lagged + stats.gap;
    stats.covered = covered;
    stats.evaluable_tradable = evaluable;
    stats.delisted_in_pool = stats.delisted;
    stats.archived_delisted = 0;
    stats.attention = stats.gap + stats.stale + stats.lagged;
    stats.timely_rate = evaluable ? Number((stats.fresh * 100 / evaluable).toFixed(1)) : 0;
    return stats;
  }

  function statisticsFor(items) {
    const calculated = calculateStatistics(items);
    if (!backendCounts) return calculated;
    return {
      ...calculated,
      ...backendCounts,
      total: Number(backendCounts.covered ?? calculated.total),
      timely_rate: Number(backendCounts.timely_rate ?? calculated.timely_rate),
      attention: calculated.attention
    };
  }

  function formatCount(value) {
    return Number(value || 0).toLocaleString('zh-CN');
  }

  function renderSummaryCards(stats) {
    const summaryContainer = document.getElementById('heatmapSummaryCards');
    if (!summaryContainer) return;
    const baseDate = meta?.referenceDate || '—';
    const suspended = Number(stats.suspended || 0) + Number(stats.suspended_observed || 0);
    const archived = Number(stats.archived_delisted || 0);
    const delistedDetail = archived
      ? `池内 ${formatCount(stats.delisted_in_pool)} 只，另 ${formatCount(archived)} 只留档`
      : '已移出及时率分子分母';
    const cards = [
      ['覆盖股票', formatCount(stats.covered), `判定基准交易日 ${baseDate}`],
      ['可评估可交易', formatCount(stats.evaluable_tradable), '及时率只使用这一分母'],
      ['停牌', formatCount(suspended), `停牌中 ${formatCount(stats.suspended)} · 观察中 ${formatCount(stats.suspended_observed)}`],
      ['停牌待判定', formatCount(stats.suspension_unknown), '覆盖不足，不推断为停牌'],
      ['退市', formatCount(stats.delisted_in_pool), delistedDetail],
      ['及时率', `${Number(stats.timely_rate || 0).toFixed(1)}%`, `最新交易日 ${formatCount(stats.fresh)} 只`]
    ];
    summaryContainer.innerHTML = cards.map(([label, value, detail]) => `
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">${escapeHtml(label)}</span>
        <span class="heatmap-kpi-value">${escapeHtml(value)}</span>
        <span class="heatmap-kpi-subtext">${escapeHtml(detail)}</span>
      </div>
    `).join('');
  }

  function renderMarketStats(items) {
    const marketContainer = document.getElementById('heatmapMarketStats');
    if (!marketContainer) return;
    const marketStats = {};
    items.forEach((item) => {
      const market = getMarketLabel(item);
      if (!marketStats[market]) marketStats[market] = { total: 0, attention: 0 };
      marketStats[market].total += 1;
      if (['gap', 'lagged', 'stale'].includes(item.status)) marketStats[market].attention += 1;
    });
    const rows = Object.entries(marketStats)
      .sort((a, b) => b[1].attention - a[1].attention || b[1].total - a[1].total);

    marketContainer.innerHTML = rows.length ? rows.map(([market, stat]) => {
      const rate = stat.total ? Math.round((stat.attention / stat.total) * 100) : 0;
      return `
        <div class="heatmap-stat-row">
          <div class="heatmap-stat-head">
            <span>${escapeHtml(market)}</span>
            <span class="heatmap-stat-value">${formatCount(stat.attention)}/${formatCount(stat.total)} (${rate}%)</span>
          </div>
          <div class="heatmap-progress">
            <div class="heatmap-progress-fill" style="width:${rate}%; background:var(--primary);"></div>
          </div>
        </div>
      `;
    }).join('') : '<div class="muted">暂无市场分布数据</div>';
  }

  function renderStatistics(stats) {
    const statsContainer = document.getElementById('heatmapStats');
    const narrativeContainer = document.getElementById('heatmapNarrative');
    if (!statsContainer) return;

    const rows = [
      { label: '最新交易日已更新', value: stats.fresh, color: '#2f9e44' },
      { label: '滞后 1 个交易日', value: stats.good, color: '#74c69d' },
      { label: '滞后 2 个交易日', value: stats.recent, color: '#ffd166' },
      { label: '需要更新', value: stats.stale, color: '#f4a261' },
      { label: '严重滞后', value: stats.lagged, color: '#e76f51' },
      { label: '真缺口', value: stats.gap, color: '#d9485f' },
      { label: '停牌中', value: stats.suspended, color: '#2d6cdf' },
      { label: '停牌观察中', value: stats.suspended_observed, color: '#d08a12' },
      { label: '停牌待判定', value: stats.suspension_unknown, color: '#9a6700' },
      { label: '已退市', value: stats.delisted, color: '#667085' },
      { label: '数据缺失', value: stats.unknown, color: '#7a8d9c' }
    ];
    const denominator = Number(stats.covered || 0);

    statsContainer.innerHTML = rows.map(row => {
      const value = Number(row.value || 0);
      const rate = denominator ? Math.round((value / denominator) * 100) : 0;
      return `
        <div class="heatmap-stat-row">
          <div class="heatmap-stat-head">
            <span>${escapeHtml(row.label)}</span>
            <span class="heatmap-stat-value">${formatCount(value)} (${rate}%)</span>
          </div>
          <div class="heatmap-progress">
            <div class="heatmap-progress-fill" style="width:${rate}%; background:${row.color};"></div>
          </div>
        </div>
      `;
    }).join('');

    if (narrativeContainer) {
      const baseDate = meta?.referenceDate || '—';
      let healthText = '整体更新状态偏弱，需要尽快排查更新链路。';
      if (stats.timely_rate >= 85) {
        healthText = '整体更新状态稳定，可交易股票大多保持最新。';
      } else if (stats.timely_rate >= 65) {
        healthText = '整体更新状态尚可，但已有一定积压需要持续处理。';
      } else if (stats.timely_rate >= 45) {
        healthText = '更新覆盖一般，建议优先处理真缺口与严重滞后。';
      }
      const riskCount = Number(stats.gap || 0) + Number(stats.lagged || 0) + Number(stats.stale || 0);
      const riskText = riskCount
        ? `当前有 ${formatCount(riskCount)} 只可交易股票需要更新，其中真缺口 ${formatCount(stats.gap)} 只。`
        : '当前没有可交易股票需要更新，风险相对可控。';
      narrativeContainer.textContent = `以 ${baseDate} 为判定基准。${healthText}${riskText}`;
    }
    renderSummaryCards(stats);
  }

  function updateReferenceNote() {
    const noteEl = document.getElementById('heatmapUpdatedAt');
    if (!noteEl) return;
    if (!meta) {
      noteEl.textContent = '暂无判定基准信息';
      return;
    }
    const parts = [];
    if (meta.calendarAvailable === false) parts.push('⚠ 交易日历不可用，已降级为周历判定');
    parts.push(`判定基准交易日 ${meta.referenceDate || '—'}`);
    parts.push(meta.referenceIsToday
      ? `（含当日，已过 ${meta.dataUpdateTime}）`
      : '（数据本应更新至该交易日）');
    const markets = backendCoverage?.markets && typeof backendCoverage.markets === 'object'
      ? Object.values(backendCoverage.markets).filter(Boolean).length
      : 0;
    if (markets) parts.push(`无成交覆盖 ${markets} 个市场`);
    noteEl.textContent = parts.join(' · ');
  }

  function currentFilter() {
    return document.getElementById('heatmapStatusFilter')?.value || '';
  }

  function filteredItems(items) {
    const filter = currentFilter();
    return filter ? items.filter(item => item.status === filter) : items;
  }

  function statusDetail(item) {
    const status = item.status || 'unknown';
    if (status === 'delisted') return '已确认退市，不参与及时率';
    if (status === 'suspended') {
      return `自 ${item.observed_from || '—'} 起连续无成交 ${formatCount(item.suspended_days)} 日`;
    }
    if (status === 'suspended_observed') {
      return `无成交 ${formatCount(item.suspended_days)} 日 · 覆盖未知 ${formatCount(item.unknown_days)} 日`;
    }
    if (status === 'suspension_unknown') {
      return `完整覆盖不足，未知 ${formatCount(item.unknown_days)} 日`;
    }
    if (status === 'gap') return `确认缺口 ${formatCount(item.gap_days)} 个交易日`;
    if (item.trading_days_diff === null || item.trading_days_diff === undefined) return '缺少可用行情日期';
    return `距基准 ${formatCount(item.trading_days_diff)} 个交易日`;
  }

  function renderHeatmapEmptyState(message = '当前没有可展示的数据', stats = null) {
    const container = document.getElementById('heatmapContainer');
    if (!container) return;
    const resolved = stats || statisticsFor([]);
    renderStatistics(resolved);
    renderMarketStats(heatmapData?.raw || []);
    updateReferenceNote();
    container.innerHTML = `
      <div class="health-empty">
        <div class="health-empty-title">暂无数据</div>
        <div class="health-empty-desc">${escapeHtml(message)}</div>
      </div>
    `;
    heatmapTotalPages = 1;
    updatePaginationInfo(0);
  }

  function renderHeatmapPage() {
    const container = document.getElementById('heatmapContainer');
    if (!container) return;
    const allItems = heatmapData?.raw || [];
    const stats = statisticsFor(allItems);
    if (!allItems.length) {
      renderHeatmapEmptyState('请尝试切换周期，或确认数据库中已有股票日线数据。', stats);
      return;
    }

    const visibleItems = filteredItems(allItems);
    heatmapTotalPages = Math.max(1, Math.ceil(visibleItems.length / PAGE_SIZE));
    if (currentHeatmapPage > heatmapTotalPages) currentHeatmapPage = heatmapTotalPages;
    const startIndex = (currentHeatmapPage - 1) * PAGE_SIZE;
    const pageItems = visibleItems.slice(startIndex, startIndex + PAGE_SIZE);

    renderStatistics(stats);
    renderMarketStats(allItems);
    updateReferenceNote();

    if (!pageItems.length) {
      const label = document.getElementById('heatmapStatusFilter')?.selectedOptions?.[0]?.textContent || '当前筛选';
      renderHeatmapEmptyState(`${label}没有匹配记录。`, stats);
      return;
    }

    const rows = pageItems.map((item, index) => {
      const statusMeta = getStatusMeta(item.status);
      return `
        <tr>
          <td>${startIndex + index + 1}</td>
          <td class="health-code">${escapeHtml(item.code || '-')}</td>
          <td>${escapeHtml(item.name || item.code || '-')}</td>
          <td>${escapeHtml(getMarketLabel(item))}</td>
          <td>${escapeHtml(item.last_update || '未知')}</td>
          <td class="health-reason">${escapeHtml(statusDetail(item))}</td>
          <td><span class="health-status-pill ${statusMeta.cls}">${escapeHtml(item.status_label || item.status || '-')}</span></td>
        </tr>
      `;
    }).join('');

    container.innerHTML = `
      <div class="health-table-wrap">
        <table class="health-table">
          <thead>
            <tr>
              <th>优先级</th><th>代码</th><th>名称</th><th>市场</th>
              <th>最后数据日</th><th>状态依据</th><th>状态</th>
            </tr>
          </thead>
          <tbody>${rows}</tbody>
        </table>
      </div>
    `;
    updatePaginationInfo(visibleItems.length);
  }

  function updatePaginationInfo(totalCount = 0) {
    const pageInfo = document.getElementById('heatmapPageInfo');
    const prevBtn = document.getElementById('heatmapPrevPage');
    const nextBtn = document.getElementById('heatmapNextPage');
    if (pageInfo) {
      const startStock = totalCount ? (currentHeatmapPage - 1) * PAGE_SIZE + 1 : 0;
      const endStock = totalCount ? Math.min(currentHeatmapPage * PAGE_SIZE, totalCount) : 0;
      pageInfo.textContent = totalCount
        ? `第 ${currentHeatmapPage} / ${heatmapTotalPages} 页 · ${startStock}-${endStock} / ${totalCount} 只`
        : '当前没有可展示的数据';
    }
    if (prevBtn) prevBtn.disabled = currentHeatmapPage <= 1;
    if (nextBtn) nextBtn.disabled = currentHeatmapPage >= heatmapTotalPages;
  }

  function heatmapPrevPage() {
    if (currentHeatmapPage > 1) {
      currentHeatmapPage -= 1;
      renderHeatmapPage();
    }
  }

  function heatmapNextPage() {
    if (currentHeatmapPage < heatmapTotalPages) {
      currentHeatmapPage += 1;
      renderHeatmapPage();
    }
  }

  async function refreshHeatmap(options = {}) {
    if (options instanceof Event) options = {};
    const preservePage = !!options.preservePage;
    const silent = !!options.silent;
    showLoading();
    try {
      await fetchHeatmapData();
      if (!preservePage) currentHeatmapPage = 1;
      renderHeatmapPage();
      window.DelistedRegistry?.refreshBadge?.();
    } catch (error) {
      console.error('刷新健康看板失败:', error);
      if (!silent) toast('获取健康看板数据失败，请稍后重试', 'error');
      if (!heatmapData) renderHeatmapEmptyState('健康数据加载失败，请稍后重试。');
    } finally {
      hideLoading();
    }
  }

  function getLoadingSpinner() {
    let spinner = document.getElementById('loadingSpinner');
    if (!spinner) {
      spinner = document.createElement('div');
      spinner.id = 'loadingSpinner';
      spinner.className = 'heatmap-spinner';
      document.getElementById('heatmapContainer')?.appendChild(spinner);
    }
    return spinner;
  }

  function showLoading() {
    const spinner = getLoadingSpinner();
    if (spinner) spinner.style.display = 'block';
  }

  function hideLoading() {
    const spinner = document.getElementById('loadingSpinner');
    if (spinner) spinner.style.display = 'none';
  }

  function exportHeatmapCsv() {
    const items = filteredItems(heatmapData?.raw || []);
    if (!items.length) {
      toast('当前没有可导出的数据');
      return;
    }
    const header = ['优先级', '代码', '名称', '市场', '最后数据日', '状态依据', '状态'];
    const rows = items.map((item, index) => [
      index + 1, item.code || '', item.name || '', getMarketLabel(item),
      item.last_update || '', statusDetail(item), item.status_label || item.status || ''
    ]);
    const csv = [header, ...rows]
      .map(r => r.map(v => `"${String(v).replace(/"/g, '""')}"`).join(','))
      .join('\n');
    const blob = new Blob(['﻿' + csv], { type: 'text/csv;charset=utf-8;' });
    const link = document.createElement('a');
    link.href = URL.createObjectURL(blob);
    link.download = `stock_health_${meta?.referenceDate || 'export'}.csv`;
    link.click();
    URL.revokeObjectURL(link.href);
    toast('健康看板已导出 CSV');
  }

  function bindEvents() {
    document.getElementById('heatmapRefresh')?.addEventListener('click', () => refreshHeatmap());
    document.getElementById('heatmapPeriod')?.addEventListener('change', () => refreshHeatmap());
    document.getElementById('heatmapStatusFilter')?.addEventListener('change', () => {
      currentHeatmapPage = 1;
      renderHeatmapPage();
    });
    document.getElementById('heatmapPrevPage')?.addEventListener('click', heatmapPrevPage);
    document.getElementById('heatmapNextPage')?.addEventListener('click', heatmapNextPage);
  }

  window.exportHeatmap = exportHeatmapCsv;
  window.refreshHealthBoard = (options = {}) => refreshHeatmap(options);

  function showHealthIdle() {
    if ((heatmapData?.raw || []).length) return;
    const container = document.getElementById('heatmapContainer');
    if (container) {
      container.innerHTML = '<div class="stock-analysis-placeholder"><i class="ri-refresh-line"></i><span>点击右上角 ↻ 加载更新健康数据</span></div>';
    }
    const noteEl = document.getElementById('heatmapUpdatedAt');
    if (noteEl) noteEl.textContent = '尚未加载';
    const emptyStats = statisticsFor([]);
    renderStatistics(emptyStats);
    renderMarketStats([]);
    updatePaginationInfo(0);
    const narrative = document.getElementById('heatmapNarrative');
    if (narrative) narrative.textContent = '点击右上角刷新按钮加载更新健康数据。';
  }
  window.showHealthIdle = showHealthIdle;

  function initialize() {
    const finishInit = () => bindEvents();
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', finishInit);
    else finishInit();
  }
  initialize();
})();


// 标签导航与标题更新
(function initTabs(){
  const tabs = qsa('.sidebar .tab');
  const titleMap = { analysis: '分析', status: '数据状态', update: '数据更新', 'dataset-center': '数据集中心', 'index-daily': '指数日线', 'task-monitor': '任务状态', tasks: '计划任务', config: '参数配置', sw_data: '申万数据', backup: '数据库备份', restore: '数据库恢复', 'trading-calendar': '交易日历' };
  function showTab(target){
    qsa('.section').forEach(s => s.classList.toggle('active', s.id === target));
    tabs.forEach(t => t.classList.toggle('active', t.dataset.target === target));
    qs('#pageTitle').textContent = titleMap[target] || '模块';
    // 通知各模块当前页签：轮询回调据此跳过不可见页面的请求
    PageLifecycle.setSection(target);
  }
  tabs.forEach(t => t.addEventListener('click', () => showTab(t.dataset.target)));
  // 默认停在「分析」——侧栏第一项
  showTab('analysis');
})();

// 行情图初始化（ECharts，占位数据）
// 实时行情和图表功能已移除

// 任务监控模块
(function initTaskMonitor() {
  const monitorSection = qs('#task-monitor');
  if (!monitorSection) return;

  const refreshBtn = qs('#taskMonitorRefresh');
  const autoRefreshToggle = qs('#autoRefreshToggle');
  const statsSection = qs('#taskMonitorStats');
  const recentTasksTable = qs('#recentTasksTable');
  const schedulesTable = qs('#schedulesTable');

  // 「结果」单元格默认截断为 3 行，点击展开/收起查看完整内容
  recentTasksTable.addEventListener('click', (e) => {
    const cell = e.target.closest('.clamp');
    if (cell) cell.classList.toggle('expanded');
  });
  
  // 自动刷新相关变量 - 使用MemoryManager管理
  const AUTO_REFRESH_KEY = 'taskMonitorAutoRefresh';
  const autoRefreshInterval = 5000; // 5秒刷新一次
  
  // 加载所有数据
  async function loadAllData() {
    await Promise.all([
      loadStatistics(),
      loadRecentTasks(),
      loadSchedules()
    ]);
  }
  
  // 刷新按钮的点击绑定在文件下方统一用 refreshAll（见「绑定刷新按钮事件」），
  // 这里不再重复绑定 loadAllData，否则单次点击会触发两轮全量请求。

  // 添加自动刷新切换事件监听
  if (autoRefreshToggle) {
    autoRefreshToggle.addEventListener('change', function() {
      if (this.checked) {
        // 开启自动刷新
        startAutoRefresh();
      } else {
        // 关闭自动刷新
        stopAutoRefresh();
      }
    });
  }
  
  // 开始自动刷新
  function startAutoRefresh() {
    // 先清除可能存在的定时器
    stopAutoRefresh();
    
    // 设置新的定时器，并注册到MemoryManager
    const intervalId = setInterval(() => {
      // 切走页签或窗口不可见时不打接口；回到本页签时 tab 点击会补一次加载
      if (!PageLifecycle.isActive('task-monitor')) return;
      loadAllData();
    }, autoRefreshInterval);
    MemoryManager.registerInterval(AUTO_REFRESH_KEY, intervalId);
  }
  
  // 停止自动刷新
  function stopAutoRefresh() {
    MemoryManager.clearInterval(AUTO_REFRESH_KEY);
  }
  
  // 当任务监控页面激活时自动加载数据
  const tabs = qsa('.sidebar .tab');
  tabs.forEach(tab => {
    tab.addEventListener('click', () => {
      if (tab.dataset.target === 'task-monitor') {
        loadAllData();
      }
    });
  });
  
  // 初始加载（如果当前就是任务监控页面）
  if (monitorSection.classList.contains('active')) {
    loadAllData();
  }
  
  // 页面卸载时清理定时器
  window.addEventListener('unload', stopAutoRefresh);

  // 格式化时间
  // 注意：HTML 转义用 core.js 的全局 escapeHtml，本模块不再自带副本——
  // 两套实现不同步时，一处修了另一处仍是 XSS 缺口。

  function formatDateTime(dateTime) {
    if (!dateTime) return '-';
    const date = new Date(dateTime);
    return date.toLocaleString('zh-CN', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit'
    });
  }

  // 任务状态胶囊（避免纯文字被窄列挤到竖排换行）
  function statusBadge(status) {
    const map = {
      '成功': ['ok', '成功'],
      '失败': ['fail', '失败'],
      '运行中': ['run', '运行中'],
      '排队中': ['queue', '排队中'],
    };
    const [cls, label] = map[status] || ['disabled', status || '-'];
    return `<span class="task-status ${cls}">${escapeHtml(label)}</span>`;
  }

  // 开始/结束合并为「开始 → 结束（耗时）」，省一列宽度且免去心算。
  // 运行中任务没有结束时间，显示「已运行 N」。
  function formatDuration(started, stopped) {
    if (!started) return '';
    const start = new Date(started).getTime();
    if (Number.isNaN(start)) return '';
    if (!stopped) return '已运行';
    const total = Math.max(0, Math.floor((new Date(stopped).getTime() - start) / 1000));
    if (total < 60) return `${total}s`;
    const minutes = Math.floor(total / 60);
    const hours = Math.floor(minutes / 60);
    if (hours) return `${hours} 时 ${minutes % 60} 分`;
    return `${minutes} 分 ${total % 60}s`;
  }

  function formatTimeRange(started, stopped) {
    const startText = formatDateTime(started);
    if (!stopped) return started ? `${startText}（已运行）` : startText;
    const dur = formatDuration(started, stopped);
    // 结束时间只留时分秒（与开始同天时），前缀箭头表达先后
    const stopShort = new Date(stopped);
    const sameDay = started && stopShort.toDateString() === new Date(started).toDateString();
    const stopText = sameDay
      ? stopShort.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })
      : formatDateTime(stopped);
    return `${startText} → ${stopText}${dur ? `（${dur}）` : ''}`;
  }

  // 结果列摘要：任务 result 是任务自己的日志文本，长短格式不一。
  // 常见前缀解析成可读摘要；解析不了的截断展示原文。返回 { summary, kind }，
  // kind 用于结果徽标配色（ok/warn/fail/none）。
  function summarizeResult(text) {
    const raw = String(text || '').trim();
    if (!raw) return { summary: '-', kind: 'none' };
    if (raw === 'True') return { summary: '完成', kind: 'ok' };
    if (raw === 'False') return { summary: '无结果', kind: 'warn' };

    let m = raw.match(/^done:\s*(\S+)\s*~\s*(\S+),\s*rows=(\d+)/);
    if (m) return { summary: `完成 · 补 ${Number(m[3]).toLocaleString()} 行（${m[1]}~${m[2]}）`, kind: 'ok' };

    m = raw.match(/^Success\.\s*checked=(\d+)\s*passed=(\d+)\s*warning=(\d+)\s*failed=(\d+)/);
    if (m) {
      const [, checked, passed, warning, failed] = m.map(Number);
      const kind = failed > 0 ? 'fail' : (warning > 0 ? 'warn' : 'ok');
      const parts = [`巡检 ${checked.toLocaleString()}`, `通过 ${passed.toLocaleString()}`];
      if (warning) parts.push(`告警 ${warning.toLocaleString()}`);
      if (failed) parts.push(`失败 ${failed.toLocaleString()}`);
      return { summary: parts.join(' · '), kind };
    }

    m = raw.match(/^failed:\s*(.+)/);
    if (m) return { summary: m[1].trim(), kind: 'fail' };

    // 兜底：截断原文，避免长日志撑爆结果列
    const clipped = raw.length > 120 ? `${raw.slice(0, 120)}…` : raw;
    const kind = /^error|exception|失败|错误/i.test(raw) ? 'fail' : 'none';
    return { summary: clipped, kind };
  }

  function resultBadge(kind) {
    if (kind === 'none') return '';
    const map = { ok: ['ok', '正常'], warn: ['queue', '有告警'], fail: ['fail', '异常'] };
    const [cls, label] = map[kind];
    return `<span class="task-status ${cls}">${label}</span>`;
  }

  // 任务名的技术名 → 友好名映射。匹配不到时原样展示（title 里始终保留原名）。
  const TASK_NAME_MAP = {
    CFG_SPOT_SNAPSHOT_Update: '全市场日终快照',
    CFG_STOCK_Update: '股票日线更新',
    CFG_INDEX_Update: '指数日线更新',
    CFG_ETF_Update: 'ETF 日线更新',
    CFG_ADJUST_FACTOR_Update: '复权因子更新',
    CFG_FINANCIAL_DATA_Update: '财务数据更新',
    CFG_INDEX_COMPONENTS_Update: '指数成份更新',
    SW_INDEX_SYNC: '申万指数同步',
    SPOT_SNAPSHOT_RECOVER: '快照装载恢复',
    SW_CLASSIFICATION_SYNC: '申万分类同步',
    ETF_FACTOR_SYNC: 'ETF 复权因子同步',
    INTEGRITY_SCAN: '数据完整性巡检',
    INTEGRITY_PRUNE: '巡检历史清理',
    DATASET_AUTO_PUBLISH: '数据集自动发布',
  };
  function friendlyTaskName(name) {
    return TASK_NAME_MAP[name] || name;
  }

  // 调度重复状态胶囊
  function repeatsBadge(text) {
    let cls = 'limited';
    if (text === '已禁用') cls = 'disabled';
    else if (text === '无限重复') cls = 'infinite';
    return `<span class="task-status ${cls}">${escapeHtml(text || '未知')}</span>`;
  }

  // 逾期时长：秒 -> 「1 天 3 小时」这类可读文本，用于「已错过」提示
  function formatOverdue(seconds) {
    const total = Math.max(0, Number(seconds) || 0);
    if (total >= 86400) {
      const days = Math.floor(total / 86400);
      const hours = Math.floor((total % 86400) / 3600);
      return hours ? `${days} 天 ${hours} 小时` : `${days} 天`;
    }
    if (total >= 3600) return `${Math.floor(total / 3600)} 小时`;
    return `${Math.max(1, Math.floor(total / 60))} 分钟`;
  }

  // 渲染调度器健康横幅。
  // 后端 scheduler.state 为 failed 表示轮询连续失败（典型是 SQLite 连接层坏了），
  // 这时所有定时任务都停摆，必须在页面上直说，不能只靠用户发现数据没更新。
  function renderSchedulerHealth(scheduler) {
    const el = qs('#schedulerHealth');
    if (!el) return;
    if (!scheduler) {
      el.hidden = true;
      return;
    }

    let level = '';
    let text = '';
    const failures = Number(scheduler.consecutive_failures) || 0;
    const since = scheduler.seconds_since_success;

    if (!scheduler.thread_alive && !scheduler.holds_lock) {
      level = 'error';
      text = '调度器未在本进程运行（多进程部署时由持锁进程调度；若长期如此请检查后端进程）';
    } else if (scheduler.state === 'failed') {
      level = 'error';
      text = `调度器已停摆：连续失败 ${failures} 次，最近错误 ${scheduler.last_error || '未知'}`
        + (since != null ? `；距上次成功 ${formatOverdue(since)}` : '');
    } else if (scheduler.state === 'degraded') {
      level = 'warn';
      text = `调度器轮询失败 ${failures} 次，正在退避重试：${scheduler.last_error || '未知'}`;
    } else if (since != null && since > 1800) {
      level = 'warn';
      text = `调度器已 ${formatOverdue(since)} 未成功轮询，请确认后端是否在运行`;
    }

    if (!level) {
      el.hidden = true;
      el.textContent = '';
      return;
    }
    el.hidden = false;
    el.className = `health-banner ${level}`;
    el.textContent = text;
  }

  // 加载任务统计
  async function loadStatistics() {
    try {
      const response = await fetch(`${API_BASE}/api/tasks/monitor`);
      const data = await response.json();

      if (data.success && data.statistics) {
        const stats = data.statistics;
        qs('#statTotal').textContent = stats.total || 0;
        qs('#statQueued').textContent = stats.queued || 0;
        qs('#statStarted').textContent = stats.started || 0;
        qs('#statSuccess').textContent = stats.success || 0;
        qs('#statFailed').textContent = stats.failed || 0;
        qs('#statSchedules').textContent = stats.schedules || 0;
      }
      renderSchedulerHealth(data.scheduler);
    } catch (error) {
      console.error('加载任务统计失败:', error);
    }
  }

  // 统计卡点击 → 过滤最近任务。再点同一张卡取消过滤。
  const FILTER_LABELS = { queued: '排队中', started: '运行中', success: '成功', failed: '失败' };
  function setRecentFilter(status) {
    recentFilter = (recentFilter === status) ? null : status;
    document.querySelectorAll('#taskMonitorStats .stat-filter').forEach((card) => {
      card.classList.toggle('active', Boolean(recentFilter) && card.dataset.filter === recentFilter);
    });
    const hint = qs('#recentFilterHint');
    if (hint) {
      hint.hidden = !recentFilter;
      hint.textContent = recentFilter ? `（只看${FILTER_LABELS[recentFilter] || recentFilter}，点击统计卡取消）` : '';
    }
    loadRecentTasks();
  }
  const statsGrid = qs('#taskMonitorStats');
  if (statsGrid) {
    statsGrid.addEventListener('click', (event) => {
      const card = event.target.closest('.stat-filter');
      if (card) setRecentFilter(card.dataset.filter || null);
    });
  }

  // 最近任务当前的过滤状态：null=全部，'failed' 等取值与后端 status 参数一致
  let recentFilter = null;

  // 加载最近任务。statusFilter 非空时带 status 参数查后端（如点统计卡「失败」只看失败）。
  async function loadRecentTasks() {
    try {
      const params = new URLSearchParams();
      params.set('limit', recentFilter ? 100 : 20);
      if (recentFilter) params.set('status', recentFilter);
      const response = await fetch(`${API_BASE}/api/tasks/recent?${params}`);
      const data = await response.json();

      if (data.success && data.tasks) {
        recentTasksTable.innerHTML = '';

        // 按开始时间降序排序
        const sortedTasks = [...data.tasks].sort((a, b) => {
          const timeA = a.started ? new Date(a.started).getTime() : 0;
          const timeB = b.started ? new Date(b.started).getTime() : 0;
          return timeB - timeA; // 降序排序
        });

        if (!sortedTasks.length && recentFilter) {
          recentTasksTable.innerHTML = `<tr><td colspan="5" style="text-align:center;color:var(--muted);">没有${recentFilter === 'failed' ? '失败' : '符合条件'}的任务</td></tr>`;
          return;
        }

        sortedTasks.forEach(task => {
          const failed = task.status === '失败';
          const { summary, kind } = summarizeResult(task.result);
          const tr = document.createElement('tr');
          if (failed) tr.className = 'task-row-failed';
          tr.innerHTML = `
            <td class="ellip" title="${escapeHtml(task.name || '')}">${escapeHtml(friendlyTaskName(task.name))}</td>
            <td class="ellip" title="${escapeHtml(task.func || '')}">${escapeHtml(task.func || '-')}</td>
            <td class="nowrap">${statusBadge(task.status)}</td>
            <td class="nowrap">${formatTimeRange(task.started, task.stopped)}</td>
            <td><div class="clamp" title="${escapeHtml(task.result || '')}">${resultBadge(kind)}${escapeHtml(summary)}</div></td>
          `;

          recentTasksTable.appendChild(tr);
        });
      }
    } catch (error) {
      console.error('加载最近任务失败:', error);
      recentTasksTable.innerHTML = '<tr><td colspan="5" style="text-align: center; color: #dc3545;">加载失败</td></tr>';
    }
  }

  // 加载调度任务
  async function loadSchedules() {
    try {
      const response = await fetch(`${API_BASE}/api/tasks/schedules`);
      const data = await response.json();
      
      if (data.success && data.schedules) {
        schedulesTable.innerHTML = '';
        
        data.schedules.forEach(schedule => {
          const tr = document.createElement('tr');
          // 名称前的状态点：错过整轮标红并给出原因，其余绿（不再把整名列染成绿/红）
          const overdueHint = schedule.overdue
            ? (schedule.overdue_reason === 'last_run'
                ? `上次执行距今超过一个调度周期，中间至少漏跑一轮（逾期 ${formatOverdue(schedule.overdue_seconds)}）`
                : `预定时间已过期超过一个调度周期仍未被调度器执行（逾期 ${formatOverdue(schedule.overdue_seconds)}）`)
            : '';
          const dot = schedule.overdue
            ? `<span class="sched-dot err" title="${escapeHtml(overdueHint)}"></span>`
            : '<span class="sched-dot ok"></span>';
          const overdueBadge = schedule.overdue
            ? `<span class="sched-overdue" title="${escapeHtml(overdueHint)}">已错过 ${escapeHtml(formatOverdue(schedule.overdue_seconds))}</span>`
            : '';

          // 停用/禁用的任务不会再跑，next_run 显示「—」避免误读成「等待执行」。
          // 后端未单独返回 enabled，以 repeats_status 文案为准（已停用/已禁用均含在内）。
          const inactive = schedule.repeats_status === '已停用' || schedule.repeats_status === '已禁用';
          const nextRunText = inactive ? '—' : formatDateTime(schedule.next_run);

          tr.innerHTML = `
            <td><span class="sched-name">${dot}${escapeHtml(schedule.name)}</span></td>
            <td class="nowrap">${escapeHtml(schedule.schedule_type || '-')}</td>
            <td class="ellip" title="${escapeHtml(schedule.func || '')}">${escapeHtml(schedule.func || '-')}</td>
            <td class="nowrap">${formatDateTime(schedule.last_run)}</td>
            <td class="nowrap${inactive ? ' muted' : ''}">${nextRunText}</td>
            <td class="nowrap">${repeatsBadge(schedule.repeats_status)}${overdueBadge}</td>
          `;

          schedulesTable.appendChild(tr);
        });
      }
    } catch (error) {
      console.error('加载调度任务失败:', error);
      schedulesTable.innerHTML = '<tr><td colspan="5" style="text-align: center; color: #dc3545;">加载失败</td></tr>';
    }
  }

  // 刷新所有数据
  async function refreshAll() {
    refreshBtn.disabled = true;
    refreshBtn.textContent = '刷新中...';
    
    try {
      await Promise.all([
        loadStatistics(),
        loadRecentTasks(),
        loadSchedules()
      ]);
    } finally {
      refreshBtn.disabled = false;
      refreshBtn.textContent = '刷新';
    }
  }

  // 绑定刷新按钮事件
  refreshBtn.addEventListener('click', refreshAll);

  // 初始加载数据
  refreshAll();

  // 自动刷新统一走 #autoRefreshToggle（startAutoRefresh/stopAutoRefresh 内部已把
  // 定时器注册进 MemoryManager 并在 unload 时清理）；不再另起一个游离于开关之外、
  // 卸载也不回收的裸 setInterval。
  if (autoRefreshToggle && autoRefreshToggle.checked) {
    startAutoRefresh();
  }

})();
