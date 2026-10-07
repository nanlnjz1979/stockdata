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
        // 不带自定义头/请求体 → 浏览器按「简单请求」处理，不触发 CORS 预检
        const res = await fetch(`${API_BASE}/api/stocks/sw/index/update`, { method: 'POST' });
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
        callApiBtn.style.backgroundColor = '#4CAF50';
      } catch (error) {
        console.error('申万三级股票分类同步失败:', error);
        callApiBtn.textContent = '同步失败，请重试';
        callApiBtn.style.backgroundColor = '#f44336';
        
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
    container.style.backgroundColor = '#f0f0f0';
    container.style.borderRadius = '4px';
    container.style.overflow = 'hidden';
    
    const progressBar = document.createElement('div');
    progressBar.className = 'progress-bar';
    progressBar.style.width = '0%';
    progressBar.style.height = '20px';
    progressBar.style.backgroundColor = '#2196F3';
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
    statusEl.style.backgroundColor = '#f9f9f9';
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
    statusEl.style.backgroundColor = '#e8f5e8';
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
      let nodeText = node.name;
      
      // 行业代码
      nodeText += ` <span class="node-metric">${node.id}</span>`;
      
      // 计算下一级分类个数
      const subCategoryCount = node.children ? node.children.length : 0;
      if (subCategoryCount > 0) {
        nodeText += ` <span class="sub-category-count">(子分类:${subCategoryCount})</span>`;
      }
      
      // 统计信息
      const stats = [];
      
      // 显示成份个数
      if (node.data.component_count) {
        stats.push(`成份: ${node.data.component_count}`);
      }
      
      // 显示TTM市盈率
      const pe = node.data.ttm_pe;
      if (pe) {
        const peClass = parseFloat(pe) > 0 && parseFloat(pe) < 30 ? 'positive' : 'negative';
        stats.push(`市盈率: <span class="node-metric ${peClass}">${pe}</span>`);
      }
      
      // 显示市净率
      if (node.data.pb_ratio) {
        stats.push(`市净率: ${node.data.pb_ratio}`);
      }
      
      // 显示股息率
      const dividend = node.data.static_dividend_yield;
      if (dividend) {
        const dividendClass = parseFloat(dividend) > 2 ? 'positive' : '';
        stats.push(`股息率: <span class="node-metric ${dividendClass}">${dividend}%</span>`);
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
  

  

  
  // 模拟进度更新
  function simulateProgress(progressEl, statusEl, type) {
    let progress = 0;
    const interval = setInterval(() => {
      progress += Math.random() * 10;
      if (progress >= 100) {
        progress = 100;
        clearInterval(interval);
        statusEl.textContent = `${type}完成`;
      } else {
        statusEl.textContent = `${type}中... ${Math.round(progress)}%`;
      }
      progressEl.style.width = `${progress}%`;
    }, 500);
  }
})();


// 热力图分析模块
(function initHeatmap() {
  const API_BASE = 'http://127.0.0.1:8000';
  const CACHE_KEY = 'heatmap_full_data';
  const PAGE_SIZE = 50; // 固定每页行数，与容器尺寸解耦

  // 状态枚举 -> 展示样式（判定本身由后端完成，这里只做呈现映射）
  const STATUS_META = {
    fresh:   { cls: 'health-status-fresh',  color: '#2f9e44' },
    good:    { cls: 'health-status-good',   color: '#2f9e7d' },
    recent:  { cls: 'health-status-recent', color: '#b78300' },
    stale:   { cls: 'health-status-stale',  color: '#c96b20' },
    lagged:  { cls: 'health-status-lagged', color: '#cf4f36' },
    unknown: { cls: 'health-status-stale',  color: '#7a8d9c' }
  };

  let currentHeatmapPage = 1;
  let heatmapTotalPages = 1;
  let meta = null; // 后端返回的判定元信息（基准日等）

  function getStatusMeta(status) {
    return STATUS_META[status] || STATUS_META.unknown;
  }

  function getMarketLabel(item) {
    if (item.market) {
      return { SH: '沪市', SZ: '深市', BJ: '北交所' }[item.market] || item.market;
    }
    const code = String(item.code || '');
    if (code.startsWith('6')) return '沪市';
    if (code.startsWith('0') || code.startsWith('3')) return '深市';
    if (code.startsWith('4') || code.startsWith('8')) return '北交所';
    return '其他';
  }

  // 获取健康看板数据
  async function fetchHeatmapData() {
    const period = document.getElementById('heatmapPeriod')?.value || '10';
    try {
      const url = `${API_BASE}/api/stocks/data/heatmap?period=${period}&limit=50000`;
      const response = await fetch(url);
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      const backendData = await response.json();
      const rawData = backendData.data || [];

      meta = {
        referenceDate: backendData.reference_date || null,
        referenceIsToday: !!backendData.reference_is_today,
        dataUpdateTime: backendData.data_update_time || '16:30',
        laggedThreshold: backendData.lagged_threshold ?? null,
        calendarAvailable: backendData.calendar_available !== false,
        generatedAt: backendData.generated_at || null
      };

      MemoryManager.registerCache(CACHE_KEY, { raw: rawData, period: parseInt(period, 10), meta });
      return rawData;
    } catch (error) {
      console.error('获取健康看板数据失败:', error);
      toast('获取健康看板数据失败，请稍后重试');
      meta = null;
      MemoryManager.registerCache(CACHE_KEY, { raw: [], period: parseInt(period, 10), meta: null });
      return [];
    }
  }

  function calculateStatistics(items) {
    const stats = {
      total: items.length,
      fresh: 0, good: 0, recent: 0, stale: 0, lagged: 0, unknown: 0
    };
    items.forEach(item => {
      const status = item.status || 'unknown';
      if (stats[status] === undefined) stats.unknown++;
      else stats[status]++;
    });
    stats.timely = stats.fresh + stats.good;
    stats.attention = stats.stale + stats.lagged;
    stats.timelyRate = stats.total ? Math.round((stats.timely / stats.total) * 100) : 0;
    stats.attentionRate = stats.total ? Math.round((stats.attention / stats.total) * 100) : 0;
    return stats;
  }

  function renderSummaryCards(stats) {
    const summaryContainer = document.getElementById('heatmapSummaryCards');
    if (!summaryContainer) return;

    const totalCount = stats.total || 0;
    const startStock = totalCount ? (currentHeatmapPage - 1) * PAGE_SIZE + 1 : 0;
    const endStock = totalCount ? Math.min(currentHeatmapPage * PAGE_SIZE, totalCount) : 0;
    const baseDate = meta?.referenceDate || '—';

    summaryContainer.innerHTML = `
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">覆盖股票</span>
        <span class="heatmap-kpi-value">${totalCount}</span>
        <span class="heatmap-kpi-subtext">判定基准交易日 ${baseDate}</span>
      </div>
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">及时更新</span>
        <span class="heatmap-kpi-value">${stats.timelyRate}%</span>
        <span class="heatmap-kpi-subtext">最新 ${stats.fresh} 只，滞后1日 ${stats.good} 只</span>
      </div>
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">待关注</span>
        <span class="heatmap-kpi-value">${stats.attention}</span>
        <span class="heatmap-kpi-subtext">占比 ${stats.attentionRate}%，列表已优先展示</span>
      </div>
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">当前页</span>
        <span class="heatmap-kpi-value">${startStock} - ${endStock}</span>
        <span class="heatmap-kpi-subtext">第 ${currentHeatmapPage} / ${heatmapTotalPages} 页</span>
      </div>
    `;
  }

  function renderMarketStats(items) {
    const marketContainer = document.getElementById('heatmapMarketStats');
    if (!marketContainer) return;

    const marketStats = {};
    items.forEach((item) => {
      const market = getMarketLabel(item);
      if (!marketStats[market]) marketStats[market] = { total: 0, attention: 0 };
      marketStats[market].total += 1;
      if (item.status === 'stale' || item.status === 'lagged' || item.status === 'unknown') {
        marketStats[market].attention += 1;
      }
    });

    const rows = Object.entries(marketStats)
      .sort((a, b) => b[1].attention - a[1].attention || b[1].total - a[1].total);

    marketContainer.innerHTML = rows.length ? rows.map(([market, stat]) => {
      const rate = stat.total ? Math.round((stat.attention / stat.total) * 100) : 0;
      return `
        <div class="heatmap-stat-row">
          <div class="heatmap-stat-head">
            <span>${market}</span>
            <span class="heatmap-stat-value">${stat.attention}/${stat.total} (${rate}%)</span>
          </div>
          <div class="heatmap-progress">
            <div class="heatmap-progress-fill" style="width:${rate}%; background:#1890ff;"></div>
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
      { label: '数据缺失', value: stats.unknown, color: '#7a8d9c' }
    ];

    statsContainer.innerHTML = rows.map(row => {
      const rate = stats.total ? Math.round((row.value / stats.total) * 100) : 0;
      return `
        <div class="heatmap-stat-row">
          <div class="heatmap-stat-head">
            <span>${row.label}</span>
            <span class="heatmap-stat-value">${row.value} (${rate}%)</span>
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
      if (stats.timelyRate >= 85) {
        healthText = '整体更新状态很稳，大部分股票都保持在最新或次新的状态。';
      } else if (stats.timelyRate >= 65) {
        healthText = '整体更新状态不错，但已经出现一些需要持续关注的积压。';
      } else if (stats.timelyRate >= 45) {
        healthText = '更新覆盖一般，建议优先检查滞后股票较集中的分页与市场。';
      }

      const laggedText = stats.lagged > 0
        ? `其中有 ${stats.lagged} 只股票已严重滞后，建议优先处理。`
        : '当前没有出现严重滞后的股票，风险相对可控。';

      narrativeContainer.textContent = `以 ${baseDate} 为判定基准。${healthText}${laggedText}`;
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
    if (meta.calendarAvailable === false) {
      parts.push('⚠ 交易日历不可用，已降级为周历判定');
    }
    parts.push(`判定基准交易日 ${meta.referenceDate || '—'}`);
    parts.push(meta.referenceIsToday
      ? `（含当日，已过 ${meta.dataUpdateTime}）`
      : `（数据本应更新至该交易日）`);
    noteEl.textContent = parts.join(' · ');
  }

  function renderHeatmapEmptyState(message = '当前没有可展示的数据') {
    const container = document.getElementById('heatmapContainer');
    if (!container) return;
    renderStatistics(calculateStatistics([]));
    renderMarketStats([]);
    updateReferenceNote();
    container.innerHTML = `
      <div class="health-empty">
        <div class="health-empty-title">暂无数据</div>
        <div class="health-empty-desc">${message}</div>
      </div>
    `;
  }

  // 渲染当前页的更新健康列表（纯渲染，判定来自后端）
  function renderHeatmapPage() {
    const container = document.getElementById('heatmapContainer');
    if (!container) return;

    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    const allItems = cacheData?.raw || [];

    if (!allItems.length) {
      renderHeatmapEmptyState('请尝试切换周期，或确认数据库中已有股票日线数据。');
      return;
    }

    heatmapTotalPages = Math.max(1, Math.ceil(allItems.length / PAGE_SIZE));
    if (currentHeatmapPage > heatmapTotalPages) currentHeatmapPage = heatmapTotalPages;

    const startIndex = (currentHeatmapPage - 1) * PAGE_SIZE;
    const pageItems = allItems.slice(startIndex, startIndex + PAGE_SIZE);

    renderStatistics(calculateStatistics(allItems));
    renderMarketStats(allItems);
    updateReferenceNote();

    const rows = pageItems.map((item, index) => {
      const statusMeta = getStatusMeta(item.status);
      const rank = startIndex + index + 1;
      const diffText = item.trading_days_diff === null || item.trading_days_diff === undefined
        ? '—'
        : `${item.trading_days_diff} 个交易日`;
      return `
        <tr>
          <td>${rank}</td>
          <td>${item.code || '-'}</td>
          <td>${item.name || '-'}</td>
          <td>${getMarketLabel(item)}</td>
          <td>${item.last_update || '未知'}</td>
          <td>${diffText}</td>
          <td><span class="health-status-pill ${statusMeta.cls}">${item.status_label || item.status || '-'}</span></td>
        </tr>
      `;
    }).join('');

    container.innerHTML = `
      <div class="health-table-wrap">
        <table class="health-table">
          <thead>
            <tr>
              <th>优先级</th>
              <th>代码</th>
              <th>名称</th>
              <th>市场</th>
              <th>最后数据日</th>
              <th>交易日差</th>
              <th>状态</th>
            </tr>
          </thead>
          <tbody>${rows}</tbody>
        </table>
      </div>
    `;

    updatePaginationInfo();
  }

  function updatePaginationInfo() {
    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    const pageInfo = document.getElementById('heatmapPageInfo');
    const prevBtn = document.getElementById('heatmapPrevPage');
    const nextBtn = document.getElementById('heatmapNextPage');

    const totalCount = cacheData?.raw?.length || 0;
    if (pageInfo) {
      const startStock = totalCount ? (currentHeatmapPage - 1) * PAGE_SIZE + 1 : 0;
      const endStock = totalCount ? Math.min(currentHeatmapPage * PAGE_SIZE, totalCount) : 0;
      pageInfo.textContent = totalCount
        ? `第 ${currentHeatmapPage} / ${heatmapTotalPages} 页 · ${startStock}-${endStock} / ${totalCount} 只股票`
        : '当前没有可展示的数据';
    }

    if (prevBtn) prevBtn.disabled = currentHeatmapPage <= 1;
    if (nextBtn) nextBtn.disabled = currentHeatmapPage >= heatmapTotalPages;
  }

  function heatmapPrevPage() {
    if (currentHeatmapPage > 1) {
      currentHeatmapPage--;
      renderHeatmapPage();
    }
  }

  function heatmapNextPage() {
    if (currentHeatmapPage < heatmapTotalPages) {
      currentHeatmapPage++;
      renderHeatmapPage();
    }
  }

  // 刷新健康看板
  async function refreshHeatmap() {
    showLoading();
    try {
      await fetchHeatmapData();
      currentHeatmapPage = 1;
      renderHeatmapPage();
    } catch (error) {
      console.error('刷新健康看板失败:', error);
    } finally {
      hideLoading();
    }
  }

  // 生成增量任务：先 dry-run 预览，确认后再真正入队
  // 确认对话框用 core.js 的全局 window.showConfirmDialog
  async function generateIncrementalTasks() {
    const btn = document.getElementById('generateIncrementalTasks');
    const oldText = btn?.textContent || '';
    if (btn) {
      btn.disabled = true;
      btn.textContent = '预览中...';
    }
    try {
      const previewResp = await fetch(`${API_BASE}/api/stocks/update/incremental/generate?dry_run=1`, {
        method: 'POST'
      });
      const preview = await previewResp.json().catch(() => ({}));
      if (!previewResp.ok || preview.success === false) {
        throw new Error(preview.message || `HTTP ${previewResp.status}`);
      }

      const willGenerate = preview.generated ?? 0;
      if (willGenerate <= 0) {
        toast(`没有需要生成的增量任务（跳过：无区间 ${preview.skipped_no_range ?? 0}，非交易日 ${preview.skipped_non_trading ?? 0}，重复 ${preview.skipped_duplicate ?? 0}）`);
        return;
      }

      const bodyHtml = `
        <p style="margin-top:0;">将为 <strong>${willGenerate}</strong> 只股票生成增量更新任务并入队。</p>
        <ul style="margin:8px 0 0; padding-left:18px; color:var(--muted); font-size:13px; line-height:1.9;">
          <li>覆盖股票总数：${preview.total ?? '-'}</li>
          <li>跳过·无新增区间：${preview.skipped_no_range ?? 0}</li>
          <li>跳过·均为非交易日：${preview.skipped_non_trading ?? 0}</li>
          <li>跳过·已存在相同任务：${preview.skipped_duplicate ?? 0}</li>
          <li>当前待处理任务：${preview.pending_after ?? 0} 个</li>
        </ul>
        <p style="margin-bottom:0; color:var(--muted); font-size:12px;">任务只会入队，由更新队列实际执行下载。</p>
      `;

      window.showConfirmDialog({
        title: '确认生成增量更新任务',
        bodyHtml,
        confirmText: `生成 ${willGenerate} 个任务`,
        onConfirm: async () => {
          const resp = await fetch(`${API_BASE}/api/stocks/update/incremental/generate`, {
            method: 'POST'
          });
          const data = await resp.json().catch(() => ({}));
          if (!resp.ok || data.success === false) {
            throw new Error(data.message || `HTTP ${resp.status}`);
          }
          toast(`${data.message || '增量任务生成完成'}，待处理 ${data.pending_after ?? '-'} 个`);
          await refreshHeatmap();
          if (typeof pollProgress === 'function') {
            pollProgress();
          }
        }
      });
    } catch (error) {
      console.error('生成增量更新任务失败:', error);
      toast(`生成增量更新任务失败：${error.message || error}`);
    } finally {
      if (btn) {
        btn.disabled = false;
        btn.textContent = oldText || '生成增量更新任务';
      }
    }
  }

  // 加载动画
  function getLoadingSpinner() {
    let spinner = document.getElementById('loadingSpinner');
    if (!spinner) {
      spinner = document.createElement('div');
      spinner.id = 'loadingSpinner';
      spinner.className = 'heatmap-spinner';
      const container = document.getElementById('heatmapContainer');
      if (container) container.appendChild(spinner);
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

  // 导出当前列表为 CSV
  function exportHeatmapCsv() {
    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    const items = cacheData?.raw || [];
    if (!items.length) {
      toast('当前没有可导出的数据');
      return;
    }
    const header = ['优先级', '代码', '名称', '市场', '最后数据日', '交易日差', '状态'];
    const rows = items.map((item, index) => [
      index + 1,
      item.code || '',
      item.name || '',
      getMarketLabel(item),
      item.last_update || '',
      item.trading_days_diff ?? '',
      item.status_label || item.status || ''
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
    const refreshBtn = document.getElementById('heatmapRefresh');
    if (refreshBtn) refreshBtn.addEventListener('click', refreshHeatmap);

    const generateIncrementalBtn = document.getElementById('generateIncrementalTasks');
    if (generateIncrementalBtn) {
      generateIncrementalBtn.addEventListener('click', generateIncrementalTasks);
    }

    const periodSelect = document.getElementById('heatmapPeriod');
    if (periodSelect) periodSelect.addEventListener('change', refreshHeatmap);

    const prevBtn = document.getElementById('heatmapPrevPage');
    const nextBtn = document.getElementById('heatmapNextPage');
    if (prevBtn) prevBtn.addEventListener('click', heatmapPrevPage);
    if (nextBtn) nextBtn.addEventListener('click', heatmapNextPage);

    // 顶栏“导出”按钮的全局处理器在 status-update.js，这里只暴露导出函数供其调用
  }

  // 供顶栏“导出”按钮在分析页时调用
  window.exportHeatmap = exportHeatmapCsv;
  // 供「数据健康」子页：点刷新时加载（refreshHealthBoard）、未加载时显示占位（showHealthIdle）
  window.refreshHealthBoard = refreshHeatmap;

  function showHealthIdle() {
    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    if (cacheData && (cacheData.raw || []).length) return; // 已有数据则保留
    const container = document.getElementById('heatmapContainer');
    if (container) {
      container.innerHTML = '<div class="stock-analysis-placeholder"><i class="ri-refresh-line"></i><span>点击右上角 ↻ 加载更新健康数据</span></div>';
    }
    const noteEl = document.getElementById('heatmapUpdatedAt');
    if (noteEl) noteEl.textContent = '尚未加载';
    renderStatistics(calculateStatistics([]));
    renderMarketStats([]);
    updatePaginationInfo();
    const narrative = document.getElementById('heatmapNarrative');
    if (narrative) narrative.textContent = '点击右上角刷新按钮加载更新健康数据。';
  }
  window.showHealthIdle = showHealthIdle;

  function initialize() {
    const finishInit = () => {
      bindEvents();
      // 不再自动加载：进入「数据健康」子页时由 analysis-dashboard.js 调 window.showHealthIdle
      // 显示占位，点右上角刷新按钮才真正抓数据。
    };

    if (document.readyState === 'loading') {
      document.addEventListener('DOMContentLoaded', finishInit);
    } else {
      finishInit();
    }
  }

  initialize();
})();


// 登录（无需验证）
(function initLogin(){
  const login = qs('#login');
  // 直接隐藏登录窗口，不再要求用户输入
  login.style.display = 'none';
  // 设置默认用户名称
  qs('#userStatus').textContent = `欢迎，管理员`;
  toast('已自动登录');
})();

// 标签导航与标题更新
(function initTabs(){
  const tabs = qsa('.sidebar .tab');
  const titleMap = { query: '查询', analysis: '分析', status: '数据状态', update: '数据更新', 'index-daily': '指数日线', 'task-monitor': '任务状态', tasks: '计划任务', config: '参数配置', sw_data: '申万数据', backup: '数据库备份', restore: '数据库恢复', 'trading-calendar': '交易日历' };
  function showTab(target){
    qsa('.section').forEach(s => s.classList.toggle('active', s.id === target));
    tabs.forEach(t => t.classList.toggle('active', t.dataset.target === target));
    qs('#pageTitle').textContent = titleMap[target] || '模块';
  }
  tabs.forEach(t => t.addEventListener('click', () => showTab(t.dataset.target)));
  showTab('query');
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
  
  // 添加刷新按钮事件监听
  if (refreshBtn) {
    refreshBtn.addEventListener('click', () => {
      refreshBtn.disabled = true;
      refreshBtn.textContent = '刷新中...';
      
      loadAllData().finally(() => {
        const btnTimeout = setTimeout(() => {
          refreshBtn.disabled = false;
          refreshBtn.textContent = '刷新';
        }, 500);
        MemoryManager.registerTimeout('refreshBtnReset', btnTimeout);
      });
    });
  }
  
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
  function escapeHtml(value) {
    return String(value ?? '').replace(/[&<>"']/g, c => (
      { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
    ));
  }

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

  // 调度重复状态胶囊
  function repeatsBadge(text) {
    let cls = 'limited';
    if (text === '已禁用') cls = 'disabled';
    else if (text === '无限重复') cls = 'infinite';
    return `<span class="task-status ${cls}">${escapeHtml(text || '未知')}</span>`;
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
    } catch (error) {
      console.error('加载任务统计失败:', error);
    }
  }

  // 加载最近任务
  async function loadRecentTasks() {
    try {
      const response = await fetch(`${API_BASE}/api/tasks/recent?limit=20`);
      const data = await response.json();
      
      if (data.success && data.tasks) {
        recentTasksTable.innerHTML = '';
        
        // 按开始时间降序排序
        const sortedTasks = [...data.tasks].sort((a, b) => {
          const timeA = a.started ? new Date(a.started).getTime() : 0;
          const timeB = b.started ? new Date(b.started).getTime() : 0;
          return timeB - timeA; // 降序排序
        });
        
        sortedTasks.forEach(task => {
          const tr = document.createElement('tr');
          tr.innerHTML = `
            <td class="ellip" title="${escapeHtml(task.name || '')}">${escapeHtml(task.name || '未命名任务')}</td>
            <td class="ellip" title="${escapeHtml(task.func || '')}">${escapeHtml(task.func || '-')}</td>
            <td class="nowrap">${statusBadge(task.status)}</td>
            <td class="nowrap">${formatDateTime(task.started)}</td>
            <td class="nowrap">${formatDateTime(task.stopped)}</td>
            <td><div class="clamp" title="${escapeHtml(task.result || '')}">${escapeHtml(task.result || '-')}</div></td>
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
          // 名称前的状态点：有错误日志标红，否则绿（不再把整名列染成绿/红）
          const dot = schedule.err_log
            ? `<span class="sched-dot err" title="${escapeHtml(schedule.err_log)}"></span>`
            : '<span class="sched-dot ok"></span>';

          tr.innerHTML = `
            <td><span class="sched-name">${dot}${escapeHtml(schedule.name)}</span></td>
            <td class="nowrap">${escapeHtml(schedule.schedule_type || '-')}</td>
            <td class="ellip" title="${escapeHtml(schedule.func || '')}">${escapeHtml(schedule.func || '-')}</td>
            <td class="nowrap">${formatDateTime(schedule.next_run)}</td>
            <td class="nowrap">${repeatsBadge(schedule.repeats_status)}</td>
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

  // 自动刷新（每30秒）
  setInterval(() => {
    refreshAll();
  }, 30000);

})();

// 龙虎榜机构追踪
(function initLHBQuery() {
  console.log('初始化龙虎榜机构追踪功能');
  const btn = qs('#lhbBtn');
  const dateEl = qs('#lhbDate');
  const queryTypeEl = qs('#lhbQueryType');
  const tbody = qs('#lhbTable');
  const loadingEl = qs('#lhbLoading');
  const noDataEl = qs('#lhbNoData');
  
  // 排序相关变量
  let currentData = []; // 存储原始数据
  let sortColumn = null; // 当前排序列索引
  let sortDirection = 0; // 0: 不排序, 1: 升序, -1: 降序
  
  // 可排序的列索引（直接对应数组索引位置）
  const sortableColumns = {
    2: 2, // 买入金额（数组索引2）
    3: 3, // 买入次数（数组索引3）
    4: 4, // 卖出金额（数组索引4）
    5: 5, // 卖出次数（数组索引5）
    6: 6   // 净额（数组索引6）
  };
  
  console.log('龙虎榜DOM元素状态:', { btn, dateEl, queryTypeEl, tbody, loadingEl, noDataEl });
  
  if (!btn || !dateEl || !queryTypeEl || !tbody || !loadingEl || !noDataEl) {
    console.warn('龙虎榜相关DOM元素未找到');
    return;
  }
  
  // 设置默认日期为当天
  const today = new Date();
  const formattedToday = today.toISOString().split('T')[0];
  dateEl.value = formattedToday;
  
  // 更新表头样式，添加排序图标
    function updateTableHeader() {
      const thead = tbody.parentNode.querySelector('thead tr');
      if (thead) {
        // 重置所有表头样式
        Array.from(thead.querySelectorAll('th')).forEach((th, index) => {
          // 清除之前的排序图标和样式
          th.innerHTML = th.textContent.replace(/\s*↑|↓$/g, '').trim();
          th.style.cursor = sortableColumns[index] ? 'pointer' : 'default';
          // 重置颜色为默认值
          th.style.color = '';
          
          // 添加排序图标和样式
          if (sortableColumns[index] && sortColumn === index) {
            if (sortDirection === 1) {
              th.innerHTML += ' ↑';
              th.style.color = '#f56c6c';
            } else if (sortDirection === -1) {
              th.innerHTML += ' ↓';
              th.style.color = '#67c23a';
            }
            // 不排序状态不设置颜色
          }
        });
      }
    }
  
  // 排序函数
  function sortData() {
    if (!sortColumn || sortDirection === 0) {
      return currentData.slice();
    }
    
    const index = sortableColumns[sortColumn];
    if (index === undefined) return currentData.slice();
    
    return currentData.slice().sort((a, b) => {
      const valA = parseFloat(a[index] || 0);
      const valB = parseFloat(b[index] || 0);
      
      if (sortDirection === 1) {
        return valA - valB;
      } else {
        return valB - valA;
      }
    });
  }
  
  // 渲染表格数据
  function renderTable(data) {
    tbody.innerHTML = '';
    
    // 限制显示最多200条记录
    data.slice(0, 200).forEach(function(row) {
      // 解析数据，从数组索引获取数据
      // 数组索引对应关系：0-code, 1-name, 2-buy_amount, 3-buy_times, 4-sell_amount, 5-sell_times, 6-net_amount, 7-query_type
      const stockCode = row[0] || '-';
      const stockName = row[1] || '-';
      const buyAmount = row[2] || 0;
      const buyTimes = row[3] || 0;
      const sellAmount = row[4] || 0;
      const sellTimes = row[5] || 0;
      const netAmount = row[6] || (parseFloat(buyAmount) - parseFloat(sellAmount)).toFixed(2);
      const queryType = row[7] || queryTypeEl.value;
      
      const tr = document.createElement('tr');
      tr.innerHTML = `
        <td>${stockCode}</td>
        <td>${stockName}</td>
        <td>${buyAmount}</td>
        <td>${buyTimes}</td>
        <td>${sellAmount}</td>
        <td>${sellTimes}</td>
        <td>${netAmount}</td>
        <td>${queryType}</td>
      `;
      
      // 设置净额的样式
      const netTd = tr.querySelector('td:nth-child(7)');
      if (parseFloat(netAmount) > 0) {
        netTd.style.color = '#f56c6c';
      } else if (parseFloat(netAmount) < 0) {
        netTd.style.color = '#67c23a';
      }
      
      tbody.appendChild(tr);
    });
  }
  
  // 初始化表头点击事件
  function initTableSorting() {
    const thead = tbody.parentNode.querySelector('thead tr');
    if (thead) {
      Array.from(thead.querySelectorAll('th')).forEach((th, index) => {
        if (sortableColumns[index]) {
          th.style.cursor = 'pointer';
          th.addEventListener('click', function() {
            // 切换排序状态：0 -> 1 -> -1 -> 0
            if (sortColumn === index) {
              // 当前列已经排序，切换到下一个状态
              if (sortDirection === 1) {
                sortDirection = -1; // 升序 -> 降序
              } else if (sortDirection === -1) {
                sortDirection = 0; // 降序 -> 不排序
              } else {
                sortDirection = 1; // 不排序 -> 升序
              }
            } else {
              sortColumn = index;
              sortDirection = 1; // 新列默认升序
            }
            
            // 更新表头样式
            updateTableHeader();
            
            // 重新渲染排序后的数据
            const sortedData = sortData();
            renderTable(sortedData);
          });
        }
      });
    }
  }
  
  // 通用查询函数
  async function queryDragonTiger(isDetail = false) {
    const ingestDate = (dateEl.value || '').trim();
    const queryType = queryTypeEl.value;
    
    console.log('查询参数:', { ingestDate, queryType, isDetail });
    
    // 构建API请求URL
    const apiPath = isDetail ? '/api/stocks/data/dragon_tiger/detail' : '/api/stocks/data/dragon_tiger';
    let url = `${API_BASE}/${apiPath}?date=${encodeURIComponent(ingestDate)}&symbol=${encodeURIComponent(queryType)}`;
    console.log('最终请求URL:', url);
    
    // 重置排序状态
    sortColumn = null;
    sortDirection = 0;
    
    // 设置加载状态
    btn.disabled = true;
    btn.textContent = '查询中...';
    tbody.innerHTML = '';
    loadingEl.style.display = 'block';
    noDataEl.style.display = 'none';
    
    try {
      // 发送请求
      const res = await fetch(url);
      
      if (!res.ok) {
        throw new Error(`HTTP错误，状态码: ${res.status}`);
      }
      
      const data = await res.json();
      
      // 检查响应数据格式
      if (Array.isArray(data)) {
        // 保存原始数据
        currentData = data;
        
        if (data.length === 0) {
          noDataEl.style.display = 'block';
          toast('未找到符合条件的龙虎榜数据');
          return;
        }
        
        // 更新表头样式
        updateTableHeader();
        
        // 渲染表格
        renderTable(data);
        
        toast(`查询完成：${data.length} 条龙虎榜记录${isDetail ? '（详细）' : ''}`);
      } else {
        // 如果不是预期的数组格式，尝试转换为JSON字符串以便调试
        console.log('返回的数据格式:', data);
        noDataEl.style.display = 'block';
        toast('后端返回的数据格式不正确');
      }
    } catch (e) {
      console.error('龙虎榜查询错误:', e);
      noDataEl.style.display = 'block';
      toast('查询失败：' + (e.message || '未知错误'));
    } finally {
      // 恢复按钮状态
      btn.disabled = false;
      btn.textContent = '查询';
      loadingEl.style.display = 'none';
    }
  }
  
  // 初始化表格排序
  initTableSorting();
  
  // 移除可能存在的旧事件监听器，防止重复绑定
  const newBtn = btn.cloneNode(true);
  btn.parentNode.replaceChild(newBtn, btn);
  
  // 查询按钮事件
  newBtn.addEventListener('click', function() {
    queryDragonTiger(false);
  });
  
  // 详情按钮已移除
})();

// MA(5) 示例
