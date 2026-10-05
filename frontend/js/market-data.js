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
  
  // 生成申万分类数据
  qs('#generateSwClassification')?.addEventListener('click', async () => {
    try {
      const resultEl = qs('#swClassificationResult');
      resultEl.textContent = '正在生成分类数据...';
      
      const response = await fetch(`${API_BASE}/api/stocks/sw/generate`, {
        method: 'POST'
      });
      
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      
      const data = await response.json();
      resultEl.textContent = `生成完成！${data.message || '已成功生成申万分类数据'}`;
    } catch (error) {
      console.error('生成分类数据失败:', error);
      qs('#swClassificationResult').textContent = `生成失败: ${error.message}`;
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
    thirdLevelContainer.style.backgroundColor = '#f5f5f5';
    thirdLevelContainer.style.borderRadius = '4px';
    
    // 添加标题
    const titleEl = document.createElement('h3');
    titleEl.textContent = `三级行业编号代码（共${industryCodes.length}个）`;
    titleEl.style.marginTop = '0';
    titleEl.style.color = '#333';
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
    callApiBtn.textContent = '同步申万三级股票分类';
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
      resultsContainer.style.backgroundColor = '#fff';
      resultsContainer.style.borderRadius = '4px';
      resultsContainer.style.border = '1px solid #ddd';
      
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
    progressText.style.color = '#333';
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
    statusEl.innerHTML = `<strong>同步申万三级股票分类</strong> - 正在处理 ${industryCodes.length} 个三级行业...`;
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
    dataEl.style.backgroundColor = '#fff';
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
  let heatmapChart = null;
  let currentHeatmapPage = 1;  // 当前页码
  let heatmapTotalPages = 1;  // 总页数
  let heatmapStocksPerPage = 0;  // 每页股票数
  let heatmapRowsPerPage = 0;  // 每页行数
  const API_BASE = 'http://127.0.0.1:8000';
  const CACHE_KEY = 'heatmap_full_data';
  
	  // 初始化热力图
	  function initChart() {
	    const container = document.getElementById('heatmapContainer');
	    if (!container) return;
	    
	    if (heatmapChart) {
	      heatmapChart.dispose();
	      heatmapChart = null;
	    }
    
    container.style.width = '100%';
    container.style.height = '100%';
    container.style.minHeight = '460px';
    container.style.boxSizing = 'border-box';
    container.style.display = 'block';
    container.style.margin = '0';
    container.style.padding = '0';
    
    // 立即刷新容器的布局计算
    container.offsetWidth; // 触发重排
    
	    console.log('[HealthBoard] 容器已初始化');
    
    // 响应式处理 - 使用防抖处理resize事件
    let resizeTimer;
    const resizeHandler = function() {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(handleResize, 50); // 50ms防抖
    };
    MemoryManager.registerListener(window, 'resize', resizeHandler, 'heatmap_resize');
    
    // 立即执行一次调整大小，确保初始加载时的布局正确
    handleResize();
    
    // 处理热力图调整大小
    function handleResize() {
      const cacheData = MemoryManager.caches.get(CACHE_KEY);
	      if (cacheData) {
        // 强制更新容器尺寸
        container.style.width = '100%';
        
        // 触发重排以获取准确的容器尺寸
        container.offsetWidth;
        
        const metrics = getHeatmapLayoutMetrics();
        
        // 更新缓存数据中的分页信息
        cacheData.transformed.stocksPerRow = metrics.stocksPerRow;
        cacheData.transformed.rowsPerPage = metrics.rowsPerPage;
        cacheData.transformed.stocksPerPage = metrics.stocksPerPage;
        cacheData.transformed.totalPages = Math.ceil(
          cacheData.transformed.totalStockCount / cacheData.transformed.stocksPerPage
        );
        
        // 重新设置全局分页变量
        heatmapStocksPerPage = cacheData.transformed.stocksPerPage;
        heatmapRowsPerPage = cacheData.transformed.rowsPerPage;
        heatmapTotalPages = cacheData.transformed.totalPages;
        
        // 确保当前页不超过总页数
        if (currentHeatmapPage > heatmapTotalPages) {
          currentHeatmapPage = heatmapTotalPages;
        }
        
	        // 重新渲染当前页
	        const currentPageData = getHeatmapPageData(currentHeatmapPage);
	        if (currentPageData) {
	          renderHeatmap(currentPageData);
	          updatePaginationInfo();
	        }
	      }
	    }
	  }
  
  // 缓存最近的数据，用于响应式调整
  // 使用MemoryManager管理缓存
  
  // 获取热力图数据
  async function fetchHeatmapData() {
    const period = document.getElementById('heatmapPeriod')?.value || '30';
    console.log('获取热力图数据，周期:', period);
    
    try {
      // 不设置limit参数，让后端返回所有股票数据
      const url = `${API_BASE}/api/stocks/data/heatmap?period=${period}&limit=50000`;
      console.log('API请求URL:', url);
      const response = await fetch(url);
      console.log('API响应状态:', response.status);
      
      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }
      const backendData = await response.json();
      console.log('后端返回原始数据:', backendData);
      
      // 转换后端返回的真实数据格式为前端需要的热力图格式
      const rawData = backendData.data || [];
      const transformedData = transformToHeatmapFormat(rawData, parseInt(period));
      console.log('转换后的热力图数据:', transformedData);
      
	      // 使用MemoryManager缓存数据
	      MemoryManager.registerCache(CACHE_KEY, {
	        raw: transformedData.fullBackendData || rawData,
	        period: parseInt(period),
	        transformed: transformedData
	      });
      
      return transformedData;
    } catch (error) {
      console.error('获取热力图数据失败:', error);
      toast('获取热力图数据失败，请稍后重试');
      // 只返回空数据，不使用模拟数据
      return {
        stockLabels: [],
        data: [],
        dates: []
      };
    }
  }
  
  // 判断是否为交易日（周一到周五为交易日，周末不是交易日）
  function isTradingDay(date) {
    // 参数验证
    if (!date) return false;
    
    const d = new Date(date);
    // 检查日期是否有效
    if (isNaN(d.getTime())) return false;
    
    const day = d.getDay();
    // 周一到周五为交易日（0是周日，6是周六）
    return day >= 1 && day <= 5;
  }
  
  // 计算两个日期之间的交易日数量（去除非交易日如周末）
  function getTradingDaysBetween(startDate, endDate) {
    // 参数验证
    if (!startDate || !endDate) return 0;
    
    let start = new Date(startDate);
    let end = new Date(endDate);
    
    // 检查日期是否有效
    if (isNaN(start.getTime()) || isNaN(end.getTime())) return 0;
    
    // 重置时间部分，只比较日期
    start.setHours(0, 0, 0, 0);
    end.setHours(0, 0, 0, 0);
    
    // 确保start <= end
    if (start > end) {
      [start, end] = [end, start];
    }
    
    let tradingDays = 0;
    
    // 计算两个日期之间的交易日数量，只统计周一到周五
    const current = new Date(start);
    while (current <= end) {
      if (isTradingDay(current)) {
        tradingDays++;
      }
      // 前进一天
      current.setDate(current.getDate() + 1);
    }
    
    // 返回两个日期之间的交易日数量（不包括开始日期本身）
    return tradingDays - 1;
  }

  function getHeatmapLayoutMetrics(override = {}) {
    const container = document.getElementById('heatmapContainer');
    const containerWidth = Math.max(container?.clientWidth || 0, 360);
    const containerHeight = Math.max(container?.clientHeight || 0, 420);
    const stocksPerRow = override.stocksPerRow || Math.max(5, Math.min(18, Math.floor(containerWidth / 64)));
    const rowsPerPage = override.rowsPerPage || Math.max(6, Math.min(14, Math.floor(containerHeight / 52)));

    return {
      containerWidth,
      containerHeight,
      stocksPerRow,
      rowsPerPage,
      stocksPerPage: stocksPerRow * rowsPerPage
    };
  }
  
  // 根据最后更新日期与今天的交易日差计算更新状态值
  function calculateUpdateStatus(lastUpdateDateStr) {
    if (!lastUpdateDateStr) return 0;
    
    const now = new Date();
    const currentHour = now.getHours();
    
    // 创建今天的日期对象
    const today = new Date();
    
    // 判断当前时间是否超过3点
    // 如果超过3点，今天算作一个完整的交易日
    // 如果没有超过3点，则使用昨天的日期作为结束日期
    const endDate = currentHour >= 15 ? today : new Date(today);
    if (currentHour < 15) {
      endDate.setDate(endDate.getDate() - 1);
    }
    
    // 重置时间部分，只比较日期
    endDate.setHours(0, 0, 0, 0);
    
    const lastUpdate = new Date(lastUpdateDateStr);
    lastUpdate.setHours(0, 0, 0, 0);
    
    // 计算交易日差
    const tradingDaysDiff = getTradingDaysBetween(lastUpdate, endDate);
    
    // 根据交易日差计算更新状态值
    if (tradingDaysDiff === 0) {
      return 1.0; // 今天更新，状态良好
    } else if (tradingDaysDiff === 1) {
      return 0.8; // 昨天更新，状态良好
    } else if (tradingDaysDiff === 2) {
      return 0.6; // 前天更新，状态一般
    } else if (tradingDaysDiff <= 5) {
      return 0.3; // 5个交易日内更新，状态较差
    } else {
      return 0.0; // 超过5个交易日未更新，状态差
    }
  }
  
	  // 将后端数据转换为热力图需要的格式 - 每个股票一个格子
	  function transformToHeatmapFormat(backendData, period, layoutOverride = null) {
	    console.log('开始转换数据，后端数据数量:', backendData.length, '周期:', period);

    const metrics = getHeatmapLayoutMetrics(layoutOverride || {});
    const { containerWidth, containerHeight, stocksPerRow, rowsPerPage, stocksPerPage } = metrics;
    
    // 计算总页数
    const totalPages = Math.ceil(backendData.length / stocksPerPage);
    
    console.log(`容器尺寸: ${containerWidth}x${containerHeight}px, 每行股票数: ${stocksPerRow}, 每页行数: ${rowsPerPage}, 每页股票数: ${stocksPerPage}, 总页数: ${totalPages}`);
    
	    // 按更新优先级排序：越滞后越靠前。
	    const displayData = [...backendData].sort((a, b) => {
	      const statusA = calculateUpdateStatus(a.last_update);
	      const statusB = calculateUpdateStatus(b.last_update);
	      if (statusA !== statusB) return statusA - statusB;
	      return (Number(b.days_since_update) || 0) - (Number(a.days_since_update) || 0);
	    });
    
    // 不限制显示的股票数量，显示所有股票
    const limitedData = displayData;
    
    // 为每个股票创建一个格子的数据点
    const data = [];
    const stockLabels = [];
    
    limitedData.forEach((stock, index) => {
      // 计算每个股票的坐标位置（x为列，y为行）
      const x = index % stocksPerRow;
      const y = Math.floor(index / stocksPerRow);
      
      // 根据最后更新日期计算更新状态值
      const updateStatus = calculateUpdateStatus(stock.last_update);
      
      // 确定更新状态描述
      let statusText;
      if (updateStatus === 1.0) {
        statusText = '今日已更新';
      } else if (updateStatus === 0.8) {
        statusText = '昨日已更新';
      } else if (updateStatus >= 0.6) {
        statusText = '近期已更新';
      } else if (updateStatus > 0) {
        statusText = '需要更新';
      } else {
        statusText = '严重滞后';
      }
      
      // 存储股票信息
      stockLabels.push({
        x: x,
        y: y,
        code: stock.code,
        name: stock.name,
        update_status: updateStatus,
        last_update: stock.last_update || '未知'
      });
      
      // 计算交易日差，确保只计算实际的交易日
      // 使用endDate而不是today以保持与calculateUpdateStatus函数一致
      const now = new Date();
      const currentHour = now.getHours();
      const today = new Date();
      const endDate = currentHour >= 15 ? today : new Date(today);
      if (currentHour < 15) {
        endDate.setDate(endDate.getDate() - 1);
      }
      endDate.setHours(0, 0, 0, 0);
      
      const tradingDaysDiff = getTradingDaysBetween(stock.last_update, endDate);
      
      // 添加热力图数据点，值使用计算出的更新状态
      data.push([
        x,  // x坐标
        y,  // y坐标
        updateStatus,  // 计算出的更新状态值（0-1）
	        {
	          code: stock.code,
	          name: stock.name,
	          update_status: updateStatus,
	          status: statusText,
	          last_update: stock.last_update || '未知',
	          trading_days_diff: tradingDaysDiff || 0,
	          days_since_update: stock.days_since_update ?? tradingDaysDiff ?? 0
	        }
	      ]);
	    });
    
    console.log('数据转换完成，股票标签数量:', stockLabels.length, '数据点数量:', data.length);
    
    return {
      stockLabels: stockLabels,
      data: data,
      stocksPerRow: stocksPerRow,
      containerWidth: containerWidth,
      containerHeight: containerHeight,
      totalRows: Math.ceil(stockLabels.length / stocksPerRow),
      totalStockCount: displayData.length, // 保存真实的总股票数量
      // 分页相关信息
	      fullBackendData: displayData,  // 保存完整且已按优先级排序的后端数据
      rowsPerPage: rowsPerPage,
      stocksPerPage: stocksPerPage,
      totalPages: totalPages
    };
  }
  
  // 生成模拟数据（用于测试）

  
  // 计算统计数据
  function calculateStatistics(data, totalCount) {
    const stats = {
      total: totalCount || data.length, // 使用传入的总数或默认使用数据长度
      today: 0,
      yesterday: 0,
      recent: 0,
      needUpdate: 0,
      severelyLagged: 0
    };
    
    data.forEach(item => {
      const status = item[2]; // 更新状态值
      if (status === 1.0) stats.today++;
      else if (status === 0.8) stats.yesterday++;
      else if (status >= 0.6) stats.recent++;
      else if (status > 0) stats.needUpdate++;
      else stats.severelyLagged++;
    });

    stats.timely = stats.today + stats.yesterday;
    stats.attention = stats.needUpdate + stats.severelyLagged;
    stats.timelyRate = stats.total ? Math.round((stats.timely / stats.total) * 100) : 0;
    stats.attentionRate = stats.total ? Math.round((stats.attention / stats.total) * 100) : 0;
    
    return stats;
  }
  
  // 创建并管理加载动画
  function getLoadingSpinner() {
    let spinner = document.getElementById('loadingSpinner');
    if (!spinner) {
      // 创建加载动画元素
      spinner = document.createElement('div');
      spinner.id = 'loadingSpinner';
      spinner.style.cssText = `
        position: absolute;
        top: 50%;
        left: 50%;
        transform: translate(-50%, -50%);
        width: 50px;
        height: 50px;
        border: 4px solid #f3f3f3;
        border-top: 4px solid #3498db;
        border-radius: 50%;
        animation: spin 1s linear infinite;
        z-index: 1000;
        display: none;
      `;
      
      // 添加动画样式
      const style = document.createElement('style');
      style.textContent = `
        @keyframes spin {
          0% { transform: translate(-50%, -50%) rotate(0deg); }
          100% { transform: translate(-50%, -50%) rotate(360deg); }
        }
      `;
      document.head.appendChild(style);
      
      // 添加到热力图容器中
      const container = document.getElementById('heatmapContainer');
      if (container) {
        container.appendChild(spinner);
      }
    }
    return spinner;
  }
  
  // 显示加载动画
  function showLoading() {
    const spinner = getLoadingSpinner();
    if (spinner) {
      spinner.style.display = 'block';
    }
  }
  
  // 隐藏加载动画
  function hideLoading() {
    const spinner = document.getElementById('loadingSpinner');
    if (spinner) {
      spinner.style.display = 'none';
    }
  }
  
	  function renderSummaryCards(stats) {
    const summaryContainer = document.getElementById('heatmapSummaryCards');
    if (!summaryContainer) return;

    const totalCount = stats.total || 0;
    const startStock = totalCount ? ((currentHeatmapPage - 1) * heatmapStocksPerPage + 1) : 0;
    const endStock = totalCount ? Math.min(currentHeatmapPage * heatmapStocksPerPage, totalCount) : 0;

    summaryContainer.innerHTML = `
	      <div class="heatmap-kpi">
	        <span class="heatmap-kpi-label">覆盖股票</span>
	        <span class="heatmap-kpi-value">${totalCount}</span>
	        <span class="heatmap-kpi-subtext">当前周期内纳入观察的股票总数</span>
      </div>
      <div class="heatmap-kpi">
        <span class="heatmap-kpi-label">及时更新</span>
        <span class="heatmap-kpi-value">${stats.timelyRate}%</span>
        <span class="heatmap-kpi-subtext">今日 ${stats.today} 只，昨日 ${stats.yesterday} 只</span>
      </div>
	      <div class="heatmap-kpi">
	        <span class="heatmap-kpi-label">待关注</span>
	        <span class="heatmap-kpi-value">${stats.attention}</span>
	        <span class="heatmap-kpi-subtext">占比 ${stats.attentionRate}% ，列表已优先展示</span>
	      </div>
	      <div class="heatmap-kpi">
	        <span class="heatmap-kpi-label">当前页</span>
	        <span class="heatmap-kpi-value">${startStock} - ${endStock}</span>
	        <span class="heatmap-kpi-subtext">按滞后优先排序，第 ${currentHeatmapPage} / ${heatmapTotalPages} 页</span>
	      </div>
	    `;
	  }

	  function inferMarket(code = '') {
	    const value = String(code || '');
	    if (value.startsWith('6')) return '沪市';
	    if (value.startsWith('0') || value.startsWith('3')) return '深市';
	    if (value.startsWith('4') || value.startsWith('8') || value.startsWith('9')) return '北交所';
	    return '其他';
	  }

	  function renderMarketStats(items = []) {
	    const marketContainer = document.getElementById('heatmapMarketStats');
	    if (!marketContainer) return;

	    const marketStats = {};
	    items.forEach((item) => {
	      const current = item?.[3] || {};
	      const market = inferMarket(current.code);
	      if (!marketStats[market]) marketStats[market] = { total: 0, attention: 0 };
	      marketStats[market].total += 1;
	      if ((current.update_status || 0) < 0.6) marketStats[market].attention += 1;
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
      { label: '今日已更新', value: stats.today, color: '#2f9e44' },
      { label: '昨日已更新', value: stats.yesterday, color: '#74c69d' },
      { label: '近两日更新', value: stats.recent, color: '#ffd166' },
      { label: '需要更新', value: stats.needUpdate, color: '#f4a261' },
      { label: '严重滞后', value: stats.severelyLagged, color: '#e76f51' }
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
      let healthText = '整体更新状态偏弱，需要尽快排查更新链路。';
      if (stats.timelyRate >= 85) {
        healthText = '整体更新状态很稳，大部分股票都保持在最新或次新的状态。';
      } else if (stats.timelyRate >= 65) {
        healthText = '整体更新状态不错，但已经出现一些需要持续关注的积压。';
      } else if (stats.timelyRate >= 45) {
        healthText = '更新覆盖一般，建议优先检查暖色块较集中的分页与区段。';
      }

      const laggedText = stats.severelyLagged > 0
        ? `其中有 ${stats.severelyLagged} 只股票已严重滞后，建议优先处理。`
        : '当前没有出现严重滞后的股票，风险相对可控。';

      narrativeContainer.textContent = `${healthText}${laggedText}`;
    }

    renderSummaryCards(stats);
  }
  
	  function renderHeatmapEmptyState(message = '当前没有可展示的热力图数据') {
	    const container = document.getElementById('heatmapContainer');
	    if (!container) return;

	    const emptyStats = calculateStatistics([], 0);
	    renderStatistics(emptyStats);
	    renderMarketStats([]);
	    container.innerHTML = `
	      <div style="height:100%; display:grid; place-items:center; text-align:center; color:#768a99;">
	        <div>
	          <div style="font-size:22px; font-weight:700; color:#30485e; margin-bottom:8px;">暂无数据</div>
	          <div>${message}</div>
	        </div>
	      </div>
	    `;
	  }

	  // 渲染热力图 - 每个股票一个格子
	  function renderHeatmap(data) {
	    console.log('渲染更新健康列表:', data);
	    const container = document.getElementById('heatmapContainer');
	    if (!container || !data || !data.data) {
	      console.error('更新健康数据不完整或容器未初始化');
	      hideLoading();
	      return;
	    }

	    if (!data.data.length) {
      renderHeatmapEmptyState('请尝试切换周期或确认数据库中已有股票日线数据。');
      hideLoading();
      return;
	    }

	    const totalStockCount = data.totalStockCount || data.data.length;
	    const fullStatsData = MemoryManager.caches.get(CACHE_KEY)?.transformed?.data || data.data;
	    const stats = calculateStatistics(fullStatsData, totalStockCount);
	    renderStatistics(stats);
	    renderMarketStats(fullStatsData);

	    const statusClassMap = {
	      '今日已更新': 'health-status-fresh',
	      '昨日已更新': 'health-status-good',
	      '近期已更新': 'health-status-recent',
	      '需要更新': 'health-status-stale',
	      '严重滞后': 'health-status-lagged'
	    };
	    const rows = data.data.map((item, index) => {
	      const current = item[3] || {};
	      const statusClass = statusClassMap[current.status] || 'health-status-stale';
	      const rank = (currentHeatmapPage - 1) * heatmapStocksPerPage + index + 1;
	      return `
	        <tr>
	          <td>${rank}</td>
	          <td>${current.code || '-'}</td>
	          <td>${current.name || '-'}</td>
	          <td>${inferMarket(current.code)}</td>
	          <td>${current.last_update || '未知'}</td>
	          <td>${current.trading_days_diff ?? current.days_since_update ?? 0} 天</td>
	          <td><span class="health-status-pill ${statusClass}">${current.status || '-'}</span></td>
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
	  }
  
  // 获取指定页的热力图数据
  function getHeatmapPageData(pageNum) {
    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    if (!cacheData || !cacheData.raw) return null;
    
    const startIndex = (pageNum - 1) * heatmapStocksPerPage;
    const endIndex = Math.min(startIndex + heatmapStocksPerPage, cacheData.raw.length);
    const pageData = cacheData.raw.slice(startIndex, endIndex);
    
    // 转换当前页的数据
    const period = document.getElementById('heatmapPeriod')?.value || '30';
    const transformed = transformToHeatmapFormat(pageData, period, {
      stocksPerRow: cacheData.transformed.stocksPerRow,
      rowsPerPage: cacheData.transformed.rowsPerPage
    });
    
    // 使用全局分页信息
    transformed.totalStockCount = cacheData.raw.length;
    transformed.fullBackendData = cacheData.raw; // 这里需要，用于后续分页
    transformed.totalPages = heatmapTotalPages;
    transformed.rowsPerPage = heatmapRowsPerPage;
    transformed.stocksPerPage = heatmapStocksPerPage;
    
    return transformed;
  }
  
  // 更新分页信息显示
  function updatePaginationInfo() {
    const cacheData = MemoryManager.caches.get(CACHE_KEY);
    const pageInfo = document.getElementById('heatmapPageInfo');
    const prevBtn = document.getElementById('heatmapPrevPage');
    const nextBtn = document.getElementById('heatmapNextPage');
    
    if (pageInfo) {
      const totalCount = cacheData?.raw?.length || 0;
      const startStock = totalCount ? ((currentHeatmapPage - 1) * heatmapStocksPerPage + 1) : 0;
      const endStock = totalCount ? Math.min(currentHeatmapPage * heatmapStocksPerPage, totalCount) : 0;
      pageInfo.textContent = totalCount
        ? `第 ${currentHeatmapPage} / ${heatmapTotalPages} 页 · ${startStock}-${endStock} / ${totalCount} 只股票`
        : '当前没有可展示的数据';
    }
    
    if (prevBtn) prevBtn.disabled = currentHeatmapPage <= 1;
    if (nextBtn) nextBtn.disabled = currentHeatmapPage >= heatmapTotalPages;
  }
  
  // 上一页
  function heatmapPrevPage() {
    if (currentHeatmapPage > 1) {
      currentHeatmapPage--;
      const pageData = getHeatmapPageData(currentHeatmapPage);
      if (pageData) {
        renderHeatmap(pageData);
        updatePaginationInfo();
      }
    }
  }
  
  // 下一页
  function heatmapNextPage() {
    if (currentHeatmapPage < heatmapTotalPages) {
      currentHeatmapPage++;
      const pageData = getHeatmapPageData(currentHeatmapPage);
      if (pageData) {
        renderHeatmap(pageData);
        updatePaginationInfo();
      }
    }
  }
  
  // 刷新热力图
	  async function refreshHeatmap() {
    console.log('开始刷新热力图');
    // 显示加载动画
    showLoading();
    
    try {
      await fetchHeatmapData();
      console.log('获取热力图数据成功，准备渲染');
      
      // 使用MemoryManager的缓存，并初始化分页
      const cacheData = MemoryManager.caches.get(CACHE_KEY);
      if (cacheData && cacheData.transformed) {
        currentHeatmapPage = 1;
        heatmapTotalPages = cacheData.transformed.totalPages || 1;
        heatmapStocksPerPage = cacheData.transformed.stocksPerPage || 0;
        heatmapRowsPerPage = cacheData.transformed.rowsPerPage || 0;
        
        const container = document.getElementById('heatmapContainer');
        if (container) {
          container.style.width = '100%';
          container.style.height = '100%';
          container.style.position = 'relative';
          container.offsetWidth;
          
          const firstPageData = getHeatmapPageData(1);
          if (firstPageData) {
            renderHeatmap(firstPageData);
            updatePaginationInfo();
          } else {
            renderHeatmapEmptyState();
          }
          
          setTimeout(() => {
            if (heatmapChart) {
              heatmapChart.resize();
            }
          }, 100);
        }
      }
    } catch (error) {
      console.error('刷新热力图失败:', error);
    } finally {
      // 无论成功失败都隐藏加载动画
      hideLoading();
    }
	  }

	  async function generateIncrementalTasks() {
	    const btn = document.getElementById('generateIncrementalTasks');
	    const oldText = btn?.textContent || '';
	    try {
	      if (btn) {
	        btn.disabled = true;
	        btn.textContent = '生成中...';
	      }
	      const response = await fetch(`${API_BASE}/api/stocks/update/incremental/generate`, {
	        method: 'POST'
	      });
	      const data = await response.json().catch(() => ({}));
	      if (!response.ok || data.success === false) {
	        throw new Error(data.message || `HTTP ${response.status}`);
	      }
	      toast(`${data.message || '增量任务生成完成'}，待处理 ${data.pending_after ?? '-'} 个`);
	      await refreshHeatmap();
	      if (typeof pollProgress === 'function') {
	        pollProgress();
	      }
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
	  
	  // 绑定事件
	  function bindEvents() {
	    const refreshBtn = document.getElementById('heatmapRefresh');
	    if (refreshBtn) {
	      refreshBtn.addEventListener('click', refreshHeatmap);
	    }

	    const generateIncrementalBtn = document.getElementById('generateIncrementalTasks');
	    if (generateIncrementalBtn) {
	      generateIncrementalBtn.addEventListener('click', generateIncrementalTasks);
	    }
    
    // 周期改变时自动刷新
    const periodSelect = document.getElementById('heatmapPeriod');
    if (periodSelect) {
      periodSelect.addEventListener('change', refreshHeatmap);
    }
    
    // 翻页按钮事件
    const prevBtn = document.getElementById('heatmapPrevPage');
    const nextBtn = document.getElementById('heatmapNextPage');
    if (prevBtn) {
      prevBtn.addEventListener('click', heatmapPrevPage);
    }
    if (nextBtn) {
      nextBtn.addEventListener('click', heatmapNextPage);
    }
  }
  
  // 初始化
  function initialize() {
    // 等待DOM完全加载
    if (document.readyState === 'loading') {
      document.addEventListener('DOMContentLoaded', finishInit);
    } else {
      finishInit();
    }
    
    function finishInit() {
      initChart();
      bindEvents();
      
      // 当分析页面被显示时自动加载数据
      const analysisSection = document.getElementById('analysis');
      const observer = new MutationObserver((mutations) => {
        mutations.forEach((mutation) => {
          if (mutation.attributeName === 'style') {
            const displayStyle = analysisSection.style.display;
            if (!displayStyle || displayStyle !== 'none') {
              // 短暂延迟以确保DOM已渲染完成
              setTimeout(() => {
                // 确保容器尺寸正确
                const container = document.getElementById('heatmapContainer');
                if (container) {
                  container.style.width = '100%';
                  container.offsetWidth;
                  refreshHeatmap();
                }
              }, 150); // 增加延迟以确保DOM完全渲染
            }
          }
        });
      });
      
      observer.observe(analysisSection, {
        attributes: true
      });
      
      // 如果当前已经在分析页面，立即加载数据
      if (analysisSection && (!analysisSection.style.display || analysisSection.style.display !== 'none')) {
        setTimeout(() => {
          const container = document.getElementById('heatmapContainer');
          if (container) {
            container.style.width = '100%';
            container.offsetWidth;
            refreshHeatmap();
          }
        }, 200);
      }
    }
  }
  
  // 导出功能支持
  window.exportHeatmap = function() {
    if (heatmapChart) {
      const link = document.createElement('a');
      link.download = 'heatmap.png';
      link.href = heatmapChart.getDataURL({
        type: 'png',
        pixelRatio: 2,
        backgroundColor: '#fff'
      });
      link.click();
      toast('热力图导出成功');
    }
  };
  
  // 启动初始化
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initialize);
  } else {
    initialize();
  }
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
  const titleMap = { query: '查询', analysis: '分析', profile: '个人中心', status: '数据状态', update: '数据更新', 'index-daily': '指数日线', 'task-monitor': '任务状态', tasks: '计划任务', config: '参数配置', sw_data: '申万数据', backup: '数据库备份', restore: '数据库恢复', 'stock-sync': '股票数据同步', 'trading-calendar': '交易日历', 'sw-sync': '申万数据同步' };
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

  // 获取状态样式类名
  function getStatusClass(status) {
    const statusMap = {
      '成功': 'status-success',
      '失败': 'status-failed',
      '运行中': 'status-started',
      '排队中': 'status-queued'
    };
    return statusMap[status] || '';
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
          const statusClass = getStatusClass(task.status);
          
          tr.innerHTML = `
            <td>${task.name || '未命名任务'}</td>
            <td>${task.func || '-'}</td>
            <td class="${statusClass}">${task.status}</td>
            <td>${formatDateTime(task.started)}</td>
            <td>${formatDateTime(task.stopped)}</td>
            <td>${task.result || '-'}</td>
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
          // 根据repeats_status设置状态样式
          let statusClass = '';
          if (schedule.repeats_status === '已禁用') {
            statusClass = 'status-disabled';
          } else if (schedule.repeats_status === '无限重复') {
            statusClass = 'status-infinite';
          } else {
            statusClass = 'status-limited';
          }
          
          // 根据是否有错误日志决定名称颜色
          const nameClass = schedule.err_log ? 'status-failed' : 'status-success';
          
          tr.innerHTML = `
            <td class="${nameClass}">${schedule.name}</td>
            <td>${schedule.schedule_type}</td>
            <td>${schedule.func || '-'}</td>
            <td>${formatDateTime(schedule.next_run)}</td>
            <td class="${statusClass}">${schedule.repeats_status || '未知'}</td>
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

// 历史行情查询
// 查询界面选项卡切换功能
(function initQueryTabs() {
  const queryRoot = document.querySelector('#query');
  if (!queryRoot) return;
  const tabBtns = queryRoot.querySelectorAll('.tab-btn');
  
  tabBtns.forEach(btn => {
    btn.addEventListener('click', function() {
      const tab = this.getAttribute('data-tab');
      
      tabBtns.forEach(b => b.classList.remove('active'));
      queryRoot.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));
      
      // 添加当前激活状态
      this.classList.add('active');
      queryRoot.querySelector(`#${tab}`)?.classList.add('active');
    });
  });
})();

// 历史行情查询
(function initQuery() {
  console.log('初始化历史行情查询功能');
  const btn = qs('#queryBtn');
  const codeEl = qs('#queryCode');
  const startDateEl = qs('#startDate');
  const endDateEl = qs('#endDate');
  const tbody = qs('#queryTable');
  const adjustTypeEls = document.getElementsByName('adjustType');
  const dataSourceEls = document.getElementsByName('dailyDataSource');
  const dataSourceStatusEl = qs('#historicalDataSourceStatus');
  
  // 分页相关元素
  const prevPageBtn = qs('#prevPage');
  const nextPageBtn = qs('#nextPage');
  const currentPageEl = qs('#currentPage');
  const totalPagesEl = qs('#totalPages');
  const pageSizeEl = qs('#pageSize');
  
  // 全局变量用于分页
  let allData = []; // 存储完整查询结果
  let currentPage = 1;
  let pageSize = 20;
  
  console.log('DOM元素状态:', { btn, codeEl, startDateEl, endDateEl, tbody, adjustTypeEls, dataSourceEls });
  
  if (!btn || !codeEl || !startDateEl || !endDateEl || !tbody || adjustTypeEls.length === 0 || dataSourceEls.length === 0) {
    console.warn('查询相关DOM元素未找到');
    return;
  }
  
  // 获取选中的复权类型
  function getAdjustType() {
    for (const el of adjustTypeEls) {
      if (el.checked) {
        // 根据用户要求处理复权类型
        if (el.value === 'qfq') return 'qfq'; // 前复权
        if (el.value === 'hfq') return 'hfq'; // 后复权
        return ''; // 不复权，返回空字符串
      }
    }
    return 'qfq'; // 默认前复权
  }

  function getDataSource() {
    for (const el of dataSourceEls) {
      if (el.checked) {
        return el.value === 'database' ? 'database' : 'csv';
      }
    }
    return 'csv';
  }

  function updateDataSourceStatus() {
    if (!dataSourceStatusEl) return;
    dataSourceStatusEl.textContent = getDataSource() === 'database'
      ? '数据来源：后端数据库'
      : '数据来源：CSV 文件';
  }

  dataSourceEls.forEach((el) => {
    el.addEventListener('change', updateDataSourceStatus);
  });
  updateDataSourceStatus();
  
  // 设置默认日期范围（最近7天）
  function setDefaultDates() {
    const endDate = new Date();
    const startDate = new Date();
    startDate.setDate(startDate.getDate() - 7);
    
    startDateEl.valueAsDate = startDate;
    endDateEl.valueAsDate = endDate;
  }
  
  // 初始化时设置默认日期
  setDefaultDates();
  
  // 移除可能存在的旧事件监听器，防止重复绑定
  const newBtn = btn.cloneNode(true);
  btn.parentNode.replaceChild(newBtn, btn);
  
  // 渲染表格数据（支持分页）
  function renderTableData(page = 1) {
    if (allData.length === 0) {
      tbody.innerHTML = '<tr><td colspan="9" style="text-align:center;">暂无数据</td></tr>';
      return;
    }
    
    // 计算分页参数
    const totalPages = Math.ceil(allData.length / pageSize);
    const currentPageNum = Math.max(1, Math.min(page, totalPages));
    const startIndex = (currentPageNum - 1) * pageSize;
    const endIndex = Math.min(startIndex + pageSize, allData.length);
    const currentData = allData.slice(startIndex, endIndex);
    
    // 更新页码信息
    currentPage = currentPageNum;
    currentPageEl.textContent = currentPageNum;
    totalPagesEl.textContent = totalPages;
    
    // 更新按钮状态
    prevPageBtn.disabled = currentPageNum <= 1;
    nextPageBtn.disabled = currentPageNum >= totalPages;
    
    // 渲染当前页数据
    tbody.innerHTML = '';
    currentData.forEach(function(row) {
      // 根据后端返回的数组格式解析数据：[trade_date, open, close, high, low, volume, amount, outstanding_share, turnover]
      const date = row[0] || '-';
      const open = row[1] || '-';
      const close = row[4] || '-'; // 注意索引位置，根据后端代码调整
      const high = row[2] || '-';
      const low = row[3] || '-';
      const volume = row[5] || '-';
      // 新增字段
      const amount = row[6] || '-';
      const outstandingShare = row[8] || '-';
      const turnover = row[7] || '-';
      
      const tr = document.createElement('tr');
      tr.innerHTML = `
        <td>${date}</td>
        <td>${open}</td>
        <td>${close}</td>
        <td>${high}</td>
        <td>${low}</td>
        <td>${volume}</td>
        <td>${amount}</td>
        <td>${outstandingShare}</td>
        <td>${turnover}</td>
      `;
      tbody.appendChild(tr);
    });
  }
  
  // 绑定分页事件
  function bindPaginationEvents() {
    // 上一页
    prevPageBtn.addEventListener('click', function() {
      if (currentPage > 1) {
        renderTableData(currentPage - 1);
      }
    });
    
    // 下一页
    nextPageBtn.addEventListener('click', function() {
      const totalPages = Math.ceil(allData.length / pageSize);
      if (currentPage < totalPages) {
        renderTableData(currentPage + 1);
      }
    });
    
    // 每页条数变化
    pageSizeEl.addEventListener('change', function() {
      pageSize = parseInt(this.value);
      renderTableData(1); // 重置到第一页
    });
  }
  
  // 初始化分页功能
  bindPaginationEvents();
  
  newBtn.addEventListener('click', async function() {
    console.log('查询按钮被点击');
    const code = (codeEl.value || '').trim();
    console.log('查询股票代码:', code);
    if (!code) {
      toast('请输入股票代码');
      return;
    }
    
    // 获取日期并格式化
    const startDate = startDateEl.value ? startDateEl.value.replace(/-/g, '') : '';
    const endDate = endDateEl.value ? endDateEl.value.replace(/-/g, '') : '';
    
    // 获取复权类型与数据来源
    const adjustType = getAdjustType();
    const dataSource = getDataSource();
    console.log('复权类型:', adjustType, '数据来源:', dataSource);
    
    // 构建API请求URL
    console.log('使用API_BASE:', API_BASE);
    let url = `${API_BASE}/api/stocks/data/daily?code=${encodeURIComponent(code)}&adjust=${adjustType}&data_source=${encodeURIComponent(dataSource)}`;
    if (startDate) url += `&start_date=${startDate}`;
    if (endDate) url += `&end_date=${endDate}`;
    console.log('最终请求URL:', url);
    
    // 设置加载状态
    newBtn.disabled = true;
    newBtn.textContent = '查询中...';
    tbody.innerHTML = '<tr><td colspan="9" style="text-align:center;">查询中...</td></tr>';
    
    try {
      // 发送请求
      const res = await fetch(url);
      
      if (!res.ok) {
        throw new Error(`HTTP错误，状态码: ${res.status}`);
      }
      
      const data = await res.json();
      
      // 检查响应数据格式
      if (Array.isArray(data)) {
        // 保存完整数据用于分页
        allData = data;
        
        // 重置到第一页并渲染
        renderTableData(1);
        
        toast(`查询完成：${data.length} 条记录`);
      } else {
        // 如果不是预期的数组格式，尝试转换为JSON字符串以便调试
        console.log('返回的数据格式:', data);
        tbody.innerHTML = '<tr><td colspan="9" style="text-align:center;">数据格式错误</td></tr>';
        toast('后端返回的数据格式不正确');
        allData = [];
        renderTableData(1); // 重置分页状态
      }
    } catch (e) {
      console.error('查询错误:', e);
      tbody.innerHTML = '<tr><td colspan="9" style="text-align:center;">查询失败</td></tr>';
      toast('查询失败：' + (e.message || '未知错误'));
      allData = [];
      renderTableData(1); // 重置分页状态
    } finally {
      // 恢复按钮状态
      newBtn.disabled = false;
      newBtn.textContent = '查询';
    }
  });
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
