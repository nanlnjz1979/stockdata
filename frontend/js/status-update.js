(function initMA(){
  const btn = qs('#ma5Btn');
  const input = qs('#ma5Input');
  const out = qs('#ma5Output');
  if (!btn) return;
  btn.addEventListener('click', () => {
    const arr = (input.value || '1,2,3,4,5,6,7,8,9').split(',').map(v => parseFloat(v.trim())).filter(v => !isNaN(v));
    const ma5 = arr.map((_, i) => {
      if (i < 4) return null;
      const s = arr.slice(i-4, i+1).reduce((a,b)=>a+b,0);
      return +(s/5).toFixed(2);
    });
    out.textContent = JSON.stringify(ma5, null, 2);
  });
})();

// 关注和预警功能已移除

// 数据状态模块（筛选+备份健康）
(function initStatus(){
  
  // 选项卡切换功能
  function initTabs() {
    const tabBtns = document.querySelectorAll('.tab-btn');
    const tabContents = document.querySelectorAll('.tab-content');
    
    tabBtns.forEach(btn => {
      btn.addEventListener('click', () => {
        const tabId = btn.getAttribute('data-tab');
        
        // 更新按钮状态
        tabBtns.forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        
        // 更新内容显示
        tabContents.forEach(content => {
          content.classList.remove('active');
          if (content.id === tabId) {
            content.classList.add('active');
          }
        });
      });
    });
  }

  // 进度条动画函数
  function animateProgress(progressBar, progressText, targetPercent, message = '处理中...') {
    let current = 0;
    const interval = setInterval(() => {
      current += 1;
      progressBar.style.width = `${current}%`;
      progressText.textContent = `${message} ${current}%`;
      
      if (current >= targetPercent) {
        clearInterval(interval);
        setTimeout(() => {
          progressBar.parentElement.style.display = 'none';
        }, 1000);
      }
    }, 30);
  }

  // 数据完整性检查
  function initIntegrityCheck() {
    // 初始化筛选功能
    initFilter();
    const checkBtn = document.getElementById('checkIntegrityBtn');
    const progressEl = document.getElementById('integrityProgress');
    const progressBar = document.getElementById('integrityProgressBar');
    const progressText = document.getElementById('integrityProgressText');
    
    // 获取结果容器
    function getResultsContainer() {
      return document.getElementById('integrityResultsContainer');
    }
    
    // 存储所有结果记录，用于筛选
    let allResults = [];
    
    // 创建问题详情模态框
      function createIssueModal() {
        let modal = document.getElementById('issueDetailModal');
        if (!modal) {
          modal = document.createElement('div');
          modal.id = 'issueDetailModal';
          modal.className = 'modal';
          modal.style.display = 'none';
          modal.style.position = 'fixed';
          modal.style.zIndex = '1000';
          modal.style.left = '0';
          modal.style.top = '0';
          modal.style.width = '100%';
          modal.style.height = '100%';
          modal.style.overflow = 'auto';
          modal.style.backgroundColor = 'rgba(0,0,0,0.4)';
          modal.innerHTML = `
            <div style="background-color: #fefefe; margin: 15% auto; padding: 20px; border: 1px solid #888; width: 80%; max-width: 800px; max-height: 70vh; overflow-y: auto; border-radius: 8px;">
              <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px;">
                <h2 style="margin: 0;">股票数据问题详情</h2>
                <button id="closeModalBtn" style="background: none; border: none; font-size: 28px; cursor: pointer; color: #aaa;">&times;</button>
              </div>
              <div id="modalContent"></div>
            </div>
          `;
          document.body.appendChild(modal);
          
          // 添加关闭按钮事件
          document.getElementById('closeModalBtn').addEventListener('click', function() {
            modal.style.display = 'none';
          });
          
          // 点击模态框外部关闭
          window.addEventListener('click', function(event) {
            if (event.target === modal) {
              modal.style.display = 'none';
            }
          });
        }
        return modal;
      }
      
      // 显示问题详情
      function showIssueDetails(stockCode, stockName) {
        // 查找对应的结果记录
        const result = allResults.find(r => r.stock_code === stockCode);
        if (!result || !result.details) return;
        
        // 创建并显示模态框
        const modal = createIssueModal();
        const content = document.getElementById('modalContent');
        
        // 构建详细内容
        let detailHtml = `<h3>${stockCode} ${stockName}</h3>`;
        detailHtml += '<div style="margin-top: 15px;">';
        
        // 显示详细问题记录
        if (result.details.date_gaps && result.details.date_gaps.length > 0) {
          detailHtml += '<div style="margin-bottom: 15px;">';
          detailHtml += '<h4>缺失的日期:</h4>';
          detailHtml += '<p>' + result.details.date_gaps.join(', ') + '</p>';
          detailHtml += '</div>';
        }
        
        if (result.details.missing_adjustment && result.details.missing_adjustment.length > 0) {
          detailHtml += '<div style="margin-bottom: 15px;">';
          detailHtml += '<h4>缺失的复权数据:</h4>';
          detailHtml += '<p>' + result.details.missing_adjustment.join(', ') + '</p>';
          detailHtml += '</div>';
        }
        
        if (result.details.old_data_dates && result.details.old_data_dates.length > 0) {
          detailHtml += '<div style="margin-bottom: 15px;">';
          detailHtml += '<h4>需要更新的数据日期:</h4>';
          detailHtml += '<p>' + result.details.old_data_dates.join(', ') + '</p>';
          detailHtml += '</div>';
        }
        
        // 如果没有详细信息
        if (!result.details.date_gaps && !result.details.missing_adjustment && !result.details.old_data_dates) {
          detailHtml += '<p>暂无详细问题记录</p>';
        }
        
        detailHtml += '</div>';
        content.innerHTML = detailHtml;
        modal.style.display = 'block';
      }
      
      // 添加单条结果到表格开头
      function addResultToTable(result) {
        const tbody = document.getElementById('integrityResultsTable');
        if (!tbody) return;
        
        // 保存结果到数组
        allResults.push(result);
        
        // 检查是否需要显示该记录
        if (!shouldShowRecord(result)) {
          return; // 如果不符合筛选条件，不添加到表格
        }
        
        const row = document.createElement('tr');
        // 存储结果状态，用于筛选
        row.dataset.status = result.status;
        
        // 设置状态样式
        let statusClass = 'status-complete';
        let statusText = '完整';
        if (result.status === 'partial') {
          statusClass = 'status-partial';
          statusText = '部分完整';
        } else if (result.status === 'missing') {
          statusClass = 'status-missing';
          statusText = '缺失';
        }
        
        row.innerHTML = `
          <td>${result.stock_code}</td>
          <td>${result.stock_name}</td>
          <td>${result.total_records}</td>
          <td><span class="status-badge ${statusClass}" data-stock-code="${result.stock_code}" data-stock-name="${result.stock_name}">${statusText}</span></td>
          <td>${result.issues && result.issues.length > 0 ? result.issues.join(', ') : '-'}</td>
        `;
        
        // 将新行插入到表格开头
        if (tbody.firstChild) {
          tbody.insertBefore(row, tbody.firstChild);
        } else {
          tbody.appendChild(row);
        }
        
        // 添加点击事件到部分完整状态标签
        if (result.status === 'partial') {
          const statusBadge = row.querySelector('.status-badge.status-partial');
          if (statusBadge) {
            statusBadge.style.cursor = 'pointer';
            statusBadge.addEventListener('click', function() {
              const stockCode = this.getAttribute('data-stock-code');
              const stockName = this.getAttribute('data-stock-name');
              showIssueDetails(stockCode, stockName);
            });
          }
        }
      }
    
    // 检查记录是否应该显示
    function shouldShowRecord(result) {
      const selectedOption = document.querySelector('input[name="showComplete"]:checked').value;
      if (selectedOption === 'all') {
        return true; // 显示所有记录
      } else if (selectedOption === 'onlyProblem') {
        // 仅显示有问题的记录（状态不是ok/complete）
        return result.status !== 'ok' && result.status !== 'complete';
      }
      return true;
    }
    
    // 筛选并重新显示所有记录
      function filterRecords() {
        const tbody = document.getElementById('integrityResultsTable');
        if (!tbody) return;
        
        // 清空表格
        tbody.innerHTML = '';
        
        // 重新添加符合条件的记录
        allResults.forEach(result => {
          if (shouldShowRecord(result)) {
            const row = document.createElement('tr');
            row.dataset.status = result.status;
            
            // 设置状态样式
            let statusClass = 'status-complete';
            let statusText = '完整';
            if (result.status === 'partial') {
              statusClass = 'status-partial';
              statusText = '部分完整';
            } else if (result.status === 'missing') {
              statusClass = 'status-missing';
              statusText = '缺失';
            }
            
            row.innerHTML = `
              <td>${result.stock_code}</td>
              <td>${result.stock_name}</td>
              <td>${result.total_records}</td>
              <td><span class="status-badge ${statusClass}" data-stock-code="${result.stock_code}" data-stock-name="${result.stock_name}">${statusText}</span></td>
              <td>${result.issues && result.issues.length > 0 ? result.issues.join(', ') : '-'}</td>
            `;
            
            // 添加到表格（保持原有顺序）
            tbody.appendChild(row);
            
            // 添加点击事件到部分完整状态标签
            if (result.status === 'partial') {
              const statusBadge = row.querySelector('.status-badge.status-partial');
              if (statusBadge) {
                statusBadge.style.cursor = 'pointer';
                statusBadge.addEventListener('click', function() {
                  const stockCode = this.getAttribute('data-stock-code');
                  const stockName = this.getAttribute('data-stock-name');
                  showIssueDetails(stockCode, stockName);
                });
              }
            }
          }
        });
      }
    
    // 初始化筛选功能
    function initFilter() {
      const radioButtons = document.querySelectorAll('input[name="showComplete"]');
      radioButtons.forEach(radio => {
        radio.addEventListener('change', filterRecords);
      });
    }
    
    checkBtn.addEventListener('click', async () => {
      // 显示进度条
      progressEl.style.display = 'block';
      progressBar.style.width = '0%';
      checkBtn.disabled = true;
      
      // 获取结果容器并清空表格
      const container = getResultsContainer();
      if (container) {
        container.style.display = 'block'; // 显示结果容器
      }
      const tbody = document.getElementById('integrityResultsTable');
      if (tbody) {
        tbody.innerHTML = '';
      }
      
      // 重置结果数组
      allResults = [];
      
      try {
        // 第一步：获取统计数据
        const statsResponse = await fetch(`${API_BASE}/api/stocks/integrity/check`);
        const statsData = await statsResponse.json();
        
        // 更新统计显示
        document.getElementById('integrityTotal').textContent = statsData.total;
        document.getElementById('integrityMissing').textContent = statsData.missing;
        document.getElementById('integrityComplete').textContent = statsData.complete;
        
        // 第二步：使用stocks_with_data逐个检查每个股票代码
        const stockCodes = statsData.stocks_with_data || [];
        let problemCount = 0;
        
        for (let i = 0; i < stockCodes.length; i++) {
          const stockCode = stockCodes[i];
          
          // 调用API检查单个股票
          const stockResponse = await fetch(`${API_BASE}/api/stocks/integrity/check`, {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json'
            },
            body: JSON.stringify({ stock_code: stockCode })
          });
          
          const stockData = await stockResponse.json();
          
          // 添加结果到表格（新记录显示在最前面）
          if (stockData) {
            addResultToTable(stockData);
            if (stockData.status !== 'ok') {
              problemCount++;
            }
          }
          
          // 更新进度
          const progress = ((i + 1) / stockCodes.length) * 100;
          progressBar.style.width = `${progress}%`;
          progressText.textContent = `完整性检查中 ${progress.toFixed(1)}% - ${stockCode}`;
          
          // 短暂延迟以允许UI更新
          await new Promise(resolve => setTimeout(resolve, 100));
        }
        
        toast(`数据完整性检查完成：共检查${stockCodes.length}只股票，发现${problemCount}只股票有问题`);
        
      } catch (error) {
        progressText.textContent = '检查失败';
        toast('检查失败：' + error.message);
        console.error('Integrity check error:', error);
      } finally {
        checkBtn.disabled = false;
      }
    });
  }

  // 数据格式标准化
  function initFormatStandardization() {
    const standardizeBtn = document.getElementById('standardizeFormatBtn');
    const progressEl = document.getElementById('formatProgress');
    const progressBar = document.getElementById('formatProgressBar');
    const progressText = document.getElementById('formatProgressText');
    const resultsContainer = document.getElementById('formatResultsContainer');
    const resultsTable = document.getElementById('formatResultsTable');
    
    // 添加错误处理，防止元素不存在时出错
    if (!standardizeBtn || !progressEl || !progressBar || !progressText) {
      console.warn('格式标准化相关元素未找到，跳过初始化');
      return;
    }
    
    standardizeBtn.addEventListener('click', async () => {
      // 显示进度条
      progressEl.style.display = 'block';
      progressBar.style.width = '0%';
      standardizeBtn.disabled = true;
      
      // 清空并隐藏结果列表
      if (resultsTable) resultsTable.innerHTML = '';
      if (resultsContainer) resultsContainer.style.display = 'none';
      
      try {
        // 第一步：获取股票代码列表（调用stocks/integrity/check接口的GET方法）
        progressText.textContent = '获取股票列表...';
        const stocksResponse = await fetch(`${API_BASE}/api/stocks/integrity/check`);
        
        if (!stocksResponse.ok) {
          throw new Error(`获取股票列表失败: ${stocksResponse.status}`);
        }
        
        const stocksData = await stocksResponse.json();
        // 从响应中提取有数据的股票列表
        const stockCodes = stocksData?.stocks_with_data || [];
        
        if (stockCodes.length === 0) {
          toast('没有可处理的股票数据');
          return;
        }
        
        progressText.textContent = `开始格式标准化检查，共${stockCodes.length}只股票`;
        
        // 初始化统计数据
        let totalProcessed = 0;
        let standardizedCount = 0;
        let nonStandardCount = 0;
        let allCheckResults = [];
        
        // 第二步：对每个股票进行格式标准化检查
        for (let i = 0; i < stockCodes.length; i++) {
          const stockCode = stockCodes[i];
          
          try {
            // 调用格式标准化检查API
            progressText.textContent = `格式标准化检查中 ${i+1}/${stockCodes.length} - ${stockCode}`;
            const standardizationResponse = await fetch(
              `${API_BASE}/api/stocks/format/standardization`,
              {
                method: 'POST',
                headers: {
                  'Content-Type': 'application/json'
                },
                body: JSON.stringify({ stock_code: stockCode })
              }
            );
            
            if (!standardizationResponse.ok) {
              throw new Error(`股票${standardizationResponse.statusText}`);
            }
            
            const checkResult = await standardizationResponse.json();
            allCheckResults.push(checkResult);
            
            // 显示结果列表
              if (resultsContainer) resultsContainer.style.display = 'block';
              
              // 添加结果到表格顶部（确保最新的在上面）
              if (resultsTable) addResultToTable(checkResult, new Date());
            
            // 更新统计数据
            totalProcessed++;
            if (checkResult.overall_status === 'pass') {
              standardizedCount++;
            } else {
              nonStandardCount++;
            }
            
          } catch (err) {
            console.error(`处理股票${stockCode}时出错:`, err);
            nonStandardCount++;
            totalProcessed++;
            
            // 添加错误结果到表格
              if (resultsContainer) resultsContainer.style.display = 'block';
              if (resultsTable) {
                addResultToTable({
                  stock_code: stockCode,
                  stock_name: '未知',
                  overall_status: 'error',
                  details: { error: err.message }
                }, new Date());
              }
          }
          
          // 更新进度
          const progress = ((i + 1) / stockCodes.length) * 100;
          progressBar.style.width = `${progress}%`;
          
          // 短暂延迟以允许UI更新
          await new Promise(resolve => setTimeout(resolve, 100));
        }
        
        // 更新统计数据显示
        document.getElementById('formatTotal').textContent = totalProcessed;
        document.getElementById('formatStandardized').textContent = standardizedCount;
        document.getElementById('formatNonStandard').textContent = nonStandardCount;
        
        // 显示详细结果（可以根据需要扩展）
        console.log('格式标准化检查结果:', allCheckResults);
        
        toast(`格式标准化检查完成：共处理${totalProcessed}只股票，${standardizedCount}只格式正常，${nonStandardCount}只有格式问题`);
        
      } catch (error) {
        console.error('格式标准化检查失败:', error);
        toast('格式标准化检查失败: ' + error.message);
      } finally {
        standardizeBtn.disabled = false;
      }
    });
    
    // 添加结果到表格的函数
    function addResultToTable(result, checkTime) {
      const formattedTime = checkTime.toLocaleString('zh-CN', {
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit'
      });
      
      // 处理四个检查项的结果
      const checkItems = {
        accuracy_check: result?.accuracy_check || { status: 'unknown' },
        logical_check: result?.logical_check || { status: 'unknown' },
        format_check: result?.format_check || { status: 'unknown' },
        suspension_check: result?.suspension_check || { status: 'unknown' }
      };
      
      // 构建问题描述
      let issues = [];
      if (result.overall_status === 'error') {
        issues.push(result?.error || '检查过程发生错误');
      } else {
        // 收集各检查项的问题
        Object.entries(checkItems).forEach(([key, check]) => {
          if (check.status && check.status !== 'pass' && check.issues && check.issues.length > 0) {
            const checkNames = {
              accuracy_check: '准确性',
              logical_check: '逻辑性',
              format_check: '格式',
              suspension_check: '停牌日'
            };
            issues.push(`${checkNames[key]}问题: ${check.issues.join('; ')}`);
          }
        });
      }
      
      const issuesText = issues.length > 0 ? issues.join(', ') : '无问题';
      
      // 设置状态样式
      let statusText, statusClass;
      switch (result.overall_status) {
        case 'pass':
          statusText = '通过';
          statusClass = 'success';
          break;
        case 'warning':
          statusText = '警告';
          statusClass = 'warning';
          break;
        case 'error':
          statusText = '错误';
          statusClass = 'error';
          break;
        default:
          statusText = '未知';
          statusClass = '';
      }
      
      // 检查项状态样式函数
      const getCheckStatusHTML = (checkName, checkData) => {
        let checkStatusText, checkStatusClass;
        switch (checkData.status) {
          case 'pass':
            checkStatusText = '通过';
            checkStatusClass = 'success';
            break;
          case 'warn':
          case 'warning':
            checkStatusText = '警告';
            checkStatusClass = 'warning';
            break;
          case 'fail':
          case 'error':
            checkStatusText = '失败';
            checkStatusClass = 'error';
            break;
          default:
            checkStatusText = '未知';
            checkStatusClass = '';
        }
        
        // 是否有详细信息
        const hasDetails = checkData.issues && checkData.issues.length > 0 || 
                          (checkData.details && checkData.details.suspension_days && checkData.details.suspension_days.length > 0);
        const titleText = hasDetails ? `点击查看${checkName}详细问题` : `${checkName}检查结果`;
        
        return `
          <span 
            class="check-item ${checkStatusClass}" 
            style="
              cursor: ${hasDetails ? 'pointer' : 'default'};
              padding: 2px 6px;
              border-radius: 8px;
              font-size: 11px;
              ${checkStatusClass === 'success' ? 'background-color: #e8f5e8; color: #388e3c;' : 
                checkStatusClass === 'warning' ? 'background-color: #fff3cd; color: #856404;' : 
                checkStatusClass === 'error' ? 'background-color: #f8d7da; color: #721c24;' : 
                'background-color: #e9ecef; color: #6c757d;'}
              ${hasDetails ? 'border: 1px dashed #ccc;' : ''}
            "
            title="${titleText}"
            data-check-data='${JSON.stringify(checkData)}'
          >
            ${checkStatusText}
            ${hasDetails ? '<small style="margin-left: 2px; color: #666;">(点击查看)</small>' : ''}
          </span>
        `;
      };
      
      // 创建行元素并添加到表格顶部
      const row = document.createElement('tr');
      row.className = statusClass;
      row.innerHTML = `
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0;">${formattedTime}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0;">${result.stock_code || '未知'}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0;">${result.stock_name || '未知'}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0;">
          <span style="
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 12px;
            ${statusClass === 'success' ? 'background-color: #e8f5e8; color: #388e3c;' : 
              statusClass === 'warning' ? 'background-color: #fff3cd; color: #856404;' : 
              statusClass === 'error' ? 'background-color: #f8d7da; color: #721c24;' : 
              'background-color: #e9ecef; color: #6c757d;'}
          ">
            ${statusText}
          </span>
        </td>
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0;">
          <div style="display: flex; gap: 6px; flex-wrap: wrap;">
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: #666;">准确性</span>
              ${getCheckStatusHTML('准确性', checkItems.accuracy_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: #666;">逻辑性</span>
              ${getCheckStatusHTML('逻辑性', checkItems.logical_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: #666;">格式</span>
              ${getCheckStatusHTML('格式', checkItems.format_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: #666;">停牌日</span>
              ${getCheckStatusHTML('停牌日', checkItems.suspension_check)}
            </div>
          </div>
        </td>
        <td style="padding: 8px 10px; border-bottom: 1px solid #e0e0e0; max-width: 300px; word-wrap: break-word;">${issuesText}</td>
      `;
      
      // 添加点击事件处理程序，用于显示详细问题
      row.querySelectorAll('.check-item[data-check-data]').forEach(item => {
        item.addEventListener('click', function() {
          const checkData = JSON.parse(this.getAttribute('data-check-data'));
          const issues = checkData.issues || [];
          const checkName = this.parentElement.querySelector('span:first-child').textContent;
          
          // 创建并显示模态框
          let modal = document.getElementById('issueDetailModal');
          if (!modal) {
            modal = document.createElement('div');
            modal.id = 'issueDetailModal';
            modal.className = 'dialog-overlay';
            modal.style.display = 'none';
            modal.innerHTML = `
              <div class="dialog">
                <div class="dialog-header">
                  <h3>${checkName}检查详细问题</h3>
                  <button class="dialog-close">&times;</button>
                </div>
                <div class="dialog-content" id="modalIssuesContent"></div>
              </div>
            `;
            document.body.appendChild(modal);
            
            // 添加关闭事件
            modal.querySelector('.dialog-close').addEventListener('click', function() {
              modal.style.display = 'none';
            });
            
            // 点击外部关闭
            modal.addEventListener('click', function(event) {
              if (event.target === modal) {
                modal.style.display = 'none';
              }
            });
          }
          
          // 更新模态框内容
          modal.querySelector('h3').textContent = `${checkName}检查详细问题`;
          const content = modal.querySelector('#modalIssuesContent');
          
          // 构建详细内容
          let issuesHtml = `<div style="margin-bottom: 16px;">
            <strong>股票代码:</strong> ${result.stock_code || '未知'}<br>
            <strong>股票名称:</strong> ${result.stock_name || '未知'}<br>
            <strong>检查时间:</strong> ${formattedTime}
          </div>`;
          
          // 特殊处理停牌日检查，尝试显示具体的停牌日期列表
          if (checkName === '停牌日') {
            issuesHtml += `<div style="margin-top: 16px;">
              <h4 style="margin-top: 0; margin-bottom: 12px; color: #333;">停牌日期列表:</h4>`;
            
            // 尝试从checkItems中获取详细的停牌日期信息
            const suspensionData = checkItems.suspension_check;
            if (suspensionData && suspensionData.details && suspensionData.details.suspension_days) {
              const suspensionDays = suspensionData.details.suspension_days;
              if (suspensionDays.length > 0) {
                // 显示总个数
                issuesHtml += `<div style="margin-bottom: 12px; padding: 8px; background-color: #f8f9fa; border-radius: 4px;">
                  <strong>停牌日总个数:</strong> <span style="color: #d32f2f; font-weight: bold;">${suspensionDays.length}</span> 天
                </div>`;
                
                // 按月份分组显示停牌日期
                const groupedDays = {};
                suspensionDays.forEach(day => {
                  // 提取年月作为分组键
                  const monthKey = day.substring(0, 7); // 格式如 "2023-01"
                  if (!groupedDays[monthKey]) {
                    groupedDays[monthKey] = [];
                  }
                  groupedDays[monthKey].push(day);
                });
                
                issuesHtml += `<div style="margin-left: 10px;">`;
                // 遍历所有月份分组
                let monthIndex = 0;
                Object.entries(groupedDays).sort().forEach(([month, days]) => {
                  const monthName = month.substring(0, 4) + '年' + month.substring(5) + '月';
                  const monthId = `month_${monthIndex}`;
                  monthIndex++;
                  
                  issuesHtml += `<div style="margin-bottom: 8px;">
                    <div style="cursor: pointer; padding: 6px; background-color: #e9ecef; border-radius: 4px; display: flex; justify-content: space-between; align-items: center;">
                      <span style="color: #333; font-weight: bold;">${monthName}</span>
                      <span style="color: #666; display: flex; align-items: center;">
                        <span style="margin-right: 8px;">(${days.length}个)</span>
                        <span class="toggle-icon" data-target="${monthId}" style="font-size: 12px; transition: transform 0.2s;">▼</span>
                      </span>
                    </div>
                    <div id="${monthId}" style="display: none; margin-top: 6px; margin-left: 15px;">
                      <ul style="margin: 0; padding-left: 20px;">`;
                  days.forEach(day => {
                    issuesHtml += `<li style="margin-bottom: 4px; line-height: 1.3; color: #666;">${day}</li>`;
                  });
                  issuesHtml += `</ul>
                    </div>
                  </div>`;
                });
                
                // 模态框内容加载后添加事件处理
                setTimeout(() => {
                  // 为所有切换图标添加点击事件
                  document.querySelectorAll('.toggle-icon').forEach(icon => {
                    // 先移除可能存在的旧事件监听器
                    const newIcon = icon.cloneNode(true);
                    icon.parentNode.replaceChild(newIcon, icon);
                    
                    newIcon.addEventListener('click', function(e) {
                      e.stopPropagation();
                      const targetId = this.getAttribute('data-target');
                      const targetElement = document.getElementById(targetId);
                      if (targetElement.style.display === 'none') {
                        targetElement.style.display = 'block';
                        this.textContent = '▲';
                      } else {
                        targetElement.style.display = 'none';
                        this.textContent = '▼';
                      }
                    });
                  });
                  
                  // 点击整个月份标题也可以展开/折叠
                  document.querySelectorAll('.toggle-icon').forEach(icon => {
                    const parentDiv = icon.closest('div[style*="cursor: pointer"]');
                    if (parentDiv) {
                      parentDiv.addEventListener('click', function() {
                        const icon = this.querySelector('.toggle-icon');
                        icon.click();
                      });
                    }
                  });
                }, 100);
                
                issuesHtml += `</div>`;
              } else {
                issuesHtml += `<p style="color: #666;">未找到具体的停牌日期记录</p>`;
              }
            } else if (issues.length > 0) {
              // 如果没有详细的停牌日期列表，则显示通用问题信息
              issuesHtml += `<ul style="margin: 0; padding-left: 20px;">`;
              issues.forEach(issue => {
                issuesHtml += `<li style="margin-bottom: 8px; line-height: 1.4; color: #666;">${issue}</li>`;
              });
              issuesHtml += `</ul>`;
            } else {
              issuesHtml += `<p style="color: #666;">未找到详细的停牌日信息</p>`;
            }
            
            issuesHtml += `</div>`;
          } else {
            // 其他检查项按类型分组显示
            // 定义问题类型分组规则
            const issueTypePatterns = {
              '缺失数据': [/缺失/, /不存在/, /空值/],
              '格式错误': [/格式/, /类型/, /字符/, /无效/],
              '逻辑错误': [/逻辑/, /矛盾/, /不一致/, /冲突/],
              '数值异常': [/数值/, /异常/, /超出/, /范围/]
            };
            
            // 分组问题
            const groupedIssues = {
              '其他问题': []
            };
            
            issues.forEach(issue => {
              let assigned = false;
              // 尝试匹配已知类型
              Object.entries(issueTypePatterns).forEach(([type, patterns]) => {
                if (!groupedIssues[type]) {
                  groupedIssues[type] = [];
                }
                
                for (const pattern of patterns) {
                  if (pattern.test(issue)) {
                    groupedIssues[type].push(issue);
                    assigned = true;
                    break;
                  }
                }
              });
              
              // 未匹配到类型的问题放入其他类别
              if (!assigned) {
                groupedIssues['其他问题'].push(issue);
              }
            });
            
            issuesHtml += `<div style="margin-top: 16px;">`;
            
            // 遍历所有分组显示问题
            let hasIssues = false;
            Object.entries(groupedIssues).forEach(([type, typeIssues]) => {
              if (typeIssues.length > 0) {
                hasIssues = true;
                issuesHtml += `<div style="margin-bottom: 16px;">
                  <h4 style="margin-top: 0; margin-bottom: 8px; color: #333; font-size: 14px;">${type} (${typeIssues.length}个):</h4>
                  <ul style="margin: 0; padding-left: 20px;">`;
                typeIssues.forEach(issue => {
                  issuesHtml += `<li style="margin-bottom: 6px; line-height: 1.4; color: #666;">${issue}</li>`;
                });
                issuesHtml += `</ul>
                </div>`;
              }
            });
            
            // 如果没有问题
            if (!hasIssues) {
              issuesHtml += `<p style="color: #666;">未发现具体问题</p>`;
            }
            
            issuesHtml += `</div>`;
          }
          
          content.innerHTML = issuesHtml;
          
          // 显示模态框
          modal.style.display = 'flex';
        });
      });
      
      // 添加到表格顶部
      resultsTable.insertBefore(row, resultsTable.firstChild);
    }
  }

  // CSV异常值处理
  function initOutlierHandling() {
    const detectBtn = document.getElementById('detectOutliersBtn');
    const handleBtn = document.getElementById('handleOutliersBtn');
    const progressEl = document.getElementById('outlierProgress');
    const progressBar = document.getElementById('outlierProgressBar');
    const progressText = document.getElementById('outlierProgressText');
    
    // 逐条检测股票函数
      async function detectStocksOneByOne(stockList, progressBar, progressText) {
        let processedCount = 0;
        const totalCount = stockList.length;
        let successCount = 0;
        let failedCount = 0;
        
        // 创建一个显示检测结果的区域
        const resultContainer = document.getElementById('stockListContent');
        let resultHtml = '<div style="font-size: 14px;">检测进度:<br></div>';
        resultContainer.innerHTML = resultHtml;
        
        // 遍历股票列表进行检测
        for (const stockCode of stockList) {
          try {
            processedCount++;
            
            // 更新进度信息
            const progressPercentage = Math.floor((processedCount / totalCount) * 100);
            progressBar.style.width = `${progressPercentage}%`;
            progressText.textContent = `正在检测 ${stockCode} (${processedCount}/${totalCount})`;
            
            // 调用post方法检测单个股票
            const checkResponse = await fetch(`${API_BASE}/api/stocks/integrity/csv_check`, {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json'
              },
              body: JSON.stringify({ stock_code: stockCode })
            });
            
            const checkResult = await checkResponse.json();
            
            // 更新检测结果显示
            if (checkResponse.ok) {
              successCount++;
              
              // 获取检测结果
              const accuracyCheck = checkResult.accuracy_check || { status: 'unknown' };
              const logicalCheck = checkResult.logical_check || { status: 'unknown' };
              const formatCheck = checkResult.format_check || { status: 'unknown' };
              const suspensionCheck = checkResult.suspension_check || { status: 'unknown' };
              const enhancedCheck = checkResult.enhanced_check || { status: 'unknown' };
              
              // 格式化时间（只显示时分秒）
              const timestamp = checkResult.timestamp ? new Date(checkResult.timestamp).toLocaleTimeString('zh-CN', {hour: '2-digit', minute:'2-digit', second:'2-digit'}) : '未知时间';
              
              // 构建单行7列的检测结果HTML（带颜色标识和完整错误详情提示）
              // 处理每个检测结果的错误信息，包含issues字段
              const getErrorDetail = (check) => {
                if (check.status !== 'fail') return `${check.status === 'pass' ? '通过' : '未知'}`;
                
                let details = [];
                // 添加错误消息
                if (check.error_message || check.message) {
                  details.push(check.error_message || check.message);
                }
                
                // 添加issues信息（如果存在）
                if (check.issues && Array.isArray(check.issues) && check.issues.length > 0) {
                  check.issues.forEach((issue, index) => {
                    if (typeof issue === 'string') {
                      details.push(`问题${index + 1}: ${issue}`);
                    } else if (typeof issue === 'object') {
                      // 尝试提取对象中的有价值信息
                      const issueStr = Object.entries(issue)
                        .map(([key, value]) => `${key}: ${value}`)
                        .join(', ');
                      details.push(`问题${index + 1}: ${issueStr}`);
                    }
                  });
                }
                
                return details.length > 0 ? details.join('\n') : '检测失败';
              };
              
              resultHtml += `
                <div class="stock-result-item" style="border-bottom: 1px solid #eee; padding: 8px 0; display: flex; align-items: center; font-size: 12px;">
                  <div style="width: 10%; font-weight: bold;">${checkResult.stock_code}</div>
                  <div style="width: 15%;">${checkResult.stock_name}</div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${accuracyCheck.status === 'pass' ? '#e8f5e9' : '#ffebee'}; color: ${accuracyCheck.status === 'pass' ? '#2e7d32' : '#c62828'}; border-radius: 3px; cursor: pointer;" title="准确性检测${getErrorDetail(accuracyCheck)}">
                    ${accuracyCheck.status === 'pass' ? '✓' : accuracyCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${logicalCheck.status === 'pass' ? '#e8f5e9' : '#ffebee'}; color: ${logicalCheck.status === 'pass' ? '#2e7d32' : '#c62828'}; border-radius: 3px; cursor: pointer;" title="逻辑性检测${getErrorDetail(logicalCheck)}">
                    ${logicalCheck.status === 'pass' ? '✓' : logicalCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${formatCheck.status === 'pass' ? '#e8f5e9' : '#ffebee'}; color: ${formatCheck.status === 'pass' ? '#2e7d32' : '#c62828'}; border-radius: 3px; cursor: pointer;" title="格式检测${getErrorDetail(formatCheck)}">
                    ${formatCheck.status === 'pass' ? '✓' : formatCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${suspensionCheck.status === 'pass' ? '#e8f5e9' : '#ffebee'}; color: ${suspensionCheck.status === 'pass' ? '#2e7d32' : '#c62828'}; border-radius: 3px; cursor: pointer;" title="停牌检测${getErrorDetail(suspensionCheck)}">
                    ${suspensionCheck.status === 'pass' ? '✓' : suspensionCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 15%; text-align: center; padding: 2px; background-color: ${enhancedCheck.status === 'pass' ? '#e8f5e9' : '#ffebee'}; color: ${enhancedCheck.status === 'pass' ? '#2e7d32' : '#c62828'}; border-radius: 3px; cursor: pointer;" title="增强校验${getErrorDetail(enhancedCheck)}">
                    ${enhancedCheck.status === 'pass' ? '✓' : enhancedCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; color: #666;">${timestamp}</div>
                </div>
              `;
            } else {
              failedCount++;
              // 失败时也保持7列格式，但只显示关键信息
              resultHtml += `
                <div class="stock-result-item" style="border-bottom: 1px solid #eee; padding: 8px 0; display: flex; align-items: center; font-size: 12px;">
                  <div style="width: 10%; font-weight: bold; color: #f44336;">${stockCode}</div>
                  <div style="width: 15%; color: #f44336;">检测失败</div>
                  <div style="width: 10%; text-align: center; color: #f44336;">✗</div>
                  <div style="width: 10%; text-align: center; color: #f44336;">✗</div>
                  <div style="width: 10%; text-align: center; color: #f44336;">✗</div>
                  <div style="width: 10%; text-align: center; color: #f44336;">✗</div>
                  <div style="width: 15%; text-align: center; color: #f44336;">✗</div>
                  <div style="width: 10%; color: #666; font-size: 11px;">${checkResult.error || '未知错误'}</div>
                </div>
              `;
            }
            
            resultContainer.innerHTML = resultHtml;
            resultContainer.scrollTop = resultContainer.scrollHeight; // 自动滚动到底部
            
            // 更新剩余数量
            document.getElementById('outlierRemaining').textContent = totalCount - processedCount;
            document.getElementById('outlierHandled').textContent = processedCount;
            
            // 短暂延迟，避免请求过于密集
            await new Promise(resolve => setTimeout(resolve, 100));
            
          } catch (error) {
            failedCount++;
            resultHtml += `<div style="color: #ff9800; font-size: 12px;">! ${stockCode}: 请求错误 - ${error.message}</div>`;
            resultContainer.innerHTML = resultHtml;
            resultContainer.scrollTop = resultContainer.scrollHeight;
          }
        }
        
        // 检测完成后更新UI
        progressText.textContent = '检测完成';
        toast(`检测完成: 成功 ${successCount} 只, 失败 ${failedCount} 只`);
      }
      
      detectBtn.addEventListener('click', async () => {
        try {
          // 清空并隐藏之前的股票列表
          const stockListContainer = document.getElementById('stockListContainer');
          const stockListContent = document.getElementById('stockListContent');
          stockListContent.textContent = '';
          stockListContainer.style.display = 'none';
          
          // 显示进度条
          progressEl.style.display = 'block';
          progressBar.style.width = '0%';
          progressText.textContent = '正在获取待检测股票列表...';
        
        // 调用POST方法获取待检测的股票代码（直接发送空请求体）
        // 调用GET方法获取待检测的股票代码
        const postResponse = await fetch(`${API_BASE}/api/stocks/integrity/csv_check`, {
          headers: {
            'Content-Type': 'application/json'
          }
        });
        
        if (!postResponse.ok) {
          throw new Error(`获取待检测股票失败: ${postResponse.status}`);
        }
        
        // 模拟进度更新
        progressBar.style.width = '50%';
        
        const result = await postResponse.json();
        
        // 如果API返回了待检测的股票列表
        if (result.pending_stocks && result.pending_stocks.length > 0) {
          const pendingStocks = result.pending_stocks;
          
          // 更新统计数据
          const detected = pendingStocks.length;
          const handled = 0;
          const remaining = detected;
          
          document.getElementById('outlierDetected').textContent = detected;
          document.getElementById('outlierHandled').textContent = handled;
          document.getElementById('outlierRemaining').textContent = remaining;
          
          // 显示待检测的股票代码
          console.log('待检测的股票代码:', pendingStocks);
          toast(`已获取待检测股票列表：共${detected}只股票需要检测`);
          
          // 显示股票列表容器
          const stockListContainer = document.getElementById('stockListContainer');
          stockListContainer.style.display = 'block';
          
          // 滚动到列表区域
          stockListContainer.scrollIntoView({ behavior: 'smooth', block: 'start' });
          
          // 开始逐条检测每个股票
          await detectStocksOneByOne(pendingStocks, progressBar, progressText);
        } else {
          // 如果没有待检测的股票
          progressBar.style.width = '100%';
          toast('当前没有需要检测的股票');
        }
      } catch (error) {
        console.error('检测异常值失败:', error);
        toast(`检测失败: ${error.message}`);
        progressEl.style.display = 'none';
      }
    });
    
    handleBtn.addEventListener('click', () => {
      const remaining = parseInt(document.getElementById('outlierRemaining').textContent) || 0;
      if (remaining === 0) {
        toast('没有需要处理的异常值');
        return;
      }
      
      // 显示进度条
      progressEl.style.display = 'block';
      progressBar.style.width = '0%';
      
      // 模拟异步处理
      setTimeout(() => {
        animateProgress(progressBar, progressText, 100, 'CSV异常值处理中');
        
        // 更新统计数据
        setTimeout(() => {
          const detected = parseInt(document.getElementById('outlierDetected').textContent) || 0;
          const handled = detected; // 全部处理完成
          const remaining = 0;
          
          document.getElementById('outlierHandled').textContent = handled;
          document.getElementById('outlierRemaining').textContent = remaining;
          
          toast(`CSV异常值处理完成：已处理所有${handled}个异常值`);
        }, 3000);
      }, 500);
    });
  }

  function buildUrl(){
    return `${API_BASE}/api/stocks/status`;
  }

  async function reload(){
    try {
      const res = await fetch(buildUrl());
      const data = await res.json();
      
      // 初始化统计数据为模拟值
      setTimeout(() => {
        // 完整性检查
        document.getElementById('integrityTotal').textContent = '0';
        document.getElementById('integrityMissing').textContent = '0';
        document.getElementById('integrityComplete').textContent = '0%';
        
        // 格式标准化
        document.getElementById('formatTotal').textContent = '0';
        document.getElementById('formatStandardized').textContent = '0';
        document.getElementById('formatNonStandard').textContent = '0';
        
        // CSV异常值处理
        document.getElementById('outlierDetected').textContent = '0';
        document.getElementById('outlierHandled').textContent = '0';
        document.getElementById('outlierRemaining').textContent = '0';
      }, 100);
    } catch(e) {
      console.error('加载状态数据失败:', e);
    }
  }

  // 初始化各功能
  initTabs();
  initIntegrityCheck();
  initFormatStandardization();
  initOutlierHandling();
  
  const statusTab = document.querySelector('.sidebar .tab[data-target="status"]');
  if (statusTab) statusTab.addEventListener('click', reload);
  reload();
})();

// 导出（图表PNG + 表格CSV）
(function initExport(){
  const btn = qs('#exportBtn');
  if (!btn) return;
  btn.addEventListener('click', () => {
    // 检查是否在分析页面且有热力图
    const analysisSection = document.getElementById('analysis');
    const heatmapContainer = document.getElementById('heatmapContainer');
    
    if (analysisSection && !analysisSection.style.display && heatmapContainer && window.exportHeatmap) {
      // 在热力图页面，调用热力图导出
      window.exportHeatmap();
    } else {
      // 常规导出逻辑
      try {
        const chartEl = qs('#chart');
        if (chartEl) {
          const chart = echarts.getInstanceByDom(chartEl);
          if (chart) {
            const url = chart.getDataURL({ type: 'png', pixelRatio: 2, backgroundColor: '#fff' });
            const a = document.createElement('a'); a.href = url; a.download = 'chart.png'; a.click();
          }
        }
      } catch {}
      
      try {
        const queryTable = qs('#queryTable');
        if (queryTable) {
          const rows = [['日期','开盘','收盘','最高','最低','成交量']].concat(Array.from(queryTable.querySelectorAll('tr')).map(tr => Array.from(tr.children).map(td => td.textContent)));
          const csv = rows.map(r => r.map(v => '"'+String(v).replace(/"/g,'\"')+'"').join(',')).join('\n');
          const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
          const a2 = document.createElement('a'); a2.href = URL.createObjectURL(blob); a2.download = 'query.csv'; a2.click();
          toast('已导出图表与表格');
        }
      } catch {}
    }
  });
})();

// 数据更新板块
(function initUpdate(){
  const qdbEl = document.getElementById('updateQdb');
  const paramsEl = document.getElementById('updateQdbParams');
  const basicEl = document.getElementById('updateBasicCount');
  const poolAvailableEl = document.getElementById('poolAvailableConnections');
  const poolTotalEl = document.getElementById('poolTotalConnections');
  const poolRangeEl = document.getElementById('poolConnectionRange');
  
  const fullBtn = document.getElementById('updateFull');
  const fullStatusEl = document.getElementById('updateFullStatus');
  const pauseBtn = document.getElementById('updatePause');
  const stopBtn = document.getElementById('updateStop');

  const queueStartBtn = document.getElementById('queueUpdateStart');
  const queueToggleBtn = document.getElementById('queueUpdateToggle');
  const queueStopBtn = document.getElementById('queueUpdateStop');
  const queueStatusEl = document.getElementById('queueUpdateStatus');
	  const queueSummaryEl = document.getElementById('queueUpdateSummary');
	  const queueSpeedEl = document.getElementById('queueUpdateSpeed');
	  const queueEtaEl = document.getElementById('queueUpdateEta');
	  const queueFinishEl = document.getElementById('queueUpdateFinish');
	  const queueBlocksEl = document.getElementById('queueUpdateBlocks');
  const queueCurrentCodesEl = document.getElementById('queueUpdateCurrentCodes');
  const adjustFactorSummaryEl = document.getElementById('adjustFactorSummary');
  const adjustFactorBlocksEl = document.getElementById('adjustFactorBlocks');
  const adjustFactorCurrentCodesEl = document.getElementById('adjustFactorCurrentCodes');
  const financialDataSummaryEl = document.getElementById('financialDataSummary');
  const financialDataBlocksEl = document.getElementById('financialDataBlocks');
  const financialDataCurrentCodesEl = document.getElementById('financialDataCurrentCodes');
  const indexComponentsSummaryEl = document.getElementById('indexComponentsSummary');
  const indexComponentsBlocksEl = document.getElementById('indexComponentsBlocks');
  const indexComponentsCurrentCodesEl = document.getElementById('indexComponentsCurrentCodes');
  const indexComponentsStatusEl = document.getElementById('updateIndexComponentsStatus');
   let paused = false;
   let queuePaused = false;
  let adjustFactorVisualStateCache = {};
  let financialVisualStateCache = {};
  let indexComponentsVisualStateCache = {};

  function normalizeCurrentItems(value) {
    if (Array.isArray(value)) {
      return value.filter(item => item && item !== '-');
    }
    if (typeof value === 'string' && value.trim() && value.trim() !== '-') {
      return [value.trim()];
    }
    return [];
  }

  function renderProgressBlocks(containerEl, totalCodes = 0, updatedCount = 0, activeCount = 0) {
    if (!containerEl) return;

    const total = Math.max(0, Number(totalCodes) || 0);
    const completed = Math.max(0, Math.min(total, Number(updatedCount) || 0));
    const normalizedActiveCount = Math.max(0, Number(activeCount) || 0);
    const maxBlocks = 180;
    const blockCount = total > 0 ? Math.min(total, maxBlocks) : 24;
    const blockStep = total > maxBlocks ? total / maxBlocks : 1;

    containerEl.innerHTML = '';

    for (let index = 0; index < blockCount; index++) {
      const block = document.createElement('span');
      block.className = 'queue-block pending';

      if (total <= maxBlocks) {
        if (index < completed) {
          block.className = 'queue-block done';
        } else if (index < completed + normalizedActiveCount) {
          block.className = 'queue-block active';
        }
      } else {
        const rangeStart = Math.floor(index * blockStep);
        const rangeEnd = Math.max(rangeStart + 1, Math.floor((index + 1) * blockStep));
        if (rangeEnd <= completed) {
          block.className = 'queue-block done';
        } else if (rangeStart < completed + normalizedActiveCount && rangeEnd > completed) {
          block.className = 'queue-block active';
        }
      }

      containerEl.appendChild(block);
    }

    if (total === 0) {
      Array.from(containerEl.children).forEach((block, index) => {
        if (index > 7) block.classList.add('hidden');
      });
    }
  }

  function renderCurrentItems(containerEl, activeItems = [], idleText = '当前无任务') {
    if (!containerEl) return;
    containerEl.innerHTML = '';

    if (!Array.isArray(activeItems) || activeItems.length === 0) {
      const chip = document.createElement('span');
      chip.className = 'queue-code-chip idle';
      chip.textContent = idleText;
      containerEl.appendChild(chip);
      return;
    }

    activeItems.slice(0, 8).forEach((code) => {
      const chip = document.createElement('span');
      chip.className = 'queue-code-chip';
      chip.textContent = code;
      containerEl.appendChild(chip);
    });

    if (activeItems.length > 8) {
      const chip = document.createElement('span');
      chip.className = 'queue-code-chip idle';
      chip.textContent = `还有 ${activeItems.length - 8} 个`;
      containerEl.appendChild(chip);
    }
  }

  function updateProgressVisualState(targets, state = {}, options = {}) {
    const activeItems = normalizeCurrentItems(
      state.current_items ?? state.current_codes ?? state.current_code ?? state.current_index
    );
    const updatedCount = Number(state.updated_count) || 0;
    const totalCodes = Number(state.total_count ?? state.total_codes ?? 0) || 0;
    const pendingCount = state.pending_count ?? Math.max(0, totalCodes - updatedCount - activeItems.length);
    const processingCount = state.processing_count ?? activeItems.length;
    const remaining = Math.max(0, pendingCount);

    renderProgressBlocks(targets.blocksEl, totalCodes, updatedCount, processingCount);
    renderCurrentItems(targets.currentEl, activeItems, options.idleText || '当前无任务');

    if (targets.summaryEl) {
      if (!state.running && totalCodes === 0 && updatedCount === 0) {
        targets.summaryEl.textContent = state.message || '等待任务启动';
      } else if (!state.running && state.stopped && remaining > 0) {
        targets.summaryEl.textContent = `已停止：已完成 ${updatedCount} 个，剩余 ${remaining} 个，点击“启动”继续`;
      } else {
        targets.summaryEl.textContent = `已完成 ${updatedCount} 个，处理中 ${processingCount} 个，待处理 ${remaining} 个`;
      }
    }
  }

	  function updateQueueVisualState(qctrl = {}) {
    updateProgressVisualState(
      {
        summaryEl: queueSummaryEl,
        blocksEl: queueBlocksEl,
        currentEl: queueCurrentCodesEl
      },
      qctrl,
	      { idleText: '当前无下载任务' }
	    );
	    updateQueueEstimate(qctrl);
	  }

	  function updateQueueStatusText(qctrl = {}) {
	    if (!queueStatusEl) return;
	    const currentCodes = normalizeCurrentItems(qctrl.current_codes);
	    const runFlag = qctrl.running ? '运行中' : (qctrl.stopped ? '已停止' : '空闲');
	    const updatedCount = Number(qctrl.updated_count) || 0;
	    const totalCodes = Number(qctrl.total_codes) || 0;
	    const pendingCount = qctrl.pending_count ?? Math.max(0, totalCodes - updatedCount - currentCodes.length);
	    const processingCount = qctrl.processing_count ?? currentCodes.length;
	    const ratio = totalCodes > 0 ? Math.min(100, Math.round(updatedCount / totalCodes * 100)) : 0;
	    const progress = totalCodes > 0 ? `${updatedCount}/${totalCodes} (${ratio}%)` : '0/0 (0%)';
	    const message = qctrl.message || '';

	    if (!qctrl.running && qctrl.stopped && pendingCount > 0) {
	      queueStatusEl.textContent = `状态：已停止 | 已完成 ${progress}，剩余 ${pendingCount} 个，点击“启动”继续`;
	    } else if (!qctrl.running && totalCodes === 0 && message) {
	      queueStatusEl.textContent = `状态：${runFlag} | ${message}`;
	    } else {
	      queueStatusEl.textContent = `状态：${runFlag} | 进度：${progress} | 处理中 ${processingCount} | 待处理 ${pendingCount}`;
	    }
	  }

	  function formatQueueDuration(value) {
	    const seconds = Number(value);
	    if (!Number.isFinite(seconds) || seconds < 0) return '--';
	    if (seconds < 60) return '不足 1 分钟';
	    const minutes = Math.ceil(seconds / 60);
	    if (minutes < 60) return `约 ${minutes} 分钟`;
	    const hours = Math.floor(minutes / 60);
	    const remainingMinutes = minutes % 60;
	    if (hours < 24) return remainingMinutes ? `约 ${hours} 小时 ${remainingMinutes} 分钟` : `约 ${hours} 小时`;
	    const days = Math.floor(hours / 24);
	    const remainingHours = hours % 24;
	    return remainingHours ? `约 ${days} 天 ${remainingHours} 小时` : `约 ${days} 天`;
	  }

	  function formatQueueFinish(value) {
	    if (!value) return '--';
	    const date = new Date(value);
	    if (Number.isNaN(date.getTime())) return '--';
	    const now = new Date();
	    const sameDay = date.toDateString() === now.toDateString();
	    return date.toLocaleString('zh-CN', sameDay
	      ? { hour: '2-digit', minute: '2-digit', hour12: false }
	      : { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false });
	  }

	  function updateQueueEstimate(qctrl = {}) {
	    if (!queueSpeedEl || !queueEtaEl || !queueFinishEl) return;
	    let speed = Number(qctrl.speed_per_minute) || 0;
	    const remaining = Number(qctrl.remaining_count) || 0;
	    let etaSeconds = qctrl.eta_seconds == null ? null : Number(qctrl.eta_seconds);
	    let estimatedFinishAt = qctrl.estimated_finish_at || null;

	    // 兼容尚未重启的后端：用本轮启动后的平均速度先给出估算。
	    if (qctrl.running && speed <= 0 && qctrl.started_at && Number(qctrl.updated_count) > 0) {
	      const startedAt = new Date(qctrl.started_at).getTime();
	      const elapsedSeconds = (Date.now() - startedAt) / 1000;
	      if (Number.isFinite(elapsedSeconds) && elapsedSeconds >= 1) {
	        speed = Number(qctrl.updated_count) / elapsedSeconds * 60;
	        const fallbackRemaining = Math.max(
	          0,
	          Number(qctrl.pending_count || 0) + Number(qctrl.processing_count || 0)
	        );
	        if (speed > 0 && fallbackRemaining > 0) {
	          etaSeconds = fallbackRemaining / (speed / 60);
	          estimatedFinishAt = new Date(Date.now() + etaSeconds * 1000).toISOString();
	        }
	      }
	    }

	    queueSpeedEl.textContent = speed > 0 ? `${speed.toFixed(speed < 10 ? 1 : 0)} 个/分钟` : '--';

	    if (qctrl.paused) {
	      queueEtaEl.textContent = '已暂停';
	      queueFinishEl.textContent = '--';
	    } else if (qctrl.stopping) {
	      queueEtaEl.textContent = '结束中';
	      queueFinishEl.textContent = '--';
	    } else if (!qctrl.running && remaining === 0 && Number(qctrl.updated_count) > 0) {
	      queueEtaEl.textContent = '已完成';
	      queueFinishEl.textContent = formatQueueFinish(qctrl.ended_at);
	    } else if (!qctrl.running) {
	      queueEtaEl.textContent = qctrl.stopped ? '已停止' : '--';
	      queueFinishEl.textContent = '--';
	    } else if (etaSeconds == null) {
	      queueEtaEl.textContent = '计算中';
	      queueFinishEl.textContent = '等待首批完成';
	    } else {
	      queueEtaEl.textContent = formatQueueDuration(etaSeconds);
	      queueFinishEl.textContent = formatQueueFinish(estimatedFinishAt);
	    }
	  }

  function updateAdjustFactorVisualState(state = {}) {
    adjustFactorVisualStateCache = { ...adjustFactorVisualStateCache, ...state };
    updateProgressVisualState(
      {
        summaryEl: adjustFactorSummaryEl,
        blocksEl: adjustFactorBlocksEl,
        currentEl: adjustFactorCurrentCodesEl
      },
      adjustFactorVisualStateCache,
      { idleText: '当前无复权因子任务' }
    );
  }

  function updateFinancialVisualState(state = {}) {
    financialVisualStateCache = { ...financialVisualStateCache, ...state };
    updateProgressVisualState(
      {
        summaryEl: financialDataSummaryEl,
        blocksEl: financialDataBlocksEl,
        currentEl: financialDataCurrentCodesEl
      },
      financialVisualStateCache,
      { idleText: '当前无金融数据任务' }
    );
  }

  function updateIndexComponentsVisualState(state = {}) {
    indexComponentsVisualStateCache = { ...indexComponentsVisualStateCache, ...state };
    updateProgressVisualState(
      {
        summaryEl: indexComponentsSummaryEl,
        blocksEl: indexComponentsBlocksEl,
        currentEl: indexComponentsCurrentCodesEl
      },
      indexComponentsVisualStateCache,
      { idleText: '当前无指数成份任务' }
    );
  }

  fetch(`${API_BASE}/api/stocks/update/status`)
    .then(r => r.json())
    .then(d => {
      const ctrl = d.controller || {};
      const qctrl = d.queue_controller || {};
      paused = !!ctrl.paused;
      queuePaused = !!qctrl.paused;
      updateDatabaseStatus(d.questdb, d.connection_pool);
      basicEl.textContent = d.stock_basic_count || 0;
      
      // 初始化按钮文案
      if (pauseBtn) pauseBtn.textContent = paused ? '继续' : '暂停';
	      if (queueToggleBtn) queueToggleBtn.textContent = queuePaused ? '继续' : '暂停';
	      updateQueueVisualState(qctrl);
	      updateQueueStatusText(qctrl);
	    })
    .catch(err => {
      qdbEl.textContent = '异常';
      paramsEl.textContent = String(err);
      paramsEl.classList.remove('ok');
      paramsEl.classList.add('error');
      updatePoolStatus(null);
    });
    
  function updateDatabaseStatus(questdb, poolStats) {
    const connected = !!questdb?.connected;
    if (qdbEl) qdbEl.textContent = connected ? '已连接' : '未连接';
    if (paramsEl) {
      paramsEl.textContent = connected ? '连接正常' : (questdb?.error || '连接失败');
      paramsEl.classList.toggle('ok', connected);
      paramsEl.classList.toggle('error', !connected);
      paramsEl.title = questdb?.error || '';
    }
    updatePoolStatus(poolStats);
  }

  function updatePoolStatus(poolStats) {
    if (!poolStats) {
      if (poolAvailableEl) poolAvailableEl.textContent = '-';
      if (poolTotalEl) poolTotalEl.textContent = '-';
      if (poolRangeEl) poolRangeEl.textContent = '-';
      return;
    }

    const available = poolStats.available_connections ?? poolStats.idle_connections ?? 0;
    const total = poolStats.total_connections ?? 0;
    const min = poolStats.min_connections ?? '-';
    const max = poolStats.max_connections ?? '-';

    if (poolAvailableEl) poolAvailableEl.textContent = available;
    if (poolTotalEl) poolTotalEl.textContent = total;
    if (poolRangeEl) poolRangeEl.textContent = `${min}-${max}`;
  }

  fullBtn?.addEventListener('click', () => {
    fullStatusEl.textContent = '触发全量中...';
    fetch(`${API_BASE}/api/stocks/update/full`, { method: 'POST' })
      .then(async (r) => {
        let payload = {};
        try { payload = await r.json(); } catch {}
        if (!r.ok) {
          const msg = payload.error || payload.detail || `HTTP ${r.status}`;
          throw new Error(msg);
        }
        return payload;
      })
      .then(d => {
        const message = d.message || (d.started ? '全量更新任务开始生成' : '未启动');
        fullStatusEl.textContent = d.started
          ? `${message} at ${d.started_at || ''}`
          : message;
        if (!d.started) {
          if (d.already_running || d.already_exists) {
            toast(message);
          } else {
            toast(d.error || message || '启动失败');
          }
        } else {
          toast(message);
          setTimeout(() => {
            pollProgress();
          }, 1000);
        }
      })
      .catch(err => {
        fullStatusEl.textContent = `失败：${err.message}`;
        toast(`全量更新失败：${err.message}`);
      });
  });





  // 任务队列：启动 + 暂停/继续
  queueStartBtn?.addEventListener('click', async () => {
    try {
      queueStatusEl.textContent = '启动任务队列中...';
      const r = await fetch(`${API_BASE}/api/stocks/update/queue/start`, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      if (!r.ok || !d.started) {
        const msg = d.error || d.detail || `HTTP ${r.status}`;
        const displayMsg = d.message || msg;
        if (d.already_running) {
          queueStatusEl.textContent = displayMsg;
          updateQueueVisualState({
            running: true,
            total_codes: d.total_codes || 0,
            pending_count: d.pending_count || 0,
            processing_count: d.processing_count || 0,
            message: displayMsg
          });
          if (queueToggleBtn) {
            queueToggleBtn.disabled = !!d.stopping;
            queueToggleBtn.textContent = d.stopping ? '结束中' : '暂停';
          }
          if (queueStopBtn) queueStopBtn.disabled = !!d.stopping;
          toast(displayMsg);
          return;
        }
        queueStatusEl.textContent = d.no_pending ? displayMsg : `启动失败：${displayMsg}`;
        updateQueueVisualState({
          running: false,
          total_codes: d.total_codes || 0,
          pending_count: d.pending_count || 0,
          processing_count: d.processing_count || 0,
          message: displayMsg
        });
        if (queueToggleBtn) queueToggleBtn.disabled = true;
        if (queueStopBtn) queueStopBtn.disabled = true;
        toast(d.no_pending ? displayMsg : `任务队列启动失败：${displayMsg}`);
        return;
      }
      const delayText = (d.request_delay_min != null && d.request_delay_max != null)
        ? (Number(d.request_delay_max) > 0 ? `，每只后休息 ${d.request_delay_min}-${d.request_delay_max} 秒` : '，不额外休息')
        : '';
      queueStatusEl.textContent = `已启动，待处理 ${d.pending_count ?? d.total_codes ?? 0} 个任务，并发 ${d.max_workers || '-'}${delayText}`;
      updateQueueVisualState({
        running: true,
        total_codes: d.total_codes || 0,
        updated_count: 0,
        pending_count: d.pending_count ?? d.total_codes ?? 0,
        processing_count: d.processing_count || 0,
        current_codes: [],
        message: d.message || '队列运行中'
      });
      if (queueToggleBtn) {
        queueToggleBtn.disabled = false;
        queueToggleBtn.textContent = '暂停';
      }
      if (queueStopBtn) queueStopBtn.disabled = false;
      queuePaused = false;
      setTimeout(() => {
        pollProgress();
      }, 1000);
    } catch(e) {
      queueStatusEl.textContent = `异常：${e.message || e}`;
    }
  });

  queueStopBtn?.addEventListener('click', async () => {
    try {
      queueStopBtn.disabled = true;
      queueStatusEl.textContent = '正在结束任务队列...';
      const r = await fetch(`${API_BASE}/api/stocks/update/queue/stop`, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      if (!r.ok) {
        throw new Error(d.error || d.detail || `HTTP ${r.status}`);
      }

      if (d.stopped) {
        queueStatusEl.textContent = d.message || '正在结束任务队列...';
        if (queueToggleBtn) queueToggleBtn.disabled = true;
        toast(d.message || '已请求结束任务队列');
        setTimeout(() => pollProgress(), 300);
      } else {
        queueStatusEl.textContent = d.message || '任务队列当前未运行';
        if (queueToggleBtn) queueToggleBtn.disabled = true;
        queueStopBtn.disabled = true;
        toast(d.message || '任务队列当前未运行');
      }
    } catch (e) {
      queueStopBtn.disabled = false;
      queueStatusEl.textContent = `结束失败：${e.message || e}`;
      toast(`结束任务队列失败：${e.message || e}`);
    }
  });

  queueToggleBtn?.addEventListener('click', async () => {
    try {
      const url = queuePaused ? `${API_BASE}/api/stocks/update/queue/resume` : `${API_BASE}/api/stocks/update/queue/pause`;
      const r = await fetch(url, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}      queuePaused = !!d.paused;
      if (queueToggleBtn) queueToggleBtn.textContent = queuePaused ? '继续' : '暂停';
      queueStatusEl.textContent = queuePaused ? '已暂停队列' : '已继续队列';
      toast(queuePaused ? '已暂停任务队列' : '已继续任务队列');
    } catch(e) {
      toast('操作失败');
    }
  });

  // 复权因子更新功能
  const adjustFactorBtn = document.getElementById('updateAdjustFactor');
  const adjustFactorToggleBtn = document.getElementById('updateAdjustFactorToggle');
  const adjustFactorStatusEl = document.getElementById('updateAdjustFactorStatus');
  let adjustFactorPaused = false;

  // 更新复权因子按钮事件
  adjustFactorBtn?.addEventListener('click', async () => {
    try {
      adjustFactorStatusEl.textContent = '更新中...';
      // 复权因子接口无增量概念，每次都会重下全部股票，故不提供 refresh 开关
      const r = await fetch(`${API_BASE}/api/stocks/update/adjust_factor/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({})
      });
      let d = {};
      try { d = await r.json(); } catch {}

      if (!r.ok) {
        const msg = d.error || d.detail || `HTTP ${r.status}`;
        throw new Error(msg);
      }
      
      adjustFactorStatusEl.textContent = `已启动，${d.message || '开始更新复权因子'}`;
      updateAdjustFactorVisualState({
        running: true,
        total_count: d.total_stocks || 0,
        updated_count: 0,
        current_code: '-'
      });
      if (adjustFactorToggleBtn) {
        adjustFactorToggleBtn.disabled = false;
        adjustFactorToggleBtn.textContent = '暂停';
      }
      adjustFactorPaused = false;
      // 抓取完成后端会自动装载进 ClickHouse，这里提示用户后续动作。
      if (d.load_job_id) {
        adjustFactorStatusEl.textContent += '；已自动装载到 ClickHouse';
        toast('复权因子更新完成，已自动装载到 ClickHouse');
      } else if (d.load_message) {
        adjustFactorStatusEl.textContent += `；${d.load_message}`;
        toast(`复权因子更新完成；${d.load_message}`);
      } else {
        toast('复权因子更新已启动');
      }
    } catch(e) {
      adjustFactorStatusEl.textContent = `失败：${e.message}`;
      toast(`复权因子更新失败：${e.message}`);
    }
  });

  // 复权因子暂停/继续按钮事件
  adjustFactorToggleBtn?.addEventListener('click', async () => {
    try {
      const url = adjustFactorPaused ? `${API_BASE}/api/stocks/update/adjust_factor/resume` : `${API_BASE}/api/stocks/update/adjust_factor/pause`;
      const r = await fetch(url, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      
      adjustFactorPaused = !!d.paused;
      if (adjustFactorToggleBtn) {
        adjustFactorToggleBtn.textContent = adjustFactorPaused ? '继续' : '暂停';
      }
      adjustFactorStatusEl.textContent = adjustFactorPaused ? '已暂停' : '已继续';
      updateAdjustFactorVisualState({
        running: !adjustFactorPaused,
        paused: adjustFactorPaused
      });
      toast(adjustFactorPaused ? '已暂停复权因子更新' : '已继续复权因子更新');
    } catch(e) {
      toast('操作失败');
    }
  });

  // 金融数据更新功能
  const financialDataBtn = document.getElementById('updateFinancialData');
  const financialDataToggleBtn = document.getElementById('updateFinancialDataToggle');
  const financialDataStatusEl = document.getElementById('updateFinancialDataStatus');
  const financialDataRefreshEl = document.getElementById('financialDataRefresh');
  let financialDataPaused = false;

  // 更新金融数据按钮事件
  financialDataBtn?.addEventListener('click', async () => {
    try {
      // 财务数据每季度出新一期，增量模式只补缺失股票，refresh 才重下已存在的
      const refresh = !!(financialDataRefreshEl && financialDataRefreshEl.checked);
      if (refresh && !confirm('强制刷新会重新下载全部股票的财务数据，耗时较长。确定继续吗？')) {
        return;
      }
      financialDataStatusEl.textContent = '更新中...';
      const r = await fetch(`${API_BASE}/api/stocks/update/financial_data/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode: refresh ? 'refresh' : 'incremental' })
      });
      let d = {};
      try { d = await r.json(); } catch {}
      
      if (!r.ok) {
        const msg = d.error || d.detail || `HTTP ${r.status}`;
        throw new Error(msg);
      }
      
      financialDataStatusEl.textContent = `已启动，${d.message || '开始更新金融数据'}`;
      updateFinancialVisualState({
        running: true,
        total_count: d.total_stocks || 0,
        updated_count: 0,
        current_code: '-'
      });
      if (financialDataToggleBtn) {
        financialDataToggleBtn.disabled = false;
        financialDataToggleBtn.textContent = '暂停';
      }
      financialDataPaused = false;
      // 抓取完成后端会自动装载进 ClickHouse，这里提示用户后续动作。
      if (d.load_job_id) {
        financialDataStatusEl.textContent += '；已自动装载到 ClickHouse';
        toast('金融数据更新完成，已自动装载到 ClickHouse');
      } else if (d.load_message) {
        financialDataStatusEl.textContent += `；${d.load_message}`;
        toast(`金融数据更新完成；${d.load_message}`);
      } else {
        toast('金融数据更新已启动');
      }
    } catch(e) {
      financialDataStatusEl.textContent = `失败：${e.message}`;
      toast(`金融数据更新失败：${e.message}`);
    }
  });

  // 金融数据暂停/继续按钮事件
  financialDataToggleBtn?.addEventListener('click', async () => {
    try {
      const url = financialDataPaused ? `${API_BASE}/api/stocks/update/financial_data/resume` : `${API_BASE}/api/stocks/update/financial_data/pause`;
      const r = await fetch(url, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      
      financialDataPaused = !!d.paused;
      if (financialDataToggleBtn) {
        financialDataToggleBtn.textContent = financialDataPaused ? '继续' : '暂停';
      }
      financialDataStatusEl.textContent = financialDataPaused ? '已暂停' : '已继续';
      updateFinancialVisualState({
        running: !financialDataPaused,
        paused: financialDataPaused
      });
      toast(financialDataPaused ? '已暂停金融数据更新' : '已继续金融数据更新');
    } catch(e) {
      toast('操作失败');
    }
  });

  // 指数成份更新功能 - 简化版本，确保按钮点击能正常触发
  console.log('开始初始化指数成份更新功能');
  
  // 直接绑定按钮点击事件，不使用可选链
  document.getElementById('updateIndexComponents').addEventListener('click', async function() {
    console.log('更新指数成份按钮被直接点击');

    // 获取状态元素
    const statusEl = document.getElementById('updateIndexComponentsStatus');
    const refreshEl = document.getElementById('indexComponentsRefresh');
    // 指数成份会随定期调样变化，增量模式跳过已有文件，refresh 才重抓
    const refresh = !!(refreshEl && refreshEl.checked);
    if (refresh && !confirm('强制刷新会重新抓取全部指数的成份股，耗时较长。确定继续吗？')) {
      return;
    }
    statusEl.textContent = '更新中...';

    // 直接发送请求
    try {
      const response = await fetch(`${API_BASE}/api/stocks/update/index_components/start`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({ mode: refresh ? 'refresh' : 'incremental' })
      });
      
      console.log('请求已发送，状态码:', response.status);
      const data = await response.json();
      console.log('响应数据:', data);
      
      if (response.ok) {
        statusEl.textContent = `已启动，${data.message || '开始更新指数成份'}`;
        updateIndexComponentsVisualState({
          running: true,
          total_count: data.total_indices || 0,
          updated_count: 0,
          current_index: '-'
        });
        // 抓取完成后端会自动装载进 ClickHouse，这里提示用户后续动作。
        if (data.load_job_id) {
          statusEl.textContent += '；已自动装载到 ClickHouse';
          toast('指数成份更新完成，已自动装载到 ClickHouse');
        } else if (data.load_message) {
          statusEl.textContent += `；${data.load_message}`;
          toast(`指数成份更新完成；${data.load_message}`);
        } else {
          toast('指数成份更新已启动');
        }

        // 启用暂停按钮
        const toggleBtn = document.getElementById('updateIndexComponentsToggle');
        toggleBtn.disabled = false;
        toggleBtn.textContent = '暂停';
      } else {
        statusEl.textContent = `失败：${data.error || data.detail || '未知错误'}`;
        toast(`指数成份更新失败：${data.error || data.detail || '未知错误'}`);
      }
    } catch (error) {
      console.error('更新指数成份失败:', error);
      statusEl.textContent = `失败：${error.message}`;
      toast(`指数成份更新失败：${error.message}`);
    }
  });

  // 指数成份暂停/继续按钮事件 - 简化版本
  document.getElementById('updateIndexComponentsToggle')?.addEventListener('click', async function() {
    console.log('暂停/继续按钮被点击');
    
    // 获取状态元素
    const statusEl = document.getElementById('updateIndexComponentsStatus');
    
    // 判断当前按钮文本，决定是暂停还是继续
    const isPause = this.textContent === '暂停';
    const url = isPause ? 
      'http://127.0.0.1:8000/api/stocks/update/index_components/pause' : 
      'http://127.0.0.1:8000/api/stocks/update/index_components/resume';
    
    try {
      const response = await fetch(url, { method: 'POST' });
      const data = await response.json();
      
      if (response.ok) {
        // 更新按钮文本
        this.textContent = isPause ? '继续' : '暂停';
        // 更新状态文本
        statusEl.textContent = isPause ? '已暂停' : '已继续';
        updateIndexComponentsVisualState({
          running: !isPause,
          paused: isPause
        });
        toast(isPause ? '已暂停指数成份更新' : '已继续指数成份更新');
      } else {
        toast(`操作失败：${data.error || data.detail || '未知错误'}`);
      }
    } catch (error) {
      console.error('暂停/继续操作失败:', error);
      toast(`操作失败：${error.message}`);
    }
  });

  const updateTab = document.querySelector('.sidebar .tab[data-target="update"]');

  async function loadStatus(){
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/status`);
      const data = await res.json();
      const qdb = data.questdb || {};
      const ctrl = data.controller || {};
      const qctrl = data.queue_controller || {};
      paused = !!ctrl.paused;
      queuePaused = !!qctrl.paused;
      if (pauseBtn) pauseBtn.textContent = paused ? '继续' : '暂停';
      if (queueToggleBtn) queueToggleBtn.textContent = queuePaused ? '继续' : '暂停';
	      updateDatabaseStatus(qdb, data.connection_pool);
	      basicEl.textContent = data.stock_basic_count ?? 0;
	      updateQueueVisualState(qctrl);
	      updateQueueStatusText(qctrl);
	    } catch(e) {
      qdbEl.textContent = '加载失败';
      paramsEl.textContent = '-';
      paramsEl.classList.remove('ok');
      paramsEl.classList.add('error');
      updatePoolStatus(null);
    }
  }

  // 暴露到全局：initHeatmap 的「生成增量更新任务」需要调用它刷新进度。
  // 原先只在本 IIFE 内定义，导致那边的 typeof 守卫恒为 false，进度不刷新。
  window.pollProgress = pollProgress;

  async function pollProgress(){
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/status`);
      const data = await res.json();
      const cur = data.controller?.current_code || '-';
      const runFlag = data.controller?.running ? '运行中' : (data.controller?.stopped ? '已停止' : '空闲');
      
      // 更新数据库连接状态显示
      updateDatabaseStatus(data.questdb, data.connection_pool);
      // 原有全量状态
      fullStatusEl.textContent = `状态：${runFlag} | 当前：${cur}`;
      // 新增任务队列状态（从 queue_controller 取状态）
	      updateQueueStatusText(data.queue_controller || {});
      updateQueueVisualState(data.queue_controller || {});
      // 切换按钮可用性与文案
      const qctrlForButtons = data.queue_controller || {};
      const buttonPendingCount = qctrlForButtons.pending_count || 0;
      const buttonProcessingCount = qctrlForButtons.processing_count || 0;
      const queueLooksStale = !!qctrlForButtons.running && buttonProcessingCount === 0 && buttonPendingCount > 0;
      const stopping = !!qctrlForButtons.stopping;
      const running = !!qctrlForButtons.running && !queueLooksStale;
      queuePaused = !!(data.queue_controller?.paused);
      if (queueToggleBtn) {
        queueToggleBtn.disabled = !running || stopping;
        queueToggleBtn.textContent = stopping ? '结束中' : (queuePaused ? '继续' : '暂停');
      }
      if (queueStartBtn) {
        queueStartBtn.disabled = running || stopping; // 真正运行中或结束中不可再次启动
      }
      if (queueStopBtn) {
        queueStopBtn.disabled = !running || stopping;
      }
    } catch(e) {}
  }

  // 轮询金融数据更新状态
  async function pollFinancialDataProgress() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/financial_data/status`);
      if (res.ok) {
        const data = await res.json();
        if (data.success && data.data) {
          const statusData = data.data;
          // 更新金融数据状态显示
          if (financialDataStatusEl) {
            financialDataStatusEl.textContent = `状态：${statusData.status} | 已更新：${statusData.updated_count}/${statusData.total_count}`;
          }
          updateFinancialVisualState(statusData);
        }
      }
    } catch(e) {
      console.error('轮询金融数据状态失败:', e);
    }
  }

  async function pollAdjustFactorProgress() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/adjust_factor/status`);
      if (res.ok) {
        const data = await res.json();
        if (data.success && data.data) {
          const statusData = data.data;
          if (adjustFactorStatusEl) {
            adjustFactorStatusEl.textContent = `状态：${statusData.status} | 已更新：${statusData.updated_count}/${statusData.total_count}`;
          }
          updateAdjustFactorVisualState(statusData);
        }
      }
    } catch (e) {
      console.error('轮询复权因子状态失败:', e);
    }
  }

  // 轮询指数成份更新状态
  async function pollIndexComponentsProgress() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/index_components/status`);
      if (res.ok) {
        const data = await res.json();
        if (data.success && data.data) {
          const statusData = data.data;
          // 更新指数成份状态显示
          if (indexComponentsStatusEl) {
            indexComponentsStatusEl.textContent = `状态：${statusData.status} | 已更新：${statusData.updated_count}/${statusData.total_count} | 当前：${statusData.current_index}`;
          }
          updateIndexComponentsVisualState(statusData);
        }
      }
    } catch(e) {
      console.error('轮询指数成份状态失败:', e);
    }
  }

  // 已删除增量更新按钮
  if (updateTab) updateTab.addEventListener('click', loadStatus);
  loadStatus();
  // 刷新模式相关变量 - 使用MemoryManager管理
  const STATUS_POLLING_KEY = 'statusPolling';
  let currentRefreshMode = 'manual';
  let currentInterval = 3000; // 默认3秒
  
  // 获取UI元素
  const autoRefreshRadio = document.querySelector('input[name="refreshMode"][value="auto"]');
  const manualRefreshRadio = document.querySelector('input[name="refreshMode"][value="manual"]');
  const refreshIntervalSelect = document.getElementById('refreshInterval');
  const manualRefreshBtn = document.getElementById('manualRefreshBtn');
  const autoRefreshSettings = document.getElementById('autoRefreshSettings');
  const manualRefreshSettings = document.getElementById('manualRefreshSettings');
  
  // 设置刷新模式
  function setupRefreshMode() {
    // 清除现有定时器
    MemoryManager.clearInterval(STATUS_POLLING_KEY);
    
    // 根据选择的模式设置刷新
    if (currentRefreshMode === 'auto') {
      // 显示自动刷新设置，隐藏手动刷新按钮
      autoRefreshSettings.style.display = 'flex';
      manualRefreshSettings.style.display = 'none';
      // 启动定时器，同时轮询所有状态
      const intervalId = setInterval(() => {
        pollProgress();
        pollAdjustFactorProgress();
        pollFinancialDataProgress();
        pollIndexComponentsProgress();
      }, currentInterval);
      MemoryManager.registerInterval(STATUS_POLLING_KEY, intervalId);
    } else {
      // 隐藏自动刷新设置，显示手动刷新按钮
      autoRefreshSettings.style.display = 'none';
      manualRefreshSettings.style.display = 'block';
      // 手动模式下不启动定时器
    }
  }
  
  // 自动刷新单选按钮事件
  autoRefreshRadio?.addEventListener('change', function() {
    if (this.checked) {
      currentRefreshMode = 'auto';
      setupRefreshMode();
    }
  });
  
  // 手动刷新单选按钮事件
  manualRefreshRadio?.addEventListener('change', function() {
    if (this.checked) {
      currentRefreshMode = 'manual';
      setupRefreshMode();
    }
  });
  
  // 刷新间隔选择器事件
  refreshIntervalSelect?.addEventListener('change', function() {
    currentInterval = parseInt(this.value, 10);
    if (currentRefreshMode === 'auto') {
      setupRefreshMode();
    }
  });
  
  // 手动刷新按钮事件
  manualRefreshBtn?.addEventListener('click', function() {
    pollProgress();
    pollAdjustFactorProgress();
    pollFinancialDataProgress();
    pollIndexComponentsProgress();
  });
  
  // 初始化设置
  if (manualRefreshRadio) manualRefreshRadio.checked = true;
  updateQueueVisualState({});
  updateAdjustFactorVisualState({});
  updateFinancialVisualState({});
  updateIndexComponentsVisualState({});
  pollAdjustFactorProgress();
  pollFinancialDataProgress();
  pollIndexComponentsProgress();
  setupRefreshMode();
})();

// 计划任务模块（列表 + 过滤）
