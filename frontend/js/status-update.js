/**
 * 数据状态与数据更新页模块（按 IIFE 分段）。
 *
 * 分段：数据状态(格式标准化/CSV异常值检测)、服务端批量巡检
 * (initIntegrityScan：启动/进度/历史/明细/导出/生成补数任务)、导出(图表PNG +
 * 表格CSV，initExport)、数据更新板块(initUpdate：全量、下载队列、复权因子、
 * 财务、指数成份各自的启动/暂停与进度轮询)。
 *
 * 对外暴露：window.pollProgress（供市场页「生成增量更新任务」刷新进度）。
 * 依赖全局：API_BASE、qs、toast、MemoryManager、fetchDryRun、escapeHtml、
 * window.showConfirmDialog。
 */

// 关注和预警功能已移除

// 数据状态模块（筛选+备份健康）
(function initStatus(){

  // 分页拉取完整性接口的代码列表，拼成完整数组。
  // 后端 /integrity/check 已改为分页返回（默认每页 500），此处逐页取完。
  async function fetchAllStockCodes(which) {
    const codes = [];
    let page = 1;
    const pageSize = 1000;
    // 安全上限，避免后端分页异常时死循环
    for (let guard = 0; guard < 100; guard++) {
      const url = `${API_BASE}/api/stocks/integrity/check?list=${which}&page=${page}&page_size=${pageSize}`;
      const res = await fetch(url);
      if (!res.ok) throw new Error(`获取股票列表失败: ${res.status}`);
      const data = await res.json();
      const batch = which === 'missing' ? (data.missing_stocks || []) : (data.stocks_with_data || []);
      codes.push(...batch);
      const hasMore = which === 'missing' ? data.missing_stocks_has_more : data.stocks_with_data_has_more;
      if (!hasMore || batch.length === 0) break;
      page += 1;
    }
    return codes;
  }

  // 选项卡切换功能
  // 只作用于「数据状态」页：申万数据页有同名的 .tab-btn/.tab-content，
  // 全页选择会让点申万子页签时把数据状态页的 active 清掉。
  function initTabs() {
    const tabBtns = document.querySelectorAll('#status .tab-btn');
    const tabContents = document.querySelectorAll('#status .tab-content');
    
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
        // 第一步：获取股票代码列表（分页取全量）
        progressText.textContent = '获取股票列表...';
        const stockCodes = await fetchAllStockCodes('with_data');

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
      
      const issuesText = issues.length > 0 ? escapeHtml(issues.join(', ')) : '无问题';
      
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
              ${checkStatusClass === 'success' ? 'background-color: var(--success-bg); color: var(--success-fg);' : 
                checkStatusClass === 'warning' ? 'background-color: var(--warn-bg); color: var(--warn-fg);' : 
                checkStatusClass === 'error' ? 'background-color: var(--danger-bg); color: var(--danger-fg);' : 
                'background-color: var(--panel-2); color: var(--muted);'}
              ${hasDetails ? 'border: 1px dashed var(--border);' : ''}
            "
            title="${titleText}"
            data-check-data='${JSON.stringify(checkData).replace(/'/g, '&#39;')}'
          >
            ${checkStatusText}
            ${hasDetails ? '<small style="margin-left: 2px; color: var(--muted);">(点击查看)</small>' : ''}
          </span>
        `;
      };
      
      // 创建行元素并添加到表格顶部
      const row = document.createElement('tr');
      row.className = statusClass;
      row.innerHTML = `
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border);">${formattedTime}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border);">${escapeHtml(result.stock_code || '未知')}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border);">${escapeHtml(result.stock_name || '未知')}</td>
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border);">
          <span style="
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 12px;
            ${statusClass === 'success' ? 'background-color: var(--success-bg); color: var(--success-fg);' : 
              statusClass === 'warning' ? 'background-color: var(--warn-bg); color: var(--warn-fg);' : 
              statusClass === 'error' ? 'background-color: var(--danger-bg); color: var(--danger-fg);' : 
              'background-color: var(--panel-2); color: var(--muted);'}
          ">
            ${statusText}
          </span>
        </td>
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border);">
          <div style="display: flex; gap: 6px; flex-wrap: wrap;">
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: var(--muted);">准确性</span>
              ${getCheckStatusHTML('准确性', checkItems.accuracy_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: var(--muted);">逻辑性</span>
              ${getCheckStatusHTML('逻辑性', checkItems.logical_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: var(--muted);">格式</span>
              ${getCheckStatusHTML('格式', checkItems.format_check)}
            </div>
            <div style="display: flex; flex-direction: column; align-items: center; gap: 4px;">
              <span style="font-size: 11px; color: var(--muted);">停牌日</span>
              ${getCheckStatusHTML('停牌日', checkItems.suspension_check)}
            </div>
          </div>
        </td>
        <td style="padding: 8px 10px; border-bottom: 1px solid var(--border); max-width: 300px; word-wrap: break-word;">${issuesText}</td>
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
              <h4 style="margin-top: 0; margin-bottom: 12px; color: var(--text);">停牌日期列表:</h4>`;
            
            // 尝试从checkItems中获取详细的停牌日期信息
            const suspensionData = checkItems.suspension_check;
            if (suspensionData && suspensionData.details && suspensionData.details.suspension_days) {
              const suspensionDays = suspensionData.details.suspension_days;
              if (suspensionDays.length > 0) {
                // 显示总个数
                issuesHtml += `<div style="margin-bottom: 12px; padding: 8px; background-color: var(--panel); border-radius: 4px;">
                  <strong>停牌日总个数:</strong> <span style="color: var(--danger-fg); font-weight: bold;">${suspensionDays.length}</span> 天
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
                    <div style="cursor: pointer; padding: 6px; background-color: var(--panel-2); border-radius: 4px; display: flex; justify-content: space-between; align-items: center;">
                      <span style="color: var(--text); font-weight: bold;">${monthName}</span>
                      <span style="color: var(--muted); display: flex; align-items: center;">
                        <span style="margin-right: 8px;">(${days.length}个)</span>
                        <span class="toggle-icon" data-target="${monthId}" style="font-size: 12px; transition: transform 0.2s;">▼</span>
                      </span>
                    </div>
                    <div id="${monthId}" style="display: none; margin-top: 6px; margin-left: 15px;">
                      <ul style="margin: 0; padding-left: 20px;">`;
                  days.forEach(day => {
                    issuesHtml += `<li style="margin-bottom: 4px; line-height: 1.3; color: var(--muted);">${day}</li>`;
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
                issuesHtml += `<p style="color: var(--muted);">未找到具体的停牌日期记录</p>`;
              }
            } else if (issues.length > 0) {
              // 如果没有详细的停牌日期列表，则显示通用问题信息
              issuesHtml += `<ul style="margin: 0; padding-left: 20px;">`;
              issues.forEach(issue => {
                issuesHtml += `<li style="margin-bottom: 8px; line-height: 1.4; color: var(--muted);">${issue}</li>`;
              });
              issuesHtml += `</ul>`;
            } else {
              issuesHtml += `<p style="color: var(--muted);">未找到详细的停牌日信息</p>`;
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
                  <h4 style="margin-top: 0; margin-bottom: 8px; color: var(--text); font-size: 14px;">${escapeHtml(type)} (${typeIssues.length}个):</h4>
                  <ul style="margin: 0; padding-left: 20px;">`;
                typeIssues.forEach(issue => {
                  issuesHtml += `<li style="margin-bottom: 6px; line-height: 1.4; color: var(--muted);">${escapeHtml(issue)}</li>`;
                });
                issuesHtml += `</ul>
                </div>`;
              }
            });
            
            // 如果没有问题
            if (!hasIssues) {
              issuesHtml += `<p style="color: var(--muted);">未发现具体问题</p>`;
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
                <div class="stock-result-item" style="border-bottom: 1px solid var(--border); padding: 8px 0; display: flex; align-items: center; font-size: 12px;">
                  <div style="width: 10%; font-weight: bold;">${checkResult.stock_code}</div>
                  <div style="width: 15%;">${checkResult.stock_name}</div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${accuracyCheck.status === 'pass' ? 'var(--success-bg)' : 'var(--danger-bg)'}; color: ${accuracyCheck.status === 'pass' ? 'var(--success-fg)' : 'var(--danger-fg)'}; border-radius: 3px; cursor: pointer;" title="准确性检测${getErrorDetail(accuracyCheck)}">
                    ${accuracyCheck.status === 'pass' ? '✓' : accuracyCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${logicalCheck.status === 'pass' ? 'var(--success-bg)' : 'var(--danger-bg)'}; color: ${logicalCheck.status === 'pass' ? 'var(--success-fg)' : 'var(--danger-fg)'}; border-radius: 3px; cursor: pointer;" title="逻辑性检测${getErrorDetail(logicalCheck)}">
                    ${logicalCheck.status === 'pass' ? '✓' : logicalCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${formatCheck.status === 'pass' ? 'var(--success-bg)' : 'var(--danger-bg)'}; color: ${formatCheck.status === 'pass' ? 'var(--success-fg)' : 'var(--danger-fg)'}; border-radius: 3px; cursor: pointer;" title="格式检测${getErrorDetail(formatCheck)}">
                    ${formatCheck.status === 'pass' ? '✓' : formatCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; text-align: center; padding: 2px; background-color: ${suspensionCheck.status === 'pass' ? 'var(--success-bg)' : 'var(--danger-bg)'}; color: ${suspensionCheck.status === 'pass' ? 'var(--success-fg)' : 'var(--danger-fg)'}; border-radius: 3px; cursor: pointer;" title="停牌检测${getErrorDetail(suspensionCheck)}">
                    ${suspensionCheck.status === 'pass' ? '✓' : suspensionCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 15%; text-align: center; padding: 2px; background-color: ${enhancedCheck.status === 'pass' ? 'var(--success-bg)' : 'var(--danger-bg)'}; color: ${enhancedCheck.status === 'pass' ? 'var(--success-fg)' : 'var(--danger-fg)'}; border-radius: 3px; cursor: pointer;" title="增强校验${getErrorDetail(enhancedCheck)}">
                    ${enhancedCheck.status === 'pass' ? '✓' : enhancedCheck.status === 'fail' ? '✗' : '?'}
                  </div>
                  <div style="width: 10%; color: var(--muted);">${timestamp}</div>
                </div>
              `;
            } else {
              failedCount++;
              // 失败时也保持7列格式，但只显示关键信息
              resultHtml += `
                <div class="stock-result-item" style="border-bottom: 1px solid var(--border); padding: 8px 0; display: flex; align-items: center; font-size: 12px;">
                  <div style="width: 10%; font-weight: bold; color: var(--danger-fg);">${stockCode}</div>
                  <div style="width: 15%; color: var(--danger-fg);">检测失败</div>
                  <div style="width: 10%; text-align: center; color: var(--danger-fg);">✗</div>
                  <div style="width: 10%; text-align: center; color: var(--danger-fg);">✗</div>
                  <div style="width: 10%; text-align: center; color: var(--danger-fg);">✗</div>
                  <div style="width: 10%; text-align: center; color: var(--danger-fg);">✗</div>
                  <div style="width: 15%; text-align: center; color: var(--danger-fg);">✗</div>
                  <div style="width: 10%; color: var(--muted); font-size: 11px;">${checkResult.error || '未知错误'}</div>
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
            resultHtml += `<div style="color: var(--warn-fg); font-size: 12px;">! ${stockCode}: 请求错误 - ${error.message}</div>`;
            resultContainer.innerHTML = resultHtml;
            resultContainer.scrollTop = resultContainer.scrollHeight;
          }
        }
        
        // 检测完成后更新UI
        progressText.textContent = '检测完成';
        toast(`检测完成: 成功 ${successCount} 只, 失败 ${failedCount} 只`);
      }
      
      detectBtn.addEventListener('click', async () => {
        // 检测是逐只串行跑，连点两次会起两个循环、把同一批股票查两遍
        if (detectBtn.disabled) return;
        detectBtn.disabled = true;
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
        
        // 进度由 detectStocksOneByOne 按实际检测数量推进，这里不预设百分比
        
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
      } finally {
        detectBtn.disabled = false;
      }
    });
  }

  function reload(){
    // 格式标准化与 CSV 异常值需要点击按钮后才产生结果，未运行时显示"未检查"，
    // 而不是伪造的 0。完整性统计已改由巡检接口单独提供，这里不再请求。
    ['formatTotal', 'formatStandardized', 'formatNonStandard',
     'outlierDetected', 'outlierHandled', 'outlierRemaining'].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.textContent = '—';
    });
  }

  // 初始化各功能
  initTabs();
  initFormatStandardization();
  initOutlierHandling();
  
  const statusTab = document.querySelector('.sidebar .tab[data-target="status"]');
  if (statusTab) statusTab.addEventListener('click', reload);
  reload();
})();

// 数据巡检（服务端批量巡检：启动/进度/历史/明细/导出）
(function initIntegrityScan(){
  const startBtn = document.getElementById('scanStartBtn');
  if (!startBtn) return;   // 页面未含巡检面板时跳过

  const stopBtn = document.getElementById('scanStopBtn');
  const msgEl = document.getElementById('scanMessage');
  const totalEl = document.getElementById('scanTotal');
  const passedEl = document.getElementById('scanPassed');
  const warningEl = document.getElementById('scanWarning');
  const failedEl = document.getElementById('scanFailed');
  const passRateEl = document.getElementById('scanPassRate');
  const progressEl = document.getElementById('scanProgress');
  const progressBar = document.getElementById('scanProgressBar');
  const progressText = document.getElementById('scanProgressText');
  const runSelect = document.getElementById('scanRunSelect');
  const exportBtn = document.getElementById('scanExportBtn');
  const repairBtn = document.getElementById('scanRepairBtn');
  const findingsEmpty = document.getElementById('scanFindingsEmpty');
  const findingsContainer = document.getElementById('scanFindingsContainer');
  const findingsTable = document.getElementById('scanFindingsTable');
  const findingsMore = document.getElementById('scanFindingsMore');
  const findingsMoreBtn = document.getElementById('scanMoreBtn');
  // 明细分页：后端支持 page/page_size，前端按需追加，避免一次拉几千条
  let findingsPage = 1;
  let findingsTotal = 0;
  let findingsShown = 0;

  let pollTimer = null;
  let currentRunId = null;

  const STATUS_TEXT = { complete: '完整', partial: '部分完整', missing: '缺失' };
  const SEVERITY_TEXT = { warning: '警告', failed: '失败' };

  function setStats(data) {
    totalEl.textContent = data.total ?? '—';
    passedEl.textContent = data.passed ?? '—';
    warningEl.textContent = data.warning ?? '—';
    failedEl.textContent = data.failed ?? '—';
    // 通过率排除「检查失败」（errors）：分母是真正完成的检查数，而非全部已检查数
    const errors = data.errors || 0;
    const effective = (data.checked || 0) - errors;
    passRateEl.textContent = effective > 0
      ? `${Math.round((data.passed || 0) / effective * 100)}%` : '—';
  }

  function renderFindings(items, append = false) {
    if (!items || items.length === 0) {
      if (append) return;
      findingsEmpty.style.display = 'block';
      findingsContainer.style.display = 'none';
      findingsTable.innerHTML = '';
      return;
    }
    findingsEmpty.style.display = 'none';
    findingsContainer.style.display = 'block';
    const html = items.map(f => {
      const issues = (f.issues || []).map(i => i.message || '').join('；');
      const sevClass = f.severity === 'failed' ? 'scan-sev-failed' : 'scan-sev-warning';
      return `<tr>
        <td>${escapeHtml(f.code)}</td>
        <td>${escapeHtml(f.name || '-')}</td>
        <td>${escapeHtml(STATUS_TEXT[f.status] || f.status)}</td>
        <td><span class="scan-sev ${sevClass}">${escapeHtml(SEVERITY_TEXT[f.severity] || f.severity)}</span></td>
        <td>${escapeHtml(f.total_records)}</td>
        <td>${escapeHtml(issues || '-')}</td>
      </tr>`;
    }).join('');
    if (append) findingsTable.insertAdjacentHTML('beforeend', html);
    else findingsTable.innerHTML = html;
  }

  function updateFindingsMore() {
    if (!findingsMore || !findingsMoreBtn) return;
    if (findingsShown < findingsTotal) {
      findingsMore.style.display = 'block';
      findingsMoreBtn.disabled = false;
      findingsMoreBtn.textContent = `加载更多（已显示 ${findingsShown}/${findingsTotal}）`;
    } else {
      findingsMore.style.display = 'none';
    }
  }

  async function loadRunDetail(runId, page = 1) {
    currentRunId = runId;
    exportBtn.disabled = !runId;
    if (repairBtn) repairBtn.disabled = !runId;
    if (!runId) return;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/runs/${runId}?page_size=100&page=${page}`);
      const data = await res.json();
      if (data.success) {
        setStats(data.run);
        findingsPage = data.page || page;
        findingsTotal = data.total || 0;
        findingsShown = (page > 1 ? findingsShown : 0) + (data.items || []).length;
        renderFindings(data.items, page > 1);
        updateFindingsMore();
      }
    } catch (e) {
      console.error('加载巡检明细失败:', e);
      if (findingsMoreBtn) findingsMoreBtn.disabled = false;
    }
  }

  if (findingsMoreBtn) {
    findingsMoreBtn.addEventListener('click', () => {
      findingsMoreBtn.disabled = true;
      loadRunDetail(currentRunId, findingsPage + 1);
    });
  }

  async function loadRuns() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/runs?limit=30`);
      const data = await res.json();
      if (!data.success) return;
      runSelect.innerHTML = (data.items || []).map(r =>
        `<option value="${r.run_id}">#${r.run_id} · ${r.status} · ${r.checked}/${r.total} · ${(r.finished_at || r.created_at || '').replace('T', ' ').slice(0, 19)}</option>`
      ).join('') || '<option value="">暂无历史</option>';
      if (data.items && data.items.length) {
        loadRunDetail(data.items[0].run_id);
      }
    } catch (e) {
      console.error('加载巡检历史失败:', e);
    }
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
  }

  async function pollStatus() {
    // 切到别的页签或窗口不可见时跳过这一轮；巡检本身在服务端跑，
    // 回来后下一轮（1.5 秒内）会把进度补齐。
    if (!PageLifecycle.isActive('status')) return;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/status${currentRunId ? `?run_id=${currentRunId}` : ''}`);
      const data = await res.json();
      if (!data.success) return;
      const s = data.data;
      setStats(s);
      const checked = s.checked || 0;
      const total = s.total || 0;
      const pct = total ? Math.round(checked / total * 100) : 0;
      progressBar.style.width = `${pct}%`;
      progressText.textContent = s.running
        ? `巡检中 ${checked}/${total} (${pct}%)`
        : (s.message || '巡检结束');
      const errs = s.errors || 0;
      msgEl.textContent = (s.message || '') + (errs > 0 ? `（${errs} 只检查失败）` : '');
      startBtn.disabled = !!s.running;
      stopBtn.disabled = !s.running;
      if (!s.running) {
        stopPolling();
        progressEl.style.display = 'none';
        loadRuns();
      }
    } catch (e) {
      console.error('巡检状态查询失败:', e);
    }
  }

  function startPolling() {
    stopPolling();
    progressEl.style.display = 'block';
    progressBar.style.width = '0%';
    pollTimer = setInterval(pollStatus, 1500);
  }

  startBtn.addEventListener('click', async () => {
    startBtn.disabled = true;
    msgEl.textContent = '正在启动巡检...';
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ trigger: 'manual' }),
      });
      const data = await res.json();
      if (data.started) {
        currentRunId = data.run_id;
        startPolling();
      } else {
        msgEl.textContent = data.message || '启动失败';
        startBtn.disabled = false;
      }
    } catch (e) {
      msgEl.textContent = `启动失败: ${e.message}`;
      startBtn.disabled = false;
    }
  });

  stopBtn.addEventListener('click', async () => {
    stopBtn.disabled = true;
    try {
      await fetch(`${API_BASE}/api/stocks/integrity/scan/stop`, { method: 'POST' });
    } catch (e) {
      console.error('停止巡检失败:', e);
    }
  });

  runSelect.addEventListener('change', () => {
    if (runSelect.value) loadRunDetail(parseInt(runSelect.value, 10));
  });

  exportBtn.addEventListener('click', () => {
    if (!currentRunId) return;
    window.open(`${API_BASE}/api/stocks/integrity/runs/${currentRunId}/export`, '_blank');
  });

  // 生成补数任务：先预览（dry_run），确认后再真正入队。
  const REC_HINTS = {
    update_adjust_factors: '复权覆盖不足，需更新复权因子',
    drop_future_data: '存在未来数据，需删除超前行',
  };
  if (repairBtn) {
    repairBtn.addEventListener('click', async () => {
      if (!currentRunId) return;
      repairBtn.disabled = true;
      try {
        const previewRes = await fetch(
          `${API_BASE}/api/stocks/integrity/runs/${currentRunId}/repair`,
          { method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ dry_run: true }) });
        const preview = await previewRes.json();
        if (!preview.success) {
          toast(preview.message || '预览失败');
          return;
        }
        const hints = (preview.recommendations || []).map(r => REC_HINTS[r] || r);
        const hintText = hints.length ? `\n\n另有需人工处理：${hints.join('；')}` : '';
        if (preview.generated === 0) {
          toast(hints.length ? `没有可补数的个股。需人工处理：${hints.join('；')}` : '没有需要生成补数任务的问题股票');
          return;
        }
        const ok = window.confirm(
          `将为 ${preview.generated} 只问题股票生成补数任务（去重跳过 ${preview.skipped_duplicate} 个）。\n` +
          `任务会进入下载队列，需在「数据更新」页启动队列后才会执行。${hintText}\n\n确认生成？`);
        if (!ok) return;
        const res = await fetch(
          `${API_BASE}/api/stocks/integrity/runs/${currentRunId}/repair`,
          { method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ dry_run: false }) });
        const data = await res.json();
        toast(data.message || (data.success ? '已生成补数任务' : '生成失败'));
      } catch (e) {
        toast(`生成补数任务失败: ${e.message}`);
      } finally {
        repairBtn.disabled = !currentRunId;
      }
    });
  }

  const statusTab = document.querySelector('.sidebar .tab[data-target="status"]');
  const init = () => {
    loadRuns();
    pollStatus();  // 页面刷新后若后端仍在巡检，恢复进度
  };
  if (statusTab) statusTab.addEventListener('click', init);
  init();
})();

// 导出（图表PNG + 表格CSV）
(function initExport(){
  const btn = qs('#exportBtn');
  if (!btn) return;
  btn.addEventListener('click', () => {
    // 检查是否在分析页面且有健康看板数据
    const analysisSection = document.getElementById('analysis');
    const heatmapContainer = document.getElementById('heatmapContainer');

    if (analysisSection && analysisSection.classList.contains('active') && heatmapContainer && window.exportHeatmap) {
      // 在健康看板页面，调用其 CSV 导出
      window.exportHeatmap();
    } else {
      // 常规导出：只导出「分析 → 个股详情」的行情明细表。页面已没有 #chart，
      // 原来的 PNG 分支是旧查询页残留，取不到实例，直接去掉。
      try {
        const queryTable = qs('#stockDetailTable');
        if (queryTable) {
          const rows = [['日期','开盘','最高','最低','收盘','成交量','成交额','换手率']].concat(Array.from(queryTable.querySelectorAll('tr')).map(tr => Array.from(tr.children).map(td => td.textContent)));
          // CSV 里的双引号要用两个双引号转义
          const csv = rows.map(r => r.map(v => '"'+String(v).replace(/"/g,'""')+'"').join(',')).join('\n');
          const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
          const a2 = document.createElement('a'); a2.href = URL.createObjectURL(blob); a2.download = 'query.csv'; a2.click();
          toast('已导出行情明细');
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

  const queueStartBtn = document.getElementById('queueUpdateStart');
  const queueToggleBtn = document.getElementById('queueUpdateToggle');
  const queueStopBtn = document.getElementById('queueUpdateStop');
  const queueStatusEl = document.getElementById('queueUpdateStatus');
  const queueLoadStatusEl = document.getElementById('queueLoadStatus');
  const loadRetryBtn = document.getElementById('queueLoadRetry');
  const loadNowBtn = document.getElementById('queueLoadNow');
  // 最近一次装载任务快照，重试时用它还原 main/append/table 三个参数
  let lastLoadJob = null;
  // 各数据集待装载 CSV 总数（来自 /api/stocks/update/status 的 load_pending）
  let pendingLoadFiles = 0;
	  const queueSummaryEl = document.getElementById('queueUpdateSummary');
	  const queueSpeedEl = document.getElementById('queueUpdateSpeed');
	  const queueEtaEl = document.getElementById('queueUpdateEta');
	  const queueFinishEl = document.getElementById('queueUpdateFinish');
	  const queueBlocksEl = document.getElementById('queueUpdateBlocks');
  const queueCurrentCodesEl = document.getElementById('queueUpdateCurrentCodes');
  let queuePaused = false;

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

    // 未启动（无任务总量）时不占大块空白：收起为一条占位提示
    if (total === 0) {
      containerEl.classList.add('queue-blocks-empty');
      const empty = document.createElement('span');
      empty.className = 'queue-blocks-empty-text';
      empty.textContent = '任务启动后显示进度';
      containerEl.appendChild(empty);
      return;
    }
    containerEl.classList.remove('queue-blocks-empty');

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
	    const ratio = totalCodes > 0 ? Math.min(100, Math.round(updatedCount / totalCodes * 100)) : 0;
	    const progress = totalCodes > 0 ? `${updatedCount}/${totalCodes} (${ratio}%)` : '0/0 (0%)';
	    const message = qctrl.message || '';
	    // 失败自动重试的次数：不为 0 时提示一句，否则用户只看到失败数偏高
	    const retried = Number(qctrl.retry_count) || 0;
	    const retryHint = retried > 0 ? ` | 已自动重试 ${retried} 次` : '';

	    if (!qctrl.running && qctrl.stopped && pendingCount > 0) {
	      queueStatusEl.textContent = `状态：已停止 | 已完成 ${progress}，剩余 ${pendingCount} 个，点击“启动”继续${retryHint}`;
	    } else if (!qctrl.running && totalCodes === 0 && message) {
	      queueStatusEl.textContent = `状态：${runFlag} | ${message}`;
	    } else {
	      // 处理中/待处理已在下方 summary 展示，这里只留状态与总进度，避免重复
	      queueStatusEl.textContent = `状态：${runFlag} | 进度：${progress}${retryHint}`;
	    }
	  }

	  // 装载状态：队列跑空后 CSV 才真正进 ClickHouse，任务「成功」不代表数据已入库。
	  // 用户最关心的是这一行，所以文案要说清「在做什么 / 到哪一步 / 要不要重试」。
	  const LOAD_STAGE_LABELS = {
	    queued: '排队中',
	    merging: '合并 CSV',
	    packing: '打包 all.csv',
	    importing: '导入 ClickHouse',
	  };

	  // 每张数据卡片自己的待装载数：股票日线、指数日线与 ETF 日线各有一个待装载
	  // 目录，队列卡片上的总数看不出是哪一张卡还没进库。同时把装载进行中/失败的
	  // 状态镜像到卡片上的 mini-load 行，用户不用滚到队列卡片才能看到装载出事了。
	  function renderCardPending(pending) {
	    const items = (pending && pending.items) || [];
	    document.querySelectorAll('[data-pending]').forEach((el) => {
	      const item = items.find((i) => i.table_name === el.dataset.pending);
	      if (!item) {
	        el.textContent = '';
	        el.classList.remove('has-pending');
	        return;
	      }
	      const count = Number(item.pending_files) || 0;
	      el.textContent = count > 0 ? `待装载：${count} 个文件` : '待装载：无';
	      el.classList.toggle('has-pending', count > 0);
	    });
	    renderMiniLoad();
	  }

	  // 卡片级迷你装载行：装载排队/进行中显示「装载中…」，失败显示红色并给跳转。
	  // 数据源是最近一次装载 job（lastLoadJob 由 renderLoadPipeline 维护）。
	  function renderMiniLoad() {
	    document.querySelectorAll('[data-mini-load]').forEach((el) => {
	      const table = el.dataset.miniLoad;
	      el.classList.remove('is-loading', 'is-failed');
	      const job = lastLoadJob;
	      if (!job || (job.table_name && job.table_name !== table)) {
	        el.textContent = '';
	        return;
	      }
	      if (job.status === 'running' || job.status === 'queued') {
	        const stage = LOAD_STAGE_LABELS[job.stage] || '装载中';
	        el.textContent = `装载中：${stage}${job.queue_position ? `（排队第 ${job.queue_position} 位）` : ''}`;
	        el.classList.add('is-loading');
	      } else if (job.status === 'failed') {
	        el.innerHTML = '装载失败，CSV 已保留 ';
	        const link = document.createElement('button');
	        link.className = 'mini-load-link';
	        link.type = 'button';
	        link.textContent = '去队列卡片重试';
	        link.addEventListener('click', () => {
	          const target = document.getElementById('queueLoadStatus');
	          if (target) target.scrollIntoView({ behavior: 'smooth', block: 'center' });
	        });
	        el.appendChild(link);
	        el.classList.add('is-failed');
	      } else {
	        el.textContent = '';
	      }
	    });
	  }

	  function renderLoadPipeline(job, pending, queueRunning) {
	    if (!queueLoadStatusEl) return;
	    queueLoadStatusEl.classList.remove('ok', 'error', 'busy');
	    lastLoadJob = job || null;
	    const pendingTotal = Number(pending && pending.total) || 0;
	    pendingLoadFiles = pendingTotal;
	    renderCardPending(pending);
	    // 队列卡片「数据装载」分组下的待装载总数（各目录合计）
	    const pendingTotalEl = document.getElementById('queuePendingTotal');
	    if (pendingTotalEl) {
	      pendingTotalEl.classList.toggle('has-pending', pendingTotal > 0);
	      pendingTotalEl.textContent = pendingTotal > 0
	        ? `各目录待装载合计：${pendingTotal} 个文件`
	        : '';
	    }
	    const busy = !!job && (job.status === 'queued' || job.status === 'running');
	    if (loadRetryBtn) {
	      loadRetryBtn.style.display = (job && job.status === 'failed') ? '' : 'none';
	    }
	    // 「立即装载」只在有东西可装、当前没在装、队列也没在抓的时候出现：
	    // 队列正在写 CSV 时装载会读到写了一半的文件。
	    if (loadNowBtn) {
	      loadNowBtn.style.display = (pendingTotal > 0 && !busy && !queueRunning) ? '' : 'none';
	      loadNowBtn.textContent = pendingTotal > 0 ? `立即装载（${pendingTotal} 个文件）` : '立即装载';
	    }

	    if (!job) {
	      if (pendingTotal > 0) {
	        queueLoadStatusEl.textContent = queueRunning
	          ? `装载：待装载 ${pendingTotal} 个文件（队列跑空后自动装载）`
	          : `装载：待装载 ${pendingTotal} 个文件，可点「立即装载」`;
	        queueLoadStatusEl.classList.add('busy');
	      } else {
	        queueLoadStatusEl.textContent = '装载：未启动（队列跑空后自动装载）';
	      }
	      return;
	    }

	    const table = job.table_name ? `（${job.table_name}）` : '';
	    if (job.status === 'queued') {
	      const position = Number(job.queue_position) || 0;
	      queueLoadStatusEl.textContent = position > 0
	        ? `装载：排队中，前面还有 ${position - 1} 个任务${table}`
	        : `装载：排队中${table}`;
	      queueLoadStatusEl.classList.add('busy');
	      return;
	    }
	    if (job.status === 'running') {
	      const stage = LOAD_STAGE_LABELS[job.stage] || '处理中';
	      const percent = Number(job.percent) || 0;
	      queueLoadStatusEl.textContent = `装载：${stage} ${percent}%${table}`;
	      queueLoadStatusEl.classList.add('busy');
	      return;
	    }
	    if (job.status === 'completed') {
	      const cleared = job.append_cleared ? `，已清空待装载 ${job.append_cleared} 个文件` : '';
	      // 回查到的入库日期：让用户确认数据真的进库了，而不只是任务跑完了
	      const latest = job.table_latest_date ? `，已入库至 ${job.table_latest_date}` : '';
	      queueLoadStatusEl.textContent = `装载：已完成${table}${latest}${cleared}`;
	      queueLoadStatusEl.classList.add('ok');
	      if (pendingTotal > 0) {
	        queueLoadStatusEl.textContent += `；仍有 ${pendingTotal} 个文件待装载`;
	      }
	      return;
	    }
	    if (job.status === 'failed') {
	      const reason = job.error || job.import_message || '未知原因';
	      queueLoadStatusEl.textContent = `装载：失败${table} —— ${reason}（CSV 仍在待装载目录，可点「重新装载」）`;
	      queueLoadStatusEl.classList.add('error');
	    }
	  }

	  // 手动装载：扫描各数据集待装载目录，把有文件的一次性排进装载队列。
	  // 用于「任务跑完了但装载没触发」或用户想立刻把 CSV 推进库里的场景。
	  loadNowBtn?.addEventListener('click', async () => {
	    loadNowBtn.disabled = true;
	    loadNowBtn.textContent = '正在排队...';
	    try {
	      const res = await fetch(`${API_BASE}/api/restore/load_pending/`, { method: 'POST' });
	      const data = await res.json().catch(() => ({}));
	      if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
	      toast(data.message || '已排队装载');
	      pollProgress();
	    } catch (e) {
	      toast(`装载失败：${e.message || e}`);
	    } finally {
	      loadNowBtn.disabled = false;
	      loadNowBtn.textContent = pendingLoadFiles > 0 ? `立即装载（${pendingLoadFiles} 个文件）` : '立即装载';
	    }
	  });

	  // 装载失败后重跑：CSV 还在待装载目录，重新走一遍「合并 → 打包 → 导入」即可，
	  // 不需要重新抓数据。参数取自最近一次装载任务。
	  loadRetryBtn?.addEventListener('click', async () => {
	    if (!lastLoadJob) return;
	    loadRetryBtn.disabled = true;
	    loadRetryBtn.textContent = '重新装载中...';
	    try {
	      const res = await fetch(`${API_BASE}/api/restore/run_pipeline/`, {
	        method: 'POST',
	        headers: { 'Content-Type': 'application/json' },
	        body: JSON.stringify({
	          main_path: lastLoadJob.main_path,
	          append_path: lastLoadJob.append_path,
	          table_name: lastLoadJob.table_name,
	        }),
	      });
	      const data = await res.json().catch(() => ({}));
	      if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
	      toast('已重新发起装载');
	      pollProgress();
	    } catch (e) {
	      toast(`重新装载失败：${e.message || e}`);
	    } finally {
	      loadRetryBtn.disabled = false;
	      loadRetryBtn.textContent = '重新装载';
	    }
	  });

	  // 各表「数据最新到哪天」：任务状态只说明跑没跑，用户真正想知道数据到哪天了。
	  // 失败不打扰用户——这是辅助信息，拉不到就保持占位。
	  // 前端也做一次节流：自动刷新是 3 秒一次，而数据新鲜度按分钟级变化，
	  // 没必要每次都发请求（后端另有 60 秒缓存，这里省掉的是网络往返）。
	  let lastFreshnessAt = 0;
	  async function loadFreshness(force) {
	    const nodes = document.querySelectorAll('[data-freshness]');
	    if (!nodes.length) return;
	    const now = Date.now();
	    if (!force && now - lastFreshnessAt < 60000) return;
	    lastFreshnessAt = now;
	    try {
	      const res = await fetch(`${API_BASE}/api/stocks/data/freshness${force ? '?force=1' : ''}`);
	      const data = await res.json();
	      if (!data || !data.success) return;
	      nodes.forEach((el) => {
	        const item = (data.items || {})[el.dataset.freshness];
	        if (!item) return;
	        el.classList.remove('ok', 'late', 'stale', 'empty', 'error');
	        if (!item.latest) {
	          el.textContent = '数据最新：暂无数据';
	          el.classList.add('empty');
	          return;
	        }
	        const lag = Number(item.lag_days);
	        const lagText = !Number.isFinite(lag) ? '' : (lag <= 0 ? '今天' : `滞后 ${lag} 天`);
	        el.textContent = `数据最新：${item.latest}${lagText ? `（${lagText}）` : ''}`;
	        el.classList.add(item.state || 'ok');
	      });
	      // ETF 历史覆盖率：新鲜度只看 max(date)，发现不了「只有最近几天、
	      // 没有历史」——2026-10-24 全量回填从未跑成过就是这种情况。
	      // 覆盖率过低时行内直接给回填按钮，不用滚动去找。
	      const coverage = data.etf_coverage;
	      const coverageEl = document.getElementById('etfCoverage');
	      if (coverageEl && coverage) {
	        coverageEl.classList.remove('ok', 'late', 'stale', 'empty', 'error');
	        coverageEl.textContent = '';
	        if (coverage.state === 'empty') {
	          coverageEl.textContent = '历史覆盖：暂无数据';
	          coverageEl.classList.add('empty');
	        } else if (coverage.state === 'error' || coverage.state === 'unknown') {
	          coverageEl.textContent = '历史覆盖：查询失败';
	          coverageEl.classList.add('error');
	        } else if (coverage.state === 'stale') {
	          coverageEl.append(`${coverage.total} 只里仅 ${coverage.covered} 只有 2015 年以来的历史 `);
	          const fillBtn = document.createElement('button');
	          fillBtn.className = 'mini-load-link';
	          fillBtn.type = 'button';
	          fillBtn.textContent = '立即回填';
	          fillBtn.title = '每只 ETF 从 2015-01-01 全量拉取历史，入队后到「任务队列更新」启动队列执行';
	          fillBtn.addEventListener('click', async () => {
	            fillBtn.disabled = true;
	            fillBtn.textContent = '生成中…';
	            try {
	              const res = await fetch(`${API_BASE}/api/stocks/etf/generate?backfill=1`, {
	                method: 'POST',
	                headers: { Accept: 'application/json' },
	              });
	              const result = await res.json();
	              if (!res.ok || !result.success) throw new Error(result.message || `HTTP ${res.status}`);
	              coverageEl.textContent = `${result.message}；到「任务队列更新」里启动队列后执行`;
	              coverageEl.classList.remove('stale');
	              coverageEl.classList.add('late');
	              toast(result.message);
	            } catch (err) {
	              coverageEl.textContent = `回填任务生成失败：${err.message || err}`;
	              fillBtn.disabled = false;
	              fillBtn.textContent = '立即回填';
	            }
	          });
	          coverageEl.append(fillBtn);
	          coverageEl.classList.add('stale');
	        } else {
	          coverageEl.textContent = `历史覆盖：${coverage.covered}/${coverage.total} 只有完整历史`;
	          coverageEl.classList.add('ok');
	        }
	      }
	    } catch (e) {
	      // 忽略：新鲜度查询失败不影响页面其它部分
	    }
	  }

	  function formatQueueDuration(value) {	    const seconds = Number(value);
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

  fetch(`${API_BASE}/api/stocks/update/status`)
    .then(r => r.json())
    .then(d => {
      const qctrl = d.queue_controller || {};
      queuePaused = !!qctrl.paused;
      updateDatabaseStatus(d.questdb, d.connection_pool);
      basicEl.textContent = d.stock_basic_count || 0;

      // 初始化按钮文案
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

  fullBtn?.addEventListener('click', async () => {
    // 先预览：全量会把全部股票日线入队，先确认再执行
    fullBtn.disabled = true;
    fullStatusEl.textContent = '预览中...';
    let preview;
    try {
      preview = await fetchDryRun(`${API_BASE}/api/stocks/update/full`);
    } catch (err) {
      fullStatusEl.textContent = `预览失败：${err.message}`;
      toast(`全量更新预览失败：${err.message}`);
      fullBtn.disabled = false;
      return;
    }
    fullBtn.disabled = false;

    if (preview.already_running || preview.already_exists) {
      fullStatusEl.textContent = preview.message || '已有全量任务在进行';
      toast(preview.message || '已有全量任务在进行');
      return;
    }

    const willGenerate = preview.generated ?? preview.total_codes ?? 0;
    if (willGenerate <= 0) {
      fullStatusEl.textContent = '没有需要生成的股票';
      toast('没有需要生成的全量任务');
      return;
    }

    window.showConfirmDialog({
      title: '确认生成全量更新任务',
      confirmText: `生成 ${willGenerate} 个任务`,
      bodyHtml: `
        <p style="margin-top:0;">将为 <strong>${willGenerate}</strong> 只股票生成全量日线更新任务并入队。</p>
        <p style="margin-bottom:0; color:var(--muted); font-size:12px;">任务只会入队，由更新队列实际执行下载。</p>
      `,
      onConfirm: () => {
        fullStatusEl.textContent = '触发全量中...';
        return fetch(`${API_BASE}/api/stocks/update/full`, { method: 'POST' })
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
      }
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

  const updateTab = document.querySelector('.sidebar .tab[data-target="update"]');

  async function loadStatus(){
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/status`);
      const data = await res.json();
      const qdb = data.questdb || {};
      const qctrl = data.queue_controller || {};
      queuePaused = !!qctrl.paused;
      if (queueToggleBtn) queueToggleBtn.textContent = queuePaused ? '继续' : '暂停';
	      updateDatabaseStatus(qdb, data.connection_pool);
	      basicEl.textContent = data.stock_basic_count ?? 0;
	      updateQueueVisualState(qctrl);
	      updateQueueStatusText(qctrl);
	      renderLoadPipeline(data.load_pipeline, data.load_pending, !!data.queue_controller?.running);
	      loadFreshness();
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
      renderLoadPipeline(data.load_pipeline, data.load_pending, !!data.queue_controller?.running);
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
      autoRefreshSettings.style.display = 'inline-flex';
      manualRefreshSettings.style.display = 'none';
      // 启动定时器，同时轮询所有状态（只在「数据更新」页签可见时打接口）
      const intervalId = setInterval(() => {
        if (!PageLifecycle.isActive('update')) return;
        pollProgress();
        pollAdjustFactorProgress();
        pollFinancialDataProgress();
        pollIndexComponentsProgress();
      }, currentInterval);
      MemoryManager.registerInterval(STATUS_POLLING_KEY, intervalId);
    } else {
      // 隐藏自动刷新设置，显示手动刷新按钮
      autoRefreshSettings.style.display = 'none';
      manualRefreshSettings.style.display = 'inline-flex';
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
    loadFreshness(true);
  });
  
  // 初始化设置
  if (manualRefreshRadio) manualRefreshRadio.checked = true;
  updateQueueVisualState({});
  setupRefreshMode();
})();

// 手动任务卡片：提交一次后台任务并轮询结果
// ETF 采集、数据集发布用的是同一套交互（提交 → 轮询 → 收尾），差别只在文案与
// 接口地址，所以做成一个工厂，避免两份几乎一样的代码各自演化。
(function initManualJobs() {
  // 轮询上限：后端一 reload 就会杀掉正在跑的任务，记录可能永远停在「运行中」。
  // 到点就停手并提示，避免按钮一直卡在「采集中」。
  const POLL_TIMEOUT_MS = 20 * 60 * 1000;

  function createManualJob(config) {
    const btn = document.getElementById(config.buttonId);
    const statusEl = document.getElementById(config.statusId);
    if (!btn || !statusEl) return;
    // 可选：回填类任务需要起点日期，跑起来之后还要显示「已处理 X / Y」
    const dateInput = config.dateInputId ? document.getElementById(config.dateInputId) : null;
    const progressEl = config.progressId ? document.getElementById(config.progressId) : null;

    const labels = config.labels;
    const isActive = (task) => task && (task.status === 'queued' || task.status === 'running');

    function resetButton() {
      btn.disabled = false;
      btn.textContent = config.buttonText;
    }

    function render(task) {
      if (!task) {
        statusEl.textContent = '尚未执行';
        statusEl.title = '';
        return;
      }
      const label = labels[task.status] || task.status;
      statusEl.textContent = task.result ? `${label} · ${task.result}` : label;
      // 结果串可能很长，完整内容留在 title 里，避免把卡片撑开
      statusEl.title = task.result || '';
    }

    // 进度只在任务真跑起来、且拿到了总数时显示；结束后保留最后一次数字
    function renderProgress(progress) {
      if (!progressEl) return;
      if (!progress || progress.phase === 'idle' || !progress.total) {
        progressEl.textContent = '';
        return;
      }
      const parts = [`已处理 ${progress.done} / ${progress.total}`];
      if (progress.updated) parts.push(`成功 ${progress.updated}`);
      if (progress.failed) parts.push(`失败 ${progress.failed}`);
      progressEl.textContent = parts.join(' · ');
    }

    let polling = false;
    // 连续查询失败次数：一次网络抖动不该让界面直接放弃跟踪（任务其实还在服务端跑）
    let pollFailures = 0;

    async function poll(taskId, deadline) {
      if (polling) return;
      if (Date.now() > deadline) {
        statusEl.textContent = '状态未知：任务可能已被中断，可重新触发';
        resetButton();
        return;
      }
      // 页签切走/窗口隐藏时不打接口，但保持轮询链——回来就能接着显示进度
      if (!PageLifecycle.isActive('update')) {
        setTimeout(() => poll(taskId, deadline), 3000);
        return;
      }
      polling = true;
      try {
        const res = await fetch(`${config.endpoint}?task_id=${encodeURIComponent(taskId)}`, {
          headers: { Accept: 'application/json' },
        });
        const data = await res.json();
        if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
        pollFailures = 0;
        render(data.task);
        renderProgress(data.progress);
        if (isActive(data.task)) {
          setTimeout(() => poll(taskId, deadline), 3000);
        } else {
          resetButton();
          if (data.task && data.task.status === 'failed') {
            toast(config.failPrefix + (data.task.result || ''));
          } else {
            toast(config.doneMessage);
          }
        }
      } catch (err) {
        pollFailures += 1;
        if (pollFailures <= 3 && Date.now() <= deadline) {
          // 重试几次：后端重启、瞬时 502 都会走到这里
          statusEl.textContent = `状态查询失败，重试中（${pollFailures}/3）：${err.message || err}`;
          setTimeout(() => poll(taskId, deadline), 3000);
        } else {
          statusEl.textContent = `状态查询失败：${err.message || err}`;
          resetButton();
        }
      } finally {
        polling = false;
      }
    }

    btn.addEventListener('click', async () => {
      btn.disabled = true;
      btn.textContent = '提交中...';
      statusEl.textContent = '正在提交';
      try {
        // 起点放在查询串里：不带请求体 → 浏览器按「简单请求」处理，不触发 CORS 预检
        let endpoint = config.endpoint;
        if (dateInput && dateInput.value) {
          endpoint += `?start=${encodeURIComponent(dateInput.value)}`;
        }
        const res = await fetch(endpoint, { method: 'POST', headers: { Accept: 'application/json' } });
        const data = await res.json();
        if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
        render(data.task);
        renderProgress(data.progress);
        const taskId = (data.task && data.task.id) || data.task_id;
        if (!taskId) throw new Error('未返回任务编号');
        if (isActive(data.task)) {
          btn.textContent = config.runningText;
          setTimeout(() => poll(taskId, Date.now() + POLL_TIMEOUT_MS), 2000);
        } else {
          resetButton();
        }
      } catch (err) {
        statusEl.textContent = `提交失败：${err.message || err}`;
        resetButton();
      }
    });

    // 打开页面时回显最近一次执行，避免刷新后看不到上次跑了什么
    fetch(config.endpoint, { headers: { Accept: 'application/json' } })
      .then((res) => res.json())
      .then((data) => {
        if (!data || !data.success) return;
        render(data.task);
        renderProgress(data.progress);
      })
      .catch(() => {});
  }

  // 生成任务类入口（ETF 日线 / 复权因子 / 财务数据 / 指数成份）：只入队不执行，
  // 执行由「任务队列更新」启动。与指数日线同一套模式，所以这里不轮询任务状态
  // ——进度看队列页。
  function createGenerateJob(config) {
    const btn = document.getElementById(config.buttonId);
    const statusEl = document.getElementById(config.statusId);
    if (!btn || !statusEl) return;
    const dateInput = config.dateInputId ? document.getElementById(config.dateInputId) : null;
    // 「强制刷新」勾选框：勾上就走 refresh 模式（重下已有文件），默认只补缺失的
    const modeInput = config.modeInputId ? document.getElementById(config.modeInputId) : null;

    btn.addEventListener('click', async () => {
      const params = new URLSearchParams();
      if (dateInput && dateInput.value) params.set('start', dateInput.value);
      if (modeInput) params.set('mode', modeInput.checked ? 'refresh' : 'incremental');
      // 固定附加参数（如 ETF 回填的 backfill=1）
      Object.entries(config.extraParams || {}).forEach(([k, v]) => params.set(k, v));
      const query = params.toString() ? `?${params.toString()}` : '';
      const oldText = btn.textContent;
      btn.disabled = true;
      btn.textContent = '生成中...';
      statusEl.textContent = '正在生成任务';
      try {
        const res = await fetch(`${config.endpoint}${query}`, {
          method: 'POST',
          headers: { Accept: 'application/json' },
        });
        const data = await res.json();
        if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
        // 0 条是正常结果（没有缺口 / 未到周六），此时不必提示去启动队列
        const suffix = data.generated > 0 ? '；到「任务队列更新」里启动队列后执行' : '';
        statusEl.textContent = `${data.message}${suffix}`;
        toast(data.message);
      } catch (err) {
        statusEl.textContent = `生成失败：${err.message || err}`;
      } finally {
        btn.disabled = false;
        btn.textContent = oldText;
      }
    });
  }

  createGenerateJob({
    buttonId: 'updateEtf',
    statusId: 'updateEtfStatus',
    endpoint: `${API_BASE}/api/stocks/etf/generate`,
  });

  // 日线两类任务原先分散在「数据状态」和「指数日线」页，现在统一到这里生成。
  // 指数日线接口只接受全量目录，增量由后端按每个指数的最新日期截断。
  createGenerateJob({
    buttonId: 'updateIndexDaily',
    statusId: 'updateIndexDailyStatus',
    endpoint: `${API_BASE}/api/stocks/update/index/incremental`,
  });

  createGenerateJob({
    buttonId: 'updateIndexFull',
    statusId: 'updateIndexFullStatus',
    endpoint: `${API_BASE}/api/stocks/update/index/full`,
  });

  // 股票日线：先 dry-run 预览将生成多少只，再确认入队。
  // 4800 余只股票误点一次就是几十分钟的抓取，值得多这一步确认。
  (function bindStockDailyGenerate() {
    const btn = document.getElementById('updateStockDaily');
    const statusEl = document.getElementById('updateStockDailyStatus');
    if (!btn || !statusEl) return;
    const url = `${API_BASE}/api/stocks/update/incremental/generate`;

    async function generate() {
      const res = await fetch(url, { method: 'POST', headers: { Accept: 'application/json' } });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) throw new Error(data.message || `HTTP ${res.status}`);
      const suffix = data.generated > 0 ? '；到「任务队列更新」里启动队列后执行' : '';
      statusEl.textContent = `${data.message}${suffix}`;
      toast(data.message);
    }

    btn.addEventListener('click', async () => {
      const oldText = btn.textContent;
      btn.disabled = true;
      btn.textContent = '预览中...';
      statusEl.textContent = '正在统计缺口';
      try {
        const res = await fetch(`${url}?dry_run=1`, { method: 'POST', headers: { Accept: 'application/json' } });
        const preview = await res.json().catch(() => ({}));
        if (!res.ok || preview.success === false) throw new Error(preview.message || `HTTP ${res.status}`);
        const count = preview.generated ?? 0;
        if (count <= 0) {
          statusEl.textContent = '没有需要更新的股票（全部已是最新）';
          toast('没有需要更新的股票');
          return;
        }
        statusEl.textContent = `将生成 ${count} 个任务，等待确认`;
        if (typeof window.showConfirmDialog !== 'function') {
          await generate();
          return;
        }
        window.showConfirmDialog({
          title: '确认生成股票日线增量任务',
          bodyHtml: `
            <p style="margin-top:0;">将为 <strong>${count}</strong> 只股票生成增量更新任务并入队。</p>
            <ul style="margin:8px 0 0; padding-left:18px; color:var(--muted); font-size:13px; line-height:1.9;">
              <li>覆盖股票总数：${preview.total ?? '-'}</li>
              <li>跳过·无新增区间：${preview.skipped_no_range ?? 0}</li>
              <li>跳过·均为非交易日：${preview.skipped_non_trading ?? 0}</li>
              <li>跳过·已存在相同任务：${preview.skipped_duplicate ?? 0}</li>
            </ul>
            <p style="margin-bottom:0; color:var(--muted); font-size:12px;">任务只入队，由「任务队列更新」实际执行下载。</p>
          `,
          confirmText: `生成 ${count} 个任务`,
          onConfirm: generate,
        });
      } catch (err) {
        statusEl.textContent = `生成失败：${err.message || err}`;
      } finally {
        btn.disabled = false;
        btn.textContent = oldText;
      }
    });
  })();

  // 回填与增量是两种模式：回填传 backfill=1，每只 ETF 一律从起点全量拉
  //（此前没传这个参数，起点填 2015 也被增量截断成「从最新日期+1」，补不出历史）
  createGenerateJob({
    buttonId: 'etfBackfill',
    statusId: 'etfBackfillStatus',
    dateInputId: 'etfBackfillStart',
    extraParams: { backfill: '1' },
    endpoint: `${API_BASE}/api/stocks/etf/generate`,
  });

  // 三条 CSV 链路：逐只任务抓取，队列跑空后自动装载进 ClickHouse
  createGenerateJob({
    buttonId: 'updateAdjustFactor',
    statusId: 'updateAdjustFactorStatus',
    endpoint: `${API_BASE}/api/stocks/update/adjust_factor/generate`,
  });

  createGenerateJob({
    buttonId: 'updateFinancialData',
    statusId: 'updateFinancialDataStatus',
    modeInputId: 'financialDataRefresh',
    endpoint: `${API_BASE}/api/stocks/update/financial_data/generate`,
  });

  createGenerateJob({
    buttonId: 'updateIndexComponents',
    statusId: 'updateIndexComponentsStatus',
    modeInputId: 'indexComponentsRefresh',
    endpoint: `${API_BASE}/api/stocks/update/index_components/generate`,
  });

  createManualJob({
    buttonId: 'etfFactors',
    statusId: 'etfFactorsStatus',
    progressId: 'etfFactorsProgress',
    endpoint: `${API_BASE}/api/stocks/etf/factors`,
    buttonText: '刷新复权因子',
    runningText: '刷新中...',
    doneMessage: 'ETF 复权因子刷新完成',
    failPrefix: '复权因子刷新失败：',
    labels: { queued: '排队中', running: '刷新中', success: '成功', failed: '失败' },
  });

  createManualJob({
    buttonId: 'publishDataset',
    statusId: 'publishDatasetStatus',
    endpoint: `${API_BASE}/api/datasets/publish`,
    buttonText: '发布数据集',
    runningText: '发布中...',
    doneMessage: '数据集发布完成',
    failPrefix: '数据集发布失败：',
    labels: { queued: '排队中', running: '发布中', success: '成功', failed: '失败' },
  });
})();
