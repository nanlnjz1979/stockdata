/**
 * 数据状态与数据更新页模块（按 IIFE 分段）。
 *
 * 分段：数据状态(格式标准化/CSV异常值检测)、服务端批量巡检
 * (initIntegrityScan：启动/进度/历史/明细/导出/生成补数任务)、导出(图表PNG +
 * 表格CSV，initExport)、数据更新板块(initUpdate：全量、下载队列、复权因子、
 * 财务、指数成份各自的启动/暂停与进度轮询)。
 *
 * 对外暴露：window.pollProgress（供市场页「生成增量更新任务」刷新进度）、
 * window.loadSuspensionStatus（供核心增量一键生成后刷新停牌面板）。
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

  // 旧的逐股格式标准化/异常检测逻辑保留用于兼容，但不再初始化。
  // CSV 文件统一由下方服务端批量体检面板处理。
  initTabs();
  
  const statusTab = document.querySelector('.sidebar .tab[data-target="status"]');
  if (statusTab) statusTab.addEventListener('click', reload);
  reload();
})();

// 数据巡检（服务端批量巡检：启动/进度/历史/明细/导出）
(function initIntegrityScan(){
  const startBtn = document.getElementById('scanStartBtn');
  if (!startBtn) return;   // 页面未含巡检面板时跳过

  const stopBtn = document.getElementById('scanStopBtn');
  const runSelect = document.getElementById('scanRunSelect');
  const statusBadge = document.getElementById('scanStatusBadge');
  const scanStatusIcon = document.getElementById('scanStatusIcon');
  const statusText = document.getElementById('scanStatusText');
  const currentRunLabel = document.getElementById('scanCurrentRunLabel');
  const currentStage = document.getElementById('scanCurrentStage');
  const stageSummary = document.getElementById('scanStageSummary');
  const elapsedEl = document.getElementById('scanElapsed');
  const etaEl = document.getElementById('scanEta');
  const scanProgressTrack = document.getElementById('scanProgressTrack');
  const progressBar = document.getElementById('scanProgressBar');
  const progressValue = document.getElementById('scanProgressValue');
  const scanStageTimeline = document.getElementById('scanStageTimeline');
  const stageUnavailable = document.getElementById('scanStageUnavailable');
  const checkedEl = document.getElementById('scanChecked');
  const totalEl = document.getElementById('scanTotal');
  const errorsEl = document.getElementById('scanErrors');
  const passedEl = document.getElementById('scanPassed');
  const warningEl = document.getElementById('scanWarning');
  const failedEl = document.getElementById('scanFailed');
  const explainedEl = document.getElementById('scanExplained');
  const passRateEl = document.getElementById('scanPassRate');
  const passRateHint = document.getElementById('scanPassRateHint');
  const syncNotice = document.getElementById('scanSyncNotice');
  const historyNotice = document.getElementById('scanHistoryNotice');
  const historyNoticeText = document.getElementById('scanHistoryNoticeText');
  const currentLiveBadge = document.getElementById('scanCurrentLiveBadge');
  const returnCurrentBtn = document.getElementById('scanReturnCurrentBtn');
  const severityFilter = document.getElementById('scanSeverityFilter');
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
  let selectedRunId = null;
  let currentSnapshot = null;
  let displayedSnapshot = null;
  let historyItems = [];
  let detailRequestSeq = 0;

  const STAGE_STATE_TEXT = {
    completed: '已完成',
    running: '进行中',
    queued: '排队中',
    stopped: '已停止',
    failed: '失败',
    interrupted: '中断',
    pending: '等待中',
  };

  const STAGE_STATE_ICON = {
    completed: 'ri-checkbox-circle-fill',
    running: 'ri-loader-4-line',
    queued: 'ri-time-line',
    stopped: 'ri-pause-circle-fill',
    failed: 'ri-error-warning-fill',
    interrupted: 'ri-link-unlink',
    pending: 'ri-circle-line',
  };

  function setSyncNotice(message) {
    syncNotice.hidden = !message;
    syncNotice.textContent = message || '';
  }

  function renderStageTimeline(snapshot) {
    const timeline = IntegrityScanUI.stageTimeline(snapshot);
    stageUnavailable.hidden = !timeline.unavailable;
    scanStageTimeline.innerHTML = timeline.items.map((item, index) => `
      <li class="scan-stage is-${escapeHtml(item.state)}">
        <span class="scan-stage-index">${index + 1}</span>
        <span class="scan-stage-copy">
          <strong>${escapeHtml(item.label)}</strong>
          <small>${escapeHtml(STAGE_STATE_TEXT[item.state] || item.state)}</small>
        </span>
        <i class="${escapeHtml(STAGE_STATE_ICON[item.state] || 'ri-circle-line')}"
           aria-hidden="true"></i>
      </li>
    `).join('');
  }

  function renderScanState(snapshot) {
    if (!snapshot) return;
    displayedSnapshot = snapshot;
    const meta = IntegrityScanUI.statusMeta(snapshot);
    const percent = snapshot.overall_progress;
    const running = IntegrityScanUI.isActiveRun(snapshot);

    statusBadge.className = `scan-status is-${meta.tone}`;
    scanStatusIcon.className = `${meta.icon}${meta.tone === 'running' ? ' scan-spin' : ''}`;
    statusText.textContent = meta.label;
    currentRunLabel.textContent = snapshot.run_id
      ? `#${snapshot.run_id} · ${meta.label}`
      : '尚无巡检运行';
    currentStage.textContent = snapshot.running
      ? `正在${snapshot.stage_label || '执行巡检'}`
      : (snapshot.stage_label || meta.label);
    const checked = Number(snapshot.checked || 0);
    const total = Number(snapshot.total || 0);
    stageSummary.textContent = snapshot.stage === 'scanning'
      ? `${checked.toLocaleString()} / ${total.toLocaleString()} 只已扫描`
      : (snapshot.message || '');

    elapsedEl.textContent = IntegrityScanUI.formatDuration(snapshot.elapsed_seconds);
    etaEl.textContent = snapshot.eta_seconds === null || snapshot.eta_seconds === undefined
      ? (running && snapshot.stage === 'scanning' ? '计算中' : '—')
      : IntegrityScanUI.formatDuration(snapshot.eta_seconds);

    progressBar.style.width = `${Number(percent || 0)}%`;
    scanProgressTrack.setAttribute('aria-valuenow', String(Number(percent || 0)));
    progressValue.textContent = IntegrityScanUI.formatPercent(percent);

    checkedEl.textContent = checked.toLocaleString();
    totalEl.textContent = total.toLocaleString();
    errorsEl.textContent = Number(snapshot.errors || 0).toLocaleString();
    passedEl.textContent = Number(snapshot.passed || 0).toLocaleString();
    warningEl.textContent = Number(snapshot.warning || 0).toLocaleString();
    failedEl.textContent = Number(snapshot.failed || 0).toLocaleString();
    if (explainedEl) {
      explainedEl.textContent = Number(snapshot.explained || 0).toLocaleString();
    }
    passRateEl.textContent = IntegrityScanUI.formatPercent(snapshot.pass_rate);
    // 全部检查都抛异常时 checked - errors = 0，通过率不可计算：要明确说清
    // 是「没查成」，而不是含糊的「暂无数据」。
    passRateHint.textContent = IntegrityScanUI.passRateHintText(snapshot);

    renderStageTimeline(snapshot);

    startBtn.disabled = !!currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
    stopBtn.disabled = !currentSnapshot || !currentSnapshot.running || currentSnapshot.stopping;
    stopBtn.textContent = currentSnapshot?.stopping ? '正在停止' : '停止';
    updateLiveContext();
  }

  function setFindingsEmpty(message, visible) {
    findingsEmpty.textContent = message;
    findingsEmpty.style.display = visible ? 'block' : 'none';
    if (visible) findingsContainer.style.display = 'none';
  }

  function renderFindings(items, append = false) {
    if (!items || items.length === 0) {
      if (append) return;
      findingsTable.innerHTML = '';
      // 运行失败 / 大面积检查异常时，0 条 finding 是「没查成」而不是「没问题」。
      setFindingsEmpty(
        IntegrityScanUI.findingsEmptyMessage(
          displayedSnapshot, Boolean(severityFilter.value)
        ),
        true,
      );
      return;
    }
    findingsEmpty.style.display = 'none';
    findingsContainer.style.display = 'block';
    const html = items.map(finding => {
      const view = IntegrityScanUI.findingView(finding);
      const issueText = (finding.issues || [])
        .map(issue => issue.message || '')
        .filter(Boolean)
        .join('；') || '—';
      const canExpand = issueText.length > 60;
      const severityClass = finding.severity === 'failed'
        ? 'scan-sev-failed'
        : (finding.severity === 'info' ? 'scan-sev-info' : 'scan-sev-warning');
      return `<tr>
        <td>${escapeHtml(view.code)}</td>
        <td>${escapeHtml(view.name)}</td>
        <td>${escapeHtml(view.status)}</td>
        <td><span class="scan-sev ${severityClass}">${escapeHtml(view.severity)}</span></td>
        <td>${escapeHtml(view.recordCount)}</td>
        <td>
          <div class="scan-issue">
            <div class="scan-issue-text${canExpand ? ' is-clamped' : ''}">${escapeHtml(issueText)}</div>
            ${canExpand ? '<button class="btn-link scan-issue-toggle" type="button" data-scan-issue-toggle>展开</button>' : ''}
          </div>
        </td>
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

  async function loadRunDetail(runId, page = 1, severity = '') {
    currentRunId = runId;
    selectedRunId = runId;
    exportBtn.disabled = !runId;
    if (repairBtn) repairBtn.disabled = !runId;
    if (!runId) return;
    const requestSeq = ++detailRequestSeq;
    try {
      const severityQuery = severity ? `&severity=${encodeURIComponent(severity)}` : '';
      const res = await fetch(`${API_BASE}/api/stocks/integrity/runs/${runId}?page_size=100&page=${page}${severityQuery}`);
      const data = await res.json();
      if (!data.success) throw new Error(data.message || '加载问题明细失败');
      if (requestSeq !== detailRequestSeq) return;
      findingsPage = data.page || page;
      findingsTotal = data.total || 0;
      findingsShown = (page > 1 ? findingsShown : 0) + (data.items || []).length;
      const snapshot = (
        currentSnapshot
        && String(currentSnapshot.run_id) === String(runId)
        && IntegrityScanUI.isActiveRun(currentSnapshot)
      ) ? currentSnapshot : data.run;
      renderScanState(snapshot);
      renderFindings(data.items, page > 1);
      updateFindingsMore();
      updateLiveContext();
    } catch (error) {
      if (requestSeq !== detailRequestSeq) return;
      console.error('加载巡检明细失败:', error);
      findingsTable.innerHTML = '';
      setFindingsEmpty('加载问题明细失败，请重试', true);
      if (findingsMoreBtn) findingsMoreBtn.disabled = false;
    }
  }

  if (findingsMoreBtn) {
    findingsMoreBtn.addEventListener('click', () => {
      findingsMoreBtn.disabled = true;
      loadRunDetail(currentRunId, findingsPage + 1, severityFilter.value);
    });
  }

  severityFilter.addEventListener('change', () => {
    if (selectedRunId !== null) {
      loadRunDetail(selectedRunId, 1, severityFilter.value);
    }
  });

  findingsTable.addEventListener('click', event => {
    const button = event.target.closest('[data-scan-issue-toggle]');
    if (!button) return;
    const text = button.parentElement.querySelector('.scan-issue-text');
    const collapsed = text.classList.toggle('is-clamped');
    button.textContent = collapsed ? '展开' : '收起';
  });

  function renderRunOptions() {
    const active = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot)
      ? currentSnapshot
      : null;
    const items = [...historyItems];
    if (active && !items.some(item => String(item.run_id) === String(active.run_id))) {
      items.unshift(active);
    }
    runSelect.innerHTML = items.length
      ? items.map(item => `
          <option value="${escapeHtml(item.run_id)}">${escapeHtml(IntegrityScanUI.runOptionLabel(item))}</option>
        `).join('')
      : '<option value="">暂无历史</option>';
    if (selectedRunId && items.some(item => String(item.run_id) === String(selectedRunId))) {
      runSelect.value = String(selectedRunId);
    }
  }

  async function loadRuns() {
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/runs?limit=30`);
      const data = await res.json();
      if (!data.success) throw new Error(data.message || '历史列表加载失败');
      historyItems = data.items || [];
      renderRunOptions();
      return historyItems;
    } catch (error) {
      console.error('加载巡检历史失败:', error);
      return [];
    }
  }

  async function selectRun(runId) {
    selectedRunId = runId === null || runId === '' ? null : Number(runId);
    renderRunOptions();
    await loadRunDetail(selectedRunId, 1, severityFilter.value);
    updateLiveContext();
  }

  function updateLiveContext() {
    const active = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
    const viewingCurrent = currentSnapshot && selectedRunId !== null
      && String(selectedRunId) === String(currentSnapshot.run_id);
    const viewingHistory = selectedRunId !== null && !viewingCurrent;

    currentLiveBadge.hidden = !active;
    if (active) {
      const meta = IntegrityScanUI.statusMeta(currentSnapshot);
      currentLiveBadge.textContent = `#${currentSnapshot.run_id} ${meta.label}`;
    }

    historyNotice.hidden = !viewingHistory;
    if (viewingHistory) {
      historyNoticeText.textContent = `正在查看历史 #${selectedRunId}`;
    }

    returnCurrentBtn.hidden = !active || viewingCurrent;
    startBtn.disabled = !!active;
    stopBtn.disabled = !active || currentSnapshot.stopping;
    stopBtn.textContent = currentSnapshot?.stopping ? '正在停止' : '停止';
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
  }

  async function fetchCurrentSnapshot() {
    const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/current`);
    const data = await res.json();
    if (!data.success) throw new Error(data.message || '状态读取失败');
    return data.data;
  }

  async function bootstrapScanPanel() {
    try {
      const [snapshot, runs] = await Promise.all([
        fetchCurrentSnapshot(),
        loadRuns(),
      ]);
      currentSnapshot = snapshot;
      setSyncNotice('');
      renderRunOptions();

      const active = IntegrityScanUI.isActiveRun(snapshot);
      const preferred = active
        ? snapshot.run_id
        : (runs[0]?.run_id || snapshot?.run_id || null);
      if (preferred) {
        await selectRun(preferred);
      } else {
        currentRunId = null;
        selectedRunId = null;
        exportBtn.disabled = true;
        if (repairBtn) repairBtn.disabled = true;
        renderScanState({
          run_id: null,
          status: 'success',
          display_status: 'success',
          running: false,
          stage: 'unknown',
          stage_label: '阶段信息不可用',
          message: '尚未巡检',
          checked: 0,
          total: 0,
          passed: 0,
          warning: 0,
          failed: 0,
          errors: 0,
          pass_rate: null,
          overall_progress: null,
          elapsed_seconds: null,
          eta_seconds: null,
        });
        updateLiveContext();
      }
      if (active) startPolling();
    } catch (error) {
      console.error('初始化巡检状态失败:', error);
      setSyncNotice('状态同步失败，正在重试');
      startPolling();
    }
  }

  async function pollStatus() {
    // 切到别的页签或窗口不可见时跳过这一轮；巡检本身在服务端跑，
    // 回来后下一轮（1.5 秒内）会把进度补齐。
    if (!PageLifecycle.isActive('status')) return;
    try {
      const s = await fetchCurrentSnapshot();
      const wasActive = currentSnapshot && IntegrityScanUI.isActiveRun(currentSnapshot);
      currentSnapshot = s;
      setSyncNotice('');
      renderRunOptions();
      if (IntegrityScanUI.shouldRenderSummary(selectedRunId, s)) {
        renderScanState(s);
      } else {
        updateLiveContext();
      }

      if (IntegrityScanUI.isActiveRun(s)) {
        if (!pollTimer) startPolling();
      } else {
        stopPolling();
        if (wasActive) {
          await loadRuns();
          if (selectedRunId !== null) {
            await loadRunDetail(selectedRunId, 1, severityFilter.value);
          }
        }
      }
    } catch (error) {
      console.error('巡检状态查询失败:', error);
      setSyncNotice('状态同步失败，正在重试');
      if (!pollTimer) startPolling();
    }
  }

  function startPolling() {
    if (pollTimer) return;
    pollStatus();
    pollTimer = setInterval(pollStatus, 1500);
  }

  startBtn.addEventListener('click', async () => {
    startBtn.disabled = true;
    setSyncNotice('正在启动巡检...');
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ trigger: 'manual' }),
      });
      const data = await res.json();
      if (data.started) {
        currentRunId = data.run_id;
        currentSnapshot = {
          ...(currentSnapshot || {}),
          run_id: data.run_id,
          running: true,
          display_status: 'running',
          status: 'running',
          stage: 'preparing',
          stage_label: '准备数据',
        };
        selectedRunId = data.run_id;
        setSyncNotice('');
        await loadRuns();
        await selectRun(data.run_id);
        startPolling();
      } else {
        setSyncNotice(data.message || '启动失败');
        startBtn.disabled = false;
      }
    } catch (e) {
      setSyncNotice(`启动失败: ${e.message}`);
      startBtn.disabled = false;
    }
  });

  stopBtn.addEventListener('click', async () => {
    stopBtn.disabled = true;
    const previousStopping = !!currentSnapshot?.stopping;
    try {
      const res = await fetch(`${API_BASE}/api/stocks/integrity/scan/stop`, { method: 'POST' });
      const data = await res.json();
      if (!data.success || !data.stopped) {
        toast(data.message || '当前没有可停止的巡检');
        if (currentSnapshot) currentSnapshot = { ...currentSnapshot, stopping: previousStopping };
        updateLiveContext();
        return;
      }
      currentSnapshot = { ...currentSnapshot, stopping: true };
      updateLiveContext();
    } catch (error) {
      console.error('停止巡检失败:', error);
      toast(`停止巡检失败: ${error.message}`);
      if (currentSnapshot) currentSnapshot = { ...currentSnapshot, stopping: previousStopping };
      updateLiveContext();
    }
  });

  runSelect.addEventListener('change', () => {
    if (runSelect.value) selectRun(Number(runSelect.value));
  });

  returnCurrentBtn.addEventListener('click', () => {
    if (currentSnapshot?.run_id) selectRun(currentSnapshot.run_id);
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
        const swDates = preview.sw_index_missing_dates || [];
        const swHint = preview.sw_index_repair_required
          ? `\n\n申万指数缺口：${swDates.join('、')}。确认后会启动申万指数缺口修复；若数据源未提供，结果会保留“数据源未提供”。`
          : '';
        const suspendedText = preview.skipped_suspended
          ? `跳过停牌 ${preview.skipped_suspended} 只（复牌后下一轮巡检再补）；`
          : '';
        if (preview.generated === 0 && !preview.sw_index_repair_required) {
          toast(hints.length
            ? `没有可补数的个股。需人工处理：${hints.join('；')}`
            : (suspendedText ? `没有可补数的个股（${suspendedText}）` : '没有需要生成补数任务的问题股票'));
          return;
        }
        const taskText = preview.generated > 0
          ? `将为 ${preview.generated} 只问题股票生成补数任务（去重跳过 ${preview.skipped_duplicate} 个）。`
          : '本次没有股票补数任务，仅处理申万指数缺口。';
        const ok = window.confirm(
          `${taskText}\n` +
          (suspendedText ? `${suspendedText}\n` : '') +
          `任务会进入下载队列，需在「数据更新」页启动队列后才会执行。${hintText}${swHint}\n\n确认生成？`);
        if (!ok) return;
        const res = await fetch(
          `${API_BASE}/api/stocks/integrity/runs/${currentRunId}/repair`,
          { method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ dry_run: false }) });
        const data = await res.json();
        const swResult = data.sw_index_repair;
        const swMessage = swResult && swResult.started === false && swResult.message
          ? `；申万修复：${swResult.message}`
          : '';
        toast(`${data.message || (data.success ? '已生成补数任务' : '生成失败')}${swMessage}`);
      } catch (e) {
        toast(`生成补数任务失败: ${e.message}`);
      } finally {
        repairBtn.disabled = !currentRunId;
      }
    });
  }

  const statusTab = document.querySelector('.sidebar .tab[data-target="status"]');
  const init = () => {
    bootstrapScanPanel();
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
  // @queue-refresh-linkage:begin
  // 任务队列 × 状态刷新联动：点「启动」后要盯着进度，所以临时切到自动刷新；
  // 队列跑完/停止后恢复用户原先选的模式（默认手动），别让定时器在空闲页空转打接口。
  // 变量与函数放在 IIFE 顶部：底部的 loadStatus()/setupRefreshMode() 同步执行时
  // 这些状态已经就绪，不会踩到 let/const 的暂时性死区。
  const STATUS_POLLING_KEY = 'statusPolling';
  let currentRefreshMode = 'manual';
  let currentInterval = 3000; // 默认3秒

  // 只接管「由队列启动触发」的自动刷新；用户自己动过 radio 就立即放弃接管。
  // 宽限期用于挡住启动瞬间后端状态还没切成 running、却被上一轮「已完成」
  // 误判成收尾的窗口（默认轮询 3 秒，取 5 秒足够跨过一次状态同步）。
  const QUEUE_REFRESH_GRACE_MS = 5000;
  let queueRefreshManaged = false;
  let queueRefreshModeBefore = null;
  let queueRefreshStartedAt = 0;

  // 统一的模式切换入口：同步 radio 勾选态 + 重建定时器。
  // 程序切换不 dispatch change，避免和下面的用户监听互相触发。
  function setRefreshMode(mode, opts = {}) {
    currentRefreshMode = mode;
    // 显式同步整组勾选态，不依赖浏览器同名 radio 的隐式互斥：
    // 程序化切换时 UI 一定和 currentRefreshMode 一致。
    const autoRadio = document.querySelector('input[name="refreshMode"][value="auto"]');
    const manualRadio = document.querySelector('input[name="refreshMode"][value="manual"]');
    if (autoRadio) autoRadio.checked = mode === 'auto';
    if (manualRadio) manualRadio.checked = mode === 'manual';
    if (opts.userInitiated) {
      queueRefreshManaged = false;
      queueRefreshModeBefore = null;
    }
    setupRefreshMode();
  }

  function beginQueueRefresh() {
    if (queueRefreshManaged || currentRefreshMode === 'auto') return;
    queueRefreshModeBefore = currentRefreshMode;
    queueRefreshManaged = true;
    queueRefreshStartedAt = Date.now();
    setRefreshMode('auto');
  }

  function isQueueTerminal(qctrl, state) {
    if (qctrl.running || qctrl.stopping || qctrl.paused) return false;
    if (state === 'completed' || state === 'stopped' || state === 'circuit-break' || state === 'error') return true;
    const pending = Number(qctrl.pending_count) || 0;
    const updated = Number(qctrl.updated_count) || 0;
    // 后端把「跑空了」写成 message='队列执行完成'，但 total_codes 可能大于
    // updated_count（有失败/跳过），前端 state 仍是 idle，这里用计数兜底。
    return pending === 0 && updated > 0;
  }

  function endQueueRefreshIfDone(qctrl, state) {
    if (!queueRefreshManaged || !isQueueTerminal(qctrl, state)) return;
    if (Date.now() - queueRefreshStartedAt < QUEUE_REFRESH_GRACE_MS) return;
    queueRefreshManaged = false;
    const restore = queueRefreshModeBefore || 'manual';
    queueRefreshModeBefore = null;
    setRefreshMode(restore);
  }
  // @queue-refresh-linkage:end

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
  const queueAlertEl = document.getElementById('queueUpdateAlert');
  const queueAlertTitleEl = document.getElementById('queueUpdateAlertTitle');
  const queueAlertMessageEl = document.getElementById('queueUpdateAlertMessage');
  const queueAlertFactsEl = document.getElementById('queueUpdateAlertFacts');
  const queueAlertErrorEl = document.getElementById('queueUpdateAlertError');
  const queueConsoleEl = document.getElementById('queueUpdateConsole');
  const queueStateEl = document.getElementById('queueUpdateState');
  const queueStateIconEl = document.getElementById('queueUpdateStateIcon');
  const queueStateTextEl = document.getElementById('queueUpdateStateText');
  const queueProgressValueEl = document.getElementById('queueUpdateProgressValue');
  const queueProgressCountEl = document.getElementById('queueUpdateProgressCount');
  const queueProgressCaptionEl = document.getElementById('queueUpdateProgressCaption');
  const queueProgressTrackEl = document.getElementById('queueUpdateProgressTrack');
  const queueProgressBarEl = document.getElementById('queueUpdateProgressBar');
  const queueProgressActiveEl = document.getElementById('queueUpdateProgressActive');
  const queueDoneCountEl = document.getElementById('queueUpdateDoneCount');
  const queueProcessingCountEl = document.getElementById('queueUpdateProcessingCount');
  const queuePendingCountEl = document.getElementById('queueUpdatePendingCount');
  const queueLoadStatusEl = document.getElementById('queueLoadStatus');
	  const queueLoadProgressEl = document.getElementById('queueLoadProgress');
	  const queueLoadProgressLabelEl = document.getElementById('queueLoadProgressLabel');
	  const queueLoadProgressValueEl = document.getElementById('queueLoadProgressValue');
	  const queueLoadProgressTrackEl = document.getElementById('queueLoadProgressTrack');
	  const queueLoadProgressBarEl = document.getElementById('queueLoadProgressBar');
	  const queueLoadMetricsEl = document.getElementById('queueLoadMetrics');
	  const queueLoadQueuePanelEl = document.getElementById('queueLoadQueuePanel');
	  const queueLoadQueueEl = document.getElementById('queueLoadQueue');
	  const queueLoadQueueCountEl = document.getElementById('queueLoadQueueCount');
  const loadRetryBtn = document.getElementById('queueLoadRetry');
  const loadNowBtn = document.getElementById('queueLoadNow');
	  const loadProgressUI = window.LoadProgressUI;
  // 最近一次装载任务快照，重试时用它还原 main/append/table 三个参数
  let lastLoadJob = null;
  // 上一次看到的装载状态：用来识别「刚装载完成」这个瞬间。
  // 装载完成后数据才真正进 ClickHouse，「数据最新 / 滞后」卡片必须立刻重取，
  // 否则用户看着队列已经跑完、卡片却还停在旧的滞后值，会以为没生效。
  let lastLoadStatus = null;
  // 最近一次强制刷新新鲜度的时刻，避免多个数据源同时完成装载时重复打接口。
  let lastForcedFreshnessAt = 0;
  // 各数据集待装载 CSV 总数（来自 /api/stocks/update/status 的 load_pending）
  let pendingLoadFiles = 0;
	  const queueSummaryEl = document.getElementById('queueUpdateSummary');
	  const queueSpeedEl = document.getElementById('queueUpdateSpeed');
	  const queueEtaEl = document.getElementById('queueUpdateEta');
	  const queueFinishEl = document.getElementById('queueUpdateFinish');
	  const queueBlocksEl = document.getElementById('queueUpdateBlocks');
  const queueCurrentCodesEl = document.getElementById('queueUpdateCurrentCodes');
  const suspensionDateEl = document.getElementById('suspensionStatusDate');
  const suspensionCountEl = document.getElementById('suspensionStatusCount');
  const suspensionCodesEl = document.getElementById('suspensionStatusCodes');
  const suspensionMessageEl = document.getElementById('suspensionStatusMessage');
  const suspensionSyncBtn = document.getElementById('suspensionStatusSync');
  let queuePaused = false;

  const QUEUE_STATE_ICONS = {
    idle: 'ri-stop-circle-line',
    running: 'ri-loader-4-line',
    paused: 'ri-pause-circle-line',
    stopping: 'ri-loader-4-line',
    stopped: 'ri-stop-circle-line',
    completed: 'ri-checkbox-circle-fill',
    error: 'ri-error-warning-line',
    // 熔断：数据源持续故障导致队列自动停止
    'circuit-break': 'ri-error-warning-line',
  };

  function setQueueButtonLabel(button, label) {
    if (!button) return;
    const labelEl = button.querySelector('[data-queue-action-label]');
    if (labelEl) labelEl.textContent = label;
    else button.textContent = label;
  }

  function setQueueState(state, label) {
    const normalized = QUEUE_STATE_ICONS[state] ? state : 'idle';
    if (queueConsoleEl) queueConsoleEl.dataset.queueState = normalized;
    if (queueStateTextEl) queueStateTextEl.textContent = label || '空闲';
    if (queueStateEl) {
      queueStateEl.classList.remove('is-idle', 'is-running', 'is-paused', 'is-stopping', 'is-stopped', 'is-error', 'is-circuit-break');
      queueStateEl.classList.add(`is-${normalized}`);
      queueStateEl.setAttribute('aria-label', `任务队列状态：${label || '空闲'}`);
    }
    if (queueStateIconEl) {
      queueStateIconEl.className = QUEUE_STATE_ICONS[normalized];
    }
  }

  function setQueueButtonState(button, label, iconClass, busy = false) {
    if (!button) return;
    setQueueButtonLabel(button, label);
    const icon = button.querySelector('i');
    if (icon) icon.className = iconClass;
    button.setAttribute('aria-busy', busy ? 'true' : 'false');
  }

  function updateQueueToggleButton(stopping = false) {
    setQueueButtonState(
      queueToggleBtn,
      stopping ? '结束中' : (queuePaused ? '继续' : '暂停'),
      stopping ? 'ri-loader-4-line' : (queuePaused ? 'ri-play-line' : 'ri-pause-line'),
      stopping
    );
  }

  function applyQueueControls(qctrl = {}) {
    const pendingCount = Number(qctrl.pending_count) || 0;
    const processingCount = Number(qctrl.processing_count) || 0;
    const stopping = !!qctrl.stopping;
    // 保留后端的自愈判断：运行标记残留但没有处理中任务时，允许重新启动。
    const queueLooksStale = !!qctrl.running
      && !qctrl.paused
      && !stopping
      && processingCount === 0
      && pendingCount > 0;
    const running = !!qctrl.running && !queueLooksStale;
    queuePaused = !!qctrl.paused;

    updateQueueToggleButton(stopping);
    setQueueButtonState(
      queueStartBtn,
      '启动',
      'ri-play-fill'
    );
    setQueueButtonState(
      queueStopBtn,
      stopping ? '结束中' : '结束',
      stopping ? 'ri-loader-4-line' : 'ri-stop-circle-line',
      stopping
    );

    if (queueToggleBtn) queueToggleBtn.disabled = !running || stopping;
    if (queueStartBtn) queueStartBtn.disabled = running || stopping;
    if (queueStopBtn) queueStopBtn.disabled = !running || stopping;
  }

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

    // 全部显示，不做「还有 N 个」折叠：折叠掉的代码看不出在跑什么，
    // 排查时只能看到前几个。并发上限就是 worker 数（默认 10），
    // 容器 flex-wrap 会自动换行，不会撑破布局。
    activeItems.forEach((code) => {
      const chip = document.createElement('span');
      chip.className = 'queue-code-chip';
      chip.textContent = code;
      containerEl.appendChild(chip);
    });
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
    const ratio = totalCodes > 0 ? Math.min(100, updatedCount / totalCodes * 100) : 0;
    const activeRatio = totalCodes > 0
      ? Math.min(Math.max(0, 100 - ratio), processingCount / totalCodes * 100)
      : 0;
    const displayPercent = totalCodes > 0 && (updatedCount < totalCodes || processingCount > 0)
      ? Math.min(99, Math.round(ratio))
      : Math.round(ratio);
    const numberText = value => Number(value || 0).toLocaleString('zh-CN');

    renderProgressBlocks(targets.blocksEl, totalCodes, updatedCount, processingCount);
    renderCurrentItems(targets.currentEl, activeItems, options.idleText || '当前无任务');

    if (queueProgressValueEl) queueProgressValueEl.textContent = totalCodes > 0
      ? (updatedCount / totalCodes * 100).toFixed(1)
      : '0';
    if (queueProgressCountEl) {
      queueProgressCountEl.textContent = `${numberText(updatedCount)} / ${numberText(totalCodes)} 个任务`;
    }
    if (queueProgressBarEl) queueProgressBarEl.style.width = `${ratio}%`;
    if (queueProgressActiveEl) {
      queueProgressActiveEl.style.left = `${ratio}%`;
      queueProgressActiveEl.style.width = `${activeRatio}%`;
      queueProgressActiveEl.style.minWidth = activeRatio > 0 ? '3px' : '0';
    }
    if (queueProgressTrackEl) {
      queueProgressTrackEl.setAttribute('aria-valuenow', String(displayPercent));
      queueProgressTrackEl.setAttribute(
        'aria-valuetext',
        `${numberText(updatedCount)} / ${numberText(totalCodes)} 个任务，${displayPercent}%`
      );
    }
    if (queueDoneCountEl) queueDoneCountEl.textContent = numberText(updatedCount);
    if (queueProcessingCountEl) queueProcessingCountEl.textContent = numberText(processingCount);
    if (queuePendingCountEl) queuePendingCountEl.textContent = numberText(remaining);

    if (queueProgressCaptionEl) {
      if (totalCodes === 0) queueProgressCaptionEl.textContent = '等待任务启动';
      else if (state.stopping) queueProgressCaptionEl.textContent = '正在结束队列';
      else if (state.paused) queueProgressCaptionEl.textContent = '队列已暂停';
      else if (!state.running && state.stopped && remaining > 0) queueProgressCaptionEl.textContent = '队列已停止';
      else if (updatedCount >= totalCodes && processingCount === 0) queueProgressCaptionEl.textContent = '本轮任务已完成';
      else if (state.running) queueProgressCaptionEl.textContent = '任务执行中';
      else queueProgressCaptionEl.textContent = '等待继续';
    }

    if (targets.summaryEl) {
      if (totalCodes === 0) {
        targets.summaryEl.textContent = '当前无下载任务';
      } else if (state.stopping) {
        targets.summaryEl.textContent = '正在等待处理中的任务收尾';
      } else if (state.paused) {
        targets.summaryEl.textContent = '队列已暂停，可点击“继续”恢复';
      } else if (!state.running && state.stopped && remaining > 0) {
        targets.summaryEl.textContent = `剩余 ${numberText(remaining)} 个，点击“启动”继续`;
      } else if (activeItems.length > 0) {
        targets.summaryEl.textContent = `正在处理 ${numberText(activeItems.length)} 个代码`;
      } else if (updatedCount >= totalCodes && processingCount === 0) {
        targets.summaryEl.textContent = '本轮任务已全部完成';
      } else {
        targets.summaryEl.textContent = '等待下载任务';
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

	  // 熔断告警：队列因数据源持续故障自动停止时，把原因、阈值、影响范围和
	  // 最近一次真实报错摆在最显眼的位置。状态行只有一句「队列已停止」，
	  // 没人知道是接口挂了、限流了还是代码有问题。
	  const QUEUE_TASK_TYPE_LABELS = {
	    STOCK_Update: '股票日线',
	    SPOT_SNAPSHOT_Update: '全市场快照',
	    INDEX_Update: '指数日线',
	    ETF_Update: 'ETF 日线',
	    ADJUST_FACTOR_Update: '复权因子',
	    FINANCIAL_DATA_Update: '财务数据',
	    INDEX_COMPONENTS_Update: '指数成份',
	    SW_INDEX_Update: '申万指数',
	  };

	  function queueTaskTypeLabel(taskType) {
	    if (!taskType) return '';
	    return QUEUE_TASK_TYPE_LABELS[taskType] || taskType;
	  }

	  function renderQueueAlert(qctrl = {}) {
	    if (!queueAlertEl) return;
	    const alert = qctrl.circuit_break || {};
	    const message = alert.message || qctrl.circuit_break_message || '';
	    if (!alert.active && !message) {
	      queueAlertEl.hidden = true;
	      queueAlertEl.removeAttribute('data-severity');
	      return;
	    }

	    queueAlertEl.hidden = false;
	    queueAlertEl.setAttribute('data-severity', 'error');

	    const taskLabel = queueTaskTypeLabel(alert.task_type);
	    if (queueAlertTitleEl) {
	      // 标题不能写死「数据源异常」：熔断也可能是本机网络故障（DNS 抖动）
	      // 或进程环境异常。2026-11-18 那批 ETF 158xxx 就是 DNS 解析失败被
	      // 误标成数据源问题，标题跟着后端定性走才不会误导排查方向。
	      const reason = String(message || '');
	      let reasonLabel = '数据源异常';
	      if (/网络/.test(reason)) {
	        reasonLabel = '本机网络异常';
	      } else if (/进程|递归/.test(reason)) {
	        reasonLabel = '进程环境异常';
	      }
	      queueAlertTitleEl.textContent = taskLabel
	        ? `队列已熔断停止：${taskLabel}${reasonLabel}`
	        : '队列已熔断停止';
	    }
	    if (queueAlertMessageEl) {
	      queueAlertMessageEl.textContent = message || '连续失败达到阈值，队列已自动停止。';
	    }

	    const facts = [];
	    if (alert.task_type) {
	      facts.push(['任务类型', `${taskLabel}（${alert.task_type}）`]);
	    }
	    if (alert.limit) {
	      facts.push(['熔断阈值', `连续失败 ${alert.limit} 条且零成功`]);
	    }
	    if (typeof alert.failed_count === 'number') {
	      facts.push(['本轮失败', `${alert.failed_count} 条`]);
	    }
	    if (typeof alert.success_count === 'number') {
	      facts.push(['本轮成功', `${alert.success_count} 条`]);
	    }
	    if (typeof alert.pending_count === 'number') {
	      facts.push(['保留待处理', `${alert.pending_count.toLocaleString('zh-CN')} 条`]);
	    }
	    if (alert.occurred_at) {
	      facts.push(['发生时间', String(alert.occurred_at).replace('T', ' ').slice(0, 19)]);
	    }
	    if (queueAlertFactsEl) {
	      queueAlertFactsEl.innerHTML = facts
	        .map(([label, value]) =>
	          `<div class="queue-console-alert-fact"><dt>${escapeHtml(label)}</dt><dd>${escapeHtml(String(value))}</dd></div>`
	        )
	        .join('');
	    }

	    if (queueAlertErrorEl) {
	      const lastError = String(alert.last_error || '').trim();
	      if (lastError) {
	        queueAlertErrorEl.textContent = `最近一次失败原因：${lastError}`;
	        queueAlertErrorEl.hidden = false;
	      } else {
	        queueAlertErrorEl.textContent = '';
	        queueAlertErrorEl.hidden = true;
	      }
	    }
	  }

	  function updateQueueStatusText(qctrl = {}) {
	    if (!queueStatusEl) return;
	    const currentCodes = normalizeCurrentItems(qctrl.current_codes);
	    const updatedCount = Number(qctrl.updated_count) || 0;
	    const totalCodes = Number(qctrl.total_codes) || 0;
	    const processingCount = Number(qctrl.processing_count) || 0;
	    const pendingCount = qctrl.pending_count ?? Math.max(0, totalCodes - updatedCount - currentCodes.length);
	    const retried = Number(qctrl.retry_count) || 0;
	    const retryHint = retried > 0 ? `；已自动重试 ${retried} 次` : '';
	    let state = 'idle';
	    let stateLabel = '空闲';
	    let message = '等待任务启动';

	    if (qctrl.stopping) {
	      state = 'stopping';
	      stateLabel = '结束中';
	      message = '正在结束队列，处理中的任务会先完成收尾';
	    } else if (qctrl.paused) {
	      state = 'paused';
	      stateLabel = '已暂停';
	      message = '队列已暂停，点击“继续”恢复执行';
	    } else if (qctrl.running) {
	      state = 'running';
	      stateLabel = '运行中';
	      message = qctrl.message && !/队列运行中/.test(qctrl.message)
	        ? qctrl.message
	        : '队列正在按顺序执行下载任务';
	    } else if (qctrl.stopped) {
	      state = 'stopped';
	      stateLabel = '已停止';
	      // 熔断停止时用熔断文案，普通的停止才说「剩余 N 个任务」——
	      // 「已停止」不说是谁停的、为什么停，剩下的话只能看告警块。
	      const circuitBreak = qctrl.circuit_break || {};
	      if (circuitBreak.active && circuitBreak.message) {
	        state = 'circuit-break';
	        stateLabel = '已熔断';
	        message = circuitBreak.message;
	      } else {
	        message = pendingCount > 0
	          ? `队列已停止，剩余 ${pendingCount.toLocaleString('zh-CN')} 个任务，点击“启动”继续`
	          : '队列已停止';
	      }
	    } else if (
	      totalCodes > 0
	      && updatedCount >= totalCodes
	      && processingCount === 0
	      && pendingCount === 0
	    ) {
	      state = 'completed';
	      stateLabel = '已完成';
	      message = '本轮任务已全部完成';
	    } else if (totalCodes === 0 && qctrl.message) {
	      message = qctrl.message;
	    }

	    setQueueState(state, stateLabel);
	    queueStatusEl.textContent = `${message}${retryHint}`;
	    renderQueueAlert(qctrl);
	    // 队列进入终态后恢复手动刷新（仅在本次自动刷新由队列启动接管时生效）
	    endQueueRefreshIfDone(qctrl, state);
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
  // 快照型数据集（指数成份、复权因子、财务）的完整目录与待装载目录是同一个，
  // 后端 pending_load_summary 会整组跳过它们，「待装载」这个概念本就不适用。
  // 一律写「无」会被读成「已装载完、状态正常」，实际是压根没统计。
  const SNAPSHOT_PENDING_TABLES = new Set([
    'stock_index', 'fq_factor', 'etf_fq_factor', 'stock_fin',
  ]);

  function renderCardPending(pending) {
    const items = (pending && pending.items) || [];
    document.querySelectorAll('[data-pending]').forEach((el) => {
      const item = items.find((i) => i.table_name === el.dataset.pending);
      if (!item) {
        el.textContent = SNAPSHOT_PENDING_TABLES.has(el.dataset.pending) ? '不适用' : '无';
        el.classList.remove('has-pending');
        return;
      }
	      // 标签由卡片里的 .update-meta-label 提供，这里只写数量
	      const count = Number(item.pending_files) || 0;
	      el.textContent = count > 0 ? `${count} 个文件` : '无';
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

	  function renderLoadProgress(job) {
	    if (!queueLoadProgressEl || !loadProgressUI?.progressState) return;
	    const progress = loadProgressUI.progressState(job);
	    queueLoadProgressEl.hidden = !progress.visible;
	    if (!progress.visible) return;
	    queueLoadProgressEl.dataset.status = progress.status;
	    queueLoadProgressEl.dataset.mode = progress.mode;
	    queueLoadProgressLabelEl.textContent = progress.label;
	    queueLoadProgressValueEl.textContent = `${progress.percent}%`;
	    queueLoadProgressBarEl.style.width = `${progress.percent}%`;
	    queueLoadProgressTrackEl.setAttribute('aria-valuenow', String(progress.percent));
	    queueLoadProgressTrackEl.setAttribute('aria-valuetext', progress.valueText);
	  }

	  function renderLoadDetails(job, pending) {
	    if (!loadProgressUI || !queueLoadMetricsEl || !queueLoadQueuePanelEl || !queueLoadQueueEl) {
	      return;
	    }

	    const metrics = loadProgressUI.metricItems(job);
	    queueLoadMetricsEl.replaceChildren();
	    metrics.forEach((metric) => {
	      const item = document.createElement('div');
	      item.className = 'load-progress-metric';
	      const label = document.createElement('span');
	      label.className = 'load-progress-metric-label';
	      label.textContent = metric.label;
	      const value = document.createElement('strong');
	      value.className = 'load-progress-metric-value';
	      value.textContent = metric.value;
	      item.append(label, value);
	      queueLoadMetricsEl.appendChild(item);
	    });
	    queueLoadMetricsEl.hidden = metrics.length === 0;

	    const queue = loadProgressUI.queueItems(job, pending);
	    queueLoadQueueEl.replaceChildren();
	    queue.forEach((item) => {
	      const row = document.createElement('li');
	      row.className = 'load-queue-item';
	      const position = document.createElement('span');
	      position.className = 'load-queue-position';
	      position.textContent = String(item.position);
	      const name = document.createElement('span');
	      name.className = 'load-queue-name';
	      name.textContent = item.label;
	      if (item.tableName && item.tableName !== item.label) {
	        const table = document.createElement('code');
	        table.textContent = item.tableName;
	        name.appendChild(table);
	      }
	      const files = document.createElement('span');
	      files.className = 'load-queue-files';
	      files.textContent = item.pendingFiles > 0
	        ? `${item.pendingFiles.toLocaleString('zh-CN')} 个文件`
	        : '';
	      row.append(position, name, files);
	      queueLoadQueueEl.appendChild(row);
	    });
	    if (queueLoadQueueCountEl) {
	      queueLoadQueueCountEl.textContent = `${queue.length.toLocaleString('zh-CN')} 个`;
	    }
	    queueLoadQueuePanelEl.hidden = queue.length === 0;
	  }

	  function renderLoadPipeline(job, pending, queueRunning) {
	    if (!queueLoadStatusEl) return;
	    queueLoadStatusEl.classList.remove('ok', 'error', 'busy');
	    lastLoadJob = job || null;
	    // 装载刚完成：数据这一刻才真正进 ClickHouse。
	    // 「数据最新 / 滞后 N 个交易日」只在 loadStatus()（切页签/刷新页面）时取，
	    // 不在轮询链路里；不在这里补一次的话，队列跑完、装载也完成了，卡片却
	    // 还停在旧值，用户会以为没生效。force 同时绕过前端 60s 节流与后端 60s 缓存。
	    const jobStatus = job ? job.status : null;
	    const justLoaded = jobStatus === 'completed' && lastLoadStatus !== 'completed';
	    lastLoadStatus = jobStatus;
	    if (justLoaded) {
	      const now = Date.now();
	      if (now - lastForcedFreshnessAt > 5000) {
	        lastForcedFreshnessAt = now;
	        loadFreshness(true);
	      }
	    }
	    renderLoadProgress(job);
	    renderLoadDetails(job, pending);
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

	    const table = job.label ? `（${job.label}）` : (job.table_name ? `（${job.table_name}）` : '');
	    if (job.status === 'queued') {
	      const position = Number(job.queue_position) || 0;
	      queueLoadStatusEl.textContent = position > 0
	        ? `装载：排队中，前面还有 ${position - 1} 个任务${table}`
	        : `装载：排队中${table}`;
	      queueLoadStatusEl.classList.add('busy');
	      return;
	    }
	    if (job.status === 'running') {
	      const stage = loadProgressUI?.stageLabel(job.stage) || LOAD_STAGE_LABELS[job.stage] || '处理中';
	      const percent = Number(job.percent) || 0;
	      queueLoadStatusEl.textContent = `装载：${stage} ${percent}%${table}${Number(job.queued_count) > 0 ? `，队列中还有 ${job.queued_count} 个` : ''}`;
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
  // 接口失败时只给还停在初始占位 `--` 的卡片标失败，不覆盖已经渲染出的值。
  function markFreshnessFailure(nodes, text) {
    nodes.forEach((el) => {
      if (el.textContent.trim() !== '--') return;
      el.textContent = text;
      el.classList.remove('ok', 'late', 'stale', 'empty', 'error');
      el.classList.add('error');
    });
  }
  async function loadFreshness(force) {
    const nodes = document.querySelectorAll('[data-freshness]');
    if (!nodes.length) return;
	    const now = Date.now();
	    if (!force && now - lastFreshnessAt < 60000) return;
	    lastFreshnessAt = now;
	    try {
	      const res = await fetch(`${API_BASE}/api/stocks/data/freshness${force ? '?force=1' : ''}`);
      const data = await res.json();
      if (!data || !data.success) {
        markFreshnessFailure(nodes, '读取失败');
        return;
      }
	      nodes.forEach((el) => {
	        const item = (data.items || {})[el.dataset.freshness];
	        el.classList.remove('ok', 'late', 'stale', 'empty', 'error');
	        if (!item) {
	          // 后端没有这张表的数据时不能留着 HTML 里的 `--`：用户会以为
	          // 页面压根没加载出来（指数成份卡曾长期停在这个状态）。
	          el.textContent = '暂无统计';
	          el.classList.add('empty');
	          return;
	        }
	        // 卡片里标签已经在 .update-meta-label 上，这里只放值，不再重复「数据最新：」
	        // 复权因子的 date 是除权事件点，不能当刷新时间：后端会带 last_refresh_at。
	        if (!item.latest && !item.last_refresh_at) {
	          el.textContent = '暂无数据';
	          el.classList.add('empty');
	          return;
	        }
        const lag = Number(item.lag_days);
        // 日线类按交易日算（周末/长假不算滞后），低频表仍按日历天算；
        // 两者的单位不同，不能一律写「天」。
        const byTradingDay = item.lag_unit === 'trading_day';
        let lagText = '';
        if (Number.isFinite(lag)) {
          if (lag <= 0) {
            lagText = byTradingDay ? '已最新' : '今天';
          } else {
            lagText = `滞后 ${lag} ${byTradingDay ? '个交易日' : '天'}`;
          }
        }
        let value;
        if (item.last_refresh_at) {
          // 复权因子：显示上次成功装载，滞后的起点也是装载时间。
          const refreshText = Number.isFinite(lag) && lag > 0
            ? `${lag} 天前刷新`
            : '今天刷新';
          value = `${item.last_refresh_at}（${refreshText}）`;
          // 把「最近除权日」留在 tooltip 里，想核对事件日期时不用切页。
          el.title = item.latest_event_date
            ? `最近除权日 ${item.latest_event_date}`
            : '';
        } else {
          // 快照表（指数成份）没有日期口径，带上覆盖的指数数，
          // 否则只显示一个日期看不出是哪份快照、是不是空的。
          const indexCount = Number(item.index_count);
          value = Number.isFinite(indexCount) && indexCount > 0
            ? `${item.latest} · ${indexCount.toLocaleString('zh-CN')} 个指数`
            : item.latest;
          value = `${value}${lagText ? `（${lagText}）` : ''}`;
        }
        el.textContent = value;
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
	          coverageEl.textContent = '暂无数据';
	          coverageEl.classList.add('empty');
	        } else if (coverage.state === 'error' || coverage.state === 'unknown') {
	          coverageEl.textContent = '查询失败';
	          coverageEl.classList.add('error');
	        } else if (coverage.state === 'stale') {
	          // 按 max(上市日, 2020-01-01) 判定：只关心回测区间是否缺历史。
	          // 用固定日期（如 2015-02-01）会把上市晚的新 ETF 也算成缺失，
	          // 报出「1714 只里仅 0 只有历史」这种吓人且错误的结论。
	          const missing = coverage.missing ?? coverage.partial ?? 0;
	          const covered = coverage.covered ?? 0;
	          const total = coverage.total ?? 0;
	          coverageEl.append(`${total} 只中 ${covered} 只历史完整`);
	          if (missing > 0) {
	            coverageEl.append(`，${missing} 只缺 2020 年后的历史 `);
	          } else {
	            coverageEl.append(' ');
	          }
	          const fillBtn = document.createElement('button');
	          fillBtn.className = 'mini-load-link';
	          fillBtn.type = 'button';
	          fillBtn.textContent = '立即回填';
	          fillBtn.title = '每只 ETF 从起点全量拉取历史，入队后到「任务队列更新」启动队列执行';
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
	        } else if (coverage.state === 'partial') {
	          // 上市日还在后台采集，先说明白，别给出半截结论
	          const known = coverage.listing_known ?? 0;
	          coverageEl.textContent = `正在统计上市日（${known}/${coverage.total}）`;
	          coverageEl.classList.add('late');
	        } else {
	          // 覆盖率高不等于没有缺口：93% 也意味着上百只缺回测区间历史，要说清楚。
	          const young = coverage.young ?? 0;
	          const missing = coverage.missing ?? 0;
	          let text = `${coverage.covered}/${coverage.total} 只完整`;
	          if (missing > 0) {
	            text += `，${missing} 只缺 2020 年后历史`;
	            coverageEl.classList.add('late');
	          } else {
	            coverageEl.classList.add('ok');
	          }
	          if (young > 0) {
	            text += `（${young} 只上市日待确认）`;
	          }
	          coverageEl.textContent = text;
	        }
	      }
    } catch (e) {
      // 新鲜度查询失败不影响页面其它部分，但别留一屏 `--` 让人以为没加载出来
      markFreshnessFailure(nodes, '读取失败');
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

      updateQueueVisualState(qctrl);
      updateQueueStatusText(qctrl);
      applyQueueControls(qctrl);
      renderSuspensionStatus(d.suspension);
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

  function renderSuspensionStatus(data) {
    const status = data || {};
    // 两个接口形状不同：更新状态接口给 codes，停牌名单接口给 items。
    const codes = Array.isArray(status.codes)
      ? status.codes
      : (Array.isArray(status.items)
        ? status.items.map(item => item?.code).filter(Boolean)
        : []);
    if (suspensionDateEl) suspensionDateEl.textContent = status.tradeDate || '-';
    if (suspensionCountEl) suspensionCountEl.textContent = String(status.count ?? codes.length);
    if (suspensionCodesEl) {
      suspensionCodesEl.textContent = codes.length
        ? `停牌代码：${codes.join('、')}`
        : '当日停牌名单为空';
    }
    if (suspensionMessageEl) {
      suspensionMessageEl.textContent = codes.length
        ? `下载任务将跳过 ${codes.length} 只停牌股票，不调用行情源`
        : '下载任务将跳过停牌股票';
    }
  }

  async function loadSuspensionStatus() {
    try {
      const tradeDate = suspensionDateEl?.textContent?.trim() || '';
      const query = /^\d{4}-\d{2}-\d{2}$/.test(tradeDate)
        ? `?trade_date=${encodeURIComponent(tradeDate)}` : '';
      const res = await fetch(`${API_BASE}/api/stocks/suspension${query}`);
      const data = await res.json();
      if (data?.success) renderSuspensionStatus(data);
    } catch (err) {
      if (suspensionMessageEl) suspensionMessageEl.textContent = '停牌名单读取失败';
    }
  }

  // 暴露到全局：核心增量一键生成在另一个 IIFE 里，生成成功后要刷新停牌面板。
  // 原先只在本 IIFE 内定义，跨作用域调用直接 ReferenceError，把已经成功的
  // 生成结果报成了「核心增量生成失败」。
  window.loadSuspensionStatus = loadSuspensionStatus;

  if (suspensionSyncBtn) {
    suspensionSyncBtn.addEventListener('click', async () => {
      suspensionSyncBtn.disabled = true;
      if (suspensionMessageEl) suspensionMessageEl.textContent = '正在从新浪同步停牌名单...';
      try {
        const res = await fetch(`${API_BASE}/api/stocks/suspension/sync`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ trade_date: suspensionDateEl?.textContent || '' }),
        });
        const data = await res.json();
        if (!data?.success) throw new Error(data?.error || '同步失败');
        await loadSuspensionStatus();
        if (suspensionMessageEl) {
          suspensionMessageEl.textContent =
            `新浪同步完成：${data.count} 只停牌股票，下载任务将跳过`;
        }
      } catch (err) {
        if (suspensionMessageEl) {
          suspensionMessageEl.textContent = `停牌同步失败：${err.message || err}`;
        }
      } finally {
        suspensionSyncBtn.disabled = false;
      }
    });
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
      if (queueStartBtn) queueStartBtn.disabled = true;
      if (queueToggleBtn) queueToggleBtn.disabled = true;
      if (queueStopBtn) queueStopBtn.disabled = true;
      setQueueButtonState(queueStartBtn, '启动中', 'ri-loader-4-line', true);
      setQueueState('running', '启动中');
      queueStatusEl.textContent = '启动任务队列中...';
      const r = await fetch(`${API_BASE}/api/stocks/update/queue/start`, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      if (!r.ok || !d.started) {
        const msg = d.error || d.detail || `HTTP ${r.status}`;
        const displayMsg = d.message || msg;
        if (d.already_running) {
          queueStatusEl.textContent = displayMsg;
          const activeState = {
            running: true,
            stopping: !!d.stopping,
            paused: !!d.paused,
            total_codes: d.total_codes || 0,
            pending_count: d.pending_count || 0,
            processing_count: d.processing_count || 0,
            message: displayMsg
          };
          setQueueState(d.stopping ? 'stopping' : (d.paused ? 'paused' : 'running'), d.stopping ? '结束中' : (d.paused ? '已暂停' : '运行中'));
          applyQueueControls(activeState);
          // 已经在跑的队列同样需要持续跟踪进度；结束中/已暂停则不必开轮询。
          if (!d.stopping && !d.paused) beginQueueRefresh();
          toast(displayMsg);
          setTimeout(() => pollProgress(), 300);
          return;
        }
        queueStatusEl.textContent = d.no_pending ? displayMsg : `启动失败：${displayMsg}`;
        const inactiveState = {
          running: false,
          stopped: !!d.no_pending,
          paused: false,
          total_codes: d.total_codes || 0,
          pending_count: d.pending_count || 0,
          processing_count: d.processing_count || 0,
          message: displayMsg
        };
        setQueueState(d.no_pending ? 'stopped' : 'error', d.no_pending ? '已停止' : '启动失败');
        applyQueueControls(inactiveState);
        toast(d.no_pending ? displayMsg : `任务队列启动失败：${displayMsg}`);
        return;
      }
      const delayText = (d.request_delay_min != null && d.request_delay_max != null)
        ? (Number(d.request_delay_max) > 0 ? `，每只后休息 ${d.request_delay_min}-${d.request_delay_max} 秒` : '，不额外休息')
        : '';
      const startedState = {
        running: true,
        stopped: false,
        paused: false,
        stopping: false,
        total_codes: d.total_codes || 0,
        updated_count: 0,
        pending_count: d.pending_count ?? d.total_codes ?? 0,
        processing_count: d.processing_count || 0,
        current_codes: [],
        message: `已启动，待处理 ${d.pending_count ?? d.total_codes ?? 0} 个任务，并发 ${d.max_workers || '-'}${delayText}`
      };
      updateQueueVisualState(startedState);
      updateQueueStatusText(startedState);
      applyQueueControls(startedState);
      // 启动成功后切成自动刷新，队列跑完再由 updateQueueStatusText 切回手动。
      beginQueueRefresh();
      setTimeout(() => {
        pollProgress();
      }, 1000);
    } catch(e) {
      setQueueState('error', '启动失败');
      queueStatusEl.textContent = `异常：${e.message || e}`;
      applyQueueControls({ running: false, stopped: true, paused: false });
      toast(`任务队列启动失败：${e.message || e}`);
    }
  });

  queueStopBtn?.addEventListener('click', async () => {
    try {
      queueStopBtn.disabled = true;
      if (queueToggleBtn) queueToggleBtn.disabled = true;
      setQueueButtonState(queueStopBtn, '结束中', 'ri-loader-4-line', true);
      setQueueState('stopping', '结束中');
      queueStatusEl.textContent = '正在结束任务队列...';
      const r = await fetch(`${API_BASE}/api/stocks/update/queue/stop`, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      if (!r.ok) {
        throw new Error(d.error || d.detail || `HTTP ${r.status}`);
      }

      if (d.stopped) {
        queueStatusEl.textContent = d.message || '正在结束任务队列...';
        applyQueueControls({
          running: true,
          paused: false,
          stopping: true,
          pending_count: d.pending_count || 0,
          processing_count: d.processing_count || 0
        });
        toast(d.message || '已请求结束任务队列');
        setTimeout(() => pollProgress(), 300);
      } else {
        queueStatusEl.textContent = d.message || '任务队列当前未运行';
        setQueueState('stopped', '已停止');
        applyQueueControls({ running: false, stopped: true, paused: false });
        toast(d.message || '任务队列当前未运行');
      }
    } catch (e) {
      setQueueState('error', '结束失败');
      queueStatusEl.textContent = `结束失败：${e.message || e}`;
      applyQueueControls({ running: true, paused: queuePaused, pending_count: 1, processing_count: 1 });
      toast(`结束任务队列失败：${e.message || e}`);
    }
  });

  queueToggleBtn?.addEventListener('click', async () => {
    const previousPaused = queuePaused;
    const targetPaused = !previousPaused;
    try {
      queueToggleBtn.disabled = true;
      queuePaused = targetPaused;
      updateQueueToggleButton();
      setQueueState(targetPaused ? 'paused' : 'running', targetPaused ? '暂停中' : '继续中');
      queueStatusEl.textContent = targetPaused ? '正在暂停任务队列...' : '正在继续任务队列...';
      const url = targetPaused ? `${API_BASE}/api/stocks/update/queue/pause` : `${API_BASE}/api/stocks/update/queue/resume`;
      const r = await fetch(url, { method: 'POST' });
      let d = {};
      try { d = await r.json(); } catch {}
      if (!r.ok) throw new Error(d.error || d.detail || `HTTP ${r.status}`);
      queuePaused = !!d.paused;
      updateQueueToggleButton();
      if (!d.running) {
        setQueueState('stopped', '已停止');
        queueStatusEl.textContent = '任务队列当前未运行';
        applyQueueControls({ running: false, stopped: true, paused: false });
      } else {
        setQueueState(queuePaused ? 'paused' : 'running', queuePaused ? '已暂停' : '运行中');
        queueStatusEl.textContent = queuePaused ? '队列已暂停，点击“继续”恢复执行' : '队列已继续执行';
        // 「继续」让队列重新跑起来，恢复自动跟踪；暂停时不动用户当前的刷新模式。
        if (d.running && !queuePaused) beginQueueRefresh();
        if (queueToggleBtn) queueToggleBtn.disabled = false;
      }
      toast(queuePaused ? '已暂停任务队列' : '已继续任务队列');
    } catch(e) {
      queuePaused = previousPaused;
      updateQueueToggleButton();
      setQueueState(queuePaused ? 'paused' : 'running', queuePaused ? '已暂停' : '运行中');
      queueStatusEl.textContent = `操作失败：${e.message || e}`;
      if (queueToggleBtn) queueToggleBtn.disabled = false;
      toast(`任务队列操作失败：${e.message || e}`);
    }
  });

  // 今日增量闭环：把「生成 → 下载 → CSV → ClickHouse」四个阶段放在同一张卡片里。
  // 这块接口失败不能影响原有更新状态；总览与代码明细各自维护请求序号，避免慢响应覆盖新数据。
  const incrementalClosureEl = document.getElementById('incrementalClosure');
  const incrementalClosureDateEl = document.getElementById('incrementalClosureDate');
  const incrementalClosureStatusEl = document.getElementById('incrementalClosureStatus');
  const incrementalClosureRefreshBtn = document.getElementById('incrementalClosureRefresh');
  const incrementalClosureUpdatedEl = document.getElementById('incrementalClosureUpdated');
  const incrementalClosureErrorEl = document.getElementById('incrementalClosureError');
  const incrementalClosureErrorTextEl = document.getElementById('incrementalClosureErrorText');
  const incrementalClosureRetryBtn = document.getElementById('incrementalClosureRetry');
  const incrementalClosureTableWrapEl = document.getElementById('incrementalClosureTableWrap');
  const incrementalClosureDatasetsEl = document.getElementById('incrementalClosureDatasets');
  const incrementalClosureEmptyEl = document.getElementById('incrementalClosureEmpty');
  const incrementalMetricEls = {
    generated: document.getElementById('incrementalMetricGenerated'),
    downloaded: document.getElementById('incrementalMetricDownloaded'),
    pending: document.getElementById('incrementalMetricPending'),
    loaded: document.getElementById('incrementalMetricLoaded'),
  };
  const incrementalStageEls = {
    generated: document.getElementById('incrementalStageGenerated'),
    downloaded: document.getElementById('incrementalStageDownloaded'),
    csv: document.getElementById('incrementalStageCsv'),
    loaded: document.getElementById('incrementalStageLoaded'),
  };
  const INCREMENTAL_CLOSURE_POLL_MS = 10000;
  const INCREMENTAL_DETAIL_PAGE_SIZE = 100;
  let incrementalClosureSnapshot = null;
  let incrementalClosureRequestSeq = 0;
  let incrementalClosureLoading = false;
  let incrementalClosureLoadedOnce = false;
  let incrementalClosureLastAttemptAt = 0;
  const incrementalClosureExpanded = new Set();
  const incrementalClosureDetails = new Map();
  const incrementalClosureDetailErrors = new Map();
  const incrementalClosureDetailLoading = new Map();
  const incrementalClosureDetailSeq = new Map();

  function incrementalCount(value) {
    const number = Number(value);
    return Number.isFinite(number) ? Math.max(0, number).toLocaleString('zh-CN') : '0';
  }

  function incrementalDateLabel(value) {
    if (!value) return '今天';
    const text = String(value);
    const parts = text.split('-');
    const date = new Date(`${text}T00:00:00`);
    if (parts.length !== 3 || Number.isNaN(date.getTime())) return text;
    const weekdays = ['周日', '周一', '周二', '周三', '周四', '周五', '周六'];
    return `${Number(parts[1])}月${Number(parts[2])}日 · ${weekdays[date.getDay()]}`;
  }

  function setIncrementalOverallStatus(label, tone) {
    if (!incrementalClosureStatusEl) return;
    incrementalClosureStatusEl.textContent = label;
    incrementalClosureStatusEl.className = `incremental-overall-status ${tone || 'neutral'}`;
  }

  function setIncrementalMetric(key, value, note, tone) {
    const el = incrementalMetricEls[key];
    if (!el) return;
    const strong = el.querySelector('strong');
    const small = el.querySelector('small');
    if (strong) strong.textContent = incrementalCount(value);
    if (small) small.textContent = note;
    el.classList.remove('is-active', 'is-success', 'is-warning', 'is-danger');
    if (tone) el.classList.add(`is-${tone}`);
  }

  function setIncrementalStage(key, state, note) {
    const el = incrementalStageEls[key];
    if (!el) return;
    const small = el.querySelector('small');
    el.classList.remove('is-idle', 'is-complete', 'is-active', 'is-warning', 'is-error');
    el.classList.add(`is-${state || 'idle'}`);
    if (small) small.textContent = note;
  }

  function incrementalStatusTone(value) {
    const text = String(value || '');
    // 退市股的任务是「已取消」而不是失败：股票不再交易，本来就抓不到，
    // 不该用危险色让人以为数据源又出问题了。
    if (/已退市|已取消/.test(text)) return 'muted';
    if (/失败|未产出|错误/.test(text)) return 'error';
    if (/已入库|下载成功|已产出|完成/.test(text)) return 'success';
    if (/下载中|装载中|生成中|处理中/.test(text)) return 'running';
    if (/待|排队|未开始/.test(text)) return 'warning';
    return 'neutral';
  }

  function createIncrementalStatusPill(text, tone, className = 'incremental-status-pill') {
    const pill = document.createElement('span');
    pill.className = `${className} tone-${tone || 'neutral'}`;
    pill.textContent = text || '—';
    return pill;
  }

  // 状态胶囊也是可分享的深链。下载、装载和失败分别落到实际操作区；
  // 其余状态落到该数据集对应的更新卡片，避免所有状态都只能回到表格顶部。
  const INCREMENTAL_DATASET_TARGETS = Object.freeze({
    stock_daily: { tab: 'update', targetId: 'updateStockDailyCard', hint: '跳到股票日线更新' },
    index_daily: { tab: 'update', targetId: 'updateIndexDailyCard', hint: '跳到指数日线更新' },
    etf_daily: { tab: 'update', targetId: 'updateEtfCard', hint: '跳到 ETF 日线更新' },
    fq_factor: { tab: 'update', targetId: 'updateFactorCard', hint: '跳到复权因子更新' },
    etf_fq_factor: { tab: 'update', targetId: 'updateFactorCard', hint: '跳到 ETF 复权因子更新' },
    stock_fin: { tab: 'update', targetId: 'updateFinancialDataCard', hint: '跳到金融数据更新' },
    stock_index: { tab: 'update', targetId: 'updateIndexComponentsCard', hint: '跳到指数成份更新' },
    sw_index: { tab: 'update', targetId: 'updateSwIndexCard', hint: '跳到申万指数更新' },
  });
  let incrementalDeepLinkHighlightTimer = null;

  function datasetNavigation(datasetId, status) {
    const text = String(status || '');
    if (text.includes('下载失败')) {
      return {
        kind: 'task-failed',
        tab: 'task-monitor',
        targetId: 'recentTasksTable',
        filter: 'failed',
        hash: '#task-monitor/failed',
        title: '跳到失败任务',
      };
    }
    // 「待入库」不跳走：它是「下载完成」与「已入库」之间的记账差，答案就在本表的代码明细里
    // （哪几条任务没进库、卡在哪个状态）。跳到装载区没有可执行动作，跳到更新卡片更是死路。
    if (text.includes('待入库')) {
      return {
        kind: 'expand',
        datasetId,
        title: '展开查看未入库的代码明细',
      };
    }
    if (/装载失败|待装载|装载排队|装载中/.test(text)) {
      return {
        kind: 'load',
        tab: 'update',
        targetId: 'queueLoadStatus',
        hash: '#update/load',
        title: '跳到数据装载区',
      };
    }
    if (/下载中|待下载/.test(text)) {
      return {
        kind: 'queue',
        tab: 'update',
        targetId: 'queueUpdateConsole',
        hash: '#update/queue',
        title: '跳到任务队列下载区',
      };
    }

    const config = INCREMENTAL_DATASET_TARGETS[datasetId] || {
      tab: 'update',
      targetId: 'incrementalClosure',
      hint: '跳到今日增量闭环',
    };
    return {
      kind: 'dataset',
      datasetId,
      hash: `#update/dataset/${encodeURIComponent(datasetId)}`,
      title: config.hint,
      ...config,
    };
  }

  function highlightIncrementalDeepLinkTarget(target) {
    if (!(target instanceof HTMLElement)) return;
    if (incrementalDeepLinkHighlightTimer) clearTimeout(incrementalDeepLinkHighlightTimer);
    document.querySelectorAll('.incremental-deep-link-target').forEach(el => {
      el.classList.remove('incremental-deep-link-target');
    });
    target.classList.add('incremental-deep-link-target');
    incrementalDeepLinkHighlightTimer = setTimeout(() => {
      target.classList.remove('incremental-deep-link-target');
      incrementalDeepLinkHighlightTimer = null;
    }, 1800);
  }

  function applyIncrementalNavigation(navigation) {
    if (!navigation) return;
    const tab = document.querySelector(`.sidebar .tab[data-target="${navigation.tab}"]`);
    if (!tab) return;
    if (!tab.classList.contains('active')) tab.click();

    if (navigation.subTab) {
      const subTab = document.querySelector(`#${navigation.tab} .tab-btn[data-tab="${navigation.subTab}"]`);
      if (subTab && !subTab.classList.contains('active')) subTab.click();
    }

    if (navigation.filter === 'failed') {
      const failedFilter = document.querySelector('#taskMonitorStats .stat-filter[data-filter="failed"]');
      if (failedFilter && !failedFilter.classList.contains('active')) failedFilter.click();
    }

    const target = document.getElementById(navigation.targetId) || document.getElementById(navigation.tab);
    if (!target) return;
    const highlightTarget = target.closest('.card') || target;
    const reduceMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
    requestAnimationFrame(() => requestAnimationFrame(() => {
      target.scrollIntoView({ behavior: reduceMotion ? 'auto' : 'smooth', block: 'center' });
      if (highlightTarget instanceof HTMLElement) {
        if (!highlightTarget.hasAttribute('tabindex')) highlightTarget.setAttribute('tabindex', '-1');
        highlightTarget.focus({ preventScroll: true });
      }
      highlightIncrementalDeepLinkTarget(highlightTarget);
    }));
  }

  function navigateIncrementalStatus(datasetId, status, options = {}) {
    const navigation = datasetNavigation(datasetId, status);
    if (options.syncHash !== false && window.location.hash !== navigation.hash) {
      const method = options.replaceHistory ? 'replaceState' : 'pushState';
      window.history[method](null, '', navigation.hash);
    }
    applyIncrementalNavigation(navigation);
    return navigation;
  }

  function createIncrementalStatusLink(dataset) {
    const datasetId = dataset.dataset_id;
    const status = dataset.status || '—';
    const navigation = datasetNavigation(datasetId, status);
    // kind=expand 的状态（待入库）渲染成按钮：直接展开本行代码明细，不换页
    const isExpand = navigation.kind === 'expand';
    const link = document.createElement(isExpand ? 'button' : 'a');
    link.className = isExpand
      ? 'incremental-status-link is-expand'
      : 'incremental-status-link';
    link.dataset.datasetId = datasetId;
    link.dataset.status = status;
    link.setAttribute('aria-label', `${dataset.label || datasetId}：${status}，${navigation.title}`);
    if (isExpand) {
      // 复用表格已有的展开逻辑（data-action 委托），按钮本身就是那个切换器
      link.type = 'button';
      link.dataset.action = 'incremental-toggle-dataset';
      link.dataset.datasetLabel = dataset.label || datasetId;
      link.setAttribute(
        'aria-expanded',
        incrementalClosureExpanded.has(datasetId) ? 'true' : 'false',
      );
      link.title = incrementalClosureExpanded.has(datasetId)
        ? '收起代码明细'
        : navigation.title;
    } else {
      link.href = navigation.hash;
      link.title = navigation.title;
    }
    link.appendChild(createIncrementalStatusPill(
      status,
      dataset.status_tone || incrementalStatusTone(status),
    ));
    const arrow = document.createElement('i');
    arrow.className = isExpand ? 'ri-arrow-down-s-line' : 'ri-arrow-right-up-line';
    arrow.setAttribute('aria-hidden', 'true');
    link.appendChild(arrow);
    return link;
  }

  function incrementalNavigationFromHash(hash) {
    const value = String(hash || '').replace(/^#/, '');
    if (value === 'update/queue') {
      return { kind: 'queue', tab: 'update', targetId: 'queueUpdateConsole' };
    }
    if (value === 'update/load') {
      return { kind: 'load', tab: 'update', targetId: 'queueLoadStatus' };
    }
    if (value === 'task-monitor/failed') {
      return {
        kind: 'task-failed',
        tab: 'task-monitor',
        targetId: 'recentTasksTable',
        filter: 'failed',
      };
    }
    const datasetMatch = value.match(/^update\/dataset\/([^/]+)$/);
    if (datasetMatch) {
      try {
        return datasetNavigation(decodeURIComponent(datasetMatch[1]), '');
      } catch {
        return null;
      }
    }
    return null;
  }

  function handleIncrementalHashNavigation() {
    const navigation = incrementalNavigationFromHash(window.location.hash);
    if (navigation) applyIncrementalNavigation(navigation);
  }

  function showIncrementalClosureError(message) {
    if (!incrementalClosureErrorEl || !incrementalClosureErrorTextEl) return;
    incrementalClosureErrorEl.hidden = false;
    incrementalClosureErrorTextEl.textContent = message || '读取失败';
  }

  function clearIncrementalClosureError() {
    if (incrementalClosureErrorEl) incrementalClosureErrorEl.hidden = true;
  }

  function setIncrementalClosureBusy(isBusy, quiet) {
    if (incrementalClosureEl) incrementalClosureEl.setAttribute('aria-busy', isBusy ? 'true' : 'false');
    if (incrementalClosureRefreshBtn) {
      incrementalClosureRefreshBtn.disabled = isBusy;
      incrementalClosureRefreshBtn.classList.toggle('is-loading', isBusy && !quiet);
      const label = incrementalClosureRefreshBtn.querySelector('span');
      if (label && !quiet) label.textContent = isBusy ? '刷新中' : '刷新';
    }
    if (incrementalClosureRetryBtn) incrementalClosureRetryBtn.disabled = isBusy;
  }

  function appendIncrementalCell(row, value, note, noteTone) {
    const cell = document.createElement('td');
    const valueEl = document.createElement('span');
    valueEl.className = 'incremental-number';
    if (noteTone === 'pending') valueEl.classList.add('is-pending');
    if (noteTone === 'success') valueEl.classList.add('is-success');
    valueEl.textContent = value;
    cell.appendChild(valueEl);
    if (note) {
      const noteEl = document.createElement('span');
      noteEl.className = `incremental-cell-note${noteTone === 'error' ? ' is-error' : ''}`;
      noteEl.textContent = note;
      cell.appendChild(noteEl);
    }
    row.appendChild(cell);
    return cell;
  }

  function findIncrementalDataset(datasetId) {
    return (incrementalClosureSnapshot?.datasets || []).find(item => item.dataset_id === datasetId) || null;
  }

  function buildIncrementalDetailRow(datasetId, label) {
    const dataset = findIncrementalDataset(datasetId);
    if (!dataset || !incrementalClosureExpanded.has(datasetId)) return null;

    const row = document.createElement('tr');
    row.className = 'incremental-detail-row';
    row.dataset.detailFor = datasetId;
    const outerCell = document.createElement('td');
    outerCell.colSpan = 7;
    const panel = document.createElement('div');
    panel.className = 'incremental-code-panel';

    const head = document.createElement('div');
    head.className = 'incremental-code-panel-head';
    const title = document.createElement('strong');
    title.textContent = `${label || dataset.label || datasetId} · 代码明细`;
    const meta = document.createElement('span');
    const detail = incrementalClosureDetails.get(datasetId);
    const total = Number(detail?.pagination?.total) || 0;
    const shown = detail?.items?.length || 0;
    meta.textContent = detail ? `显示 ${incrementalCount(shown)} / ${incrementalCount(total)} 条任务` : '正在读取';
    head.append(title, meta);
    panel.appendChild(head);

    const tableWrap = document.createElement('div');
    tableWrap.className = 'incremental-code-table-wrap';
    const table = document.createElement('table');
    table.className = 'incremental-code-table';
    const thead = document.createElement('thead');
    const headRow = document.createElement('tr');
    ['代码', '日期范围', '下载', 'CSV', '装载', '错误'].forEach(text => {
      const th = document.createElement('th');
      th.scope = 'col';
      th.textContent = text;
      headRow.appendChild(th);
    });
    thead.appendChild(headRow);
    table.appendChild(thead);
    const tbody = document.createElement('tbody');
    const detailError = incrementalClosureDetailErrors.get(datasetId);
    const isLoading = incrementalClosureDetailLoading.has(datasetId);

    if (!detail && isLoading) {
      const loadingRow = document.createElement('tr');
      const loadingCell = document.createElement('td');
      loadingCell.colSpan = 6;
      loadingCell.className = 'incremental-code-message';
      loadingCell.textContent = '正在读取代码明细…';
      loadingRow.appendChild(loadingCell);
      tbody.appendChild(loadingRow);
    } else if (!detail && detailError) {
      const errorRow = document.createElement('tr');
      const errorCell = document.createElement('td');
      errorCell.colSpan = 6;
      errorCell.className = 'incremental-code-message is-error';
      errorCell.textContent = `代码明细读取失败：${detailError}`;
      errorRow.appendChild(errorCell);
      tbody.appendChild(errorRow);
    } else if (!detail?.items?.length) {
      const emptyRow = document.createElement('tr');
      const emptyCell = document.createElement('td');
      emptyCell.colSpan = 6;
      emptyCell.className = 'incremental-code-message';
      emptyCell.textContent = '该数据集今天没有代码明细';
      emptyRow.appendChild(emptyCell);
      tbody.appendChild(emptyRow);
    } else {
      detail.items.forEach(item => {
        const itemRow = document.createElement('tr');
        const codeCell = document.createElement('td');
        const code = document.createElement('span');
        code.className = 'incremental-code';
        code.textContent = item.code || '—';
        codeCell.appendChild(code);
        itemRow.appendChild(codeCell);

        const dateCell = document.createElement('td');
        dateCell.textContent = item.date_range || '—';
        itemRow.appendChild(dateCell);

        [item.download_status, item.csv_status, item.load_status].forEach(status => {
          const statusCell = document.createElement('td');
          statusCell.appendChild(createIncrementalStatusPill(
            status || '—',
            incrementalStatusTone(status),
            'incremental-code-status',
          ));
          itemRow.appendChild(statusCell);
        });

        const errorCell = document.createElement('td');
        const error = item.error || '';
        errorCell.className = error ? 'incremental-code-error' : '';
        errorCell.textContent = error || '—';
        errorCell.title = error;
        itemRow.appendChild(errorCell);
        tbody.appendChild(itemRow);
      });
    }

    if (detailError && detail?.items?.length) {
      const errorRow = document.createElement('tr');
      const errorCell = document.createElement('td');
      errorCell.colSpan = 6;
      errorCell.className = 'incremental-code-message is-error';
      errorCell.textContent = `刷新失败，正在显示上次结果：${detailError}`;
      errorRow.appendChild(errorCell);
      tbody.appendChild(errorRow);
    }

    table.appendChild(tbody);
    tableWrap.appendChild(table);
    panel.appendChild(tableWrap);

    if (detail?.pagination?.has_more) {
      const more = document.createElement('div');
      more.className = 'incremental-code-more';
      const moreBtn = document.createElement('button');
      moreBtn.type = 'button';
      moreBtn.className = 'btn outline';
      moreBtn.dataset.action = 'incremental-load-more';
      moreBtn.dataset.datasetId = datasetId;
      moreBtn.disabled = isLoading;
      moreBtn.textContent = isLoading ? '加载中…' : '加载更多';
      more.appendChild(moreBtn);
      panel.appendChild(more);
    }

    outerCell.appendChild(panel);
    row.appendChild(outerCell);
    return row;
  }

  function replaceIncrementalDetailRow(datasetId, label) {
    if (!incrementalClosureDatasetsEl || !incrementalClosureExpanded.has(datasetId)) return;
    const oldRow = Array.from(
      incrementalClosureDatasetsEl.querySelectorAll('.incremental-detail-row')
    ).find(row => row.dataset.detailFor === datasetId);
    const nextRow = buildIncrementalDetailRow(datasetId, label);
    if (oldRow && nextRow) oldRow.replaceWith(nextRow);
    else if (oldRow) oldRow.remove();
  }

  async function loadIncrementalDatasetDetails(datasetId, label, options = {}) {
    const { page = 1, append = false, force = false } = options;
    if (!datasetId || incrementalClosureDetailLoading.has(datasetId)) return;
    const cached = incrementalClosureDetails.get(datasetId);
    if (!force && !append && cached) {
      replaceIncrementalDetailRow(datasetId, label);
      return;
    }
    if (append && !cached?.pagination?.has_more) return;

    const requestSeq = (incrementalClosureDetailSeq.get(datasetId) || 0) + 1;
    incrementalClosureDetailSeq.set(datasetId, requestSeq);
    incrementalClosureDetailLoading.set(datasetId, requestSeq);
    incrementalClosureDetailErrors.delete(datasetId);
    replaceIncrementalDetailRow(datasetId, label);

    try {
      const query = new URLSearchParams({
        dataset_id: datasetId,
        items_only: '1',
        page: String(page),
        page_size: String(INCREMENTAL_DETAIL_PAGE_SIZE),
      });
      const res = await fetch(`${API_BASE}/api/stocks/update/incremental/status?${query}`);
      let data = {};
      try { data = await res.json(); } catch {}
      if (!res.ok) throw new Error(data.error || data.detail || `HTTP ${res.status}`);
      if (incrementalClosureDetailSeq.get(datasetId) !== requestSeq) return;

      const previousItems = append ? (incrementalClosureDetails.get(datasetId)?.items || []) : [];
      incrementalClosureDetails.set(datasetId, {
        items: previousItems.concat(Array.isArray(data.items) ? data.items : []),
        pagination: data.pagination || null,
      });
    } catch (error) {
      if (incrementalClosureDetailSeq.get(datasetId) === requestSeq) {
        incrementalClosureDetailErrors.set(datasetId, error.message || String(error));
      }
    } finally {
      if (incrementalClosureDetailLoading.get(datasetId) === requestSeq) {
        incrementalClosureDetailLoading.delete(datasetId);
      }
      replaceIncrementalDetailRow(datasetId, label);
    }
  }

  function renderIncrementalClosure(data) {
    const summary = data.summary || {};
    const datasets = Array.isArray(data.datasets) ? data.datasets : [];
    const firstLoad = !incrementalClosureLoadedOnce;
    const generated = Number(summary.generated) || 0;
    const downloadCompleted = Number(summary.download_completed) || 0;
    const downloadFailed = Number(summary.download_failed) || 0;
    const csvProduced = Number(summary.csv_produced) || 0;
    const noDataCount = Number(summary.no_data) || 0;
    const pendingLoadFiles = Number(summary.pending_load_files) || 0;
    const loadedRows = Number(summary.loaded_rows) || 0;
    const loadedCodes = Number(summary.loaded_codes) || 0;

    incrementalClosureSnapshot = data;
    incrementalClosureLoadedOnce = true;
    clearIncrementalClosureError();
    if (incrementalClosureDateEl) {
      incrementalClosureDateEl.textContent = incrementalDateLabel(data.date);
      incrementalClosureDateEl.title = data.date || '';
    }

    const tones = datasets.map(item => item.status_tone);
    let overallLabel = '暂无任务';
    let overallTone = 'neutral';
    if (tones.includes('error') || downloadFailed > 0) {
      overallLabel = '有异常';
      overallTone = 'error';
    } else if (tones.includes('running')) {
      overallLabel = '处理中';
      overallTone = 'running';
    } else if (pendingLoadFiles > 0) {
      overallLabel = '待装载';
      overallTone = 'warning';
    } else if (downloadCompleted > loadedCodes) {
      overallLabel = '待入库';
      overallTone = 'warning';
    } else if (tones.includes('warning')) {
      overallLabel = '待处理';
      overallTone = 'warning';
    } else if (generated > 0 || downloadCompleted > 0 || loadedCodes > 0) {
      overallLabel = '已闭环';
      overallTone = 'success';
    }
    setIncrementalOverallStatus(overallLabel, overallTone);

    setIncrementalMetric(
      'generated', generated,
      generated > 0 ? `${datasets.length} 个数据集有任务` : '今天暂无新任务',
      generated > 0 ? 'active' : '',
    );
    // 「无数据」是抓取成功但本地已是最新的任务，没有 CSV 也不会有入库动作；
    // 在副标题里点出来，避免用户对着「下载完成」和「已入库」的差额猜。
    const downloadedNote = [
      downloadFailed > 0 ? `${incrementalCount(downloadFailed)} 个失败` : '',
      noDataCount > 0 ? `${incrementalCount(noDataCount)} 个无数据` : '',
    ].filter(Boolean).join(' · ') || '按实际完成时间';
    setIncrementalMetric(
      'downloaded', downloadCompleted,
      downloadedNote,
      downloadFailed > 0 ? 'danger' : (downloadCompleted > 0 ? 'success' : ''),
    );
    setIncrementalMetric(
      'pending', pendingLoadFiles,
      pendingLoadFiles > 0 ? '当前待处理文件' : '当前没有待装载文件',
      pendingLoadFiles > 0 ? 'warning' : '',
    );
    setIncrementalMetric(
      'loaded', loadedCodes,
      `${incrementalCount(loadedRows)} 行已写入 ClickHouse`,
      loadedCodes > 0 ? 'success' : '',
    );

    const hasDownloadActivity = tones.includes('running') || tones.includes('warning');
    setIncrementalStage(
      'generated', generated > 0 ? 'complete' : 'idle',
      generated > 0 ? `${incrementalCount(generated)} 个任务` : '今日无新任务',
    );
    setIncrementalStage(
      'downloaded',
      downloadCompleted > 0 ? 'complete' : (downloadFailed > 0 ? 'error' : (hasDownloadActivity ? 'active' : 'idle')),
      downloadFailed > 0
        ? `${incrementalCount(downloadCompleted)} 完成 · ${incrementalCount(downloadFailed)} 失败`
        : `${incrementalCount(downloadCompleted)} 个完成`,
    );
    setIncrementalStage(
      'csv', csvProduced > 0 ? 'complete' : (downloadCompleted > 0 ? 'active' : 'idle'),
      `${incrementalCount(csvProduced)} 个 CSV`,
    );
    setIncrementalStage(
      'loaded',
      pendingLoadFiles > 0 ? 'warning' : (loadedCodes > 0 ? 'complete' : (downloadCompleted > 0 ? 'active' : 'idle')),
      `${incrementalCount(loadedCodes)} 只 · ${incrementalCount(loadedRows)} 行`,
    );

    const visibleIds = new Set(datasets.map(item => item.dataset_id));
    Array.from(incrementalClosureExpanded).forEach(datasetId => {
      if (!visibleIds.has(datasetId)) incrementalClosureExpanded.delete(datasetId);
    });
    if (firstLoad) {
      const defaultDataset = datasets.find(item => item.dataset_id === 'stock_daily');
      if (defaultDataset) incrementalClosureExpanded.add('stock_daily');
    }

    if (incrementalClosureDatasetsEl) {
      incrementalClosureDatasetsEl.replaceChildren();
      const detailLoads = [];
      datasets.forEach(dataset => {
        const datasetId = dataset.dataset_id;
        const label = dataset.label || datasetId;
        const row = document.createElement('tr');
        row.dataset.datasetId = datasetId;

        const nameCell = document.createElement('td');
        const toggle = document.createElement('button');
        toggle.type = 'button';
        toggle.className = 'incremental-dataset-toggle';
        toggle.dataset.action = 'incremental-toggle-dataset';
        toggle.dataset.datasetId = datasetId;
        toggle.dataset.datasetLabel = label;
        toggle.setAttribute('aria-expanded', incrementalClosureExpanded.has(datasetId) ? 'true' : 'false');
        toggle.setAttribute('aria-controls', `incrementalDetail-${datasetId}`);
        toggle.title = incrementalClosureExpanded.has(datasetId) ? '收起代码明细' : '展开代码明细';
        const nameCopy = document.createElement('span');
        const name = document.createElement('strong');
        name.textContent = label;
        const id = document.createElement('small');
        id.textContent = datasetId;
        nameCopy.append(name, id);
        const chevron = document.createElement('i');
        chevron.className = 'ri-arrow-down-s-line';
        chevron.setAttribute('aria-hidden', 'true');
        toggle.append(nameCopy, chevron);
        nameCell.appendChild(toggle);
        row.appendChild(nameCell);

        appendIncrementalCell(row, incrementalCount(dataset.generated), '', '');
        appendIncrementalCell(
          row,
          incrementalCount(dataset.download_completed),
          Number(dataset.download_failed) > 0 ? `${incrementalCount(dataset.download_failed)} 失败` : '',
          Number(dataset.download_failed) > 0 ? 'error' : 'success',
        );
        appendIncrementalCell(
          row,
          incrementalCount(dataset.pending_load_files),
          Number(dataset.pending_load_files) > 0 ? '文件' : '',
          Number(dataset.pending_load_files) > 0 ? 'pending' : '',
        );
        appendIncrementalCell(
          row,
          incrementalCount(dataset.loaded_codes),
          Number(dataset.loaded_rows) > 0 ? `${incrementalCount(dataset.loaded_rows)} 行` : '',
          Number(dataset.loaded_codes) > 0 ? 'success' : '',
        );
        const latestCell = document.createElement('td');
        latestCell.textContent = dataset.table_latest_date || '—';
        row.appendChild(latestCell);
        const statusCell = document.createElement('td');
        statusCell.className = 'incremental-status-cell';
        statusCell.appendChild(createIncrementalStatusLink(dataset));
        row.appendChild(statusCell);
        incrementalClosureDatasetsEl.appendChild(row);

        if (incrementalClosureExpanded.has(datasetId)) {
          const detailRow = buildIncrementalDetailRow(datasetId, label);
          if (detailRow) {
            detailRow.id = `incrementalDetail-${datasetId}`;
            incrementalClosureDatasetsEl.appendChild(detailRow);
          }
          if (!incrementalClosureDetails.has(datasetId) && !incrementalClosureDetailLoading.has(datasetId)) {
            detailLoads.push({ datasetId, label });
          }
        }
      });
      detailLoads.forEach(({ datasetId, label }) => {
        loadIncrementalDatasetDetails(datasetId, label);
      });
    }

    const isEmpty = datasets.length === 0 && generated === 0;
    if (incrementalClosureTableWrapEl) incrementalClosureTableWrapEl.hidden = isEmpty;
    if (incrementalClosureEmptyEl) incrementalClosureEmptyEl.hidden = !isEmpty;
    if (incrementalClosureUpdatedEl) {
      const updatedAt = new Date();
      incrementalClosureUpdatedEl.textContent = `更新于 ${updatedAt.toLocaleTimeString('zh-CN', {
        hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
      })}`;
    }
  }

  async function loadIncrementalClosure(options = {}) {
    if (!incrementalClosureEl) return;
    const { quiet = false, throttle = false, forceDetails = false } = options;
    const now = Date.now();
    if (throttle && now - incrementalClosureLastAttemptAt < INCREMENTAL_CLOSURE_POLL_MS) return;
    if (incrementalClosureLoading) return;

    incrementalClosureLoading = true;
    incrementalClosureLastAttemptAt = now;
    const requestSeq = ++incrementalClosureRequestSeq;
    setIncrementalClosureBusy(true, quiet);
    if (!quiet && !incrementalClosureSnapshot) setIncrementalOverallStatus('读取中', 'neutral');

    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/incremental/status?page=1&page_size=20`);
      let data = {};
      try { data = await res.json(); } catch {}
      if (!res.ok) throw new Error(data.error || data.detail || `HTTP ${res.status}`);
      if (requestSeq !== incrementalClosureRequestSeq) return;
      renderIncrementalClosure(data);

      Array.from(incrementalClosureExpanded).forEach(datasetId => {
        const dataset = findIncrementalDataset(datasetId);
        if (dataset) loadIncrementalDatasetDetails(datasetId, dataset.label, { force: forceDetails });
      });
    } catch (error) {
      if (requestSeq !== incrementalClosureRequestSeq) return;
      const message = error.message || String(error);
      showIncrementalClosureError(`今日增量闭环读取失败：${message}`);
      if (!incrementalClosureSnapshot) {
        setIncrementalOverallStatus('读取失败', 'error');
        if (incrementalClosureTableWrapEl) incrementalClosureTableWrapEl.hidden = true;
        if (incrementalClosureEmptyEl) incrementalClosureEmptyEl.hidden = true;
        if (incrementalClosureUpdatedEl) incrementalClosureUpdatedEl.textContent = '刷新失败';
        Object.entries(incrementalMetricEls).forEach(([key, el]) => {
          const small = el?.querySelector('small');
          if (small) small.textContent = key === 'pending' ? '当前待处理' : '读取失败';
        });
        Object.values(incrementalStageEls).forEach(el => {
          const small = el?.querySelector('small');
          if (small) small.textContent = '读取失败';
        });
      }
    } finally {
      if (requestSeq === incrementalClosureRequestSeq) {
        incrementalClosureLoading = false;
        setIncrementalClosureBusy(false, quiet);
      }
    }
  }

  incrementalClosureRefreshBtn?.addEventListener('click', () => {
    loadIncrementalClosure({ forceDetails: true });
  });
  incrementalClosureRetryBtn?.addEventListener('click', () => {
    loadIncrementalClosure({ forceDetails: true });
  });
  incrementalClosureDatasetsEl?.addEventListener('click', event => {
    const statusLink = event.target.closest('.incremental-status-link');
    // is-expand 的状态胶囊是「就地展开」按钮，交给下面的 data-action 分支处理，不走跳转
    if (statusLink && !statusLink.classList.contains('is-expand')
        && incrementalClosureDatasetsEl.contains(statusLink)) {
      event.preventDefault();
      const datasetId = statusLink.dataset.datasetId;
      const dataset = findIncrementalDataset(datasetId);
      navigateIncrementalStatus(datasetId, dataset?.status || statusLink.dataset.status);
      return;
    }
    const actionEl = event.target.closest('[data-action]');
    if (!actionEl || !incrementalClosureDatasetsEl.contains(actionEl)) return;
    const datasetId = actionEl.dataset.datasetId;
    const label = actionEl.dataset.datasetLabel || findIncrementalDataset(datasetId)?.label || datasetId;
    if (actionEl.dataset.action === 'incremental-toggle-dataset') {
      if (incrementalClosureExpanded.has(datasetId)) {
        incrementalClosureExpanded.delete(datasetId);
        const detailRow = Array.from(
          incrementalClosureDatasetsEl.querySelectorAll('.incremental-detail-row')
        ).find(row => row.dataset.detailFor === datasetId);
        detailRow?.remove();
        actionEl.setAttribute('aria-expanded', 'false');
        actionEl.title = '展开代码明细';
      } else {
        incrementalClosureExpanded.add(datasetId);
        actionEl.setAttribute('aria-expanded', 'true');
        actionEl.title = '收起代码明细';
        const mainRow = actionEl.closest('tr');
        const detailRow = buildIncrementalDetailRow(datasetId, label);
        if (mainRow && detailRow) {
          detailRow.id = `incrementalDetail-${datasetId}`;
          mainRow.after(detailRow);
        }
        loadIncrementalDatasetDetails(datasetId, label);
      }
      return;
    }
    if (actionEl.dataset.action === 'incremental-load-more') {
      const page = (Number(incrementalClosureDetails.get(datasetId)?.pagination?.page) || 1) + 1;
      loadIncrementalDatasetDetails(datasetId, label, { page, append: true });
    }
  });

  const updateTab = document.querySelector('.sidebar .tab[data-target="update"]');

  window.addEventListener('hashchange', handleIncrementalHashNavigation);
  if (/^#(?:update\/|task-monitor\/failed$)/.test(window.location.hash)) {
    requestAnimationFrame(handleIncrementalHashNavigation);
  }

  async function loadStatus(){
    try {
      const res = await fetch(`${API_BASE}/api/stocks/update/status`);
      const data = await res.json();
      const qdb = data.questdb || {};
      const qctrl = data.queue_controller || {};
      updateDatabaseStatus(qdb, data.connection_pool);
      basicEl.textContent = data.stock_basic_count ?? 0;
      updateQueueVisualState(qctrl);
      updateQueueStatusText(qctrl);
      applyQueueControls(qctrl);
      renderSuspensionStatus(data.suspension);
      renderLoadPipeline(data.load_pipeline, data.load_pending, !!data.queue_controller?.running);
      loadFreshness();
      loadIncrementalClosure();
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
      const qctrl = data.queue_controller || {};
      updateQueueStatusText(qctrl);
      updateQueueVisualState(qctrl);
      applyQueueControls(qctrl);
      renderSuspensionStatus(data.suspension);
      renderLoadPipeline(data.load_pipeline, data.load_pending, !!data.queue_controller?.running);
      loadIncrementalClosure({ quiet: true, throttle: true });
      // 新鲜度兜底刷新：loadFreshness 内部有 60s 节流、后端另有 60s 缓存，
      // 所以这里每次轮询调用也最多每分钟打一次接口。没有它的话，别的进程
      // 装了数据后（没有本页的装载完成事件）卡片会一直停在旧值。
      loadFreshness();
    } catch(e) {}
  }

  // 已删除增量更新按钮
  if (updateTab) updateTab.addEventListener('click', loadStatus);
  loadStatus();
  // 刷新模式的状态变量统一声明在 initUpdate 顶部的「队列联动状态机」里，
  // 这里只负责 DOM 与定时器编排。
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
      if (autoRefreshSettings) autoRefreshSettings.style.display = 'inline-flex';
      if (manualRefreshSettings) manualRefreshSettings.style.display = 'none';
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
      if (autoRefreshSettings) autoRefreshSettings.style.display = 'none';
      if (manualRefreshSettings) manualRefreshSettings.style.display = 'inline-flex';
      // 手动模式下不启动定时器
    }
  }
  
  // 单选按钮由用户操作时，走统一入口并放弃队列的临时接管：
  // 用户显式选了自动刷新，队列跑完就不该再把他改回手动。
  autoRefreshRadio?.addEventListener('change', function() {
    if (this.checked) setRefreshMode('auto', { userInitiated: true });
  });

  // 手动刷新单选按钮事件
  manualRefreshRadio?.addEventListener('change', function() {
    if (this.checked) setRefreshMode('manual', { userInitiated: true });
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
    loadIncrementalClosure({ forceDetails: true });
  });
  
  // 初始化设置
  if (manualRefreshRadio) manualRefreshRadio.checked = true;
  updateQueueVisualState({});
  setupRefreshMode();
})();

// 手动任务卡片：提交一次后台任务并轮询结果
// ETF 采集、复权因子刷新用的是同一套交互（提交 → 轮询 → 收尾），差别只在
// 文案与接口地址，所以做成一个工厂，避免两份几乎一样的代码各自演化。
function formatSwCongestionRate(value) {
  const rate = value === null || value === undefined || value === '' ? NaN : Number(value);
  if (!Number.isFinite(rate)) return null;
  return Number.isInteger(rate)
    ? String(rate)
    : rate.toFixed(2).replace(/0+$/, '').replace(/\.$/, '');
}

// 后端 issues 是便于日志阅读的完整句子。卡片上需要把「差多少、要求多少、
// 还有多少只没匹配」拆开显示，否则用户只能看到一句笼统的“源数据不完整”。
function buildSwCongestionIssueView(issue, checks = {}) {
  const text = String(issue || '').trim();
  const rate = checks.mappingRate === null || checks.mappingRate === undefined
    ? NaN
    : Number(checks.mappingRate);
  const matched = checks.matchedStocks === null || checks.matchedStocks === undefined
    ? NaN
    : Number(checks.matchedStocks);
  const daily = checks.dailyStocks === null || checks.dailyStocks === undefined
    ? NaN
    : Number(checks.dailyStocks);
  const thresholdMatch = text.match(/低于\s*([\d.]+)%/);
  const configuredThreshold = checks.minimumMappingRate;
  const threshold = configuredThreshold === null || configuredThreshold === undefined
    ? Number(thresholdMatch && thresholdMatch[1])
    : Number(configuredThreshold);

  if (/行业匹配率/.test(text) && Number.isFinite(rate)) {
    const rateText = formatSwCongestionRate(rate);
    const thresholdText = formatSwCongestionRate(threshold);
    const title = thresholdText
      ? `行业匹配率不足：${rateText}% < ${thresholdText}%`
      : `行业匹配率不足：当前 ${rateText}%`;
    const detail = Number.isFinite(matched) && Number.isFinite(daily) && daily >= matched
      ? `未匹配 ${daily - matched} 只（已匹配 ${matched} / 日线股票 ${daily}）`
      : '';
    return { title, detail };
  }

  return { title: text || '源数据检查未通过', detail: '' };
}

function buildSwCongestionFailureHint(issues) {
  const text = issues.join(' ');
  const hints = [];
  if (/交易日历/.test(text)) {
    hints.push('请先到「交易日历」同步并确认覆盖目标日期。');
  }
  if (/行业匹配率|行业归属|二级行业/.test(text)) {
    hints.push('请先到「申万数据 → 行业分类」点击「更新分类与成分」，同步股票行业归属后再重新检查。');
  }
  if (/股票日线|目标交易日/.test(text)) {
    hints.push('请先完成目标交易日的股票日线更新。');
  }
  return hints.join(' ') || '请按上方原因补齐源数据后重新检查。';
}

(function initManualJobs() {
  // 轮询上限：后端一 reload 就会杀掉正在跑的任务，记录可能永远停在「运行中」。
  // 到点就停手并提示，避免按钮一直卡在「采集中」。
  const POLL_TIMEOUT_MS = 20 * 60 * 1000;

  function setText(id, value) {
    const el = document.getElementById(id);
    if (el) el.textContent = value;
  }

  // 拥挤度提交前检查的结果同时用于卡片元数据和源数据状态行。GET、POST 成功
  // 以及轮询都会回传同一结构，所以统一在这里渲染，避免几处格式不一致。
  function renderSwCongestionChecks(data) {
    const payload = data && typeof data === 'object' ? data : {};
    const source = payload.checks && typeof payload.checks === 'object' ? payload.checks : {};
    const checks = source.checks && typeof source.checks === 'object' ? source.checks : {};

    setText('swCongestionTargetDate', checks.targetDate || '--');
    setText('swCongestionStockDailyLatest', checks.stockDailyLatest || '--');
    setText(
      'swCongestionCoverage',
      payload.coverageStart && payload.coverageEnd
        ? `${payload.coverageStart} ~ ${payload.coverageEnd}`
        : '--',
    );

    const rawRate = checks.mappingRate;
    const hasRate = rawRate !== null && rawRate !== undefined && Number.isFinite(Number(rawRate));
    if (hasRate) {
      const rate = Number(rawRate);
      const rateText = formatSwCongestionRate(rate);
      setText(
        'swCongestionMappingRate',
        `${rateText}%（${checks.matchedStocks ?? '--'} / ${checks.dailyStocks ?? '--'}）`,
      );
    } else {
      setText('swCongestionMappingRate', '--');
    }

    const issues = Array.isArray(payload.checks?.issues)
      ? payload.checks.issues.filter(Boolean)
      : [];
    const message = source.message || '尚未检查源数据';
    const sourceStatus = source.status || 'unknown';
    const isFailure = sourceStatus === 'incomplete' || sourceStatus === 'unavailable';
    const statusEl = document.getElementById('updateSwCongestionStatus');
    const sourceEl = document.getElementById('swCongestionSourceState');
    const resultEl = document.getElementById('swCongestionCheckResult');
    const summaryEl = document.getElementById('swCongestionCheckSummary');
    const countEl = document.getElementById('swCongestionCheckCount');
    const issuesEl = document.getElementById('swCongestionIssues');
    const hintEl = document.getElementById('swCongestionCheckHint');

    if (sourceEl) {
      sourceEl.textContent = message;
      sourceEl.title = issues.length ? issues.join('\n') : message;
      sourceEl.dataset.sourceStatus = sourceStatus;
    }

    if (isFailure) {
      const issueViews = issues.length
        ? issues.map((issue) => buildSwCongestionIssueView(issue, checks))
        : [{ title: message, detail: '' }];
      if (resultEl) resultEl.hidden = false;
      if (summaryEl) summaryEl.textContent = '检查未通过';
      if (countEl) countEl.textContent = `${issueViews.length} 项待处理`;
      if (issuesEl) {
        issuesEl.replaceChildren();
        for (const issue of issueViews) {
          const item = document.createElement('li');
          const title = document.createElement('strong');
          title.textContent = issue.title;
          item.appendChild(title);
          if (issue.detail) {
            const detail = document.createElement('span');
            detail.className = 'sw-congestion-issue-detail';
            detail.textContent = issue.detail;
            item.appendChild(detail);
          }
          issuesEl.appendChild(item);
        }
      }
      if (hintEl) hintEl.textContent = buildSwCongestionFailureHint(issues);
      if (statusEl) {
        statusEl.textContent = `检查未通过：${issueViews[0].title}`;
        statusEl.title = issues.join('\n') || message;
        statusEl.dataset.state = 'error';
      }
      return;
    }

    if (resultEl) resultEl.hidden = true;
    if (issuesEl) issuesEl.replaceChildren();
    if (statusEl) {
      if (sourceStatus === 'ready') {
        statusEl.textContent = '源数据检查通过，可以重算';
        statusEl.title = message;
        statusEl.dataset.state = 'ok';
      } else if (sourceStatus === 'not_trading_day') {
        statusEl.textContent = '无需重算：非交易日';
        statusEl.title = message;
        statusEl.dataset.state = 'muted';
      }
    }
  }

  // 重新触发检查时先收起上一轮失败详情，避免“正在提交”旁边还挂着旧原因。
  function clearSwCongestionFailureView() {
    const resultEl = document.getElementById('swCongestionCheckResult');
    const issuesEl = document.getElementById('swCongestionIssues');
    if (resultEl) resultEl.hidden = true;
    if (issuesEl) issuesEl.replaceChildren();
  }

  function renderSwCongestionError(err, data) {
    if (data && data.checks) {
      renderSwCongestionChecks(data);
      const sourceStatus = data.checks.status;
      if (sourceStatus === 'incomplete' || sourceStatus === 'unavailable' || sourceStatus === 'not_trading_day') {
        // 这三种状态卡片正文已经逐条列出原因，但**必须再弹一次提示**：
        // 提交被后端拒绝时按钮会立刻恢复原样，若正文没有明显变化，
        // 用户看到的就是「点了没反应」（2026-11-22 就是这么被误报的）。
        const reason = (data && data.message)
          || (data.checks && data.checks.message)
          || (err && (err.message || err))
          || '源数据检查未通过';
        toast(`申万行业拥挤度未提交：${reason}`);
        return;
      }
    }
    const statusEl = document.getElementById('updateSwCongestionStatus');
    if (!statusEl) return;
    const message = (data && data.message) || (err && (err.message || err)) || '检查未通过';
    statusEl.textContent = `检查失败：${message}`;
    statusEl.title = message;
    statusEl.dataset.state = 'error';
    const resultEl = document.getElementById('swCongestionCheckResult');
    if (resultEl) resultEl.hidden = true;
    toast(`申万行业拥挤度未提交：${message}`);
  }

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

    // 后端把 dict 结果拍平成 "key=value · key=value"（见 scheduler_light._format_outcome_text）。
    // 直接甩到卡片上用户看不懂，这里翻成中文短语；不是这种格式就原样显示。
    const JOB_RESULT_LABELS = {
      codes: '只',
      rows: '行',
      failed: '失败',
      failed_codes: '失败代码',
      load_job_id: '装载任务',
      load_status: '装载状态',
      load_error: '装载错误',
      loaded: '已入库',
    };
    // 装载状态是后端的状态词，翻成人话；没列出的原样显示
    const JOB_LOAD_STATUS = {
      completed: '已完成',
      running: '进行中',
      queued: '排队中',
      failed: '失败',
      not_requested: '未触发',
    };
    const JOB_RESULT_SKIP = new Set(['started', 'load_job_id', 'load_error']);
    // 计数为 0 的项直接略过：「0 失败」是废话，用户要看的只有非零项
    const JOB_RESULT_ZERO = new Set(['failed', 'failed_codes', 'young']);
    function formatJobResult(raw) {
      const text = String(raw || '').trim();
      if (!text) return '';
      const parts = text.split(' · ');
      if (!parts.length || !parts.every((p) => /^[a-z_]+=/.test(p))) return text;
      const bits = [];
      for (const part of parts) {
        const idx = part.indexOf('=');
        const key = part.slice(0, idx);
        const value = part.slice(idx + 1);
        if (!value || JOB_RESULT_SKIP.has(key)) continue;
        if (JOB_RESULT_ZERO.has(key) && Number(String(value).split(' ')[0]) === 0) continue;
        if (key === 'load_status') {
          bits.push(`装载${JOB_LOAD_STATUS[value] || value}`);
          continue;
        }
        const unit = JOB_RESULT_LABELS[key];
        bits.push(unit ? `${value}${unit}` : `${key}=${value}`);
      }
      return bits.length ? bits.join(' · ') : text;
    }

    function render(task) {
      if (!task) {
        statusEl.textContent = '尚未执行';
        statusEl.title = '';
        return;
      }
      const label = labels[task.status] || task.status;
      const detail = formatJobResult(task.result);
      statusEl.textContent = detail ? `${label} · ${detail}` : label;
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
        config.onData?.(data);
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
      statusEl.title = '';
      delete statusEl.dataset.state;
      config.onStart?.();
      let data = null;
      try {
        // 起点放在查询串里：不带请求体 → 浏览器按「简单请求」处理，不触发 CORS 预检
        let endpoint = config.endpoint;
        if (dateInput && dateInput.value) {
          endpoint += `?start=${encodeURIComponent(dateInput.value)}`;
        }
        const res = await fetch(endpoint, { method: 'POST', headers: { Accept: 'application/json' } });
        data = await res.json();
        if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
        config.onData?.(data);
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
        // 预检失败不是普通网络异常：响应体里有具体缺失项，交给卡片专用渲染。
        if (data) err.data = data;
        if (config.onError) {
          config.onError(err, err.data || {});
        } else {
          statusEl.textContent = `提交失败：${err.message || err}`;
        }
        resetButton();
      }
    });

    // 打开页面时回显最近一次执行，避免刷新后看不到上次跑了什么
    fetch(config.endpoint, { headers: { Accept: 'application/json' } })
      .then((res) => res.json())
      .then((data) => {
        if (!data || !data.success) return;
        config.onData?.(data);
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

  // 申万指数不是普通下载队列任务：后端按每个指数已有最新日期计算缺口，
  // 直接在后台启动采集，并把增量写入 sw_index 的 append/load 链路。
  // 不传 start/end 才能保持增量口径，不覆盖已有历史数据。
  (function bindSwIndexIncremental() {
    const btn = document.getElementById('updateSwIndex');
    const statusEl = document.getElementById('updateSwIndexStatus');
    if (!btn || !statusEl) return;
    const endpoint = `${API_BASE}/api/stocks/sw/index/update`;

    btn.addEventListener('click', async () => {
      const oldText = btn.textContent;
      btn.disabled = true;
      btn.textContent = '启动中...';
      statusEl.textContent = '正在计算各指数增量区间';
      try {
        const res = await fetch(endpoint, {
          method: 'POST',
          headers: { Accept: 'application/json' },
        });
        const data = await res.json().catch(() => ({}));
        const message = data.message || `HTTP ${res.status}`;
        if (!res.ok) throw new Error(message);

        if (data.started) {
          statusEl.textContent = `申万增量已启动：${data.start_date || '各指数最新日期之后'} ~ ${data.end_date || '最新交易日'}；不覆盖已有历史数据，进度请查看申万数据 → 指数行情`;
          toast('申万增量已启动');
        } else if (/已有更新在进行中|区间为空/.test(message)) {
          statusEl.textContent = `${message}；已有历史数据不会被覆盖`;
          toast(message);
        } else {
          throw new Error(message);
        }
      } catch (err) {
        statusEl.textContent = `申万增量启动失败：${err.message || err}`;
      } finally {
        btn.disabled = false;
        btn.textContent = oldText;
      }
    });
  })();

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
              <li>跳过·已确认退市：${preview.skipped_delisted ?? 0}</li>
              <li>跳过·停牌：${preview.skipped_suspended ?? 0}（不调用行情源）</li>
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

  // 核心增量：一次完成停牌检查、股票、指数、ETF、复权因子任务生成，并启动申万增量。
  // 先 dry-run 预览，确认后才正式同步停牌名单并入队/启动申万采集。
  (function bindCoreIncrementalGenerate() {
    const cardEl = document.getElementById('coreIncrementalCard');
    const openBtn = document.getElementById('coreIncrementalGenerate');
    const statusEl = document.getElementById('coreIncrementalStatus');
    const dialogEl = document.getElementById('coreIncrementalDialog');
    const dialogKickerEl = document.getElementById('coreIncrementalDialogKicker');
    const dialogTitleEl = document.getElementById('coreIncrementalDialogTitle');
    const tradeDateEl = document.getElementById('coreIncrementalTradeDate');
    const stagesEl = document.getElementById('coreIncrementalStages');
    const resultEl = document.getElementById('coreIncrementalResult');
    const closeBtn = document.getElementById('coreIncrementalClose');
    const cancelBtn = document.getElementById('coreIncrementalCancel');
    const confirmBtn = document.getElementById('coreIncrementalConfirm');
    if (!cardEl || !openBtn || !dialogEl || !stagesEl || !confirmBtn) return;

    const endpoint = `${API_BASE}/api/stocks/update/core-incremental/generate`;
    const stageDefs = [
      { key: 'suspension', label: '停牌名单检查', icon: 'ri-shield-check-line' },
      { key: 'stock', label: '股票日线', icon: 'ri-line-chart-line' },
      { key: 'index', label: '指数日线', icon: 'ri-bar-chart-2-line' },
      { key: 'etf', label: 'ETF 日线', icon: 'ri-funds-line' },
      { key: 'sw_index', label: '申万指数', icon: 'ri-line-chart-line' },
      { key: 'fq_factor', label: '股票复权因子', icon: 'ri-percent-line' },
    ];
    const statusText = {
      preview: '预览',
      pending: '等待',
      running: '执行中',
      success: '成功',
      failed: '失败',
      blocked: '已阻断',
      skipped: '无需更新',
    };
    const statusIcon = {
      pending: 'ri-time-line',
      running: 'ri-loader-4-line',
      success: 'ri-checkbox-circle-fill',
      failed: 'ri-error-warning-fill',
      blocked: 'ri-forbid-line',
      preview: 'ri-eye-line',
    };
    let dialogMode = 'preview';
    let lastResult = null;

    function number(value) {
      const parsed = Number(value);
      return Number.isFinite(parsed) ? parsed.toLocaleString('zh-CN') : '0';
    }

    function setCardStatus(message, tone = '') {
      if (!statusEl) return;
      statusEl.textContent = message;
      statusEl.className = `core-increment-status${tone ? ` is-${tone}` : ''}`;
    }

    function stageCopy(def, stage) {
      if (!stage) return '等待前序阶段完成';
      if (def.key === 'suspension') {
        if (stage.status === 'preview') {
          return stage.message || `现有名单 ${number(stage.count)} 只`;
        }
        if (stage.status === 'success') {
          return stage.message || `${number(stage.count)} 只停牌股票，已用于过滤股票任务`;
        }
        return stage.message || stage.error || '停牌名单未就绪';
      }
      if (def.key === 'sw_index') {
        if (stage.status === 'preview') return stage.message || '正式执行时启动申万增量采集';
        if (stage.status === 'success') {
          const range = stage.start_date && stage.end_date
            ? `（${stage.start_date} → ${stage.end_date}）`
            : '';
          return `增量采集已启动${range}`;
        }
        if (stage.status === 'running') return '已有申万增量采集在运行，本次复用现有任务';
        if (stage.status === 'skipped') return stage.message || '当前没有需要更新的区间';
        return stage.message || stage.error || '申万增量未启动';
      }
      if (def.key === 'fq_factor' && stage.status === 'preview') {
        return stage.message || '正式生成时刷新股票前/后复权因子';
      }
      if (stage.status === 'success' || stage.status === 'preview') {
        const skipped = Number(stage.skipped || 0);
        return `生成 ${number(stage.generated)} 个任务${skipped ? ` · 跳过 ${number(skipped)}` : ''}`;
      }
      return stage.message || stage.error || statusText[stage.status] || '等待';
    }

    function renderCoreIncrementalStages(stages, forcedStatus = '') {
      const stageMap = new Map((stages || []).map(stage => [stage.key, stage]));
      stagesEl.replaceChildren();
      stageDefs.forEach(def => {
        const rawStage = stageMap.get(def.key) || {
          status: forcedStatus || 'pending',
          message: forcedStatus === 'pending' ? '等待前序阶段完成' : '',
        };
        const normalized = rawStage.status === 'preview' ? 'preview' : rawStage.status;
        const row = document.createElement('div');
        row.className = `core-increment-stage is-${normalized}`;
        row.dataset.stage = def.key;

        const icon = document.createElement('span');
        icon.className = 'core-increment-stage-icon';
        const iconEl = document.createElement('i');
        iconEl.className = statusIcon[normalized] || def.icon;
        iconEl.setAttribute('aria-hidden', 'true');
        icon.appendChild(iconEl);

        const copy = document.createElement('span');
        copy.className = 'core-increment-stage-copy';
        const title = document.createElement('strong');
        title.textContent = def.label;
        const detail = document.createElement('small');
        detail.textContent = stageCopy(def, rawStage);
        copy.append(title, detail);

        const badge = document.createElement('span');
        badge.className = 'core-increment-stage-state';
        badge.textContent = statusText[normalized] || normalized || '等待';

        row.append(icon, copy, badge);
        stagesEl.appendChild(row);
      });
    }

    function renderCoreIncrementalResult(data) {
      if (!resultEl) return;
      resultEl.replaceChildren();
      if (!data) {
        resultEl.hidden = true;
        return;
      }

      const status = ['error', 'partial'].includes(data.status) ? data.status : 'success';
      resultEl.className = `core-increment-result is-${status}`;
      resultEl.hidden = false;

      const head = document.createElement('div');
      head.className = 'core-increment-result-head';
      const title = document.createElement('strong');
      title.textContent = status === 'error'
        ? '请求未完成，任务结果未知'
        : status === 'partial'
          ? (Number(data.generated || 0) > 0
            ? '任务已生成，但有阶段未完成'
            : '本次未生成任务，部分阶段未完成')
          : '核心增量任务已生成';
      const badge = document.createElement('span');
      badge.textContent = status === 'error'
        ? '请求失败'
        : status === 'partial' ? '部分完成' : '成功';
      head.append(title, badge);

      const metrics = document.createElement('div');
      metrics.className = 'core-increment-result-metrics';
      const failedStages = (data.stages || []).filter(stage => (
        stage.status === 'failed' || stage.status === 'blocked'
      )).length;
      const metricValues = status === 'error'
        ? [
          ['本次生成', '无法确认'],
          ['队列待处理', '请先核对'],
          ['未完成阶段', `${number(failedStages)} 个`],
        ]
        : [
          ['本次生成', `${number(data.generated)} 个任务`],
          ['队列待处理', `${number(data.pending_after)} 个任务`],
          ['未完成阶段', `${number(failedStages)} 个`],
        ];
      metricValues.forEach(([label, value]) => {
        const metric = document.createElement('div');
        metric.className = 'core-increment-result-metric';
        const metricLabel = document.createElement('span');
        metricLabel.textContent = label;
        const metricValue = document.createElement('strong');
        metricValue.textContent = value;
        metric.append(metricLabel, metricValue);
        metrics.appendChild(metric);
      });

      const swStage = (data.stages || []).find(stage => stage.key === 'sw_index');
      const swActive = swStage && ['success', 'running'].includes(swStage.status);
      const note = document.createElement('p');
      note.className = 'core-increment-result-note';
      note.textContent = status === 'error'
        ? '请求在返回结果前中断，客户端无法确认是否已有任务写入。请先打开任务队列核对，再重新生成；系统不会自动启动下载。'
        : status === 'partial'
          ? `停牌股未生成行情任务；失败或被阻断的阶段可回到对应卡片单独重试。${swActive ? '申万增量已启动。' : ''}`
          : `停牌股已从股票增量中排除。${swActive ? '申万增量已启动，实时进度请查看申万更新面板。' : '申万增量未启动。'}`;
      if (swActive) {
        const swAction = document.createElement('button');
        swAction.type = 'button';
        swAction.className = 'link-btn';
        swAction.textContent = '查看申万更新进度';
        swAction.addEventListener('click', () => {
          document.querySelector('.sidebar .tab[data-target="sw_data"]')?.click();
          document.querySelector('#sw_data .tab-btn[data-tab="sw_update"]')?.click();
        });
        resultEl.append(head, metrics, note, swAction);
      } else {
        resultEl.append(head, metrics, note);
      }
    }

    function setDialogMode(mode, data = null) {
      dialogMode = mode;
      const running = mode === 'running';
      if (closeBtn) closeBtn.disabled = running;
      if (cancelBtn) cancelBtn.disabled = running;
      confirmBtn.disabled = running;
      if (cancelBtn) cancelBtn.textContent = mode === 'preview' ? '取消' : '关闭';

      if (mode === 'preview') {
        if (dialogKickerEl) dialogKickerEl.textContent = '核心增量预览';
        if (dialogTitleEl) dialogTitleEl.textContent = '确认一键更新核心增量';
        openBtn.disabled = false;
        confirmBtn.textContent = '开始检查并生成';
      } else if (mode === 'running') {
        if (dialogKickerEl) dialogKickerEl.textContent = '正在生成';
        if (dialogTitleEl) dialogTitleEl.textContent = '正在依次处理停牌、股票、指数、ETF、申万和股票复权因子';
        openBtn.disabled = true;
        confirmBtn.textContent = '正在生成…';
      } else if (mode === 'result') {
        if (dialogKickerEl) dialogKickerEl.textContent = '生成结果';
        if (dialogTitleEl) {
          dialogTitleEl.textContent = data?.status === 'partial'
            ? '核心增量部分完成'
            : '核心增量生成成功';
        }
        openBtn.disabled = false;
        confirmBtn.textContent = Number(data?.generated || 0) > 0
          ? '查看任务队列'
          : '关闭';
      } else {
        if (dialogKickerEl) dialogKickerEl.textContent = '生成失败';
        if (dialogTitleEl) dialogTitleEl.textContent = '核心增量生成失败';
        openBtn.disabled = false;
        if (cancelBtn) cancelBtn.textContent = '关闭';
        confirmBtn.textContent = '重新检查';
      }
    }

    function openDialog() {
      dialogEl.hidden = false;
      requestAnimationFrame(() => confirmBtn.focus());
    }

    function closeDialog() {
      if (dialogMode === 'running') return;
      dialogEl.hidden = true;
    }

    async function requestCoreIncremental(url) {
      let response;
      try {
        response = await fetch(url, {
          method: 'POST',
          headers: { Accept: 'application/json' },
        });
      } catch (err) {
        throw new Error(`无法连接后端服务 ${API_BASE}，请确认服务已启动后重试`);
      }
      const raw = await response.text().catch(() => '');
      let data = {};
      try {
        data = raw ? JSON.parse(raw) : {};
      } catch (err) {
        data = {};
      }
      if (!response.ok || data.success === false) {
        const detail = data.message || data.error || data.detail
          || raw.slice(0, 240)
          || response.statusText;
        throw new Error(`HTTP ${response.status}：${detail}`);
      }
      return data;
    }

    async function previewCoreIncremental() {
      openBtn.disabled = true;
      const oldText = openBtn.innerHTML;
      openBtn.innerHTML = '<i class="ri-loader-4-line" aria-hidden="true"></i><span>正在预览…</span>';
      setCardStatus('正在统计三类增量任务、申万增量区间和股票复权因子目录，不触发下载。', 'running');
      try {
        const data = await requestCoreIncremental(`${endpoint}?dry_run=1`);
        lastResult = null;
        if (tradeDateEl) tradeDateEl.textContent = data.trade_date || '-';
        renderCoreIncrementalStages(data.stages);
        renderCoreIncrementalResult(null);
        setDialogMode('preview', data);
        setCardStatus(
          `预览将生成 ${number(data.generated)} 个任务（库内快照，不下载）；正式生成时按交易日检查停牌名单并刷新股票复权因子。`,
          ''
        );
        openDialog();
      } catch (err) {
        setCardStatus(`预览失败：${err.message || err}`, 'error');
        toast(`核心增量预览失败：${err.message || err}`, { level: 'error' });
      } finally {
        openBtn.disabled = false;
        openBtn.innerHTML = oldText;
      }
    }

    async function runCoreIncremental() {
      setDialogMode('running');
      renderCoreIncrementalStages([
        {
          key: 'suspension',
          status: 'running',
          message: '正在检查停牌名单（当天同步，历史交易日复用已有名单）',
        },
        { key: 'stock', status: 'pending', message: '等待停牌名单检查完成' },
        { key: 'index', status: 'pending', message: '等待前序阶段完成' },
        { key: 'etf', status: 'pending', message: '等待前序阶段完成' },
        { key: 'sw_index', status: 'pending', message: '等待前序阶段完成' },
        { key: 'fq_factor', status: 'pending', message: '等待前序阶段完成' },
      ]);
      renderCoreIncrementalResult(null);
      setCardStatus('正在检查停牌名单，随后生成股票、指数、ETF、股票复权因子任务并启动申万增量。', 'running');

      try {
        const data = await requestCoreIncremental(endpoint);
        lastResult = data;
        if (tradeDateEl) tradeDateEl.textContent = data.trade_date || '-';
        renderCoreIncrementalStages(data.stages);
        renderCoreIncrementalResult(data);
        setDialogMode('result', data);
        const swStage = (data.stages || []).find(stage => stage.key === 'sw_index');
        const swNote = swStage && ['success', 'running'].includes(swStage.status)
          ? '申万增量已启动，实时进度请查看申万更新面板'
          : '申万增量未启动';
        setCardStatus(
          `${data.message}；队列待处理 ${number(data.pending_after)} 个；${swNote}。`,
          data.status === 'partial' ? 'partial' : 'success'
        );
        toast(data.message, {
          level: data.status === 'partial' ? 'error' : '',
          timeout: 3600,
        });
        // 生成结果已经拿到，刷新面板只是善后动作。它失败不能把成功改报成失败，
        // 所以单独兜住，不让它落进上面的 catch。
        try {
          await window.loadSuspensionStatus();
          await window.pollProgress();
        } catch (refreshErr) {
          console.warn('[核心增量] 刷新停牌面板/进度失败', refreshErr);
        }
      } catch (err) {
        const errorMessage = String(err.message || err);
        renderCoreIncrementalStages([
          {
            key: 'suspension',
            status: 'failed',
            message: errorMessage,
            error: errorMessage,
          },
          { key: 'stock', status: 'blocked', message: '停牌名单未确认，股票任务未生成' },
          { key: 'index', status: 'blocked', message: '股票阶段未完成，指数任务未生成' },
          { key: 'etf', status: 'blocked', message: '股票阶段未完成，ETF 任务未生成' },
          { key: 'sw_index', status: 'blocked', message: '请求未返回申万阶段结果' },
          { key: 'fq_factor', status: 'blocked', message: '请求未返回股票复权因子阶段结果' },
        ]);
        renderCoreIncrementalResult({
          status: 'error',
          generated: 0,
          pending_after: 0,
          stages: [
            { status: 'failed' },
            { status: 'blocked' },
            { status: 'blocked' },
            { status: 'blocked' },
          ],
        });
        setDialogMode('error');
        setCardStatus(`生成请求失败：${errorMessage}`, 'error');
      }
    }

    openBtn.addEventListener('click', previewCoreIncremental);
    closeBtn?.addEventListener('click', closeDialog);
    cancelBtn?.addEventListener('click', closeDialog);
    dialogEl.addEventListener('click', event => {
      if (event.target === dialogEl) closeDialog();
    });
    dialogEl.addEventListener('keydown', event => {
      if (event.key === 'Escape') {
        event.preventDefault();
        closeDialog();
      }
    });
    confirmBtn.addEventListener('click', () => {
      if (dialogMode === 'preview') {
        runCoreIncremental();
        return;
      }
      if (dialogMode === 'error') {
        previewCoreIncremental();
        return;
      }
      if (dialogMode === 'result' && Number(lastResult?.generated || 0) > 0) {
        dialogEl.hidden = true;
        document.querySelector('.sidebar .tab[data-target="tasks"]')?.click();
        return;
      }
      closeDialog();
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

  // 财务数据：手动触发，拆成「增量刷新」「全量重抓」两个独立按钮。
  // 全量是 4983 只 × 3 表 ≈ 29GB 的重操作，必须先 dry-run 预览再确认。
  (function bindFinancialDataGenerate() {
    const statusEl = document.getElementById('updateFinancialDataStatus');
    if (!statusEl) return;
    const endpoint = `${API_BASE}/api/stocks/update/financial_data/generate`;

    async function run(mode) {
      const res = await fetch(`${endpoint}?mode=${mode}`, {
        method: 'POST',
        headers: { Accept: 'application/json' },
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || data.success === false) throw new Error(data.message || `HTTP ${res.status}`);
      const suffix = data.generated > 0 ? '；到「任务队列更新」里启动队列后执行' : '';
      statusEl.textContent = `${data.message}${suffix}`;
      toast(data.message);
    }

    function bind(buttonId, mode, title) {
      const btn = document.getElementById(buttonId);
      if (!btn) return;
      btn.addEventListener('click', async () => {
        const oldText = btn.textContent;
        btn.disabled = true;
        btn.textContent = '预览中...';
        statusEl.textContent = '正在统计';
        try {
          const res = await fetch(`${endpoint}?mode=${mode}&dry_run=1`, {
            method: 'POST',
            headers: { Accept: 'application/json' },
          });
          const preview = await res.json().catch(() => ({}));
          if (!res.ok || preview.success === false) throw new Error(preview.message || `HTTP ${res.status}`);
          const count = preview.generated ?? 0;
          if (count <= 0) {
            statusEl.textContent = mode === 'incremental'
              ? '没有需要更新的股票（本地报告期均已是最新）'
              : '没有可抓取的股票';
            toast('没有需要更新的股票');
            return;
          }
          if (typeof window.showConfirmDialog !== 'function') {
            await run(mode);
            return;
          }
          window.showConfirmDialog({
            title,
            bodyHtml: `
              <p style="margin-top:0;">将生成 <strong>${count}</strong> 个财务抓取任务并入队。</p>
              <ul style="margin:8px 0 0; padding-left:18px; color:var(--muted); font-size:13px; line-height:1.9;">
                <li>覆盖股票总数：${preview.total ?? '-'}</li>
                <li>跳过·报告期已最新：${preview.skipped_fresh ?? 0}</li>
                <li>跳过·已存在相同任务：${preview.skipped_duplicate ?? 0}</li>
                <li>预计流量：约 ${preview.estimated_mb ?? 0} MB</li>
                <li>预计耗时：约 ${preview.estimated_minutes ?? 0} 分钟</li>
              </ul>
              <p style="margin-bottom:0; color:var(--muted); font-size:12px;">每只股票抓 3 张报表（利润表/资产负债表/现金流量表），任务只入队，由「任务队列更新」实际执行。</p>
            `,
            confirmText: `生成 ${count} 个任务`,
            onConfirm: () => run(mode),
          });
        } catch (err) {
          statusEl.textContent = `生成失败：${err.message || err}`;
        } finally {
          btn.disabled = false;
          btn.textContent = oldText;
        }
      });
    }

    bind('updateFinancialDataIncremental', 'incremental', '确认生成财务数据增量任务');
    bind('updateFinancialDataFull', 'full', '确认生成财务数据全量重抓任务');
  })();

  // 财务数据：显示距上次抓取时间与预估代价。
  // 「上次抓取」与「数据最新（报告期）」是两个概念：前者是我什么时候去新浪
  // 抓的，后者是抓到的最新一期报告是哪期。报告期不变不代表内容不变
  // （新浪可能发布修订版），所以「距上次」才是刷新建议的依据。
  (function bindFinancialDataStatus() {
    const el = document.getElementById('financialDataLastRun');
    if (!el) return;
    const incrementalHint = document.getElementById('financialIncrementalHint');
    const fullHint = document.getElementById('financialFullHint');
    const FULL_ESTIMATED_KB = 1975; // 实测 num=1000 时单表响应体积

    async function load() {
      try {
        const res = await fetch(`${API_BASE}/api/stocks/update/financial_data/status`);
        const data = await res.json().catch(() => ({}));
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        if (!data.last_run_at) {
          el.textContent = '尚未抓取过';
          el.className = 'status financial-last-run';
          return;
        }
        const days = data.days_since ?? 0;
        const stamp = String(data.last_run_at).replace('T', ' ').slice(0, 16);
        el.textContent = `${stamp} · 距今 ${days} 天`;
        // 财务一季更新一次：30 天内正常、90 天内建议刷新、超过则可能过期
        el.className = `status financial-last-run ${days <= 30 ? 'ok' : days <= 90 ? 'late' : 'stale'}`;
        if (incrementalHint) {
          incrementalHint.textContent = data.pending_codes
            ? `只抓报告期落后的股票 · 预计 ${data.pending_codes} 只 · ~${data.estimated_mb}MB · ~${data.estimated_minutes} 分钟`
            : '本地报告期已是最新';
        }
        if (fullHint) {
          const total = data.total_codes ?? 0;
          const mb = Math.round(total * 3 * FULL_ESTIMATED_KB / 1024);
          fullHint.textContent = `覆盖已有数据 · 预计 ${total} 只 · ~${mb}MB · ~20 分钟`;
        }
      } catch (err) {
        el.textContent = '读取失败';
        el.className = 'status financial-last-run';
      }
    }

    load();
  })();

  createGenerateJob({
    buttonId: 'updateIndexComponents',
    statusId: 'updateIndexComponentsStatus',
    modeInputId: 'indexComponentsRefresh',
    endpoint: `${API_BASE}/api/stocks/update/index_components/generate`,
  });

  createManualJob({
    buttonId: 'updateSwCongestion',
    statusId: 'updateSwCongestionStatus',
    endpoint: `${API_BASE}/api/stocks/sw/congestion/refresh`,
    onData: renderSwCongestionChecks,
    onError: renderSwCongestionError,
    onStart: clearSwCongestionFailureView,
    buttonText: '检查并立即重算',
    runningText: '重算中...',
    doneMessage: '申万行业拥挤度重算完成',
    failPrefix: '申万行业拥挤度重算失败：',
    labels: {
      queued: '排队中',
      running: '重算中',
      success: '重算完成',
      failed: '重算失败',
      noop: '无需重算',
    },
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

})();
