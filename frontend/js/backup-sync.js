(function initDatabaseBackup() {
  console.log('初始化数据库备份恢复功能');
  
  // 选项卡切换逻辑
  const dbTabs = document.querySelectorAll('#database .tab-btn');
  dbTabs.forEach(tab => {
    tab.addEventListener('click', () => {
      const tabId = tab.getAttribute('data-tab');
      
      // 移除所有选项卡和内容的active类
      dbTabs.forEach(t => t.classList.remove('active'));
      document.querySelectorAll('#database .tab-content').forEach(content => {
        content.classList.remove('active');
      });
      
      // 添加当前选项卡和内容的active类
      tab.classList.add('active');
      const contentEl = document.getElementById(tabId);
      if (contentEl) {
        contentEl.classList.add('active');
        console.log(`切换到选项卡: ${tabId}`);
      }
    });
  });
  
  // 执行备份功能
  const backupBtn = qs('#backupBtn');
  const backupStatus = qs('#backupStatus');
  const backupTable = qs('#backupTable');
  
  if (backupBtn) {
    backupBtn.addEventListener('click', async () => {
      try {
        backupBtn.disabled = true;
        backupStatus.textContent = '备份功能尚未实现';
        toast('备份功能尚未实现，后端API待开发');
      } catch (error) {
        console.error('备份失败:', error);
        backupStatus.textContent = '备份失败！';
      } finally {
        setTimeout(() => {
          backupBtn.disabled = false;
          backupStatus.textContent = '就绪';
        }, 2000);
      }
    });
  }
  
  // 执行恢复功能
  const restoreBtn = qs('#restoreBtn');
  const restoreAllBtn = qs('#restoreAllBtn');
  const restoreStatus = qs('#restoreStatus');
  const restoreLog = qs('#restoreLog');
  const restoreLogBody = restoreLog ? qs('.listview-body', restoreLog) : null;
  const backupFileName = qs('#backupFileName');
  const restoreProgressContainer = qs('#restoreProgressContainer');
  const restoreProgressBar = qs('#restoreProgressBar');
  const restoreProgressText = qs('#restoreProgressText');
  const stockListContainer = qs('#stockList');

  // 一键装载：合并 daily_append -> 生成 all.csv -> 导入 ClickHouse
  const pipelineBtn = qs('#pipelineBtn');
  const pipelineProgressContainer = qs('#pipelineProgressContainer');
  const pipelineProgressBar = qs('#pipelineProgressBar');
  const pipelineProgressText = qs('#pipelineProgressText');
  const pipelineStageText = qs('#pipelineStageText');
  const pipelineLog = qs('#pipelineLog');

  // 申万数据恢复功能
  const swRestoreBtn = qs('#swRestoreBtn');
  const swRestoreAllBtn = qs('#swRestoreAllBtn');
  const swRestoreStatus = qs('#swRestoreStatus');
  const swBackupFileName = qs('#swBackupFileName');
  const swRestoreProgressContainer = qs('#swRestoreProgressContainer');
  const swRestoreProgressBar = qs('#swRestoreProgressBar');
  const swRestoreProgressText = qs('#swRestoreProgressText');
  
  // 添加日志到listview的函数
  function addLogEntry(code, message, status, resultMessage = null, resultStatus = null, dataType = '股票') {
    if (!restoreLogBody) return;
    
    // 获取当前时间
    const now = new Date();
    const timeStr = now.toLocaleTimeString('zh-CN', {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit'
    });
    
    // 创建日志条目
    const logItem = document.createElement('div');
    logItem.className = 'listview-item';
    logItem.dataset.code = code;
    logItem.dataset.type = dataType;
    
    // 创建状态标签
    let statusHtml = '';
    let statusClass = '';
    
    switch(status) {
      case 'success':
        statusClass = 'success';
        statusHtml = '成功';
        break;
      case 'warning':
        statusClass = 'warning';
        statusHtml = '警告';
        break;
      case 'error':
        statusClass = 'error';
        statusHtml = '失败';
        break;
      case 'info':
      default:
        statusClass = 'info';
        statusHtml = '信息';
        break;
    }
    
    // 创建结果状态标签
    let resultStatusHtml = '';
    let resultStatusClass = '';
    
    if (resultMessage && resultStatus) {
      switch(resultStatus) {
        case 'success':
          resultStatusClass = 'success';
          resultStatusHtml = '成功';
          break;
        case 'warning':
          resultStatusClass = 'warning';
          resultStatusHtml = '警告';
          break;
        case 'error':
          resultStatusClass = 'error';
          resultStatusHtml = '失败';
          break;
        case 'info':
        default:
          resultStatusClass = 'info';
          resultStatusHtml = '信息';
          break;
      }
    }
    
    // 设置日志内容 - 在一行中显示开始信息和结果信息
    logItem.innerHTML = `
      <div class="listview-column time">${timeStr}</div>
      <div class="listview-column stock-code">${code || '-'}</div>
      <div class="listview-column type">${dataType}</div>
      <div class="listview-column message">
        ${message}${resultMessage ? `<span class="result-message"> → ${resultMessage}</span>` : ''}
      </div>
      <div class="listview-column status">
        ${resultStatus ? `<span class="status-badge ${resultStatusClass}">${resultStatusHtml}</span>` : 
                         (statusHtml ? `<span class="status-badge ${statusClass}">${statusHtml}</span>` : '')}
      </div>
    `;
    
    // 根据当前列表中行数决定奇偶行样式
    const itemCount = restoreLogBody.children.length;
    // 新行是第0个位置，所以如果当前行数是奇数，新行就是偶数行
    if (itemCount % 2 === 1) {
      logItem.classList.add('listview-item-even');
    }
    
    // 添加到列表前部并保持在顶部
    if (restoreLogBody.firstChild) {
      restoreLogBody.insertBefore(logItem, restoreLogBody.firstChild);
      
      // 重新更新奇偶行样式
      Array.from(restoreLogBody.children).forEach((item, index) => {
        if (index % 2 === 0) {
          item.classList.remove('listview-item-even');
        } else {
          item.classList.add('listview-item-even');
        }
      });
    } else {
      restoreLogBody.appendChild(logItem);
    }
    restoreLogBody.scrollTop = 0;
    
    // 返回日志条目引用，便于后续更新
    return logItem;
  }
  
  // 更新现有日志条目的函数
  function updateLogEntry(logItem, resultMessage, resultStatus) {
    if (!logItem || !restoreLogBody) return;
    
    // 创建结果状态标签
    let resultStatusHtml = '';
    let resultStatusClass = '';
    
    switch(resultStatus) {
      case 'success':
        resultStatusClass = 'success';
        resultStatusHtml = '成功';
        break;
      case 'warning':
        resultStatusClass = 'warning';
        resultStatusHtml = '警告';
        break;
      case 'error':
        resultStatusClass = 'error';
        resultStatusHtml = '失败';
        break;
      case 'info':
      default:
        resultStatusClass = 'info';
        resultStatusHtml = '信息';
        break;
    }
    
    // 找到消息列和状态列
    const messageColumn = logItem.querySelector('.listview-column.message');
    const statusColumn = logItem.querySelector('.listview-column.status');
    
    if (messageColumn) {
      // 如果已经有结果消息，更新它，否则添加
      const existingResult = messageColumn.querySelector('.result-message');
      if (existingResult) {
        existingResult.textContent = ` → ${resultMessage}`;
      } else {
        messageColumn.innerHTML += `<span class="result-message"> → ${resultMessage}</span>`;
      }
    }
    
    if (statusColumn) {
      statusColumn.innerHTML = `<span class="status-badge ${resultStatusClass}">${resultStatusHtml}</span>`;
    }
    
    // 滚动到底部
    restoreLogBody.scrollTop = restoreLogBody.scrollHeight;
  }
  
  // 清空并重置UI
  function resetUI() {
    // 清空股票列表
    if (stockListContainer) {
      stockListContainer.innerHTML = '<div class="stock-item placeholder">请点击执行恢复按钮获取股票列表</div>';
    }
    
    // 清空日志列表
    if (restoreLogBody) {
      restoreLogBody.innerHTML = `
        <div class="listview-item placeholder">
          <div class="listview-column time"></div>
          <div class="listview-column stock-code"></div>
          <div class="listview-column message">请点击执行恢复按钮开始恢复操作</div>
          <div class="listview-column status"></div>
        </div>
      `;
    }
    
    // 隐藏进度条
    if (restoreProgressContainer) {
      restoreProgressContainer.style.display = 'none';
    }
    
    // 重置进度条状态
    if (restoreProgressBar) {
      restoreProgressBar.style.width = '0%';
    }
    if (restoreProgressText) {
      restoreProgressText.textContent = '0%';
    }
  }
  
  // 显示股票列表
  function displayStockList(stockCodes) {
    if (!stockListContainer || !stockCodes || stockCodes.length === 0) return;
    
    // 清空容器
    stockListContainer.innerHTML = '';
    
    // 添加每个股票代码
    stockCodes.forEach(code => {
      const stockItem = document.createElement('div');
      stockItem.className = 'stock-item';
      stockItem.textContent = code;
      stockListContainer.appendChild(stockItem);
    });
  }

  function getStockRestoreTableName() {
    const useClusterCheckbox = document.getElementById('useCluster');
    const useCluster = useClusterCheckbox ? useClusterCheckbox.checked : false;
    return useCluster ? 'stock_daily_all' : 'stock_daily';
  }

  function formatRestoreImportSummary(importResult) {
    if (!importResult || typeof importResult !== 'object') {
      return '';
    }

    const summaryParts = [];
    if (importResult.batch_count) {
      summaryParts.push(`分 ${importResult.batch_count} 批导入`);
    }
    if (importResult.row_count) {
      summaryParts.push(`导入 ${importResult.row_count} 行`);
    }

    return summaryParts.join('，');
  }

  async function runRestoreAllTask({
    path,
    tableName,
    dataType,
    statusElement,
    progressContainer,
    progressBar,
    progressText,
    buttons,
    initialMessage,
    showMergedFile = false
  }) {
    if (!path) {
      toast(`请输入${dataType}备份路径`);
      return;
    }

    buttons.forEach(button => {
      if (button) button.disabled = true;
    });

    statusElement.textContent = '正在执行全量恢复...';
    progressContainer.style.display = 'block';
    progressBar.style.width = '20%';
    progressText.textContent = '20% (准备中)';

    addLogEntry('', `开始全量恢复${dataType}，路径: ${path}`, 'info', null, null, dataType);
    addLogEntry('', initialMessage, 'info', null, null, dataType);

    try {
      const response = await fetch(`${API_BASE}/api/restore/process_all/`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ path, table_name: tableName })
      });

      progressBar.style.width = '80%';
      progressText.textContent = '80% (导入中)';

      const result = await response.json();
      if (!response.ok || !result.success) {
        throw new Error(result.message || `API请求失败: ${response.status}`);
      }

      if (showMergedFile) {
        displayStockList(['all.csv']);
      }

      const importSummary = formatRestoreImportSummary(result.import_result);

      addLogEntry(
        'all',
        `已生成 ${result.merged_file || 'all.csv'}`,
        'info',
        `合并 ${result.merged_file_count || 0} 个文件，共 ${result.merged_row_count || 0} 行${result.normalized_file_count ? `，标准化 ${result.normalized_file_count} 个异构文件` : ''}${importSummary ? `，${importSummary}` : ''}`,
        'success',
        dataType
      );

      progressBar.style.width = '100%';
      progressText.textContent = '100% (已完成)';
      statusElement.textContent = importSummary ? `全量恢复完成（${importSummary}）！` : '全量恢复完成！';

      const summaryMessage = result.message || '全量恢复成功';
      const resultDetail = importSummary ? `导入表: ${tableName}，${importSummary}` : `导入表: ${tableName}`;
      addLogEntry('', summaryMessage, 'success', resultDetail, 'success', dataType);
      toast(importSummary ? `${summaryMessage}（${importSummary}）` : summaryMessage);

      setTimeout(() => {
        progressContainer.style.display = 'none';
      }, 1000);
    } catch (error) {
      console.error(`${dataType}全量恢复失败:`, error);
      statusElement.textContent = '全量恢复失败！';
      addLogEntry('', `全量恢复过程中发生错误: ${error.message}`, 'error', null, null, dataType);
      toast(`${dataType}全量恢复失败: ${error.message}`);
    } finally {
      setTimeout(() => {
        buttons.forEach(button => {
          if (button) button.disabled = false;
        });
        statusElement.textContent = '就绪';
      }, 3000);
    }
  }
  
  if (restoreBtn && backupFileName) {
    restoreBtn.addEventListener('click', async () => {
      try {
        const path = backupFileName.value.trim();
        if (!path) {
          toast('请输入备份路径');
          return;
        }
        
        // 重置UI
        resetUI();
        
        restoreBtn.disabled = true;
        restoreStatus.textContent = '正在执行恢复...';
        
        // 添加开始日志
        addLogEntry('', `开始恢复数据库，路径: ${path}`, 'info');
        addLogEntry('', '正在查询路径下的股票文件...', 'info');
        
        // 调用后端API，传递路径并获取股票代码列表
        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path })
        });
        
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个股票代码`, 'info');
          
          // 显示股票列表
          displayStockList(data.stock_codes);
          
          // 显示进度条
          restoreProgressContainer.style.display = 'block';
          
          const tableName = getStockRestoreTableName();
          
          // 对每个股票代码调用API进行恢复
          const totalStocks = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          
          for (let i = 0; i < totalStocks; i++) {
            const code = data.stock_codes[i];
            
            // 添加开始处理日志，保存返回的日志条目引用
            const logEntry = addLogEntry(code, '开始恢复数据...', 'info');
            
            try {
              // 调用恢复API，添加表名参数
              const stockResponse = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code: code, path: path, table_name: tableName })
              });
              
              if (stockResponse.ok) {
                const result = await stockResponse.json();
                // 更新同一个日志条目，添加结果信息
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                // 更新同一个日志条目，添加警告信息
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${stockResponse.status}`, 'warning');
                failCount++;
              }
            } catch (stockError) {
              // 更新同一个日志条目，添加错误信息
              updateLogEntry(logEntry, `恢复失败: ${stockError.message}`, 'error');
              failCount++;
            }
            
            // 更新进度条
            const progress = Math.round(((i + 1) / totalStocks) * 100);
            restoreProgressBar.style.width = `${progress}%`;
            restoreProgressText.textContent = `${progress}% (${i + 1}/${totalStocks})`;
          }
          
          // 添加总结日志
          restoreStatus.textContent = '恢复完成！';
          const summaryMessage = `所有股票处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${totalStocks}`;
          addLogEntry('', summaryMessage, failCount > 0 ? 'warning' : 'success');
          
          // 隐藏进度条
          setTimeout(() => {
            restoreProgressContainer.style.display = 'none';
          }, 1000);
          
          toast(summaryMessage);
        } else {
        addLogEntry('', '未找到股票代码文件或路径不存在', 'warning', null, null, '股票');
        restoreStatus.textContent = '恢复完成';
      }
      
    } catch (error) {
      console.error('恢复失败:', error);
      restoreStatus.textContent = '恢复失败！';
      addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, '股票');
      toast(`恢复失败: ${error.message}`);
    } finally {
      setTimeout(() => {
        restoreBtn.disabled = false;
        restoreStatus.textContent = '就绪';
      }, 3000);
    }
  });
}

  if (restoreAllBtn && backupFileName) {
    restoreAllBtn.addEventListener('click', async () => {
      try {
        const path = backupFileName.value.trim();
        if (!path) {
          toast('请输入备份路径');
          return;
        }

        resetUI();

        restoreBtn.disabled = true;
        restoreAllBtn.disabled = true;
        restoreStatus.textContent = '正在执行全量恢复...';
        restoreProgressContainer.style.display = 'block';
        restoreProgressBar.style.width = '20%';
        restoreProgressText.textContent = '20% (准备中)';

        addLogEntry('', `开始全量恢复数据库，路径: ${path}`, 'info');
        addLogEntry('', '正在合并目录下的股票 CSV 为 all.csv ...', 'info');

        const tableName = getStockRestoreTableName();
        const response = await fetch(`${API_BASE}/api/restore/process_all/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path, table_name: tableName })
        });

        restoreProgressBar.style.width = '80%';
        restoreProgressText.textContent = '80% (导入中)';

        const result = await response.json();

        if (!response.ok || !result.success) {
          throw new Error(result.message || `API请求失败: ${response.status}`);
        }

        displayStockList(['all.csv']);
        addLogEntry(
          'all',
          `已生成 ${result.merged_file || 'all.csv'}`,
          'info',
          `合并 ${result.merged_file_count || 0} 个文件，共 ${result.merged_row_count || 0} 行${result.normalized_file_count ? `，标准化 ${result.normalized_file_count} 个异构文件` : ''}`,
          'success'
        );

        restoreProgressBar.style.width = '100%';
        restoreProgressText.textContent = '100% (已完成)';
        restoreStatus.textContent = '全量恢复完成！';

        const summaryMessage = result.message || '全量恢复成功';
        addLogEntry('', summaryMessage, 'success', `导入表: ${tableName}`, 'success');
        toast(summaryMessage);

        setTimeout(() => {
          restoreProgressContainer.style.display = 'none';
        }, 1000);
      } catch (error) {
        console.error('全量恢复失败:', error);
        restoreStatus.textContent = '全量恢复失败！';
        addLogEntry('', `全量恢复过程中发生错误: ${error.message}`, 'error', null, null, '股票');
        toast(`全量恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          restoreBtn.disabled = false;
          restoreAllBtn.disabled = false;
          restoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  // 一键装载：把「合并追加目录 -> 生成 all.csv -> 导入 ClickHouse」串成一次操作。
  // 原先这三步要在页面上分别手工触发，增量数据会一直堆在 daily_append 目录里。
  if (pipelineBtn && backupFileName) {
    pipelineBtn.addEventListener('click', async () => {
      const mainPath = (backupFileName.value.trim() || 'data/daily').replace(/[\\/]+$/, '');
      const tableName = getStockRestoreTableName();
      // 只有日线数据有 append 暂存目录；其他数据集（如复权因子）是原地覆盖写出，
      // 主目录即数据目录，传相同路径让后端跳过合并阶段。
      const appendPath = mainPath.endsWith('daily')
        ? `${mainPath}_append`
        : mainPath;

      if (!confirm(`将对 ${mainPath} 执行「合并 -> 打包 -> 导入 ${tableName}」，确定继续吗？`)) {
        return;
      }

      const stageLabels = {
        queued: '排队中…',
        merging: '阶段 1/3：合并追加目录',
        packing: '阶段 2/3：打包 all.csv',
        importing: '阶段 3/3：导入 ClickHouse',
      };
      const addPipelineLog = (message, color) => {
        if (!pipelineLog) return;
        pipelineLog.innerHTML += `<div style="color:${color || '#555'}">${message}</div>`;
        pipelineLog.scrollTop = pipelineLog.scrollHeight;
      };

      pipelineBtn.disabled = true;
      pipelineBtn.innerHTML = '<i class="ri-loader-2-line ri-spin" style="margin-right: 6px;"></i>装载中…';
      if (restoreStatus) restoreStatus.textContent = '装载中…';
      if (pipelineProgressContainer) pipelineProgressContainer.style.display = 'block';
      if (pipelineLog) pipelineLog.innerHTML = '';
      if (pipelineProgressBar) pipelineProgressBar.style.width = '0%';
      if (pipelineProgressText) pipelineProgressText.textContent = '0%';

      let lastStage = null;
      let lastCode = null;
      try {
        const startResponse = await fetch(`${API_BASE}/api/restore/run_pipeline/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ main_path: mainPath, append_path: appendPath, table_name: tableName })
        });
        const startData = await startResponse.json();
        if (!startResponse.ok || !startData.success || !startData.job) {
          throw new Error(startData.message || '启动装载失败');
        }

        let job = startData.job;
        addPipelineLog(`已启动装载任务（${tableName}）`, '#52c41a');

        while (job.status === 'queued' || job.status === 'running') {
          const percent = Math.min(100, Number(job.percent) || 0);
          if (pipelineProgressBar) pipelineProgressBar.style.width = `${percent}%`;
          if (pipelineProgressText) pipelineProgressText.textContent = `${percent}%`;
          if (pipelineStageText) pipelineStageText.textContent = stageLabels[job.stage] || job.stage || '处理中…';

          if (job.stage !== lastStage) {
            lastStage = job.stage;
            if (stageLabels[job.stage]) addPipelineLog(stageLabels[job.stage], '#1677ff');
          }
          if (job.stage === 'merging' && job.current_code && job.current_code !== lastCode) {
            lastCode = job.current_code;
            addPipelineLog(`正在合并 ${job.current_code}…（${job.completed}/${job.total}）`);
          }

          await new Promise(resolve => setTimeout(resolve, 800));
          const statusResponse = await fetch(`${API_BASE}/api/restore/pipeline/status?job_id=${encodeURIComponent(job.job_id)}`);
          const statusData = await statusResponse.json();
          if (!statusResponse.ok || !statusData.success || !statusData.job) {
            throw new Error(statusData.message || '读取装载进度失败');
          }
          job = statusData.job;
        }

        if (pipelineProgressBar) pipelineProgressBar.style.width = '100%';
        if (pipelineProgressText) pipelineProgressText.textContent = '100%';

        if (job.status === 'failed') {
          if (pipelineStageText) pipelineStageText.textContent = '装载失败';
          addPipelineLog(`装载失败：${job.error || '未知错误'}`, '#cf1322');
          if (restoreStatus) restoreStatus.textContent = '装载失败';
          toast(`装载失败: ${job.error || '未知错误'}`);
        } else {
          if (pipelineStageText) pipelineStageText.textContent = '装载完成';
          if (job.total_new_lines) addPipelineLog(`合并新增 ${job.total_new_lines} 行`, '#52c41a');
          if (job.merged_file_count) addPipelineLog(`打包 ${job.merged_file_count} 个文件，共 ${job.merged_row_count} 行`, '#52c41a');
          addPipelineLog(`导入完成：${tableName}`, '#52c41a');
          if (job.failed_count) addPipelineLog(`有 ${job.failed_count} 个股票合并失败`, '#cf1322');
          if (restoreStatus) restoreStatus.textContent = '装载完成！';
          toast('装载完成');
        }
        addLogEntry('', `一键装载完成（${tableName}）`, job.status === 'failed' ? 'error' : 'success', null, null, '股票');
      } catch (error) {
        console.error('一键装载失败:', error);
        if (pipelineStageText) pipelineStageText.textContent = '装载失败';
        addPipelineLog(`发生错误：${error.message}`, '#cf1322');
        if (restoreStatus) restoreStatus.textContent = '装载失败！';
        addLogEntry('', `一键装载过程中发生错误: ${error.message}`, 'error', null, null, '股票');
        toast(`一键装载失败: ${error.message}`);
      } finally {
        pipelineBtn.disabled = false;
        pipelineBtn.innerHTML = '<i class="ri-flashlight-line" style="margin-right: 6px;"></i>一键装载';
        setTimeout(() => { if (restoreStatus) restoreStatus.textContent = '就绪'; }, 3000);
      }
    });
  }

  // 申万数据恢复功能
  if (swRestoreBtn && swBackupFileName) {
    swRestoreBtn.addEventListener('click', async () => {
      try {
        const path = swBackupFileName.value.trim();
        if (!path) {
          toast('请输入申万数据备份路径');
          return;
        }
        
        swRestoreBtn.disabled = true;
        swRestoreStatus.textContent = '正在执行恢复...';
        
        // 添加开始日志
        addLogEntry('', `开始恢复申万数据，路径: ${path}`, 'info', null, null, '申万');
        addLogEntry('', '正在查询路径下的申万指数文件...', 'info', null, null, '申万');
        
        // 调用后端API，传递路径并获取申万指数代码列表
        const response = await fetch(`${API_BASE}/api/restore/get_sw_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path })
        });
        
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个申万指数代码`, 'info', null, null, '申万');
          
          // 显示进度条
          swRestoreProgressContainer.style.display = 'block';
          
          // 对每个申万指数代码调用API进行恢复
          const totalCodes = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          
          for (let i = 0; i < totalCodes; i++) {
            const code = data.stock_codes[i];
            
            // 添加开始处理日志，保存返回的日志条目引用
            const logEntry = addLogEntry(code, '开始恢复数据...', 'info', null, null, '申万');
            
            try {
              // 调用恢复API
              const swResponse = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code: code, path: path,table_name: 'sw_index' })
              });
              
              if (swResponse.ok) {
                const result = await swResponse.json();
                // 更新同一个日志条目，添加结果信息
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                // 更新同一个日志条目，添加警告信息
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${swResponse.status}`, 'warning');
                failCount++;
              }
            } catch (swError) {
              // 更新同一个日志条目，添加错误信息
              updateLogEntry(logEntry, `恢复失败: ${swError.message}`, 'error');
              failCount++;
            }
            
            // 更新进度条
            const progress = Math.round(((i + 1) / totalCodes) * 100);
            swRestoreProgressBar.style.width = `${progress}%`;
            swRestoreProgressText.textContent = `${progress}% (${i + 1}/${totalCodes})`;
          }
          
          // 添加总结日志
          swRestoreStatus.textContent = '恢复完成！';
          const summaryMessage = `所有申万数据处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${totalCodes}`;
          addLogEntry('', summaryMessage, failCount > 0 ? 'warning' : 'success', null, null, '申万');
          
          // 隐藏进度条
          setTimeout(() => {
            swRestoreProgressContainer.style.display = 'none';
          }, 1000);
          
          toast(summaryMessage);
        } else {
          addLogEntry('', '未找到申万指数文件或路径不存在', 'warning', null, null, '申万');
          swRestoreStatus.textContent = '恢复完成';
        }
        
      } catch (error) {
        console.error('申万数据恢复失败:', error);
        swRestoreStatus.textContent = '恢复失败！';
        addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, '申万');
        toast(`申万数据恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          swRestoreBtn.disabled = false;
          swRestoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  if (swRestoreAllBtn && swBackupFileName) {
    swRestoreAllBtn.addEventListener('click', async () => {
      await runRestoreAllTask({
        path: swBackupFileName.value.trim(),
        tableName: 'sw_index',
        dataType: '申万数据',
        statusElement: swRestoreStatus,
        progressContainer: swRestoreProgressContainer,
        progressBar: swRestoreProgressBar,
        progressText: swRestoreProgressText,
        buttons: [swRestoreBtn, swRestoreAllBtn],
        initialMessage: '正在合并目录下的申万指数 CSV 为 all.csv ...'
      });
    });
  }
  
  // 复权因子数据恢复功能
  const adjustFactorRestoreBtn = qs('#adjustFactorRestoreBtn');
  const adjustFactorRestoreAllBtn = qs('#adjustFactorRestoreAllBtn');
  const adjustFactorBackupFileName = qs('#adjustFactorBackupFileName');
  const adjustFactorRestoreStatus = qs('#adjustFactorRestoreStatus');
  const adjustFactorRestoreProgressContainer = qs('#adjustFactorRestoreProgressContainer');
  const adjustFactorRestoreProgressBar = qs('#adjustFactorRestoreProgressBar');
  const adjustFactorRestoreProgressText = qs('#adjustFactorRestoreProgressText');
  
  if (adjustFactorRestoreBtn && adjustFactorBackupFileName) {
    adjustFactorRestoreBtn.addEventListener('click', async () => {
      try {
        const path = adjustFactorBackupFileName.value.trim();
        if (!path) {
          toast('请输入复权因子数据备份路径');
          return;
        }
        
        adjustFactorRestoreBtn.disabled = true;
        adjustFactorRestoreStatus.textContent = '正在执行恢复...';
        
        // 添加开始日志
        addLogEntry('', `开始恢复复权因子数据，路径: ${path}`, 'info', null, null, '复权因子');
        addLogEntry('', '正在查询路径下的复权因子文件...', 'info', null, null, '复权因子');
        
        // 调用后端API，传递路径并获取复权因子代码列表
        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path })
        });
        
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个复权因子代码`, 'info', null, null, '复权因子');
          
          // 显示进度条
          adjustFactorRestoreProgressContainer.style.display = 'block';
          
          // 对每个复权因子代码调用API进行恢复
          const totalCodes = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          
          for (let i = 0; i < totalCodes; i++) {
            const code = data.stock_codes[i];
            
            // 添加开始处理日志，保存返回的日志条目引用
            const logEntry = addLogEntry(code, '开始恢复复权因子数据...', 'info', null, null, '复权因子');
            
            try {
              // 调用恢复API
              const adjustResponse = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code: code, path: path, table_name: 'fq_factor' })
              });
              
              if (adjustResponse.ok) {
                const result = await adjustResponse.json();
                // 更新同一个日志条目，添加结果信息
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                // 更新同一个日志条目，添加警告信息
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${adjustResponse.status}`, 'warning');
                failCount++;
              }
            } catch (adjustError) {
              // 更新同一个日志条目，添加错误信息
              updateLogEntry(logEntry, `恢复失败: ${adjustError.message}`, 'error');
              failCount++;
            }
            
            // 更新进度条
            const progress = Math.round(((i + 1) / totalCodes) * 100);
            adjustFactorRestoreProgressBar.style.width = `${progress}%`;
            adjustFactorRestoreProgressText.textContent = `${progress}% (${i + 1}/${totalCodes})`;
          }
          
          // 添加总结日志
          adjustFactorRestoreStatus.textContent = '恢复完成！';
          const summaryMessage = `所有复权因子数据处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${totalCodes}`;
          addLogEntry('', summaryMessage, failCount > 0 ? 'warning' : 'success', null, null, '复权因子');
          
          // 隐藏进度条
          setTimeout(() => {
            adjustFactorRestoreProgressContainer.style.display = 'none';
          }, 1000);
          
          toast(summaryMessage);
        } else {
          addLogEntry('', '未找到复权因子文件或路径不存在', 'warning', null, null, '复权因子');
          adjustFactorRestoreStatus.textContent = '恢复完成';
        }
        
      } catch (error) {
        console.error('复权因子数据恢复失败:', error);
        adjustFactorRestoreStatus.textContent = '恢复失败！';
        addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, '复权因子');
        toast(`复权因子数据恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          adjustFactorRestoreBtn.disabled = false;
          adjustFactorRestoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  if (adjustFactorRestoreAllBtn && adjustFactorBackupFileName) {
    adjustFactorRestoreAllBtn.addEventListener('click', async () => {
      await runRestoreAllTask({
        path: adjustFactorBackupFileName.value.trim(),
        tableName: 'fq_factor',
        dataType: '复权因子',
        statusElement: adjustFactorRestoreStatus,
        progressContainer: adjustFactorRestoreProgressContainer,
        progressBar: adjustFactorRestoreProgressBar,
        progressText: adjustFactorRestoreProgressText,
        buttons: [adjustFactorRestoreBtn, adjustFactorRestoreAllBtn],
        initialMessage: '正在合并目录下的复权因子 CSV 为 all.csv ...'
      });
    });
  }

  // 财务数据恢复功能
  const financialRestoreBtn = qs('#financialRestoreBtn');
  const financialRestoreAllBtn = qs('#financialRestoreAllBtn');
  const financialBackupFileName = qs('#financialBackupFileName');
  const financialRestoreStatus = qs('#financialRestoreStatus');
  const financialRestoreProgressContainer = qs('#financialRestoreProgressContainer');
  const financialRestoreProgressBar = qs('#financialRestoreProgressBar');
  const financialRestoreProgressText = qs('#financialRestoreProgressText');
  
  if (financialRestoreBtn && financialBackupFileName) {
    financialRestoreBtn.addEventListener('click', async () => {
      try {
        const path = financialBackupFileName.value.trim();
        if (!path) {
          toast('请输入财务数据备份路径');
          return;
        }
        
        financialRestoreBtn.disabled = true;
        financialRestoreStatus.textContent = '正在执行恢复...';
        
        // 添加开始日志
        addLogEntry('', `开始恢复财务数据，路径: ${path}`, 'info', null, null, '财务');
        addLogEntry('', '正在查询路径下的财务文件...', 'info', null, null, '财务');
        
        // 调用后端API，传递路径并获取财务代码列表
        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path })
        });
        
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个财务代码`, 'info', null, null, '财务');
          
          // 显示进度条
          financialRestoreProgressContainer.style.display = 'block';
          
          // 对每个财务代码调用API进行恢复
          const totalCodes = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          
          for (let i = 0; i < totalCodes; i++) {
            const code = data.stock_codes[i];
            
            // 添加开始处理日志，保存返回的日志条目引用
            const logEntry = addLogEntry(code, '开始恢复财务数据...', 'info', null, null, '财务');
            
            try {
              // 调用恢复API
              const financialResponse = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code: code, path: path, table_name: 'stock_fin' })
              });
              
              if (financialResponse.ok) {
                const result = await financialResponse.json();
                // 更新同一个日志条目，添加结果信息
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                // 更新同一个日志条目，添加警告信息
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${financialResponse.status}`, 'warning');
                failCount++;
              }
            } catch (financialError) {
              // 更新同一个日志条目，添加错误信息
              updateLogEntry(logEntry, `恢复失败: ${financialError.message}`, 'error');
              failCount++;
            }
            
            // 更新进度条
            const progress = Math.round(((i + 1) / totalCodes) * 100);
            financialRestoreProgressBar.style.width = `${progress}%`;
            financialRestoreProgressText.textContent = `${progress}% (${i + 1}/${totalCodes})`;
          }
          
          // 添加总结日志
          financialRestoreStatus.textContent = '恢复完成！';
          const summaryMessage = `所有财务数据处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${totalCodes}`;
          addLogEntry('', summaryMessage, failCount > 0 ? 'warning' : 'success', null, null, '财务');
          
          // 隐藏进度条
          setTimeout(() => {
            financialRestoreProgressContainer.style.display = 'none';
          }, 1000);
          
          toast(summaryMessage);
        } else {
          addLogEntry('', '未找到财务文件或路径不存在', 'warning', null, null, '财务');
          financialRestoreStatus.textContent = '恢复完成';
        }
        
      } catch (error) {
        console.error('财务数据恢复失败:', error);
        financialRestoreStatus.textContent = '恢复失败！';
        addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, '财务');
        toast(`财务数据恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          financialRestoreBtn.disabled = false;
          financialRestoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  if (financialRestoreAllBtn && financialBackupFileName) {
    financialRestoreAllBtn.addEventListener('click', async () => {
      await runRestoreAllTask({
        path: financialBackupFileName.value.trim(),
        tableName: 'stock_fin',
        dataType: '财务数据',
        statusElement: financialRestoreStatus,
        progressContainer: financialRestoreProgressContainer,
        progressBar: financialRestoreProgressBar,
        progressText: financialRestoreProgressText,
        buttons: [financialRestoreBtn, financialRestoreAllBtn],
        initialMessage: '正在合并目录下的财务 CSV 为 all.csv ...'
      });
    });
  }
  
  // 指数成份恢复容器交互逻辑
  const indexComponentsFileName = document.getElementById('indexComponentsFileName');
  const indexComponentsRestoreBtn = document.getElementById('indexComponentsRestoreBtn');
  const indexComponentsRestoreAllBtn = document.getElementById('indexComponentsRestoreAllBtn');
  const indexComponentsRestoreStatus = document.getElementById('indexComponentsRestoreStatus');
  const indexComponentsRestoreProgressContainer = document.getElementById('indexComponentsRestoreProgressContainer');
  const indexComponentsRestoreProgressBar = document.getElementById('indexComponentsRestoreProgressBar');
  const indexComponentsRestoreProgressText = document.getElementById('indexComponentsRestoreProgressText');
  
  if (indexComponentsRestoreBtn && indexComponentsFileName) {
    indexComponentsRestoreBtn.addEventListener('click', async () => {
      try {
        const path = indexComponentsFileName.value.trim();
        if (!path) {
          toast('请输入指数成份数据路径');
          return;
        }
        
        indexComponentsRestoreBtn.disabled = true;
        indexComponentsRestoreStatus.textContent = '正在执行恢复...';
        
        // 添加开始日志
        addLogEntry('', `开始恢复指数成份，路径: ${path}`, 'info', null, null, '指数成份恢复');
        
        // 调用后端API，传递路径并获取指数代码列表
        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path: path })
        });
        
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        
        const data = await response.json();
        
        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个指数代码`, 'info', null, null, '指数成份恢复');
          
          // 显示进度条
          indexComponentsRestoreProgressContainer.style.display = 'block';
          
          // 对每个指数代码调用API进行恢复
          const totalCodes = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          
          for (let i = 0; i < totalCodes; i++) {
            const code = data.stock_codes[i];
            
            // 添加开始处理日志
            const logEntry = addLogEntry(code, '开始恢复指数成份...', 'info', null, null, '指数成份恢复');
            
            try {
              // 调用恢复API - 使用现有的RestoreStockData API，传递正确的table_name
              const restoreResponse = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: {
                  'Content-Type': 'application/json'
                },
                body: JSON.stringify({ code: code, path: path, table_name: 'stock_index' })
              });
              
              if (restoreResponse.ok) {
                const result = await restoreResponse.json();
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${restoreResponse.status}`, 'warning');
                failCount++;
              }
            } catch (restoreError) {
              updateLogEntry(logEntry, `恢复失败: ${restoreError.message}`, 'error');
              failCount++;
            }
            
            // 更新进度条
            const progress = Math.round(((i + 1) / totalCodes) * 100);
            indexComponentsRestoreProgressBar.style.width = `${progress}%`;
            indexComponentsRestoreProgressText.textContent = `${progress}% (${i + 1}/${totalCodes})`;
          }
          
          // 添加总结日志
          indexComponentsRestoreStatus.textContent = '恢复完成！';
          const summaryMessage = `所有指数成份恢复完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${totalCodes}`;
          addLogEntry('', summaryMessage, failCount > 0 ? 'warning' : 'success', null, null, '指数成份恢复');
          
          // 隐藏进度条
          setTimeout(() => {
            indexComponentsRestoreProgressContainer.style.display = 'none';
          }, 1000);
          
          toast(summaryMessage);
        } else {
          addLogEntry('', '未找到指数成份文件或路径不存在', 'warning', null, null, '指数成份恢复');
          indexComponentsRestoreStatus.textContent = '恢复完成';
        }
        
      } catch (error) {
        console.error('指数成份恢复失败:', error);
        indexComponentsRestoreStatus.textContent = '恢复失败！';
        addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, '指数成份恢复');
        toast(`指数成份恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          indexComponentsRestoreBtn.disabled = false;
          indexComponentsRestoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  if (indexComponentsRestoreAllBtn && indexComponentsFileName) {
    indexComponentsRestoreAllBtn.addEventListener('click', async () => {
      await runRestoreAllTask({
        path: indexComponentsFileName.value.trim(),
        tableName: 'stock_index',
        dataType: '指数成份',
        statusElement: indexComponentsRestoreStatus,
        progressContainer: indexComponentsRestoreProgressContainer,
        progressBar: indexComponentsRestoreProgressBar,
        progressText: indexComponentsRestoreProgressText,
        buttons: [indexComponentsRestoreBtn, indexComponentsRestoreAllBtn],
        initialMessage: '正在合并目录下的指数成份 CSV 为 all.csv ...'
      });
    });
  }

  // 模拟恢复过程的函数
  async function simulateRestoreProcess(fileName) {
    // 模拟不同阶段的恢复过程
    const steps = [
      `开始验证备份文件: ${fileName}`,
      '连接到数据库...',
      '备份文件验证通过',
      '准备恢复环境...',
      '开始数据恢复...',
      '正在恢复表结构...',
      '正在恢复数据...',
      '正在重建索引...',
      '恢复完成，正在验证数据一致性...',
      '数据一致性验证通过'
    ];
    
    for (let i = 0; i < steps.length; i++) {
      restoreLog.innerHTML += steps[i] + '<br>';
      // 模拟每一步的延迟
      await new Promise(resolve => setTimeout(resolve, 500 + Math.random() * 800));
    }
  }
  
  // 监听侧边栏切换到数据库备份恢复标签
  const dbTab = document.querySelector('.sidebar .tab[data-target="database"]');
  if (dbTab) {
    dbTab.addEventListener('click', () => {
      console.log('切换到数据库备份恢复标签');
    });
  }

  // ---- 引导式流程桥接层 ----
  // 界面已改为「选数据源 -> 选方式 -> 开始恢复」。这里只负责把用户的两次选择
  // 翻译成对既有按钮的 click()，恢复逻辑本身（上面那一千多行）完全不动。
  // 每个数据源的「开始恢复」映射到它的原按钮：
  //   方式 all / pipeline -> 全量恢复 / 一键装载；方式 perFile -> 执行恢复。
  const RESTORE_BRIDGE = {
    stock: {
      run: '#stockRestoreRun',
      modeInput: 'input[name="stockMode"]',
      actions: { pipeline: '#pipelineBtn', all: '#restoreAllBtn', perFile: '#restoreBtn' },
    },
    sw: {
      run: '#swRestoreRun',
      modeInput: 'input[name="swMode"]',
      actions: { all: '#swRestoreAllBtn', perFile: '#swRestoreBtn' },
    },
    adjustFactor: {
      run: '#adjustFactorRestoreRun',
      modeInput: 'input[name="adjustFactorMode"]',
      actions: { all: '#adjustFactorRestoreAllBtn', perFile: '#adjustFactorRestoreBtn' },
    },
    financial: {
      run: '#financialRestoreRun',
      modeInput: 'input[name="financialMode"]',
      actions: { all: '#financialRestoreAllBtn', perFile: '#financialRestoreBtn' },
    },
    indexComponents: {
      run: '#indexComponentsRestoreRun',
      modeInput: 'input[name="indexComponentsMode"]',
      actions: { all: '#indexComponentsRestoreAllBtn', perFile: '#indexComponentsRestoreBtn' },
    },
  };

  // 数据源切换：一次只显示一个面板
  const restoreChips = document.querySelectorAll('.restore-chip');
  const restorePanels = document.querySelectorAll('.restore-panel');
  restoreChips.forEach((chip) => {
    chip.addEventListener('click', () => {
      const source = chip.dataset.source;
      restoreChips.forEach((c) => {
        const on = c === chip;
        c.classList.toggle('active', on);
        c.setAttribute('aria-selected', on ? 'true' : 'false');
      });
      restorePanels.forEach((panel) => {
        panel.classList.toggle('active', panel.dataset.source === source);
      });
    });
  });

  // 「开始恢复」-> 触发对应方式的原按钮
  Object.entries(RESTORE_BRIDGE).forEach(([source, cfg]) => {
    const runBtn = document.querySelector(cfg.run);
    if (!runBtn) return;
    runBtn.addEventListener('click', () => {
      const checked = document.querySelector(`${cfg.modeInput}:checked`);
      const mode = checked ? checked.value : Object.keys(cfg.actions)[0];
      const target = document.querySelector(cfg.actions[mode] || cfg.actions.all);
      if (!target) {
        toast('未找到对应的恢复操作');
        return;
      }
      target.click();
    });
  });
})();

// 全局函数 - 下载备份文件（功能待实现）
function downloadBackup(backupId) {
  toast('备份下载功能尚未实现，后端API待开发');
}

// 全局函数 - 删除备份文件
function deleteBackup(backupId) {
  if (confirm(`确定要删除备份文件 ${backupId} 吗？`)) {
    console.log(`删除备份文件: ${backupId}`);
    
    // 找到并删除表格行
    const rows = document.querySelectorAll('#backupTable tr');
    for (let row of rows) {
      if (row.cells[0].textContent === backupId) {
        row.remove();
        break;
      }
    }
    
    toast(`备份文件 ${backupId} 已删除`);
  }
}

// 股票数据同步功能实现
(function initStockSyncButton() {
    // 暴露到全局：文件末尾的 DOMContentLoaded 通过 window.initStockSyncButton 再次
    // 初始化该按钮。原先未暴露，该守卫恒为 false，重复初始化从未发生。
    window.initStockSyncButton = initStockSyncButton;
    console.log('[股票同步] 初始化股票数据同步按钮...');
    const startBtn = document.getElementById('startStockSyncBtn');
    console.log('[股票同步] 按钮元素:', startBtn);
    
    if (startBtn) {
        startBtn.addEventListener('click', async () => {
            console.log('[股票同步] 按钮被点击了！');
            // 获取输入框中的路径
            const mainPathInput = document.getElementById('stockMainDir');
            const appendPathInput = document.getElementById('stockAdditionalDir');
            console.log('[股票同步] 输入框元素:', mainPathInput, appendPathInput);
            
            if (!mainPathInput || !appendPathInput) {
                toast('找不到路径输入框');
                return;
            }
            
            const mainPath = mainPathInput.value.trim();
            const appendPath = appendPathInput.value.trim();
            console.log('[股票同步] 输入的路径:', { mainPath, appendPath });
            
            // 验证输入
            if (!mainPath) {
                toast('请输入主目录路径');
                return;
            }
            
            if (!appendPath) {
                toast('请输入追加目录路径');
                return;
            }
            
            // 禁用按钮，显示加载状态
            startBtn.disabled = true;
            startBtn.innerHTML = '<i class="ri-loader-2-line ri-spin"></i> 同步中...';
            
            try {
                // 调用后端API
                const requestUrl = `${API_BASE}/api/restore/merge/`;
                const requestBody = JSON.stringify({
                    main_path: mainPath,
                    append_path: appendPath
                });
                console.log('[股票同步] 准备发送API请求');
                console.log('[股票同步] 请求URL:', requestUrl);
                console.log('[股票同步] 请求体:', requestBody);
                
                const response = await fetch(requestUrl, {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                    },
                    body: requestBody
                });
                console.log('[股票同步] API请求已发送，响应状态:', response.status);
                console.log('[股票同步] 响应详情:', response);
                
                if (!response.ok) {
                    throw new Error(`HTTP error! status: ${response.status}`);
                }
                
                const data = await response.json();
                
                if (data.success) {
                    toast(`同步成功！找到 ${data.total_count} 个股票代码`);
                    
                    // 显示股票代码列表（可以根据需要进行格式化展示）
                    console.log('股票代码列表:', data.stock_codes);
                    
                    // 确保有显示区域，如果不存在则创建
                    let resultArea = document.getElementById('stockSyncResult');
                    if (!resultArea) {
                        // 创建结果显示区域
                        resultArea = document.createElement('div');
                        resultArea.id = 'stockSyncResult';
                        resultArea.className = 'stock-sync-result';
                        
                        // 添加明确的样式，确保可见
                        resultArea.style.display = 'block';
                        resultArea.style.marginTop = '16px';
                        resultArea.style.padding = '16px';
                        resultArea.style.backgroundColor = '#f8f9fa';
                        resultArea.style.border = '1px solid #ddd';
                        resultArea.style.borderRadius = '6px';
                        resultArea.style.zIndex = '100';
                        
                        // 查找放置位置 - 尝试放在同步按钮下方的容器中
                        const startBtn = document.getElementById('startStockSyncBtn');
                        if (startBtn && startBtn.parentNode) {
                            // 放在按钮的父容器的末尾，确保在按钮之后
                            startBtn.parentNode.appendChild(resultArea);
                        } else {
                            // 否则找到stock-sync标签容器并放置在内部
                            const stockSyncTab = document.getElementById('stock-sync');
                            if (stockSyncTab) {
                                stockSyncTab.appendChild(resultArea);
                            } else {
                                // 最后方案：放在body末尾
                                document.body.appendChild(resultArea);
                            }
                        }
                    }
                    // 确保元素可见
                    resultArea.style.display = 'block';
                    
                    // 设置结果区域内容
                    resultArea.innerHTML = `
                        <div class="sync-result">
                            <div class="result-summary">
                                <h3>同步结果</h3>
                                <div style="display: flex; gap: 20px; margin-top: 12px; background: #f0f7ff; padding: 12px; border-radius: 6px; border: 1px solid #d0e3ff;">
                                    <p style="margin: 0; color: var(--primary); font-weight: 500;">主目录文件数: ${data.main_path_count}</p>
                                    <p style="margin: 0; color: var(--primary); font-weight: 500;">追加目录文件数: ${data.append_path_count}</p>
                                    <p style="margin: 0; color: var(--primary); font-weight: 500;">合并后文件数: ${data.total_count}</p>
                                </div>
                            </div>
                            <div class="stock-codes">
                                <h4>股票代码列表:</h4>
                                <div class="code-grid stats-container overflow-auto" style="max-height: 150px; font-size: 11px; line-height: 1.4; white-space: pre-wrap; word-break: break-all; margin-top: 10px;">${data.stock_codes.slice(0, 100).join(', ')}</div>
                                ${data.stock_codes.length > 100 ? `<p class="more-codes">...等${data.stock_codes.length}个股票代码</p>` : ''}
                            </div>
                            <div class="merge-actions">
                                <button id="startMergeBtn" class="btn btn-primary">
                                    开始合并所有股票数据
                                </button>
                                <div id="mergeProgress" class="progress-container" style="display: none;">
                                    <div class="progress-info">
                                        <span>合并进度</span>
                                        <span class="progress-text">0/${data.stock_codes.length}</span>
                                    </div>
                                    <div class="progress-bar-wrapper">
                                        <div class="progress-bar"></div>
                                    </div>
                                </div>
                                <div id="mergeLog" class="merge-log"></div>
                                <div id="mergeStats" class="merge-stats" style="display: none;">
                                    <h4>合并统计</h4>
                                    <div class="stats-content">
                                        <p>总股票数: <span id="totalStocks">${data.stock_codes.length}</span></p>
                                        <p>成功数: <span id="successStocks" class="success">0</span></p>
                                        <p>失败数: <span id="failedStocks" class="error">0</span></p>
                                        <p>新增行数: <span id="totalNewLines">0</span></p>
                                        <p>过滤重复行数: <span id="totalDuplicateLines">0</span></p>
                                    </div>
                                </div>
                            </div>
                        </div>
                    `;
                    
                    // 添加合并按钮点击事件
                    const mergeBtn = document.getElementById('startMergeBtn');
                    const progressContainer = document.getElementById('mergeProgress');
                    const progressBar = progressContainer.querySelector('.progress-bar');
                    const progressText = progressContainer.querySelector('.progress-text');
                    const mergeLog = document.getElementById('mergeLog');
                    const mergeStats = document.getElementById('mergeStats');
                    const successStocksEl = document.getElementById('successStocks');
                    const failedStocksEl = document.getElementById('failedStocks');
                    const totalNewLinesEl = document.getElementById('totalNewLines');
                    const totalDuplicateLinesEl = document.getElementById('totalDuplicateLines');
                    
                    // 安全检查
                    if (mergeBtn && progressContainer && progressBar && progressText && mergeLog) {
                        mergeBtn.addEventListener('click', async () => {
                            // 确认合并操作
                            if (!confirm(`确定要合并 ${data.stock_codes.length} 个股票的数据吗？`)) {
                                return;
                            }
                            
                            // 禁用按钮，显示进度和统计
                            mergeBtn.disabled = true;
                            mergeBtn.innerHTML = '<i class="ri-loader-2-line ri-spin"></i> 合并中...';
                            progressContainer.style.display = 'block';
                            mergeStats.style.display = 'block';
                            mergeLog.innerHTML = '';
                            
                            try {
                                const startResponse = await fetch(`${API_BASE}/api/restore/merge/start`, {
                                        method: 'POST',
                                        headers: {
                                            'Content-Type': 'application/json',
                                        },
                                        body: JSON.stringify({
                                            main_path: mainPath,
                                            append_path: appendPath,
                                        })
                                    });
                                const startData = await startResponse.json();
                                if (!startResponse.ok || !startData.success || !startData.job) {
                                    throw new Error(startData.message || '启动批量合并失败');
                                }

                                let job = startData.job;
                                let lastCurrentCode = null;
                                const updateProgress = (currentJob) => {
                                    const progress = Math.min(100, Number(currentJob.percent) || 0);
                                    progressBar.style.width = `${progress}%`;
                                    progressText.textContent = `${currentJob.completed}/${currentJob.total}（${progress}%）`;
                                    if (successStocksEl) successStocksEl.textContent = currentJob.success_count || 0;
                                    if (failedStocksEl) failedStocksEl.textContent = currentJob.failed_count || 0;
                                    if (totalNewLinesEl) totalNewLinesEl.textContent = currentJob.total_new_lines || 0;
                                    if (totalDuplicateLinesEl) totalDuplicateLinesEl.textContent = currentJob.total_duplicate_lines || 0;
                                };
                                const addLog = (className, message) => {
                                    mergeLog.innerHTML += `<div class="log-item ${className}">${message}</div>`;
                                    mergeLog.scrollTop = mergeLog.scrollHeight;
                                };

                                updateProgress(job);
                                addLog('processing', `已启动批量合并，共 ${job.total} 个股票`);
                                while (job.status === 'queued' || job.status === 'running') {
                                    if (job.current_code && job.current_code !== lastCurrentCode) {
                                        lastCurrentCode = job.current_code;
                                        addLog('processing', `正在合并股票 ${job.current_code}...`);
                                    }
                                    updateProgress(job);
                                    await new Promise(resolve => setTimeout(resolve, 800));
                                    const statusResponse = await fetch(`${API_BASE}/api/restore/merge/status?job_id=${encodeURIComponent(job.job_id)}`);
                                    const statusData = await statusResponse.json();
                                    if (!statusResponse.ok || !statusData.success || !statusData.job) {
                                        throw new Error(statusData.message || '读取合并进度失败');
                                    }
                                    job = statusData.job;
                                }

                                updateProgress(job);
                                let resultMessage = `合并完成：成功 ${job.success_count} 个，失败 ${job.failed_count} 个`;
                                if (job.total_new_lines > 0) {
                                    resultMessage += `，新增 ${job.total_new_lines} 行数据，过滤 ${job.total_duplicate_lines} 行重复数据`;
                                }
                                if (job.failed_codes && job.failed_codes.length > 0) {
                                    resultMessage += `<br>失败的股票代码：${job.failed_codes.map(item => item.stock_code).join(', ')}`;
                                }
                                addLog(job.failed_count ? 'error' : 'summary', `<strong>${resultMessage}</strong>`);
                                toast(resultMessage.replace('<br>', '，'));
                            
                            } catch (error) {
                                console.error('股票合并过程中发生错误:', error);
                                mergeLog.innerHTML += `<div class="log-item error">合并过程中发生错误: ${error.message}</div>`;
                                toast(`合并过程中发生错误: ${error.message}`);
                            } finally {
                                // 恢复按钮状态
                                mergeBtn.disabled = false;
                                mergeBtn.innerHTML = '开始合并所有股票数据';
                            }
                        });
                    }
                    
                    // 添加基本样式
                    const styleId = 'stock-sync-styles';
                    if (!document.getElementById(styleId)) {
                        const style = document.createElement('style');
                        style.id = styleId;
                        style.textContent = `
                            .stock-sync-result {
                                margin-top: 20px;
                                padding: 20px;
                                background: #f8f9fa;
                                border-radius: 8px;
                                border: 1px solid #e9ecef;
                            }
                            .sync-result h3 {
                                margin-top: 0;
                                color: #343a40;
                            }
                            .result-summary p {
                                margin: 8px 0;
                                color: #495057;
                            }
                            .stock-codes {
                                margin: 20px 0;
                            }
                            .code-grid {
                                background: #fff;
                                padding: 15px;
                                border-radius: 4px;
                                border: 1px solid #dee2e6;
                                white-space: pre-wrap;
                                word-break: break-all;
                                max-height: 200px;
                                overflow-y: auto;
                            }
                            .more-codes {
                                color: #6c757d;
                                font-style: italic;
                            }
                            .merge-actions {
                                margin-top: 20px;
                            }
                            .progress-container {
                                margin: 20px 0;
                                padding: 15px;
                                background: #fff;
                                border-radius: 4px;
                                border: 1px solid #dee2e6;
                            }
                            .progress-info {
                                display: flex;
                                justify-content: space-between;
                                margin-bottom: 10px;
                                font-size: 14px;
                                color: #495057;
                            }
                            .progress-bar-wrapper {
                                height: 8px;
                                background: #e9ecef;
                                border-radius: 4px;
                                overflow: hidden;
                            }
                            .progress-bar {
                                height: 100%;
                                background: #007bff;
                                transition: width 0.3s ease;
                            }
                            .merge-log {
                                background: #fff;
                                border: 1px solid #dee2e6;
                                border-radius: 4px;
                                padding: 15px;
                                max-height: 300px;
                                overflow-y: auto;
                                font-family: monospace;
                                font-size: 14px;
                                margin: 15px 0;
                            }
                            .merge-log .log-item {
                                margin: 5px 0;
                                padding: 5px;
                                border-radius: 3px;
                            }
                            .log-item.processing {
                                color: #007bff;
                            }
                            .log-item.success {
                                color: #28a745;
                                background: #d4edda;
                            }
                            .log-item.error {
                                color: #dc3545;
                                background: #f8d7da;
                            }
                            .log-item.summary {
                                margin-top: 15px;
                                padding: 10px;
                                background: #e9ecef;
                                border-radius: 4px;
                                text-align: center;
                            }
                            .merge-stats {
                                margin-top: 20px;
                                padding: 15px;
                                background: #fff;
                                border: 1px solid #dee2e6;
                                border-radius: 4px;
                            }
                            .merge-stats h4 {
                                margin-top: 0;
                                margin-bottom: 10px;
                                color: #343a40;
                            }
                            .stats-content p {
                                margin: 5px 0;
                                display: flex;
                                justify-content: space-between;
                            }
                            .stats-content .success {
                                color: #28a745;
                                font-weight: bold;
                            }
                            .stats-content .error {
                                color: #dc3545;
                                font-weight: bold;
                            }
                        `;
                        document.head.appendChild(style);
                    }
                } else {
                    toast(`同步失败: ${data.message || '未知错误'}`);
                }
            } catch (error) {
                console.error('股票数据同步错误:', error);
                toast(`同步失败: ${error.message}`);
            } finally {
                // 恢复按钮状态
                startBtn.disabled = false;
                startBtn.innerHTML = '开始同步';
            }
        });
    }
})();

// 确保页面加载完成后初始化
if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function() {
        // 页面加载完成后重新初始化股票同步按钮
        const initStockSyncFunction = window.initStockSyncButton;
        if (typeof initStockSyncFunction === 'function') {
            initStockSyncFunction();
        }
        
        // 初始化申万数据同步按钮
        const startSwSyncBtn = document.getElementById('startSwSyncBtn');
        if (startSwSyncBtn) {
            startSwSyncBtn.addEventListener('click', async () => {
                // 获取输入框中的路径
                const mainDirInput = document.getElementById('mainDirectoryInput');
                const appendDirInput = document.getElementById('appendDirectoryInput');
                
                if (!mainDirInput || !appendDirInput) {
                    toast('找不到路径输入框');
                    return;
                }
                
                const mainDir = mainDirInput.value.trim();
                const appendDir = appendDirInput.value.trim();
                
                // 验证输入
                if (!mainDir) {
                    toast('请输入主目录路径');
                    return;
                }
                
                if (!appendDir) {
                    toast('请输入追加目录路径');
                    return;
                }
                
                // 禁用按钮，显示加载状态
                startSwSyncBtn.disabled = true;
                startSwSyncBtn.innerHTML = '<i class="ri-loader-2-line ri-spin"></i> 同步中...';
                
                // 移除进度条，直接处理和显示结果
                
                try {
                    // 调用后端API - 申万指数合并专用
                    const response = await fetch(`${API_BASE}/api/restore/sw_merge/`, {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/json',
                        },
                        body: JSON.stringify({
                            main_path: mainDir,
                            append_path: appendDir
                        })
                    });
                    
                    if (!response.ok) {
                        throw new Error(`HTTP error! status: ${response.status}`);
                    }
                    
                    const data = await response.json();
                    
                    if (data.success) {
                        toast(`申万数据同步成功！找到 ${data.total_count} 个文件`);
                        
                        // 创建或更新结果显示区域
                        let resultContainer = document.getElementById('swSyncResult');
                        if (!resultContainer) {
                            // 创建结果显示容器
                            resultContainer = document.createElement('div');
                            resultContainer.id = 'swSyncResult';
                            resultContainer.className = 'mt-4 p-4 bg-light rounded shadow';
                            
                            // 插入到按钮下方
                            startSwSyncBtn.parentNode.appendChild(resultContainer);
                        }
                        
                        // 构建结果内容
                        resultContainer.innerHTML = `
                            <h4 class="mb-2">同步结果</h4>
                            <div class="stats-container mb-3">
                                <span class="stat-item">主目录文件数: <span class="stat-value">${data.main_dir_file_count || data.main_path_count}</span></span>
                                <span class="stat-item">追加目录文件数: <span class="stat-value">${data.append_dir_file_count || data.append_path_count}</span></span>
                                <span class="stat-item">合并后文件数: <span class="stat-value">${data.merged_file_count || data.total_count}</span></span>
                            </div>
                            <div class="mb-3">
                                <h5>股票代码列表:</h5>
                                <div class="code-grid stats-container overflow-auto" style="max-height: 150px; font-size: 11px; line-height: 1.4; white-space: pre-wrap; word-break: break-all; margin-top: 10px;">
                                    ${data.formatted_stock_codes || (data.stock_codes && Array.isArray(data.stock_codes) ? 
                                      data.stock_codes.slice(0, 10).map(code => `<span class="code-tag">${code}</span>`).join(' ') + 
                                      (data.stock_codes.length > 10 ? ` <span class="code-more">... 等${data.stock_codes.length - 10}个</span>` : '') 
                                      : '')}
                                </div>
                            </div>
                            <button id="startSwMergeAllBtn" class="btn btn-primary">开始合并所有股票数据</button>
                            <div class="mt-3">
                                <div class="bg-light p-2 border rounded mb-2">
                                    <h6 class="mb-1">合并日志:</h6>
                                    <div id="swMergeLog" class="bg-white p-2 border rounded overflow-auto" style="max-height: 200px;">
                                        <!-- 日志列表将在这里动态生成 -->
                                    </div>
                                </div>
                            </div>
                        `;
                        
                        // 添加合并按钮事件监听
                        const mergeAllBtn = document.getElementById('startSwMergeAllBtn');
                        if (mergeAllBtn) {
                            mergeAllBtn.addEventListener('click', () => {
                                // 这里可以添加合并所有数据的逻辑
                                // 首先清空并设置日志区域
                                const logArea = document.getElementById('swMergeLog');
                                // 修改为ul列表（如果HTML中仍然是div，这里动态修改为ul）
                                logArea.outerHTML = `<ul id="swMergeLog" class="log-list" style="list-style: none; padding: 0; margin: 0; max-height: 300px; overflow-y: auto;"></ul>`;
                                const logList = document.getElementById('swMergeLog');
                                
                                // 添加进度条容器
                                const progressContainer = document.createElement('div');
                                progressContainer.id = 'swMergeProgress';
                                progressContainer.style.width = '100%';
                                progressContainer.style.height = '20px';
                                progressContainer.style.backgroundColor = '#f0f0f0';
                                progressContainer.style.borderRadius = '4px';
                                progressContainer.style.marginBottom = '10px';
                                progressContainer.style.overflow = 'hidden';
                                
                                // 添加进度条
                                const progressBar = document.createElement('div');
                                progressBar.id = 'swMergeProgressBar';
                                progressBar.style.width = '0%';
                                progressBar.style.height = '100%';
                                progressBar.style.backgroundColor = '#4CAF50';
                                progressBar.style.transition = 'width 0.3s ease';
                                
                                // 添加进度文本
                                const progressText = document.createElement('div');
                                progressText.id = 'swMergeProgressText';
                                progressText.style.position = 'absolute';
                                progressText.style.width = '100%';
                                progressText.style.textAlign = 'center';
                                progressText.style.lineHeight = '20px';
                                progressText.style.fontSize = '12px';
                                progressText.style.color = '#333';
                                progressText.textContent = '0/0 (0%)';
                                
                                progressContainer.appendChild(progressBar);
                                progressContainer.appendChild(progressText);
                                
                                // 在日志列表前插入进度条
                                logList.parentNode.insertBefore(progressContainer, logList);
                                
                                // 添加初始日志
                                const initialLog = document.createElement('li');
                                initialLog.className = 'log-item log-info';
                                initialLog.textContent = '开始合并所有数据...';
                                logList.appendChild(initialLog);
                                logList.scrollTop = logList.scrollHeight;
                                
                                // 显示处理中状态
                                mergeAllBtn.disabled = true;
                                mergeAllBtn.innerHTML = '<i class="ri-loader-2-line ri-spin"></i> 合并中...';
                                
                                // 实际调用API进行单个指数合并
                                let processedCount = 0;
                                let successCount = 0; // 修改为let以便更新
                                let failedCount = 0;
                                const totalCount = data.total_count;
                                const successCodes = []; // 存储成功处理的代码
                                
                                const processNextItem = async () => {
                                    if (processedCount < totalCount) {
                                            const stockCode = data.stock_codes[processedCount];
                                            
                                            // 更新进度条
                                            const progressPercentage = Math.round((processedCount / totalCount) * 100);
                                            const progressBar = document.getElementById('swMergeProgressBar');
                                            const progressText = document.getElementById('swMergeProgressText');
                                            if (progressBar && progressText) {
                                                progressBar.style.width = `${progressPercentage}%`;
                                                // 修复进度文本显示，确保与进度条同步
                                                progressText.textContent = `${processedCount}/${totalCount} (${progressPercentage}%)`;
                                                // 确保进度文本正确定位
                                                progressText.style.position = 'absolute';
                                                progressText.style.width = '100%';
                                                progressText.style.textAlign = 'center';
                                                progressText.style.lineHeight = '20px';
                                                progressText.style.fontSize = '12px';
                                                progressText.style.color = '#333';
                                                progressText.style.zIndex = '10';
                                            }
                                            
                                            processedCount++;
                                        
                                        if (logList) {
                                            const logItem = document.createElement('li');
                                            logItem.className = 'log-item log-processing';
                                            logItem.innerHTML = `正在合并 <span style="font-weight: bold;">${stockCode}</span>`;
                                            logList.appendChild(logItem);
                                            logList.scrollTop = logList.scrollHeight;
                                        }
                                        
                                        try {
                                            // 调用单个指数合并API
                                            const response = await fetch(`${API_BASE}/api/restore/sw_mergeItem/`, {
                                                method: 'POST',
                                                headers: {
                                                    'Content-Type': 'application/json',
                                                },
                                                body: JSON.stringify({
                                                    main_path: mainDir,
                                                    append_path: appendDir,
                                                    code: stockCode
                                                })
                                            });
                                            
                                            if (response.ok) {
                                                const result = await response.json();
                                                if (logList) {
                                                const resultLog = document.createElement('li');
                                                if (result.success) {
                                                    resultLog.className = 'log-item log-success';
                                                    resultLog.textContent = `✅ 成功: ${stockCode} - ${result.message || '合并成功'}`;
                                                    successCount++;
                                                    successCodes.push(stockCode);
                                                    // 可选：添加可展开的详情
                                                    if (result.data) {
                                                        resultLog.style.cursor = 'pointer';
                                                        const details = document.createElement('div');
                                                        details.className = 'log-details';
                                                        details.style.display = 'none';
                                                        details.style.paddingLeft = '20px';
                                                        details.style.fontSize = '12px';
                                                        details.style.color = '#666';
                                                        // 格式化显示详细数据
                                                        const stats = [];
                                                        if (result.data.total_rows !== undefined) stats.push(`总行数: ${result.data.total_rows}`);
                                                        if (result.data.new_rows !== undefined) stats.push(`新增: ${result.data.new_rows}`);
                                                        if (result.data.duplicate_rows !== undefined) stats.push(`重复: ${result.data.duplicate_rows}`);
                                                        details.textContent = stats.join(', ');
                                                        resultLog.appendChild(details);
                                                        // 添加点击展开/收起事件
                                                        resultLog.addEventListener('click', () => {
                                                            details.style.display = details.style.display === 'none' ? 'block' : 'none';
                                                        });
                                                    }
                                                } else {
                                                    resultLog.className = 'log-item log-error';
                                                    resultLog.textContent = `❌ 失败: ${stockCode} - ${result.message || '合并失败'}`;
                                                    failedCount++;
                                                }
                                                logList.appendChild(resultLog);
                                                logList.scrollTop = logList.scrollHeight;
                                            }
                                            } else {
                                                if (logList) {
                                                const errorLog = document.createElement('li');
                                                errorLog.className = 'log-item log-error';
                                                errorLog.textContent = `❌ 错误: ${stockCode} - 请求失败 (${response.status})`;
                                                failedCount++;
                                                logList.appendChild(errorLog);
                                                logList.scrollTop = logList.scrollHeight;
                                            }
                                            }
                                        } catch (error) {
                                            console.error(`合并${stockCode}时出错:`, error);
                                            if (logList) {
                                                const errorLog = document.createElement('li');
                                                errorLog.className = 'log-item log-error';
                                                errorLog.textContent = `❌ 异常: ${stockCode} - ${error.message}`;
                                                failedCount++;
                                                logList.appendChild(errorLog);
                                                logList.scrollTop = logList.scrollHeight;
                                            }
                                        }
                                        
                                        // 继续处理下一个项目
                                        setTimeout(processNextItem, 100); // 短暂延迟避免请求过于密集
                                    } else {
                                            // 更新最终进度条
                                            const progressBar = document.getElementById('swMergeProgressBar');
                                            const progressText = document.getElementById('swMergeProgressText');
                                            if (progressBar && progressText) {
                                                progressBar.style.width = '100%';
                                                progressBar.style.backgroundColor = successCount === totalCount ? '#4CAF50' : '#FF9800';
                                                progressText.textContent = `${processedCount}/${totalCount} (100%)`;
                                                // 确保进度文本正确定位
                                                progressText.style.position = 'absolute';
                                                progressText.style.width = '100%';
                                                progressText.style.textAlign = 'center';
                                                progressText.style.lineHeight = '20px';
                                                progressText.style.fontSize = '12px';
                                                progressText.style.color = '#333';
                                                progressText.style.zIndex = '10';
                                            }
                                            
                                            if (logList) {
                                            const finalLog = document.createElement('li');
                                            finalLog.className = 'log-item log-success log-final';
                                            finalLog.textContent = '所有数据合并处理完成！';
                                            
                                            // 添加完成统计信息
                                            const statsSummary = document.createElement('div');
                                            statsSummary.className = 'log-summary';
                                            statsSummary.style.fontSize = '14px';
                                            statsSummary.style.marginTop = '8px';
                                            statsSummary.style.padding = '8px';
                                            statsSummary.style.backgroundColor = '#f0f9ff';
                                            statsSummary.style.borderRadius = '4px';
                                            statsSummary.innerHTML = `处理总数: ${totalCount}, 成功: ${successCount}, 失败: ${failedCount}`;
                                            
                                            // 添加成功处理的代码列表，放入滚动容器中
                                            if (successCodes.length > 0) {
                                                const codesSummary = document.createElement('div');
                                                codesSummary.className = 'codes-summary';
                                                codesSummary.style.fontSize = '12px';
                                                codesSummary.style.marginTop = '4px';
                                                codesSummary.style.padding = '4px';
                                                codesSummary.style.backgroundColor = '#e8f5e8';
                                                codesSummary.style.borderRadius = '4px';
                                                 
                                                // 创建一个有滚动功能的容器
                                                const codesContainer = document.createElement('div');
                                                codesContainer.className = 'code-grid stats-container';
                                                codesContainer.style.maxHeight = '150px';
                                                codesContainer.style.overflowY = 'auto';
                                                codesContainer.style.fontSize = '11px';
                                                codesContainer.style.lineHeight = '1.4';
                                                codesContainer.style.whiteSpace = 'pre-wrap'; // 允许长文本换行
                                                codesContainer.style.wordBreak = 'break-all'; // 允许单词断开
                                                 
                                                // 显示部分代码，剩余用省略号
                                                const displayCount = Math.min(10, successCodes.length);
                                                const displayCodes = successCodes.slice(0, displayCount).map(code => `<span class="code-tag">${code}</span>`).join(' ');
                                                const remainingCount = successCodes.length - displayCount;
                                                 
                                                codesContainer.innerHTML = displayCodes + (remainingCount > 0 ? ` <span class="code-more">... 等${remainingCount}个</span>` : '');
                                                
                                                 
                                                // 添加点击展开/收起功能
                                                codesSummary.style.cursor = 'pointer';
                                                codesSummary.innerHTML = `正常处理的代码: <strong>${successCodes.length}</strong>个`;
                                                codesSummary.appendChild(codesContainer);
                                                codesSummary.addEventListener('click', function() {
                                                    if (remainingCount > 0) {
                                                        codesContainer.innerHTML = successCodes.map(code => `<span class="code-tag">${code}</span>`).join(' ');
                                                        codesSummary.removeEventListener('click', arguments.callee);
                                                    }
                                                });
                                                
                                                statsSummary.appendChild(codesSummary);
                                            }
                                            
                                            logList.appendChild(finalLog);
                                            logList.appendChild(statsSummary);
                                            logList.scrollTop = logList.scrollHeight;
                                        }
                                        mergeAllBtn.disabled = false;
                                        mergeAllBtn.innerHTML = '开始合并所有股票数据';
                                    }
                                };
                                
                                // 开始处理第一个项目
                                processNextItem();
                            });
                        }
                    } else {
                        toast(`申万数据同步失败: ${data.message || '未知错误'}`);
                    }
                } catch (error) {
                    console.error('申万数据同步错误:', error);
                    toast(`同步失败: ${error.message}`);
                } finally {
                    // 恢复按钮状态
                    startSwSyncBtn.disabled = false;
                    startSwSyncBtn.innerHTML = '开始同步';
                }
            });
        }
    });
}

(function initIndexDailyPage() {
  const refreshBtn = qs('#indexDailyRefresh');
  const fullBtn = qs('#indexDailyFull');
  const incrementalBtn = qs('#indexDailyIncremental');
  const queryBtn = qs('#indexDailyQuery');
  if (!refreshBtn || !queryBtn) return;

  const countEl = qs('#indexDailyCount');
  const rowsEl = qs('#indexDailyRows');
  const latestEl = qs('#indexDailyLatest');
  const summaryStatusEl = qs('#indexDailySummaryStatus');
  const actionStatusEl = qs('#indexDailyActionStatus');
  const queryStatusEl = qs('#indexDailyQueryStatus');
  const catalogBody = qs('#indexDailyCatalog');
  const tableBody = qs('#indexDailyTable');
  const codeEl = qs('#indexDailyCode');
  const startEl = qs('#indexDailyStart');
  const endEl = qs('#indexDailyEnd');
  const filterEl = qs('#indexDailyFilter');
  const chartEl = qs('#indexDailyChart');
  const queryPagerEl = qs('#indexDailyQueryPager');
  const catalogPagerEl = qs('#indexDailyCatalogPager');

  const PAGE_SIZE = 50;

  // 两个表格各自的分页与数据状态
  const queryState = { rows: [], page: 1 };
  const catalogState = { all: [], filtered: [], page: 1 };
  let queryChart = null;

  function formatNumber(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return '-';
    return number.toLocaleString('zh-CN', { maximumFractionDigits: 3 });
  }

  // 成交量动辄百亿，全量数字既长又难读，按亿/万压缩
  function formatVolume(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return '-';
    if (Math.abs(number) >= 1e8) return `${(number / 1e8).toFixed(2)} 亿`;
    if (Math.abs(number) >= 1e4) return `${(number / 1e4).toFixed(2)} 万`;
    return String(number);
  }

  function formatPrice(value) {
    const number = Number(value);
    if (!Number.isFinite(number)) return '-';
    return number.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  // 分页控件：上一页/下一页 + 第 x/y 页。总页数 <= 1 时隐藏。
  function renderPager(el, total, page, onChange) {
    if (!el) return;
    const pages = Math.max(1, Math.ceil(total / PAGE_SIZE));
    if (total <= PAGE_SIZE) {
      el.style.display = 'none';
      el.innerHTML = '';
      return;
    }
    el.style.display = 'flex';
    el.innerHTML = '';
    const prev = document.createElement('button');
    prev.textContent = '上一页';
    prev.disabled = page <= 1;
    prev.addEventListener('click', () => onChange(page - 1));
    const next = document.createElement('button');
    next.textContent = '下一页';
    next.disabled = page >= pages;
    next.addEventListener('click', () => onChange(page + 1));
    const info = document.createElement('span');
    info.className = 'pager-info';
    info.textContent = `第 ${page} / ${pages} 页，共 ${total} 条`;
    el.append(prev, next, info);
  }

  function pageSlice(rows, page) {
    const from = (page - 1) * PAGE_SIZE;
    return rows.slice(from, from + PAGE_SIZE);
  }

  function renderCatalogPage() {
    const rows = catalogState.filtered;
    catalogBody.innerHTML = '';
    if (!rows.length) {
      const hint = catalogState.all.length ? '没有匹配的指数' : '还没有指数日线';
      catalogBody.innerHTML = `<tr><td colspan="4" style="text-align:center;">${hint}</td></tr>`;
      renderPager(catalogPagerEl, 0, 1, () => {});
      return;
    }
    pageSlice(rows, catalogState.page).forEach((item) => {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${item.code}</td><td>${item.name || ''}</td><td>${item.last_date || ''}</td><td class="num">${formatPrice(item.close)}</td>`;
      tr.style.cursor = 'pointer';
      tr.addEventListener('click', () => {
        codeEl.value = item.code;
        queryIndexDaily();
      });
      catalogBody.appendChild(tr);
    });
    renderPager(catalogPagerEl, rows.length, catalogState.page, (p) => {
      catalogState.page = p;
      renderCatalogPage();
    });
  }

  function applyCatalogFilter() {
    const keyword = (filterEl?.value || '').trim().toLowerCase();
    catalogState.filtered = keyword
      ? catalogState.all.filter((it) =>
          String(it.code).toLowerCase().includes(keyword) ||
          String(it.name || '').toLowerCase().includes(keyword))
      : catalogState.all.slice();
    catalogState.page = 1;
    renderCatalogPage();
  }

  function renderCatalog(indices) {
    catalogState.all = indices || [];
    applyCatalogFilter();
  }

  async function refreshSummary() {
    summaryStatusEl.textContent = '正在读取指数概况...';
    refreshBtn.disabled = true;
    try {
      const response = await fetch(`${API_BASE}/api/stocks/data/index/summary`);
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.error) throw new Error(data.error || `HTTP ${response.status}`);
      countEl.textContent = formatNumber(data.index_count);
      rowsEl.textContent = formatNumber(data.row_count);
      latestEl.textContent = data.latest_date || '-';
      summaryStatusEl.textContent = `已入库 ${data.index_count || 0} 个指数`;
      renderCatalog(data.indices || []);
    } catch (error) {
      summaryStatusEl.textContent = `概况读取失败：${error.message || error}`;
      toast(summaryStatusEl.textContent);
    } finally {
      refreshBtn.disabled = false;
    }
  }

  async function postIndexTask(url, button, pendingText) {
    const oldText = button.textContent;
    actionStatusEl.textContent = pendingText;
    button.disabled = true;
    try {
      const response = await fetch(url, { method: 'POST' });
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.success === false) throw new Error(data.message || data.error || `HTTP ${response.status}`);
      actionStatusEl.textContent = data.message || '任务已生成';
      toast(actionStatusEl.textContent);
    } catch (error) {
      actionStatusEl.textContent = `失败：${error.message || error}`;
      toast(actionStatusEl.textContent);
    } finally {
      button.disabled = false;
      button.textContent = oldText;
    }
  }

  function renderBarsPage() {
    const rows = queryState.rows;
    tableBody.innerHTML = '';
    if (!rows.length) {
      tableBody.innerHTML = '<tr><td colspan="7" style="text-align:center;">这个区间没有指数日线</td></tr>';
      renderPager(queryPagerEl, 0, 1, () => {});
      return;
    }
    pageSlice(rows, queryState.page).forEach((row) => {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${row.date}</td><td>${row.name || ''}</td><td class="num">${formatPrice(row.open)}</td><td class="num">${formatPrice(row.close)}</td><td class="num">${formatPrice(row.high)}</td><td class="num">${formatPrice(row.low)}</td><td class="num">${formatVolume(row.volume)}</td>`;
      tableBody.appendChild(tr);
    });
    renderPager(queryPagerEl, rows.length, queryState.page, (p) => {
      queryState.page = p;
      renderBarsPage();
    });
  }

  // 收盘价走势图。接口按日期倒序返回，画图前反转为时间正序。
  function renderChart(rows) {
    if (!chartEl || typeof echarts === 'undefined') return;
    if (!rows.length) {
      chartEl.style.display = 'none';
      if (queryChart) { queryChart.dispose(); queryChart = null; }
      return;
    }
    chartEl.style.display = 'block';
    if (!queryChart) queryChart = echarts.init(chartEl);
    const ordered = rows.slice().reverse();
    queryChart.setOption({
      grid: { left: 56, right: 16, top: 24, bottom: 28 },
      tooltip: { trigger: 'axis' },
      xAxis: {
        type: 'category',
        data: ordered.map((r) => r.date),
        axisLabel: { fontSize: 10 },
      },
      yAxis: { type: 'value', scale: true, axisLabel: { fontSize: 10 } },
      series: [{
        name: '收盘',
        type: 'line',
        showSymbol: false,
        smooth: false,
        data: ordered.map((r) => r.close),
        lineStyle: { width: 1.5, color: '#1677ff' },
        areaStyle: { opacity: 0.08, color: '#1677ff' },
      }],
    }, true);
    queryChart.resize();
  }

  async function queryIndexDaily() {
    const code = (codeEl.value || '').trim();
    if (!/^\d{6}$/.test(code)) {
      toast('请输入 6 位指数代码');
      return;
    }
    const start = (startEl.value || '').replace(/-/g, '');
    const end = (endEl.value || '').replace(/-/g, '');
    let url = `${API_BASE}/api/stocks/data/index/daily?code=${encodeURIComponent(code)}`;
    if (start) url += `&start_date=${start}`;
    if (end) url += `&end_date=${end}`;
    queryBtn.disabled = true;
    queryStatusEl.textContent = '查询中...';
    tableBody.innerHTML = '<tr><td colspan="7" style="text-align:center;">查询中...</td></tr>';
    try {
      const response = await fetch(url);
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.error) throw new Error(data.error || `HTTP ${response.status}`);
      const rows = data.rows || [];
      queryState.rows = rows;
      queryState.page = 1;
      renderBarsPage();
      renderChart(rows);
      queryStatusEl.textContent = `${code} 共 ${data.count || rows.length} 条`;
    } catch (error) {
      queryState.rows = [];
      tableBody.innerHTML = '<tr><td colspan="7" style="text-align:center;">查询失败</td></tr>';
      renderChart([]);
      renderPager(queryPagerEl, 0, 1, () => {});
      queryStatusEl.textContent = `查询失败：${error.message || error}`;
      toast(queryStatusEl.textContent);
    } finally {
      queryBtn.disabled = false;
    }
  }

  // 默认区间取最近 30 天，而不是写死日期——写死的日期会随时间失效。
  function setDefaultRange() {
    if (!startEl || !endEl) return;
    const today = new Date();
    const from = new Date(today.getTime() - 30 * 24 * 3600 * 1000);
    const iso = (d) => d.toISOString().slice(0, 10);
    if (!startEl.value) startEl.value = iso(from);
    if (!endEl.value) endEl.value = iso(today);
  }

  refreshBtn.addEventListener('click', refreshSummary);
  queryBtn.addEventListener('click', queryIndexDaily);
  fullBtn?.addEventListener('click', () => postIndexTask(`${API_BASE}/api/stocks/update/index/full`, fullBtn, '正在生成全量任务...'));
  incrementalBtn?.addEventListener('click', () => postIndexTask(`${API_BASE}/api/stocks/update/index/incremental`, incrementalBtn, '正在生成增量任务...'));
  filterEl?.addEventListener('input', applyCatalogFilter);
  window.addEventListener('resize', () => queryChart?.resize());

  setDefaultRange();

  const indexTab = document.querySelector('.sidebar .tab[data-target="index-daily"]');
  indexTab?.addEventListener('click', () => {
    if (countEl.textContent === '-') refreshSummary();
  });
})();
