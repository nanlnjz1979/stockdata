/**
 * 数据库备份/恢复页模块。
 *
 * 覆盖五个数据源（股票日线 / 复权因子 / 财务 / 指数成份 / 申万指数）的三种恢复
 * 方式：逐文件(process)、整目录合并导入(process_all)、一键装载(合并追加目录→
 * 打包 all.csv→导入 ClickHouse，runLoadPipeline)。另含「引导式流程桥接层」
 * (RESTORE_BRIDGE)：把「选数据源→选方式」的界面选择翻译成对既有按钮的 click()，
 * 恢复逻辑本身不动。末尾还包含指数日线页(initIndexDailyPage)。
 *
 * 依赖全局：qs、API_BASE、toast、fetchDryRun、window.showConfirmDialog。
 */
(function initDatabaseBackup() {
  console.log('初始化数据库备份恢复功能');

  // 页内标签条已移除：数据库备份/恢复/股票同步/交易日历/申万同步现在是五个独立的
  // section，由侧栏导航（data-target）切换，见 market-data.js 的 initTabs。

  // 执行备份功能
  const backupBtn = qs('#backupBtn');
  const backupStatus = qs('#backupStatus');
  const backupTable = qs('#backupTable');

  function formatBackupSize(bytes) {
    const n = Number(bytes) || 0;
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
    if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MB`;
    return `${(n / 1024 / 1024 / 1024).toFixed(2)} GB`;
  }

  function formatBackupTime(value) {
    if (!value) return '-';
    return String(value).replace('T', ' ').slice(0, 19);
  }

  function renderBackups(items) {
    if (!backupTable) return;
    if (!items || items.length === 0) {
      backupTable.innerHTML = '<tr><td colspan="5" class="empty-cell">暂无备份</td></tr>';
      return;
    }
    backupTable.innerHTML = items.map(it => {
      const statusText = it.status === 'ok' ? '成功'
        : it.status === 'partial' ? '部分成功（ClickHouse 不可用）' : '未知';
      const error = it.error
        ? `<div class="muted" style="font-size:12px;">${escapeHtml(it.error)}</div>` : '';
      return `<tr>
        <td>${escapeHtml(it.name)}</td>
        <td>${escapeHtml(formatBackupTime(it.created_at))}</td>
        <td>${escapeHtml(formatBackupSize(it.size))}</td>
        <td>${escapeHtml(statusText)}${error}</td>
        <td class="nowrap">
          <a class="btn outline" style="text-decoration:none;" href="${API_BASE}/api/backup/download?name=${encodeURIComponent(it.name)}">下载</a>
          <button class="btn outline danger backup-del" data-name="${escapeHtml(it.name)}">删除</button>
        </td>
      </tr>`;
    }).join('');
  }

  async function loadBackups() {
    if (!backupTable) return;
    try {
      const res = await fetch(`${API_BASE}/api/backup/list`);
      const data = await res.json();
      if (!data.success) throw new Error(data.error || '读取失败');
      renderBackups(data.items || []);
    } catch (error) {
      console.error('读取备份列表失败:', error);
      backupTable.innerHTML = '<tr><td colspan="5" class="empty-cell">读取备份列表失败</td></tr>';
    }
  }

  if (backupBtn) {
    backupBtn.addEventListener('click', async () => {
      try {
        backupBtn.disabled = true;
        backupStatus.textContent = '备份中…';
        const res = await fetch(`${API_BASE}/api/backup/run`, { method: 'POST' });
        const data = await res.json();
        if (!data.success) throw new Error(data.error || '备份失败');
        backupStatus.textContent = data.item && data.item.status === 'partial'
          ? '备份完成（ClickHouse 不可用，仅含 SQLite）' : '备份完成';
        toast('备份完成');
        await loadBackups();
      } catch (error) {
        console.error('备份失败:', error);
        backupStatus.textContent = '备份失败：' + (error.message || error);
      } finally {
        backupBtn.disabled = false;
        setTimeout(() => { backupStatus.textContent = '就绪'; }, 4000);
      }
    });
  }

  if (backupTable) {
    backupTable.addEventListener('click', (e) => {
      const btn = e.target.closest('.backup-del');
      if (!btn) return;
      const name = btn.getAttribute('data-name');
      const doDelete = async () => {
        try {
          const res = await fetch(`${API_BASE}/api/backup/delete?name=${encodeURIComponent(name)}`, { method: 'DELETE' });
          const data = await res.json();
          if (!data.success) throw new Error(data.error || '删除失败');
          toast('已删除备份');
          await loadBackups();
        } catch (error) {
          toast('删除失败：' + (error.message || error));
        }
      };
      if (window.showConfirmDialog) {
        window.showConfirmDialog({
          title: '删除备份',
          bodyHtml: `确定删除 <strong>${escapeHtml(name)}</strong>？该操作不可恢复。`,
          confirmText: '删除',
          onConfirm: doDelete,
        });
      } else if (confirm(`确定删除 ${name}？`)) {
        doDelete();
      }
    });
    loadBackups();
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
      <div class="listview-column time">${escapeHtml(timeStr)}</div>
      <div class="listview-column stock-code">${escapeHtml(code || '-')}</div>
      <div class="listview-column type">${escapeHtml(dataType)}</div>
      <div class="listview-column message">
        ${escapeHtml(message)}${resultMessage ? `<span class="result-message"> → ${escapeHtml(resultMessage)}</span>` : ''}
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

  // 恢复目标表名：勾选「集群」时写入聚合表 stock_daily_all，否则写单机表 stock_daily。
  function getStockRestoreTableName() {
    const useClusterCheckbox = document.getElementById('useCluster');
    const useCluster = useClusterCheckbox ? useClusterCheckbox.checked : false;
    return useCluster ? 'stock_daily_all' : 'stock_daily';
  }

  // 全量装载（合并 → 导入）是后台任务：提交后按 task_id 轮询，
  // 由 progress.stage 决定进度条位置，结束时拿到 TaskRun 的终态。
  function waitForRestoreTask(taskId, onProgress, { intervalMs = 3000, timeoutMs = 6 * 3600 * 1000 } = {}) {
    const deadline = Date.now() + timeoutMs;
    return new Promise((resolve, reject) => {
      const tick = async () => {
        if (Date.now() > deadline) {
          reject(new Error('等待导入超时（任务可能仍在后台执行，可稍后查看任务状态页）'));
          return;
        }
        try {
          const res = await fetch(
            `${API_BASE}/api/restore/process_all/?task_id=${encodeURIComponent(taskId)}`,
            { headers: { Accept: 'application/json' } }
          );
          const data = await res.json();
          if (!res.ok || !data.success) throw new Error(data.message || `HTTP ${res.status}`);
          const task = data.task || {};
          if (onProgress) onProgress(data.progress || {}, task);
          if (task.status === 'queued' || task.status === 'running') {
            setTimeout(tick, intervalMs);
          } else {
            resolve(task);
          }
        } catch (err) {
          reject(err);
        }
      };
      tick();
    });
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

      const submitted = await response.json();
      if (!response.ok || !submitted.success) {
        throw new Error(submitted.message || `API请求失败: ${response.status}`);
      }

      // 合并 + 导入是后台任务：按 task_id 轮询，stage 决定进度条位置
      progressBar.style.width = '30%';
      progressText.textContent = '30% (合并中)';
      const task = await waitForRestoreTask(submitted.task_id, (progress) => {
        if (progress.stage === 'importing') {
          progressBar.style.width = '70%';
          progressText.textContent = '70% (导入中)';
        } else if (progress.stage === 'merging') {
          progressBar.style.width = '30%';
          progressText.textContent = '30% (合并中)';
        }
      });

      if (task.status === 'failed') {
        throw new Error(task.result || '导入失败');
      }

      if (showMergedFile) {
        displayStockList(['all.csv']);
      }

      progressBar.style.width = '100%';
      progressText.textContent = '100% (已完成)';
      const summaryMessage = task.result || '全量恢复成功';
      statusElement.textContent = '全量恢复完成！';
      addLogEntry('', summaryMessage, 'success', `导入表: ${tableName}`, 'success', dataType);
      toast(summaryMessage);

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

  // 申万数据恢复：按指数落盘（sw_index_download/<code>.csv 完整 + sw_index_append/<code>.csv 增量）。
  // 复用与股票相同的三条链路：合并后导入（runLoadPipeline）/ 整目录导入（process_all）/ 逐文件（process）。
  const swFileName = qs('#swFileName');
  const swRestoreStatus = qs('#swRestoreStatus');
  const swRestoreBtn = qs('#swRestoreBtn');
  const swRestoreAllBtn = qs('#swRestoreAllBtn');
  const swPipelineBtn = qs('#swPipelineBtn');
  const swRestoreProgressContainer = qs('#swRestoreProgressContainer');
  const swRestoreProgressBar = qs('#swRestoreProgressBar');
  const swRestoreProgressText = qs('#swRestoreProgressText');
  const swPipelineProgressContainer = qs('#swPipelineProgressContainer');
  const swPipelineProgressBar = qs('#swPipelineProgressBar');
  const swPipelineProgressText = qs('#swPipelineProgressText');
  const swPipelineStageText = qs('#swPipelineStageText');
  const swPipelineLog = qs('#swPipelineLog');

  function swDataDir() {
    return (swFileName?.value.trim() || 'data/sw_index_download').replace(/[\\/]+$/, '');
  }

  if (swPipelineBtn) {
    swPipelineBtn.addEventListener('click', () => {
      runLoadPipeline({
        mainPath: swDataDir(),
        appendPath: 'data/sw_index_append',
        tableName: 'sw_index',
        button: swPipelineBtn,
        statusEl: swRestoreStatus,
        progressContainer: swPipelineProgressContainer,
        progressBar: swPipelineProgressBar,
        progressText: swPipelineProgressText,
        stageText: swPipelineStageText,
        logEl: swPipelineLog,
        logSource: '申万',
      });
    });
  }

  if (swRestoreAllBtn) {
    swRestoreAllBtn.addEventListener('click', () => {
      runRestoreAllTask({
        path: swDataDir(),
        tableName: 'sw_index',
        dataType: '申万',
        statusElement: swRestoreStatus,
        progressContainer: swRestoreProgressContainer,
        progressBar: swRestoreProgressBar,
        progressText: swRestoreProgressText,
        buttons: [swRestoreBtn, swRestoreAllBtn, swPipelineBtn],
        initialMessage: '正在合并目录下的申万指数 CSV 为 all.csv ...',
        showMergedFile: true,
      });
    });
  }

  if (swRestoreBtn) {
    swRestoreBtn.addEventListener('click', async () => {
      const path = swDataDir();
      try {
        swRestoreBtn.disabled = true;
        swRestoreStatus.textContent = '正在执行恢复...';
        addLogEntry('', `开始恢复申万数据，路径: ${path}`, 'info', null, null, '申万');
        addLogEntry('', '正在查询路径下的指数文件...', 'info', null, null, '申万');

        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path }),
        });
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        const data = await response.json();

        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个指数代码`, 'info', null, null, '申万');
          displayStockList(data.stock_codes);
          swRestoreProgressContainer.style.display = 'block';

          const total = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          for (let i = 0; i < total; i++) {
            const code = data.stock_codes[i];
            const logEntry = addLogEntry(code, '开始恢复数据...', 'info', null, null, '申万');
            try {
              const res = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code, path, table_name: 'sw_index' }),
              });
              if (res.ok) {
                const result = await res.json();
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${res.status}`, 'warning');
                failCount++;
              }
            } catch (err) {
              updateLogEntry(logEntry, `恢复失败: ${err.message}`, 'error');
              failCount++;
            }
            const progress = Math.round(((i + 1) / total) * 100);
            swRestoreProgressBar.style.width = `${progress}%`;
            swRestoreProgressText.textContent = `${progress}% (${i + 1}/${total})`;
          }

          swRestoreStatus.textContent = '恢复完成！';
          const summary = `所有指数处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${total}`;
          addLogEntry('', summary, failCount > 0 ? 'warning' : 'success', null, null, '申万');
          setTimeout(() => { swRestoreProgressContainer.style.display = 'none'; }, 1000);
          toast(summary);
        } else {
          addLogEntry('', '未找到指数文件或路径不存在', 'warning', null, null, '申万');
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

  // ETF 日线恢复：按代码落盘（data/etf_daily/<code>.csv 完整 + data/etf_daily_append 增量），
  // 与股票/申万共用三条链路：合并后导入（runLoadPipeline）/ 整目录导入（process_all）/ 逐文件（process）。
  // 日常增量入库不需要来这里——队列跑空会自动装载，装载区的「立即装载」也覆盖 etf_daily；
  // 这个入口是给「从备份目录重建 ETF 历史」用的。
  const etfFileName = qs('#etfFileName');
  const etfRestoreStatus = qs('#etfRestoreStatus');
  const etfRestoreBtn = qs('#etfRestoreBtn');
  const etfRestoreAllBtn = qs('#etfRestoreAllBtn');
  const etfPipelineBtn = qs('#etfPipelineBtn');
  const etfRestoreProgressContainer = qs('#etfRestoreProgressContainer');
  const etfRestoreProgressBar = qs('#etfRestoreProgressBar');
  const etfRestoreProgressText = qs('#etfRestoreProgressText');
  const etfPipelineProgressContainer = qs('#etfPipelineProgressContainer');
  const etfPipelineProgressBar = qs('#etfPipelineProgressBar');
  const etfPipelineProgressText = qs('#etfPipelineProgressText');
  const etfPipelineStageText = qs('#etfPipelineStageText');
  const etfPipelineLog = qs('#etfPipelineLog');

  function etfDataDir() {
    return (etfFileName?.value.trim() || 'data/etf_daily').replace(/[\\/]+$/, '');
  }

  if (etfPipelineBtn) {
    etfPipelineBtn.addEventListener('click', () => {
      const mainPath = etfDataDir();
      // 与股票一致：只有 ..._daily 目录有 append 暂存目录，其他备份目录按「无增量」处理
      runLoadPipeline({
        mainPath,
        appendPath: mainPath.endsWith('daily') ? `${mainPath}_append` : mainPath,
        tableName: 'etf_daily',
        button: etfPipelineBtn,
        statusEl: etfRestoreStatus,
        progressContainer: etfPipelineProgressContainer,
        progressBar: etfPipelineProgressBar,
        progressText: etfPipelineProgressText,
        stageText: etfPipelineStageText,
        logEl: etfPipelineLog,
        logSource: 'ETF',
      });
    });
  }

  if (etfRestoreAllBtn) {
    etfRestoreAllBtn.addEventListener('click', () => {
      runRestoreAllTask({
        path: etfDataDir(),
        tableName: 'etf_daily',
        dataType: 'ETF 日线',
        statusElement: etfRestoreStatus,
        progressContainer: etfRestoreProgressContainer,
        progressBar: etfRestoreProgressBar,
        progressText: etfRestoreProgressText,
        buttons: [etfRestoreBtn, etfRestoreAllBtn, etfPipelineBtn],
        initialMessage: '正在合并目录下的 ETF 日线 CSV 为 all.csv ...',
        showMergedFile: true,
      });
    });
  }

  if (etfRestoreBtn) {
    etfRestoreBtn.addEventListener('click', async () => {
      const path = etfDataDir();
      try {
        etfRestoreBtn.disabled = true;
        etfRestoreStatus.textContent = '正在执行恢复...';
        addLogEntry('', `开始恢复 ETF 日线，路径: ${path}`, 'info', null, null, 'ETF');
        addLogEntry('', '正在查询路径下的 ETF 文件...', 'info', null, null, 'ETF');

        const response = await fetch(`${API_BASE}/api/restore/get_stock_files/`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ path }),
        });
        if (!response.ok) {
          throw new Error(`API请求失败: ${response.status}`);
        }
        const data = await response.json();

        if (data.success && data.stock_codes && data.stock_codes.length > 0) {
          addLogEntry('', `成功获取 ${data.stock_codes.length} 个 ETF 代码`, 'info', null, null, 'ETF');
          displayStockList(data.stock_codes);
          etfRestoreProgressContainer.style.display = 'block';

          const total = data.stock_codes.length;
          let successCount = 0;
          let failCount = 0;
          for (let i = 0; i < total; i++) {
            const code = data.stock_codes[i];
            const logEntry = addLogEntry(code, '开始恢复数据...', 'info', null, null, 'ETF');
            try {
              const res = await fetch(`${API_BASE}/api/restore/process/`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code, path, table_name: 'etf_daily' }),
              });
              if (res.ok) {
                const result = await res.json();
                updateLogEntry(logEntry, result.message || '恢复成功', 'success');
                successCount++;
              } else {
                updateLogEntry(logEntry, `恢复可能有问题，状态码: ${res.status}`, 'warning');
                failCount++;
              }
            } catch (err) {
              updateLogEntry(logEntry, `恢复失败: ${err.message}`, 'error');
              failCount++;
            }
            const progress = Math.round(((i + 1) / total) * 100);
            etfRestoreProgressBar.style.width = `${progress}%`;
            etfRestoreProgressText.textContent = `${progress}% (${i + 1}/${total})`;
          }

          etfRestoreStatus.textContent = '恢复完成！';
          const summary = `所有 ETF 处理完成。成功: ${successCount}, 失败: ${failCount}, 总数: ${total}`;
          addLogEntry('', summary, failCount > 0 ? 'warning' : 'success', null, null, 'ETF');
          setTimeout(() => { etfRestoreProgressContainer.style.display = 'none'; }, 1000);
          toast(summary);
        } else {
          addLogEntry('', '未找到 ETF 文件或路径不存在', 'warning', null, null, 'ETF');
          etfRestoreStatus.textContent = '恢复完成';
        }
      } catch (error) {
        console.error('ETF 日线恢复失败:', error);
        etfRestoreStatus.textContent = '恢复失败！';
        addLogEntry('', `恢复过程中发生错误: ${error.message}`, 'error', null, null, 'ETF');
        toast(`ETF 日线恢复失败: ${error.message}`);
      } finally {
        setTimeout(() => {
          etfRestoreBtn.disabled = false;
          etfRestoreStatus.textContent = '就绪';
        }, 3000);
      }
    });
  }

  // 一键装载：把「合并追加目录 -> 生成 all.csv -> 导入 ClickHouse」串成一次操作。
  // 原先这三步要在页面上分别手工触发，增量数据会一直堆在 append 目录里。
  // 股票、申万与 ETF 共用同一套流程，只是路径/表名/元素不同。
  // 入口先经统一确认弹窗（core.js showConfirmDialog）二次确认；取消/关闭时不触发
  // onConfirm，后续逻辑不会执行（与原生 confirm() 的「取消即返回」等价）。
  async function runLoadPipeline(options) {
    const { mainPath, tableName } = options;
    window.showConfirmDialog({
      title: '确认一键装载',
      bodyHtml: `将对 <code>${escapeHtml(mainPath)}</code> 执行「合并 → 打包 → 导入 ${escapeHtml(tableName)}」，确定继续吗？`,
      confirmText: '继续装载',
      onConfirm: () => runLoadPipelineConfirmed(options),
    });
  }

  // 确认后真正执行装载流程（原 runLoadPipeline 主体，去掉原生 confirm）。
  async function runLoadPipelineConfirmed({ mainPath, appendPath, tableName, button, statusEl, progressContainer, progressBar, progressText, stageText, logEl, logSource }) {
    const stageLabels = {
      queued: '排队中…',
      merging: '阶段 1/3：合并追加目录',
      packing: '阶段 2/3：打包 all.csv',
      importing: '阶段 3/3：导入 ClickHouse',
    };
    const addPipelineLog = (message, color) => {
      if (!logEl) return;
      logEl.innerHTML += `<div style="color:${color || 'var(--muted)'}">${escapeHtml(message)}</div>`;
      logEl.scrollTop = logEl.scrollHeight;
    };

    button.disabled = true;
    button.innerHTML = '<i class="ri-loader-2-line ri-spin" style="margin-right: 6px;"></i>装载中…';
    if (statusEl) statusEl.textContent = '装载中…';
    if (progressContainer) progressContainer.style.display = 'block';
    if (logEl) logEl.innerHTML = '';
    if (progressBar) progressBar.style.width = '0%';
    if (progressText) progressText.textContent = '0%';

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
        if (progressBar) progressBar.style.width = `${percent}%`;
        if (progressText) progressText.textContent = `${percent}%`;
        if (stageText) stageText.textContent = stageLabels[job.stage] || job.stage || '处理中…';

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

      if (progressBar) progressBar.style.width = '100%';
      if (progressText) progressText.textContent = '100%';

      if (job.status === 'failed') {
        if (stageText) stageText.textContent = '装载失败';
        addPipelineLog(`装载失败：${job.error || '未知错误'}`, '#cf1322');
        if (statusEl) statusEl.textContent = '装载失败';
        toast(`装载失败: ${job.error || '未知错误'}`);
      } else {
        if (stageText) stageText.textContent = '装载完成';
        if (job.total_new_lines) addPipelineLog(`合并新增 ${job.total_new_lines} 行`, '#52c41a');
        if (job.merged_file_count) addPipelineLog(`打包 ${job.merged_file_count} 个文件，共 ${job.merged_row_count} 行`, '#52c41a');
        addPipelineLog(`导入完成：${tableName}`, '#52c41a');
        if (job.failed_count) addPipelineLog(`有 ${job.failed_count} 个合并失败`, '#cf1322');
        if (statusEl) statusEl.textContent = '装载完成！';
        toast('装载完成');
      }
      addLogEntry('', `一键装载完成（${tableName}）`, job.status === 'failed' ? 'error' : 'success', null, null, logSource || '');
    } catch (error) {
      console.error('一键装载失败:', error);
      if (stageText) stageText.textContent = '装载失败';
      addPipelineLog(`发生错误：${error.message}`, '#cf1322');
      if (statusEl) statusEl.textContent = '装载失败！';
      addLogEntry('', `一键装载过程中发生错误: ${error.message}`, 'error', null, null, logSource || '');
      toast(`一键装载失败: ${error.message}`);
    } finally {
      button.disabled = false;
      button.innerHTML = '<i class="ri-flashlight-line" style="margin-right: 6px;"></i>一键装载';
      setTimeout(() => { if (statusEl) statusEl.textContent = '就绪'; }, 3000);
    }
  }

  if (pipelineBtn && backupFileName) {
    pipelineBtn.addEventListener('click', () => {
      const mainPath = (backupFileName.value.trim() || 'data/daily').replace(/[\\/]+$/, '');
      const tableName = getStockRestoreTableName();
      // 只有日线数据有 append 暂存目录；其他数据集（如复权因子）是原地覆盖写出，
      // 主目录即数据目录，传相同路径让后端跳过合并阶段。
      const appendPath = mainPath.endsWith('daily') ? `${mainPath}_append` : mainPath;
      runLoadPipeline({
        mainPath, appendPath, tableName,
        button: pipelineBtn, statusEl: restoreStatus,
        progressContainer: pipelineProgressContainer, progressBar: pipelineProgressBar,
        progressText: pipelineProgressText, stageText: pipelineStageText, logEl: pipelineLog,
        logSource: '股票',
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

  // 侧栏切换到数据库备份恢复分组时（无额外初始化动作，保留日志便于排查）
  const dbTab = document.querySelector('.sidebar .tab[data-target="backup"]');
  if (dbTab) {
    dbTab.addEventListener('click', () => {
      console.log('切换到数据库备份标签');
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
    etf: {
      run: '#etfRestoreRun',
      modeInput: 'input[name="etfMode"]',
      actions: { pipeline: '#etfPipelineBtn', all: '#etfRestoreAllBtn', perFile: '#etfRestoreBtn' },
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
    swIndex: {
      run: '#swRestoreRun',
      modeInput: 'input[name="swIndexMode"]',
      actions: { pipeline: '#swPipelineBtn', all: '#swRestoreAllBtn', perFile: '#swRestoreBtn' },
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

(function initDataArchivePage() {
  const section = qs('#data-archive');
  if (!section) return;

  const API_PATH = `${API_BASE}/api/data-archives`;
  const ACTIVE_STATUSES = new Set([
    'queued', 'exporting', 'merging', 'validating', 'loading_delta',
    'loading_shadow', 'committing_files', 'committing_clickhouse',
  ]);
  const RETRYABLE_STATUSES = new Set(['failed', 'export_failed', 'load_failed', 'validation_failed', 'needs_recovery']);
  const STATUS_LABELS = {
    queued: '排队中', exporting: '导出中', merging: '合并中', validating: '校验中',
    loading_delta: '增量装载中', loading_shadow: '影子表装载中',
    committing_files: '提交文件中', committing_clickhouse: '提交数据库中',
    completed: '已完成', partial: '部分完成', failed: '失败', source_changed: '源文件已变化',
    validation_failed: '校验失败', export_failed: '导出失败', load_failed: '装载失败',
    needs_recovery: '待恢复', cancelled: '已取消',
  };
  const PHASE_LABELS = {
    queued: '等待后台 worker 开始', exporting: '导出 ClickHouse 数据', merging: '合并正式目录与待处理目录',
    validating: '校验合并结果', loading: '装载合并结果到 ClickHouse', committing: '提交归档文件', completed: '归档已完成',
  };
  const MODE_LABELS = {
    merge_load_delta: '增量合并装载',
    merge_load_full: '全量合并装载',
  };

  const datasetOptions = qs('#archiveDatasetOptions');
  const datasetToggle = qs('#archiveDatasetToggle');
  const createBtn = qs('#archiveCreateBtn');
  const refreshBtn = qs('#archiveRefreshBtn');
  const cleanupBtn = qs('#archiveCleanupBtn');
  const formStatus = qs('#archiveFormStatus');
  const datasetMessage = qs('#archiveDatasetMessage');
  const jobsStatus = qs('#archiveJobsStatus');
  const jobsTable = qs('#archiveJobsTable');
  const activeJob = qs('#archiveActiveJob');
  const activeJobId = qs('#archiveActiveJobId');
  const activeStatus = qs('#archiveActiveStatus');
  const activeProgressBar = qs('#archiveActiveProgressBar');
  const activeProgressText = qs('#archiveActiveProgressText');
  const activePhase = qs('#archiveActivePhase');
  const activeDetail = qs('#archiveActiveDetail');
  const activeMetrics = qs('#archiveActiveMetrics');
  const activeRuntime = qs('#archiveActiveRuntime');
  const activeError = qs('#archiveActiveError');
  const manifestDialog = qs('#archiveManifestDialog');
  const manifestContent = qs('#archiveManifestContent');
  const manifestDownload = qs('#archiveManifestDownload');

  const state = { datasets: [], jobs: new Map(), pollTimer: null, manifest: null, manifestJobId: null, eta: new Map() };

  function count(value) {
    const number = Number(value);
    return Number.isFinite(number) ? number.toLocaleString('zh-CN') : '-';
  }

  function time(value) {
    return value ? String(value).replace('T', ' ').slice(0, 19) : '-';
  }

  // 后端已把连接类异常压成一句话，这里再兜一层：历史任务里仍存着上万字符的
  // 原始异常（整条 ClickHouse 查询在 URL 里），直接渲染会糊满一屏。
  function brief(text, limit = 220) {
    const value = String(text || '').replace(/\s+/g, ' ').trim();
    return value.length > limit ? `${value.slice(0, limit)}…` : value;
  }

  function duration(seconds) {
    const value = Number(seconds);
    if (!Number.isFinite(value) || value < 0) return '统计中';
    const total = Math.round(value);
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const secs = total % 60;
    if (hours) return `${hours}小时${minutes}分`;
    if (minutes) return `${minutes}分${secs}秒`;
    return `${secs}秒`;
  }

  function rememberEta(job) {
    if (!job || job.status === 'completed' || job.status === 'failed') {
      if (job?.job_id) state.eta.delete(job.job_id);
      return;
    }
    const value = Number(job.eta_seconds);
    if (Number.isFinite(value) && value >= 0) {
      state.eta.set(job.job_id, { seconds: value, receivedAt: Date.now() });
    }
  }

  function statusLabel(status) {
    return STATUS_LABELS[status] || status || '未知';
  }

  function statusClass(status) {
    if (status === 'completed') return 'success';
    if (RETRYABLE_STATUSES.has(status) || status === 'failed') return 'error';
    if (status === 'partial' || status === 'source_changed' || status === 'needs_recovery') return 'warning';
    if (ACTIVE_STATUSES.has(status)) return 'running';
    return 'neutral';
  }

  function progress(job) {
    if (job.status === 'completed') return 100;
    const total = Number(job.estimated_total_files) || Number(job.total_files) || 0;
    const completed = Number.isFinite(Number(job.processed_files))
      ? Number(job.processed_files)
      : Number(job.completed_files) || 0;
    return total > 0 ? Math.max(0, Math.min(99, Math.round(completed / total * 100))) : 0;
  }

  async function requestJson(url, options) {
    const response = await fetch(url, options);
    const data = await response.json().catch(() => ({}));
    if (!response.ok || data.success === false) {
      const error = new Error(data.message || data.error || `HTTP ${response.status}`);
      error.status = response.status;
      error.payload = data;
      throw error;
    }
    return data;
  }

  function renderDatasets() {
    if (!state.datasets.length) {
      datasetOptions.innerHTML = '<div class="empty-cell">暂无可归档数据集</div>';
      createBtn.disabled = true;
      datasetToggle.disabled = true;
      return;
    }
    datasetOptions.innerHTML = state.datasets.map((item) => `
      <label class="archive-dataset-option">
        <input class="archive-dataset-checkbox" type="checkbox" value="${escapeHtml(item.dataset_id)}" checked />
        <span><strong>${escapeHtml(item.label || item.dataset_id)}</strong><small>${escapeHtml(item.table_name || item.dataset_id)}</small></span>
      </label>`).join('');
    createBtn.disabled = false;
    datasetToggle.disabled = false;
    updateDatasetToggle();
  }

  function selectedDatasetIds() {
    return Array.from(section.querySelectorAll('.archive-dataset-checkbox:checked')).map((input) => input.value);
  }

  function updateDatasetToggle() {
    const inputs = Array.from(section.querySelectorAll('.archive-dataset-checkbox'));
    const allSelected = inputs.length > 0 && inputs.every((input) => input.checked);
    datasetToggle.textContent = allSelected ? '取消全选' : '全选';
    datasetToggle.setAttribute('aria-pressed', allSelected ? 'true' : 'false');
  }

  function renderActive(job) {
    if (!job) {
      activeJob.hidden = true;
      return;
    }
    const percent = progress(job);
    activeJob.hidden = false;
    activeJobId.textContent = job.job_id ? `#${job.job_id}` : '';
    activeStatus.className = `archive-status-badge ${statusClass(job.status)}`;
    activeStatus.textContent = statusLabel(job.status);
    activeProgressBar.style.width = `${percent}%`;
    activeProgressBar.setAttribute('aria-valuenow', String(percent));
    activeProgressText.textContent = `${percent}%`;
    activePhase.textContent = `${PHASE_LABELS[job.phase] || statusLabel(job.phase)} · ${MODE_LABELS[job.mode] || job.mode || '-'}`;
    const running = ACTIVE_STATUSES.has(job.status);
    const dataset = datasetNames([job.current_dataset_id]);
    const currentFile = job.current_file || '-';
    const itemIndex = Number(job.current_item_index) || 0;
    const itemTotal = Number(job.current_item_total) || 0;
    const itemText = itemTotal ? `${count(itemIndex)} / ${count(itemTotal)}` : count(itemIndex);
    activeDetail.textContent = running
      ? `当前：${dataset} · ${currentFile} · ${itemText}${job.phase_rate_unit === 'rows' ? ' 行' : ''}`
      : `数据集：${datasetNames(job.dataset_ids)}`;
    activeMetrics.innerHTML = [
      ['文件', `${count(job.completed_files)} / ${count(job.total_files)}`],
      ['输入行', count(job.input_rows)],
      ['合并行', count(job.merged_rows)],
      ['已装载', count(job.loaded_rows)],
      ['重复', count(job.duplicate_rows)],
      ['冲突', count(job.conflict_rows)],
    ].map(([label, value]) => `<span><small>${label}</small><strong>${value}</strong></span>`).join('');
    const started = job.started_at ? Date.parse(job.started_at) : Date.parse(job.created_at);
    const heartbeat = job.last_heartbeat_at ? Date.parse(job.last_heartbeat_at) : NaN;
    const ended = job.ended_at ? Date.parse(job.ended_at) : NaN;
    // 待恢复任务没有 ended_at，用最后一次心跳定格，否则“用时”会一直涨。
    const clockEnd = running
      ? Date.now()
      : (Number.isFinite(ended) ? ended : (Number.isFinite(heartbeat) ? heartbeat : Date.now()));
    const elapsed = Number.isFinite(started) ? Math.max(0, (clockEnd - started) / 1000) : null;
    const etaState = state.eta.get(job.job_id);
    const liveEta = etaState ? Math.max(0, etaState.seconds - (Date.now() - etaState.receivedAt) / 1000) : job.eta_seconds;
    const heartbeatAge = Number.isFinite(heartbeat) ? Math.max(0, (Date.now() - heartbeat) / 1000) : null;
    const stale = running && heartbeatAge !== null && heartbeatAge > 120;
    activeRuntime.className = `archive-active-runtime${stale ? ' stale' : ''}`;
    if (running) {
      // 空值要显示“统计中”：Number(null) 是 0，会把未知速率/ETA 显示成 0.0 文件/分、0 秒。
      const rateText = job.progress_rate === null || job.progress_rate === undefined
        ? '统计中'
        : `${Number(job.progress_rate).toFixed(1)} 文件/分`;
      const etaText = liveEta === null || liveEta === undefined || !Number.isFinite(Number(liveEta))
        ? '统计中'
        : duration(liveEta);
      const heartbeatText = heartbeatAge === null ? '未收到' : `${Math.round(heartbeatAge)}秒前`;
      activeRuntime.textContent = `已运行 ${duration(elapsed)} · 速度 ${rateText} · 预计剩余 ${etaText} · 最后心跳 ${heartbeatText}${stale ? ' · 超过 2 分钟未收到后端心跳，请检查日志' : ''}`;
    } else {
      // 已结束的任务没有“心跳”可言，用时按结束时间（待恢复按最后心跳）定格。
      activeRuntime.textContent = `用时 ${duration(elapsed)} · 结束于 ${time(job.ended_at || job.last_heartbeat_at)}`;
    }
    const message = job.error_message || (Number(job.conflict_rows) ? `发现 ${count(job.conflict_rows)} 条冲突，请查看 manifest。` : '');
    activeError.hidden = !message;
    activeError.textContent = errorSummary(message, 220);
    activeError.title = brief(message, 500);
  }

  function datasetNames(ids) {
    const labels = new Map(state.datasets.map((item) => [item.dataset_id, item.label || item.dataset_id]));
    return (ids || []).map((id) => labels.get(id) || id).join('、') || '-';
  }

  // 八个数据集的全名竖排会把每行撑到五六行，列表里只给数量和前两个，全量放 title。
  function datasetSummary(ids) {
    const names = (ids || []).map((id) => {
      const item = state.datasets.find((entry) => entry.dataset_id === id);
      return (item && (item.label || item.dataset_id)) || id;
    });
    if (!names.length) return '-';
    if (names.length <= 2) return names.join('、');
    return `${names.slice(0, 2).join('、')} 等 ${names.length} 个`;
  }

  const CONNECTION_HINTS = [
    'max retries exceeded', 'connection reset', 'connection refused',
    'connection aborted', 'failed to connect', 'code: 210', 'timed out',
  ];

  // 修复前落库的失败信息里带着整条 ClickHouse 查询（上万字符），按关键字还原成一句结论。
  function errorSummary(text, limit = 80) {
    const value = String(text || '');
    const lowered = value.toLowerCase();
    if (CONNECTION_HINTS.some((hint) => lowered.includes(hint))) {
      return '无法连接 ClickHouse，请检查服务是否运行';
    }
    return brief(value, limit);
  }

  function renderJobs() {
    const items = Array.from(state.jobs.values()).sort((a, b) => String(b.created_at || '').localeCompare(String(a.created_at || '')));
    if (!items.length) {
      jobsTable.innerHTML = '<tr><td colspan="7" class="empty-cell">暂无归档任务</td></tr>';
      renderActive(null);
      return;
    }
    const current = items.find((job) => ACTIVE_STATUSES.has(job.status)) || items[0];
    renderActive(current);
    jobsTable.innerHTML = items.map((job) => {
      const percent = progress(job);
      const hasManifest = !!job.manifest_path || job.status === 'completed' || job.status === 'partial';
      const issue = Number(job.conflict_rows)
        ? `<span class="archive-conflict-count">冲突 ${count(job.conflict_rows)}</span>` : '';
      const error = job.error_message ? `<span class="archive-job-error" title="${escapeHtml(brief(job.error_message, 500))}">${escapeHtml(errorSummary(job.error_message))}</span>` : '';
      const manifestButtons = hasManifest
        ? `<button class="link-btn archive-manifest" type="button" data-job-id="${escapeHtml(job.job_id)}">查看</button><button class="link-btn archive-download" type="button" data-job-id="${escapeHtml(job.job_id)}">下载</button>`
        : '';
      const retryButton = RETRYABLE_STATUSES.has(job.status)
        ? `<button class="link-btn archive-retry" type="button" data-job-id="${escapeHtml(job.job_id)}">重试</button>` : '';
      const deleteButton = ACTIVE_STATUSES.has(job.status)
        ? ''
        : `<button class="link-btn danger archive-delete" type="button" data-job-id="${escapeHtml(job.job_id)}">删除</button>`;
      return `<tr>
        <td class="archive-job-id" title="${escapeHtml(job.job_id)}">${escapeHtml(String(job.job_id || '').slice(0, 12))}</td>
        <td title="${escapeHtml(datasetNames(job.dataset_ids))}">${escapeHtml(datasetSummary(job.dataset_ids))}</td>
        <td><span class="archive-status-badge ${statusClass(job.status)}">${escapeHtml(statusLabel(job.status))}</span></td>
        <td><div class="archive-mini-progress"><div style="width:${percent}%"></div></div><span>${percent}% · ${count(job.completed_files)}/${count(job.total_files)} 文件</span></td>
        <td>${issue}${error || (!issue ? '<span class="muted">-</span>' : '')}</td>
        <td class="nowrap muted">${escapeHtml(time(job.created_at))}</td>
        <td class="archive-row-actions">${manifestButtons}${retryButton || ''}${deleteButton}</td>
      </tr>`;
    }).join('');
  }

  async function loadDatasets() {
    try {
      const data = await requestJson(`${API_PATH}/datasets`);
      state.datasets = Array.isArray(data.items) ? data.items : [];
      renderDatasets();
      datasetMessage.textContent = '';
    } catch (error) {
      state.datasets = [];
      renderDatasets();
      datasetMessage.textContent = `读取数据集失败：${error.message || error}`;
      formStatus.textContent = '数据集读取失败';
    }
  }

  async function loadJobs() {
    try {
      const data = await requestJson(`${API_PATH}/jobs?limit=50`);
      state.jobs = new Map((Array.isArray(data.items) ? data.items : []).map((job) => {
        rememberEta(job);
        return [job.job_id, job];
      }));
      jobsStatus.textContent = `已加载 ${state.jobs.size} 条任务记录`;
      renderJobs();
      syncPolling();
    } catch (error) {
      jobsStatus.textContent = `读取任务失败：${error.message || error}`;
      jobsTable.innerHTML = '<tr><td colspan="7" class="empty-cell">读取任务失败，请稍后刷新</td></tr>';
    }
  }

  async function pollActiveJobs() {
    const active = Array.from(state.jobs.values()).filter((job) => ACTIVE_STATUSES.has(job.status));
    if (!active.length) {
      syncPolling();
      return;
    }
    await Promise.all(active.map(async (job) => {
      try {
        const data = await requestJson(`${API_PATH}/jobs/${encodeURIComponent(job.job_id)}`);
        if (data.job) {
          rememberEta(data.job);
          state.jobs.set(data.job.job_id, data.job);
        }
      } catch (error) {
        console.warn('读取归档任务状态失败:', error);
      }
    }));
    renderJobs();
    syncPolling();
  }

  function syncPolling() {
    const hasActive = Array.from(state.jobs.values()).some((job) => ACTIVE_STATUSES.has(job.status));
    if (hasActive && !state.pollTimer) state.pollTimer = window.setInterval(pollActiveJobs, 3000);
    if (!hasActive && state.pollTimer) {
      window.clearInterval(state.pollTimer);
      state.pollTimer = null;
    }
  }

  async function createJob() {
    const datasetIds = selectedDatasetIds();
    if (!datasetIds.length) {
      datasetMessage.textContent = '至少选择一个数据集';
      return;
    }
    createBtn.disabled = true;
    formStatus.textContent = '正在创建任务...';
    try {
      const modeInput = section.querySelector('input[name="archiveMode"]:checked');
      const data = await requestJson(`${API_PATH}/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ dataset_ids: datasetIds, mode: modeInput ? modeInput.value : 'merge_load_delta' }),
      });
      if (data.job) {
        rememberEta(data.job);
        state.jobs.set(data.job.job_id, data.job);
      }
      formStatus.textContent = '任务已创建';
      datasetMessage.textContent = '';
      renderJobs();
      syncPolling();
      await pollActiveJobs();
      toast('行情 CSV 归档任务已创建');
    } catch (error) {
      formStatus.textContent = '创建失败';
      datasetMessage.textContent = `创建任务失败：${error.message || error}`;
      toast(datasetMessage.textContent);
    } finally {
      createBtn.disabled = false;
    }
  }

  async function fetchManifest(jobId) {
    const data = await requestJson(`${API_PATH}/jobs/${encodeURIComponent(jobId)}/manifest`);
    state.manifest = data;
    state.manifestJobId = jobId;
    return data;
  }

  async function openManifest(jobId) {
    manifestDialog.hidden = false;
    manifestContent.textContent = '正在读取 manifest...';
    try {
      const data = await fetchManifest(jobId);
      manifestContent.textContent = JSON.stringify(data, null, 2);
    } catch (error) {
      manifestContent.textContent = `读取 manifest 失败：${error.message || error}`;
    }
  }

  async function downloadManifest(jobId) {
    try {
      const data = state.manifestJobId === jobId && state.manifest ? state.manifest : await fetchManifest(jobId);
      const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = `data-archive-${jobId}-manifest.json`;
      document.body.appendChild(link);
      link.click();
      link.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 0);
    } catch (error) {
      toast(`下载 manifest 失败：${error.message || error}`);
    }
  }

  async function retryJob(jobId) {
    try {
      const data = await requestJson(`${API_PATH}/jobs/${encodeURIComponent(jobId)}/retry`, { method: 'POST' });
      if (data.job) {
        rememberEta(data.job);
        state.jobs.set(data.job.job_id, data.job);
      }
      renderJobs();
      syncPolling();
      await pollActiveJobs();
      toast('归档任务已重新排队');
    } catch (error) {
      toast(`重试失败：${error.message || error}`);
    }
  }

  // 删除单条记录：连同 backup_exports/<job_id> 工作目录一起清掉。
  // 已归档的正式 CSV 和 ClickHouse 数据不受影响，删的只是任务记录与中间产物。
  function deleteJob(jobId) {
    const shortId = String(jobId || '').slice(0, 12);
    const run = async () => {
      try {
        await requestJson(`${API_PATH}/jobs/${encodeURIComponent(jobId)}`, { method: 'DELETE' });
        state.jobs.delete(jobId);
        state.eta.delete(jobId);
        renderJobs();
        syncPolling();
        toast('已删除归档任务记录');
      } catch (error) {
        toast(`删除失败：${error.message || error}`);
      }
    };
    if (window.showConfirmDialog) {
      window.showConfirmDialog({
        title: '删除归档任务',
        bodyHtml: `确定删除任务 <strong>${escapeHtml(shortId)}</strong>？<br>任务记录和它的工作目录会一起删除，已归档的 CSV 与 ClickHouse 数据不受影响。`,
        confirmText: '删除',
        onConfirm: run,
      });
    } else if (confirm(`确定删除任务 ${shortId}？任务记录和工作目录会一起删除。`)) {
      run();
    }
  }

  // 清理已结束的记录：列表长期堆积时用，运行中和待恢复的任务保留。
  function cleanupJobs() {
    const finished = Array.from(state.jobs.values()).filter(
      (job) => !ACTIVE_STATUSES.has(job.status) && job.status !== 'needs_recovery',
    );
    if (!finished.length) {
      toast('没有可清理的任务记录');
      return;
    }
    const run = async () => {
      try {
        const data = await requestJson(`${API_PATH}/jobs/cleanup`, { method: 'POST' });
        state.eta.clear();
        toast(`已清理 ${data.deleted || 0} 条任务记录`);
        await loadJobs();
      } catch (error) {
        toast(`清理失败：${error.message || error}`);
      }
    };
    if (window.showConfirmDialog) {
      window.showConfirmDialog({
        title: '清理已结束任务',
        bodyHtml: `将删除 <strong>${finished.length}</strong> 条已结束的任务记录及其工作目录，运行中和待恢复的任务保留。`,
        confirmText: '清理',
        onConfirm: run,
      });
    } else if (confirm(`将删除 ${finished.length} 条已结束的任务记录，继续？`)) {
      run();
    }
  }

  datasetToggle.addEventListener('click', () => {
    const inputs = Array.from(section.querySelectorAll('.archive-dataset-checkbox'));
    const shouldSelect = !inputs.length || !inputs.every((input) => input.checked);
    inputs.forEach((input) => { input.checked = shouldSelect; });
    updateDatasetToggle();
  });
  datasetOptions.addEventListener('change', updateDatasetToggle);
  createBtn.addEventListener('click', createJob);
  cleanupBtn?.addEventListener('click', cleanupJobs);
  refreshBtn.addEventListener('click', async () => {
    refreshBtn.disabled = true;
    await Promise.all([loadDatasets(), loadJobs()]);
    refreshBtn.disabled = false;
  });
  jobsTable.addEventListener('click', (event) => {
    const action = event.target.closest('button[data-job-id]');
    if (!action) return;
    const jobId = action.dataset.jobId;
    if (action.classList.contains('archive-manifest')) openManifest(jobId);
    if (action.classList.contains('archive-download')) downloadManifest(jobId);
    if (action.classList.contains('archive-retry')) retryJob(jobId);
    if (action.classList.contains('archive-delete')) deleteJob(jobId);
  });
  [qs('#archiveManifestClose'), qs('#archiveManifestCloseBottom')].forEach((button) => {
    button?.addEventListener('click', () => { manifestDialog.hidden = true; });
  });
  manifestDownload.addEventListener('click', () => {
    if (state.manifestJobId) downloadManifest(state.manifestJobId);
  });
  manifestDialog.addEventListener('click', (event) => {
    if (event.target === manifestDialog) manifestDialog.hidden = true;
  });
  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape' && !manifestDialog.hidden) manifestDialog.hidden = true;
  });

  const archiveTab = document.querySelector('.sidebar .tab[data-target="data-archive"]');
  archiveTab?.addEventListener('click', () => {
    const title = qs('#pageTitle');
    if (title) title.textContent = '行情 CSV 备份与归档';
  });

  renderDatasets();
  loadDatasets();
  loadJobs();
})();

(function initIndexDailyPage() {
  const refreshBtn = qs('#indexDailyRefresh');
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
  let lastChartRows = []; // 最近一次绘制的走势数据，供主题切换时按新配色重绘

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

  // 加载骨架（复用 .stock-skeleton）：刷新/查询时撑住布局，视觉与「市场概览」一致
  function skeletonBlock(width, height = '16px') {
    return `<span class="stock-skeleton" style="display:inline-block;width:${width};height:${height};vertical-align:middle;"></span>`;
  }

  function showSummarySkeleton() {
    countEl.innerHTML = skeletonBlock('48px', '20px');
    rowsEl.innerHTML = skeletonBlock('96px', '20px');
    latestEl.innerHTML = skeletonBlock('96px', '20px');
    catalogBody.innerHTML = Array.from({ length: 8 }, () =>
      `<tr><td>${skeletonBlock('56px', '14px')}</td><td>${skeletonBlock('80px', '14px')}</td>` +
      `<td>${skeletonBlock('84px', '14px')}</td><td class="num">${skeletonBlock('64px', '14px')}</td></tr>`
    ).join('');
  }

  async function refreshSummary() {
    summaryStatusEl.textContent = '正在读取指数概况...';
    refreshBtn.disabled = true;
    showSummarySkeleton();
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
      countEl.textContent = '-';
      rowsEl.textContent = '-';
      latestEl.textContent = '-';
      catalogBody.innerHTML = '<tr><td colspan="4" style="text-align:center;">概况读取失败</td></tr>';
      summaryStatusEl.textContent = `概况读取失败：${error.message || error}`;
      toast(summaryStatusEl.textContent);
    } finally {
      refreshBtn.disabled = false;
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

  // 走势图配色跟随主题：暗色下坐标轴/分割线用浅色，否则深色文字在深底不可读。
  // 与 analysis-dashboard.js 的 chartTheme 取值保持一致。
  function chartTheme() {
    const dark = document.documentElement.dataset.theme === 'dark';
    return {
      text: dark ? '#cbd5e1' : '#667085',
      border: dark ? '#334155' : '#e5e7eb',
      line: dark ? '#62a0ff' : '#1677ff'
    };
  }

  // 收盘价走势图。接口按日期倒序返回，画图前反转为时间正序。
  function renderChart(rows) {
    lastChartRows = rows || [];
    if (!chartEl || typeof echarts === 'undefined') return;
    if (!rows.length) {
      chartEl.style.display = 'none';
      if (queryChart) { queryChart.dispose(); queryChart = null; }
      return;
    }
    chartEl.style.display = 'block';
    if (!queryChart) queryChart = echarts.init(chartEl);
    const theme = chartTheme();
    const ordered = rows.slice().reverse();
    queryChart.setOption({
      grid: { left: 56, right: 16, top: 24, bottom: 28 },
      tooltip: { trigger: 'axis' },
      xAxis: {
        type: 'category',
        data: ordered.map((r) => r.date),
        axisLabel: { fontSize: 10, color: theme.text },
        axisLine: { lineStyle: { color: theme.border } },
      },
      yAxis: {
        type: 'value',
        scale: true,
        axisLabel: { fontSize: 10, color: theme.text },
        splitLine: { lineStyle: { color: theme.border } },
      },
      series: [{
        name: '收盘',
        type: 'line',
        showSymbol: false,
        smooth: false,
        data: ordered.map((r) => r.close),
        lineStyle: { width: 1.5, color: theme.line },
        areaStyle: { opacity: 0.08, color: theme.line },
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
    tableBody.innerHTML = Array.from({ length: 6 }, () =>
      `<tr><td>${skeletonBlock('84px', '14px')}</td><td>${skeletonBlock('72px', '14px')}</td>` +
      `<td class="num">${skeletonBlock('56px', '14px')}</td><td class="num">${skeletonBlock('56px', '14px')}</td>` +
      `<td class="num">${skeletonBlock('56px', '14px')}</td><td class="num">${skeletonBlock('56px', '14px')}</td>` +
      `<td class="num">${skeletonBlock('64px', '14px')}</td></tr>`
    ).join('');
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
  filterEl?.addEventListener('input', applyCatalogFilter);
  window.addEventListener('resize', () => queryChart?.resize());
  // 主题切换（data-theme）时按新配色重绘走势图，避免暗色下仍是浅色坐标轴
  new MutationObserver(() => { if (lastChartRows.length) renderChart(lastChartRows); })
    .observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });

  setDefaultRange();

  const indexTab = document.querySelector('.sidebar .tab[data-target="index-daily"]');
  indexTab?.addEventListener('click', () => {
    if (countEl.textContent === '-') refreshSummary();
  });
})();
