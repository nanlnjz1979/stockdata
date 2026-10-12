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

  // 恢复目标表名：勾选「集群」时写入聚合表 stock_daily_all，否则写单机表 stock_daily。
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

  // 一键装载：把「合并追加目录 -> 生成 all.csv -> 导入 ClickHouse」串成一次操作。
  // 原先这三步要在页面上分别手工触发，增量数据会一直堆在 append 目录里。
  // 股票与申万共用同一套流程，只是路径/表名/元素不同。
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
      logEl.innerHTML += `<div style="color:${color || '#555'}">${message}</div>`;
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

  // 指数全量/增量生成：先 dry-run 预览，确认后再执行
  async function postIndexTask(url, button, pendingText, title) {
    const oldText = button.textContent;
    button.disabled = true;
    actionStatusEl.textContent = '预览中...';
    let preview;
    try {
      preview = await fetchDryRun(url);
    } catch (error) {
      actionStatusEl.textContent = `预览失败：${error.message || error}`;
      toast(actionStatusEl.textContent);
      button.disabled = false;
      return;
    }
    button.disabled = false;

    if (preview.already_exists || preview.already_running) {
      actionStatusEl.textContent = preview.message || '已有任务在进行';
      toast(actionStatusEl.textContent);
      return;
    }

    const willGenerate = preview.generated ?? 0;
    if (willGenerate <= 0) {
      actionStatusEl.textContent = preview.message || '没有需要生成的任务';
      toast(actionStatusEl.textContent);
      return;
    }

    const skipLines = [];
    if (preview.skipped_no_range) skipLines.push(`跳过·无新增区间：${preview.skipped_no_range}`);
    if (preview.skipped_non_trading) skipLines.push(`跳过·均为非交易日：${preview.skipped_non_trading}`);
    if (preview.skipped_duplicate) skipLines.push(`跳过·已存在相同任务：${preview.skipped_duplicate}`);
    const totalLine = preview.total ? `<li>覆盖指数总数：${preview.total}</li>` : '';
    const skipHtml = skipLines.map(l => `<li>${l}</li>`).join('');

    window.showConfirmDialog({
      title: title || '确认生成任务',
      confirmText: `生成 ${willGenerate} 个任务`,
      bodyHtml: `
        <p style="margin-top:0;">将生成 <strong>${willGenerate}</strong> 个任务并入队。</p>
        <ul style="margin:8px 0 0; padding-left:18px; color:var(--muted); font-size:13px; line-height:1.9;">
          ${totalLine}${skipHtml}
        </ul>
        <p style="margin-bottom:0; color:var(--muted); font-size:12px;">任务只会入队，由更新队列实际执行。</p>
      `,
      onConfirm: () => runIndexTask(url, button, pendingText, oldText)
    });
  }

  async function runIndexTask(url, button, pendingText, oldText) {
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
  fullBtn?.addEventListener('click', () => postIndexTask(`${API_BASE}/api/stocks/update/index/full`, fullBtn, '正在生成全量任务...'));
  incrementalBtn?.addEventListener('click', () => postIndexTask(`${API_BASE}/api/stocks/update/index/incremental`, incrementalBtn, '正在生成增量任务...'));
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
