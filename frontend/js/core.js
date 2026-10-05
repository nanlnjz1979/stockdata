// =======================================
// 内存管理模块 - 优化长时间运行的内存占用
// =======================================
const MemoryManager = {
  // 定时器注册表
  intervals: new Map(),
  timeouts: new Map(),
  
  // echarts图表实例注册表
  charts: new Map(),
  
  // 数据缓存注册表
  caches: new Map(),
  
  // 事件监听器注册表
  listeners: new Map(),
  
  // 注册定时器
  registerInterval(key, intervalId) {
    this.intervals.set(key, intervalId);
  },
  
  // 注册延时器
  registerTimeout(key, timeoutId) {
    this.timeouts.set(key, timeoutId);
  },
  
  // 注册图表实例
  registerChart(key, chartInstance) {
    this.charts.set(key, chartInstance);
  },
  
  // 注册数据缓存
  registerCache(key, cacheData) {
    this.caches.set(key, cacheData);
  },
  
  // 注册事件监听器
  registerListener(target, eventType, handler, key) {
    const listenerKey = key || `${target.tagName || 'window'}_${eventType}_${Date.now()}`;
    target.addEventListener(eventType, handler);
    this.listeners.set(listenerKey, { target, eventType, handler });
    return listenerKey;
  },
  
  // 清理单个定时器
  clearInterval(key) {
    const intervalId = this.intervals.get(key);
    if (intervalId) {
      clearInterval(intervalId);
      this.intervals.delete(key);
      console.log('[MemoryManager] 清理定时器:', key);
    }
  },
  
  // 清理单个延时器
  clearTimeout(key) {
    const timeoutId = this.timeouts.get(key);
    if (timeoutId) {
      clearTimeout(timeoutId);
      this.timeouts.delete(key);
      console.log('[MemoryManager] 清理延时器:', key);
    }
  },
  
  // 清理单个图表
  disposeChart(key) {
    const chart = this.charts.get(key);
    if (chart) {
      chart.dispose();
      this.charts.delete(key);
      console.log('[MemoryManager] 销毁图表:', key);
    }
  },
  
  // 清理单个缓存
  clearCache(key) {
    if (this.caches.has(key)) {
      this.caches.set(key, null);
      this.caches.delete(key);
      console.log('[MemoryManager] 清理缓存:', key);
    }
  },
  
  // 移除单个事件监听器
  removeListener(key) {
    const listener = this.listeners.get(key);
    if (listener) {
      listener.target.removeEventListener(listener.eventType, listener.handler);
      this.listeners.delete(key);
      console.log('[MemoryManager] 移除监听器:', key);
    }
  },
  
  // 清理所有定时器
  clearAllIntervals() {
    let count = 0;
    this.intervals.forEach((id, key) => {
      clearInterval(id);
      count++;
    });
    this.intervals.clear();
    console.log(`[MemoryManager] 清理了 ${count} 个定时器`);
  },
  
  // 清理所有延时器
  clearAllTimeouts() {
    let count = 0;
    this.timeouts.forEach((id, key) => {
      clearTimeout(id);
      count++;
    });
    this.timeouts.clear();
    console.log(`[MemoryManager] 清理了 ${count} 个延时器`);
  },
  
  // 清理所有图表
  disposeAllCharts() {
    let count = 0;
    this.charts.forEach((chart, key) => {
      chart.dispose();
      count++;
    });
    this.charts.clear();
    console.log(`[MemoryManager] 销毁了 ${count} 个图表`);
  },
  
  // 清理所有缓存
  clearAllCaches() {
    let count = 0;
    this.caches.forEach((data, key) => {
      count++;
    });
    this.caches.clear();
    console.log(`[MemoryManager] 清理了 ${count} 个缓存`);
  },
  
  // 移除所有事件监听器
  removeAllListeners() {
    let count = 0;
    this.listeners.forEach((listener, key) => {
      listener.target.removeEventListener(listener.eventType, listener.handler);
      count++;
    });
    this.listeners.clear();
    console.log(`[MemoryManager] 移除了 ${count} 个监听器`);
  },
  
  // 全面清理
  cleanupAll() {
    console.log('[MemoryManager] 开始全面内存清理...');
    this.clearAllIntervals();
    this.clearAllTimeouts();
    this.disposeAllCharts();
    this.clearAllCaches();
    // 不清理监听器，避免影响页面功能
    console.log('[MemoryManager] 内存清理完成');
    // 建议触发垃圾回收
    if (window.gc) {
      try { window.gc(); } catch(e) {}
    }
  },
  
  // 获取内存统计
  getStats() {
    return {
      intervals: this.intervals.size,
      timeouts: this.timeouts.size,
      charts: this.charts.size,
      caches: this.caches.size,
      listeners: this.listeners.size,
      timestamp: new Date().toLocaleTimeString()
    };
  },
  
  // 打印内存统计
  logStats() {
    const stats = this.getStats();
    console.log('[MemoryManager] 内存状态:', stats);
  }
};

// 页面隐藏时清理内存
document.addEventListener('visibilitychange', () => {
  if (document.hidden) {
    console.log('[MemoryManager] 页面隐藏，执行轻量内存清理');
    // 只清理缓存，保留定时器和图表
    MemoryManager.clearAllCaches();
  }
});

// 定期清理（每30分钟）
MemoryManager.registerInterval('periodicCleanup', setInterval(() => {
  console.log('[MemoryManager] 执行定期清理');
  MemoryManager.clearAllCaches();
  MemoryManager.logStats();
}, 30 * 60 * 1000));

console.log('[MemoryManager] 内存管理模块已初始化');

// =======================================
// 简易事件工具
// =======================================
function qs(sel) { return document.querySelector(sel); }
function qsa(sel) { return Array.from(document.querySelectorAll(sel)); }
function toast(msg, timeout = 2200) {
  const el = qs('#toast');
  el.textContent = msg;
  el.style.display = 'block';
  const toastTimeout = setTimeout(() => { el.style.display = 'none'; }, timeout);
  MemoryManager.registerTimeout('toast_' + Date.now(), toastTimeout);
}
const API_BASE = 'http://127.0.0.1:8000';

// 主题切换（暗色/亮色）
(function initThemeToggle(){
  const btn = qs('#themeToggle');
  if (!btn) return;
  let dark = false;
  const apply = () => {
    document.documentElement.setAttribute('data-theme', dark ? 'dark' : 'light');
    btn.innerHTML = dark ? '<i class="ri-sun-line"></i> 亮色' : '<i class="ri-moon-line"></i> 夜间';
  };
  btn.addEventListener('click', () => { dark = !dark; apply(); });
  apply();
})();

// 内存清理功能
(function initMemoryClean(){
  const btn = qs('#memoryCleanBtn');
  if (!btn) return;
  
  btn.addEventListener('click', () => {
    console.log('[内存清理] 用户点击清理内存');
    
    // 记录清理前的状态
    const beforeStats = MemoryManager.getStats();
    console.log('[内存清理] 清理前状态:', beforeStats);
    
    // 执行全面清理
    MemoryManager.cleanupAll();
    
    // 记录清理后的状态
    const afterStats = MemoryManager.getStats();
    console.log('[内存清理] 清理后状态:', afterStats);
    
    // 提示用户
    toast('内存清理完成！释放了缓存数据', 3000);
  });
  
  console.log('[内存清理] 初始化完成');
})();

