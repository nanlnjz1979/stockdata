/**
 * 前端基础工具层（全局共享，须最先加载，见 index.html 的加载顺序）。
 *
 * 职责：内存治理（MemoryManager 统一注册/回收定时器、图表、缓存、监听器）、
 * 通用 DOM 助手(qs/qsa/toast)、统一确认对话框(showConfirmDialog)、
 * dry-run 预览请求(fetchDryRun)、亮/暗主题切换。
 *
 * 注意：本文件以经典脚本(非 ES module)方式加载，MemoryManager / API_BASE / qs /
 * qsa / toast / showConfirmDialog / fetchDryRun / escapeHtml 均为全局符号，被
 * market-data、analysis-dashboard、status-update、tasks-config、backup-sync 等模块直接引用。
 */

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
// 页面生命周期：当前在哪个 section、窗口是否可见
// =======================================
// 各模块的轮询（任务监控 5s、状态卡 3s、巡检 1.5s）原先只按「按钮是否点过」
// 启动/停止，切到别的页签或把窗口最小化后仍在后台打接口。这里统一提供
// isActive(sectionId)：只有当那个 section 正显示、且窗口可见时才为真，
// 轮询回调开头判一次即可跳过无意义请求；不需要各模块自己记一套状态。
const PageLifecycle = {
  currentSection: '',
  _listeners: new Set(),

  // 切页签（由 initTabs 的 showTab 调用）
  setSection(id) {
    if (this.currentSection === id) return;
    this.currentSection = id;
    this._emit();
  },

  isActive(sectionId) {
    return this.currentSection === sectionId && document.visibilityState === 'visible';
  },

  // 订阅「可见性变化」，用于需要在恢复可见时补一次刷新的模块
  onChange(fn) {
    this._listeners.add(fn);
    return () => this._listeners.delete(fn);
  },

  _emit() {
    this._listeners.forEach((fn) => {
      try {
        fn(this.currentSection, document.visibilityState === 'visible');
      } catch (err) {
        console.error('[PageLifecycle] 监听器执行失败:', err);
      }
    });
  },
};

document.addEventListener('visibilitychange', () => PageLifecycle._emit());

// =======================================
// 简易事件工具
// =======================================
function qs(sel) { return document.querySelector(sel); }
function qsa(sel) { return Array.from(document.querySelectorAll(sel)); }
// 轻量提示：写入 #toast 元素，timeout 毫秒后自动隐藏；隐藏用的定时器注册进
// MemoryManager，便于统一回收。
// 第二参兼容三种写法：number=超时毫秒；string=级别（如 'error'，用于着色）；
// object={timeout, level}。注意：'error' 这类级别不能被当成超时（否则 0ms 一闪而过）。
function toast(msg, options = 2200) {
  let timeout = 2200;
  let level = '';
  if (typeof options === 'number') {
    timeout = options;
  } else if (typeof options === 'string') {
    level = options;
  } else if (options && typeof options === 'object') {
    timeout = options.timeout ?? timeout;
    level = options.level ?? '';
  }
  const el = qs('#toast');
  el.textContent = msg;
  el.style.display = 'block';
  el.classList.toggle('toast-error', level === 'error');
  const toastTimeout = setTimeout(() => { el.style.display = 'none'; }, timeout);
  MemoryManager.registerTimeout('toast_' + Date.now(), toastTimeout);
}
// 后端 API 基址；各业务模块的 fetch 均以此为前缀拼接（本地开发固定端口）。
const API_BASE = 'http://127.0.0.1:8000';

// 统一的 HTML 转义助手：把外部/后端返回的字符串安全地拼进 innerHTML，
// 防止数据里的 < > " ' & 破坏结构或注入脚本。
function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, c => (
    { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]
  ));
}

// 统一的确认对话框：复用 .dialog-overlay/.dialog 样式（主题安全）。
// 供各模块在「一键重活」前做二次确认，避免误触发大量任务。
// options: { title, bodyHtml, confirmText, cancelText, onConfirm }
// 返回 overlay 元素，便于测试或程序化关闭。
function showConfirmDialog(options = {}) {
  const {
    title = '请确认',
    bodyHtml = '',
    confirmText = '确认',
    cancelText = '取消',
    onConfirm = null,
  } = options;

  const overlay = document.createElement('div');
  overlay.className = 'dialog-overlay';
  overlay.innerHTML = `
    <div class="dialog" style="max-width:520px;">
      <div class="dialog-header">
        <h3></h3>
        <button class="dialog-close" type="button" aria-label="关闭">&times;</button>
      </div>
      <div class="dialog-content"></div>
      <div class="dialog-actions">
        <button class="btn outline" type="button" data-role="cancel"></button>
        <button class="btn" type="button" data-role="confirm"></button>
      </div>
    </div>
  `;
  overlay.querySelector('.dialog-header h3').textContent = title;
  overlay.querySelector('.dialog-content').innerHTML = bodyHtml;
  overlay.querySelector('[data-role="cancel"]').textContent = cancelText;
  overlay.querySelector('[data-role="confirm"]').textContent = confirmText;

  const close = () => overlay.remove();
  overlay.querySelector('.dialog-close').addEventListener('click', close);
  overlay.querySelector('[data-role="cancel"]').addEventListener('click', close);
  overlay.addEventListener('click', (e) => { if (e.target === overlay) close(); });
  overlay.querySelector('[data-role="confirm"]').addEventListener('click', async (e) => {
    e.currentTarget.disabled = true;
    try {
      if (typeof onConfirm === 'function') await onConfirm();
    } finally {
      close();
    }
  });

  document.body.appendChild(overlay);
  return overlay;
}

// 发一次 dry-run 预览请求，返回后端的预览数据（不触发真实动作）。
// 用于「一键重活」按钮在真正执行前展示将产生的影响。
async function fetchDryRun(url, body = {}) {
  const sep = url.includes('?') ? '&' : '?';
  const response = await fetch(`${url}${sep}dry_run=1`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {}),
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data.success === false) {
    throw new Error(data.message || data.error || data.detail || `HTTP ${response.status}`);
  }
  return data;
}

// 主题切换（暗色/亮色）
// 首屏的 data-theme 由 index.html 头部内联脚本决定（有手动选择用 localStorage，否则跟随系统），
// 这里只接管按钮：点击=手动固定并记住；Shift+点击=清除记忆、恢复跟随系统；
// 系统主题变化时，用户没手动选过才跟随，选过就保留手动结果。
(function initThemeToggle(){
  const btn = qs('#themeToggle');
  const root = document.documentElement;
  const KEY = 'sd-theme';
  const media = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;

  // localStorage 可能被隐私模式禁用，读不到就按「未手动选择」处理
  const saved = () => {
    try {
      const v = localStorage.getItem(KEY);
      return v === 'light' || v === 'dark' ? v : null;
    } catch (e) { return null; }
  };
  const isDark = () => root.getAttribute('data-theme') === 'dark';

  const apply = (dark) => {
    const next = dark ? 'dark' : 'light';
    // 值没变就不写属性：analysis-dashboard / backup-sync 用 MutationObserver 监听
    // data-theme 重绘图表，无意义的写入会让它们白重绘一次
    if (root.getAttribute('data-theme') !== next) root.setAttribute('data-theme', next);
    if (!btn) return;
    btn.innerHTML = dark ? '<i class="ri-sun-line"></i> 亮色' : '<i class="ri-moon-line"></i> 夜间';
    btn.title = saved()
      ? `当前固定为${dark ? '夜间' : '亮色'}主题，点击切换（Shift+点击恢复跟随系统）`
      : `跟随系统（当前${dark ? '夜间' : '亮色'}），点击固定为${dark ? '亮色' : '夜间'}`;
  };

  apply(isDark());  // 按钮文案与首屏主题对齐（脚本在 DOMContentLoaded 后加载，此时按钮已存在）

  if (btn) {
    btn.addEventListener('click', (e) => {
      if (e.shiftKey) {
        try { localStorage.removeItem(KEY); } catch (err) { /* 存储不可用时只影响记忆，不影响本次切换 */ }
        apply(media ? media.matches : false);
        return;
      }
      const dark = !isDark();
      try { localStorage.setItem(KEY, dark ? 'dark' : 'light'); } catch (err) { /* 同上 */ }
      apply(dark);
    });
  }

  if (media) {
    const onChange = (e) => { if (!saved()) apply(e.matches); };
    if (media.addEventListener) media.addEventListener('change', onChange);
    else if (media.addListener) media.addListener(onChange);  // 老 Safari 只有 addListener
  }
})();

// 内存清理按钮已移除：cleanupAll 会清掉所有轮询与图表实例且不恢复，
// 点一次自动刷新和图表就永久失效。页面隐藏时仍由 MemoryManager 清理缓存。

