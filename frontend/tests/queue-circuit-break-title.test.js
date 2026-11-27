const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const JS_PATH = path.join(__dirname, '..', 'js', 'status-update.js');
const source = fs.readFileSync(JS_PATH, 'utf8');

/**
 * 锁定「队列熔断告警标题按后端定性走」。
 *
 * 标题原先写死「数据源异常」，但熔断有三种成因：数据源故障、本机网络故障
 * （2026-11-18 那批 ETF 158xxx 就是 DNS 解析失败）、进程环境异常。标题写死
 * 会把排查方向带偏。
 */
function loadTitleBuilder() {
  const start = source.indexOf('function renderQueueAlert(');
  const end = source.indexOf('function ', start + 10);
  assert.ok(start !== -1, '需要 renderQueueAlert');
  const block = source.slice(start, end === -1 ? undefined : end);

  const titleEl = { textContent: '' };
  const messageEl = { textContent: '' };
  const errorEl = { textContent: '', hidden: true };
  const factsEl = { innerHTML: '' };
  const alertEl = { hidden: true, removeAttribute() {}, setAttribute() {} };

  const sandbox = {
    console,
    document: {
      getElementById(id) {
        return {
          queueUpdateAlert: alertEl,
          queueUpdateAlertTitle: titleEl,
          queueUpdateAlertMessage: messageEl,
          queueUpdateAlertFacts: factsEl,
          queueUpdateAlertError: errorEl,
        }[id] || null;
      },
    },
    escapeHtml: (v) => String(v),
    // renderQueueAlert 依赖外层 IIFE 里取好的 DOM 引用，这里按同样的名字注入
    queueAlertEl: alertEl,
    queueAlertTitleEl: titleEl,
    queueAlertMessageEl: messageEl,
    queueAlertFactsEl: factsEl,
    queueAlertErrorEl: errorEl,
    queueTaskTypeLabel: (taskType) => ({
      ETF_Update: 'ETF 日线',
      STOCK_Update: '股票日线',
    })[taskType] || taskType,
  };
  const ctx = vm.createContext(sandbox);
  vm.runInContext(block, ctx);

  return {
    render: (qctrl) => vm.runInContext('renderQueueAlert', ctx)(qctrl),
    titleEl,
    messageEl,
  };
}

test('本机网络故障熔断时标题不再写「数据源异常」', () => {
  const { render, titleEl } = loadTitleBuilder();
  render({
    circuit_break: {
      active: true,
      message: '已熔断停止：ETF_Update 连续失败 120 条且零成功，疑似本机网络故障（DNS/连接）；剩余任务保留待处理，确认网络恢复后点击「启动」继续，无需重新生成任务',
      task_type: 'ETF_Update',
      limit: 120,
    },
  });
  assert.match(titleEl.textContent, /本机网络异常/);
  assert.doesNotMatch(titleEl.textContent, /数据源异常/);
});

test('数据源故障熔断仍显示数据源异常', () => {
  const { render, titleEl } = loadTitleBuilder();
  render({
    circuit_break: {
      active: true,
      message: '已熔断停止：ETF_Update 连续失败 30 条且零成功，疑似数据源持续故障；剩余任务保留待处理，检查数据源后可重新启动',
      task_type: 'ETF_Update',
      limit: 30,
    },
  });
  assert.match(titleEl.textContent, /ETF 日线数据源异常/);
});

test('进程环境异常熔断显示进程环境异常', () => {
  const { render, titleEl } = loadTitleBuilder();
  render({
    circuit_break: {
      active: true,
      message: '已熔断停止：STOCK_Update 连续失败 30 条且零成功，疑似进程环境异常（递归爆栈）；剩余任务保留待处理，重启后端进程后才能恢复，仅重启队列无效',
      task_type: 'STOCK_Update',
      limit: 30,
    },
  });
  assert.match(titleEl.textContent, /进程环境异常/);
});
