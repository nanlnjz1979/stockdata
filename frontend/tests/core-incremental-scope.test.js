const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const JS_PATH = path.join(__dirname, '..', 'js', 'status-update.js');
const source = fs.readFileSync(JS_PATH, 'utf8');
const lines = source.split('\n');

/**
 * 本文件锁定「跨 IIFE 作用域调用」这一类 bug。
 *
 * 背景：status-update.js 按功能拆成多个 `(function name(){ ... })()`，
 * 每个 IIFE 里的函数只在自身作用域可见。跨作用域裸调用会抛
 * ReferenceError。
 *
 * 真实事故：核心增量一键生成在 initManualJobs 的子 IIFE
 * bindCoreIncrementalGenerate 里，成功后调用 loadSuspensionStatus()
 * 刷新停牌面板。该函数定义在 initUpdate 里，没导出到 window，于是
 * ReferenceError 被外层 catch 吞掉，把已经成功的生成结果报成了
 * 「核心增量生成失败」。后端其实返回 200，任务已生成。
 */

/** 解析出每个顶层/嵌套 IIFE 的 [startLine, endLine]（1 基）。 */
function findIifeScopes(src) {
  const srcLines = src.split('\n');
  const stack = [];
  const scopes = [];
  srcLines.forEach((line, index) => {
    const opener = line.match(/^\s*\(function\s+(\w+)\s*\(\s*\)?\s*\{/);
    if (opener) {
      stack.push({ name: opener[1], start: index + 1 });
    }
    if (/^\s*\}\)\(\);?\s*$/.test(line)) {
      const scope = stack.pop();
      if (scope) scopes.push({ ...scope, end: index + 1 });
    }
  });
  return scopes;
}

const scopes = findIifeScopes(source);

/** 作用域内定义的名字（函数声明、函数表达式赋值、window 导出）。 */
function namesDefinedIn(scope) {
  const body = lines.slice(scope.start - 1, scope.end).join('\n');
  const names = new Set();
  for (const match of body.matchAll(/(?:async\s+)?function\s+(\w+)/g)) {
    names.add(match[1]);
  }
  for (const match of body.matchAll(/(?:const|let|var)\s+(\w+)\s*=\s*(?:async\s*)?\(/g)) {
    names.add(match[1]);
  }
  for (const match of body.matchAll(/window\.(\w+)\s*=/g)) {
    names.add(match[1]);
  }
  return names;
}

/** 作用域内被调用的标识符（剔除字符串、注释、属性访问、关键字）。 */
function namesCalledIn(scope) {
  const body = lines.slice(scope.start - 1, scope.end).join('\n');
  const stripped = body
    .replace(/(['"`])(?:\\.|(?!\1)[\s\S])*\1/g, '""')
    .replace(/\/\/.*$/gm, '')
    .replace(/\/\*[\s\S]*?\*\//g, '');
  const names = new Set();
  for (const match of stripped.matchAll(/(?<![\w.$])([a-zA-Z_$][\w$]*)\s*\(/g)) {
    names.add(match[1]);
  }
  return names;
}

const BUILTINS = new Set([
  'if', 'for', 'while', 'switch', 'catch', 'return', 'function', 'typeof',
  'await', 'new', 'fetch', 'require', 'setTimeout', 'setInterval',
  'clearInterval', 'clearTimeout', 'parseInt', 'parseFloat', 'String',
  'Number', 'Boolean', 'Array', 'Object', 'JSON', 'Math', 'Date', 'Error',
  'Map', 'Set', 'Promise', 'RegExp', 'isNaN', 'isFinite', 'encodeURIComponent',
  'decodeURIComponent', 'Intl', 'console',
]);

test('每个 IIFE 都能被解析出来', () => {
  assert.ok(scopes.length >= 8, `期望至少 8 个 IIFE，实际 ${scopes.length}`);
  assert.ok(scopes.some(scope => scope.name === 'initUpdate'));
  assert.ok(scopes.some(scope => scope.name === 'bindCoreIncrementalGenerate'));
});

test('跨作用域调用的函数都已导出到 window，不会触发 ReferenceError', () => {
  // window 上真正可用的名字
  const exportedGlobals = new Set();
  for (const match of source.matchAll(/window\.(\w+)\s*=/g)) {
    exportedGlobals.add(match[1]);
  }

  // 所有作用域内定义过的名字
  const definedAnywhere = new Set();
  for (const scope of scopes) {
    namesDefinedIn(scope).forEach(name => definedAnywhere.add(name));
  }

  const problems = [];
  for (const scope of scopes) {
    const local = namesDefinedIn(scope);
    for (const called of namesCalledIn(scope)) {
      if (BUILTINS.has(called)) continue;
      if (local.has(called)) continue;
      // window 上有 → 走全局，安全
      if (exportedGlobals.has(called)) continue;
      // 别的作用域里定义但没导出 → 裸调用必炸
      if (definedAnywhere.has(called)) {
        problems.push(
          `${scope.name} (第 ${scope.start}-${scope.end} 行) 调用了其它作用域定义的 ${called}()，但它没有挂到 window`,
        );
      }
    }
  }

  assert.deepEqual(problems, []);
});

test('核心增量生成后刷新停牌面板，走的是 window 上的导出', () => {
  const coreScope = scopes.find(scope => scope.name === 'bindCoreIncrementalGenerate');
  const body = lines.slice(coreScope.start - 1, coreScope.end).join('\n');

  assert.match(body, /window\.loadSuspensionStatus\(\)/);
  assert.match(body, /window\.pollProgress\(\)/);
  // 不能再有裸调用
  assert.doesNotMatch(body, /(?<![\w.$])loadSuspensionStatus\(\)/);
});

test('loadSuspensionStatus 确实被导出到 window', () => {
  assert.match(source, /window\.loadSuspensionStatus\s*=\s*loadSuspensionStatus/);
});

test('生成结果已拿到后，刷新面板失败不会把成功改报成失败', () => {
  const coreScope = scopes.find(scope => scope.name === 'bindCoreIncrementalGenerate');
  const body = lines.slice(coreScope.start - 1, coreScope.end).join('\n');

  // 刷新调用必须在自己的 try/catch 里，不能直接落进外层「生成失败」的 catch
  const callIndex = body.indexOf('window.loadSuspensionStatus()');
  assert.ok(callIndex !== -1, '应通过 window 刷新停牌面板');

  const refreshTry = body.lastIndexOf('try {', callIndex);
  assert.ok(refreshTry !== -1, '刷新调用应包在自己的 try 里');
  assert.ok(refreshTry < callIndex, '刷新调用的 try 应位于调用之前');

  const refreshCatch = body.indexOf('catch (refreshErr)', callIndex);
  assert.ok(refreshCatch > callIndex, '刷新调用应有独立的 catch (refreshErr)');

  // 外层 catch 的提示语是生成失败，里面不该出现刷新相关的错误文案
  const outerCatch = body.indexOf('catch (err)', refreshCatch);
  assert.ok(outerCatch > refreshCatch, '外层生成失败 catch 应在刷新 catch 之后');
});

test('停牌面板同时兼容 codes 与 items 两种接口形状', () => {
  // 更新状态接口给 codes，停牌名单接口给 items
  assert.match(source, /Array\.isArray\(status\.codes\)/);
  assert.match(source, /Array\.isArray\(status\.items\)/);
});

test('核心增量一键入口包含申万指数阶段并可跳转到申万更新面板', () => {
  const coreScope = scopes.find(scope => scope.name === 'bindCoreIncrementalGenerate');
  const body = lines.slice(coreScope.start - 1, coreScope.end).join('\n');

  assert.match(body, /key:\s*'sw_index'/);
  assert.match(body, /label:\s*'申万指数'/);
  assert.match(body, /sw_update/);
});

test('核心增量一键入口包含股票复权因子阶段', () => {
  const coreScope = scopes.find(scope => scope.name === 'bindCoreIncrementalGenerate');
  const body = lines.slice(coreScope.start - 1, coreScope.end).join('\n');

  assert.match(body, /key:\s*'fq_factor'/);
  assert.match(body, /label:\s*'股票复权因子'/);
  assert.match(body, /key:\s*'fq_factor',\s*status:\s*'pending'/);
  assert.match(body, /key:\s*'fq_factor',\s*status:\s*'blocked'/);
});

test('停牌阶段优先展示后端返回的真实处理说明', () => {
  const coreScope = scopes.find(scope => scope.name === 'bindCoreIncrementalGenerate');
  const body = lines.slice(coreScope.start - 1, coreScope.end).join('\n');

  assert.match(
    body,
    /if \(stage\.status === 'success'\) \{\s*return stage\.message \|\|/,
  );
});
