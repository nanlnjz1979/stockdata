const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const CSS_PATH = path.join(__dirname, '..', 'styles.css');
const css = fs.readFileSync(CSS_PATH, 'utf8');

/**
 * 锁定「吸顶表头必须不透明」这一类 bug。
 *
 * 真实事故：CSV 异常值检测表滚动时，表头「样例定位」和数据行
 * 「第 N 行 1993-07-29 …」叠在一起，看起来像数据和表头混在一起。
 * 暗色主题的 --panel 是 rgba(255,255,255,0.04)，sticky <th> 用半透明底色，
 * 正文文字会透上来。--surface 在明/暗两套主题里都是不透明色。
 */

function cssRules(src) {
  const rules = [];
  const re = /([^{}]+)\{([^{}]*)\}/g;
  let match;
  while ((match = re.exec(src)) !== null) {
    rules.push({
      selector: match[1].trim().replace(/\s+/g, ' '),
      body: match[2],
    });
  }
  return rules;
}

const stickyHeaders = cssRules(css).filter(rule =>
  /\bth\b|thead/.test(rule.selector)
  && /position:\s*sticky/.test(rule.body)
  && /top:\s*0\b/.test(rule.body)
);

function backgroundOf(body) {
  const match = body.match(/background(?:-color)?\s*:\s*([^;]+)/);
  return match ? match[1].trim() : null;
}

test('cover the sticky inspection tables that scroll', () => {
  const selectors = stickyHeaders.map(rule => rule.selector).join('\n');
  for (const expected of [
    '.csv-scan-table th',
    '.incremental-closure-table thead th',
    '.delisted-table thead th',
  ]) {
    assert.ok(
      selectors.includes(expected),
      `未找到吸顶表头规则：${expected}`,
    );
  }
});

test('the --surface token stays opaque in both themes', () => {
  const values = [...css.matchAll(/--surface\s*:\s*([^;]+);/g)]
    .map(match => match[1].trim());
  assert.ok(values.length >= 2, '应覆盖明/暗两套主题的 --surface 定义');
  for (const value of values) {
    assert.match(
      value,
      /^#[0-9a-fA-F]{3,8}$/,
      `--surface 必须是不透明色，实际为 ${value}；改成半透明会让吸顶表头再次透出正文`,
    );
  }
});

test('sticky table headers use an opaque background', () => {
  assert.ok(stickyHeaders.length >= 3, '至少应覆盖三张吸顶表头');
  for (const rule of stickyHeaders) {
    const background = backgroundOf(rule.body);
    assert.ok(background, `${rule.selector} 缺少 background 声明`);
    assert.match(
      background,
      /^(?:var\(--surface\)|#[0-9a-fA-F]{3,8})$/,
      `${rule.selector} 的吸顶表头必须用不透明底色；半透明的 --panel / --inset 会让滚动中的数据文字透进表头`,
    );
  }
});
