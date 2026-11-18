const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const FRONTEND_DIR = path.join(__dirname, '..');
const html = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');
const js = fs.readFileSync(path.join(FRONTEND_DIR, 'js', 'status-update.js'), 'utf8');

test('增量更新区域展示申万指数卡片', () => {
  assert.match(html, /<span class="update-subhead-count">8 项<\/span>/);
  assert.match(html, /id="updateSwIndexCard"/);
  assert.match(html, /申万指数更新/);
  assert.match(html, /data-freshness="sw_index"/);
  assert.match(html, /data-pending="sw_index"/);
  assert.match(html, /id="updateSwIndex"/);
  assert.match(html, /id="updateSwIndexStatus"/);
});

test('申万指数卡片按空起点启动后端增量接口', () => {
  assert.match(js, /getElementById\('updateSwIndex'\)/);
  assert.match(js, /getElementById\('updateSwIndexStatus'\)/);
  assert.match(js, /\/api\/stocks\/sw\/index\/update/);

  const endpointIndex = js.indexOf('/api/stocks/sw/index/update');
  assert.notEqual(endpointIndex, -1);
  const binding = js.slice(Math.max(0, endpointIndex - 1200), endpointIndex + 1800);
  assert.match(binding, /method:\s*'POST'/);
  assert.match(binding, /申万增量已启动/);
  assert.match(binding, /不覆盖已有历史数据/);
});

test('申万状态深链回到增量更新卡片', () => {
  assert.match(
    js,
    /sw_index:\s*\{\s*tab:\s*'update',\s*targetId:\s*'updateSwIndexCard',\s*hint:\s*'跳到申万指数更新'/,
  );
});
