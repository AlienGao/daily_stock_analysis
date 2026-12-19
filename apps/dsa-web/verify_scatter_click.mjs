// 验证：点击散点 → 「已选中」chip 出现 + 表格筛选出该基金；点 × 取消后恢复
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1720, height: 1300 } });
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 200)));
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);

await page.locator('.ant-segmented-item', { hasText: '基金全量' }).first().click();
await page.waitForTimeout(9000);

const canvas = page.locator('canvas').last();
const box = await canvas.boundingBox();
console.log('canvas box:', JSON.stringify(box));
if (!box) { console.log('FAIL: no canvas'); process.exit(1); }

// 从接口取 est 极值点，按 grid 精确换算像素坐标点击
const resp = await page.evaluate(async () => {
  const r = await fetch('/api/v1/public-fund/nav-deviation-scatter');
  return r.json();
});
const lim = Math.max(0.5, Math.ceil(Math.max(...resp.points.map((p) => Math.max(Math.abs(p.e ?? 0), Math.abs(p.a ?? 0)))) * 105) / 100);
console.log('lim =', lim);
// 目标：est 最大且为正的点（右上孤立点，symbol 大易命中）
const target = resp.points.filter((p) => p.e != null).sort((a, b) => b.e - a.e)[0];
console.log('目标点:', target.n, target.c, 'e=', target.e, 'a=', target.a);
const grid = { left: 56, right: 24, top: 36, bottom: 44 };
const plotW = box.width - grid.left - grid.right;
const plotH = box.height - grid.top - grid.bottom;
const px = box.x + grid.left + ((target.e + lim) / (2 * lim)) * plotW;
const py = box.y + grid.top + ((lim - target.a) / (2 * lim)) * plotH;
console.log('点击像素(相对canvas):', px - box.x, py - box.y);
await page.mouse.click(px, py);
await page.waitForTimeout(1500);
const chip = await page.evaluate(() => document.body.innerText.includes('已选中：'));
console.log('chip 出现:', chip);
const clicked = chip;
if (!clicked) { console.log('FAIL: 未命中任何散点'); await page.screenshot({ path: '/tmp/verify_scatter_click.png' }); process.exit(1); }

// 检查表格筛选结果与搜索框
const state = await page.evaluate(() => {
  const text = document.body.innerText;
  const chip = (text.match(/已选中：([^\n]*)/) || [])[1];
  const searchVal = document.querySelector('input')?.value ?? '';
  const rows = document.querySelectorAll('.ant-table-tbody tr.ant-table-row').length;
  const total = (text.match(/匹配\s*([\d,]+)\s*只基金/) || text.match(/共\s*([\d,]+)\s*只基金/) || [])[1];
  return { chip, searchVal, rows, total };
});
console.log('chip:', state.chip);
console.log('搜索框:', state.searchVal, '| 表格行数:', state.rows, '| 匹配数:', state.total);

await page.screenshot({ path: '/tmp/verify_scatter_click.png' });

// 点 × 取消
await page.locator('button', { hasText: '×' }).first().click();
await page.waitForTimeout(3000);
const after = await page.evaluate(() => {
  const text = document.body.innerText;
  return { chip: text.includes('已选中：'), total: (text.match(/共\s*([\d,]+)\s*只基金/) || [])[1] };
});
console.log('取消后 chip:', after.chip, '| 共基金数:', after.total);

await page.screenshot({ path: '/tmp/verify_scatter_unclick.png' });
await browser.close();
console.log('DONE');
