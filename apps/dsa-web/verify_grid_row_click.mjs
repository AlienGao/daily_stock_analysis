// 验证宽基 tab 网格行点击 → 底部趋势图切换到该行指数
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });
page.on('console', (m) => { if (m.type() === 'error' && !/favicon/.test(m.text())) console.log('[console.error]', m.text().slice(0, 150)); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(4000);

// 点击网格中名称含"沪深300"的行
const targetRow = page.locator('.ant-table-tbody tr.ant-table-row', { hasText: '沪深300' }).first();
await targetRow.scrollIntoViewIfNeeded();
await page.waitForTimeout(500);
const rowName = await targetRow.locator('td').nth(1).textContent();
console.log('点击行名称:', rowName?.trim().slice(0, 20));
await targetRow.locator('td').nth(1).click();
await page.waitForTimeout(5000);

// 读取趋势图头部文本
const chartInfo = await page.evaluate(() => {
  const header = [...document.querySelectorAll('span')].map((s) => s.textContent || '').find((t) => t.includes('融资余额变化'));
  const note = [...document.querySelectorAll('span')].map((s) => s.textContent || '').find((t) => t.includes('已叠加'));
  return { header, note };
});
console.log('头部:', chartInfo.header);
console.log('叠加提示:', chartInfo.note ?? '(无叠加)');
const ok = (chartInfo.header ?? '').includes('沪深300');
console.log(ok ? 'PASS: 点击沪深300行已切换趋势图' : 'CHECK MANUALLY');
await page.screenshot({ path: 'shot_grid_row_click.png' });
console.log('saved shot_grid_row_click.png');
await browser.close();
