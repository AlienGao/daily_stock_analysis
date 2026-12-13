import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(2000);
const wrap = page.locator('div[title*="滚轮缩放"]');
await wrap.scrollIntoViewIfNeeded();
await page.waitForTimeout(300);
const found = await page.evaluate(() => {
  const el = document.querySelector('div[title*="滚轮缩放"]');
  const labels = [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent);
  return labels.filter((t) => /0\.\d{4}/.test(t));
});
console.log('图中数值标注:', JSON.stringify(found));
const card = wrap.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
await card.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_style_ratio_latest.png' });
// 全量视图也要有标注
await wrap.dblclick();
await page.waitForTimeout(500);
const foundFull = await page.evaluate(() => {
  const el = document.querySelector('div[title*="滚轮缩放"]');
  const labels = [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent);
  return labels.filter((t) => /0\.\d{4}/.test(t));
});
console.log('全量视图标注:', JSON.stringify(foundFull));
await browser.close();
