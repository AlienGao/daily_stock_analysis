// 验证风格比值头部固定两行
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
const info = await page.evaluate(() => {
  const el = document.querySelector('div[title*="滚轮缩放"]');
  if (!el) return null;
  const card = el.closest('div.rounded-lg');
  const head = card.querySelector(':scope > div');
  const rows = head.querySelectorAll(':scope > div, :scope > span');
  const tops = [...rows].map((r) => Math.round(r.getBoundingClientRect().top));
  return { rowCount: rows.length, distinctRows: new Set(tops).size, text: head.textContent.replace(/\s+/g, ' ').slice(0, 220) };
});
console.log('头部:', JSON.stringify(info, null, 1));
const wrap = page.locator('div[title*="滚轮缩放"]');
await wrap.scrollIntoViewIfNeeded();
await wrap.dblclick();
await page.waitForTimeout(500);
const zoomed = await page.evaluate(() => {
  const el = document.querySelector('div[title*="滚轮缩放"]');
  const head = el.closest('div.rounded-lg').querySelector(':scope > div');
  const rows = head.querySelectorAll(':scope > div, :scope > span');
  const tops = [...rows].map((r) => Math.round(r.getBoundingClientRect().top));
  return { rowCount: rows.length, distinctRows: new Set(tops).size, hasReset: head.textContent.includes('回近 1 年') };
});
console.log('双击全量后:', JSON.stringify(zoomed));
await page.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_style_ratio_header2.png' });
await browser.close();
