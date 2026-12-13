// 验证风格比值曲线拉长到近 10 年
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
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
  const card = el.closest('div.rounded-xl') || el.parentElement;
  const text = card.textContent || '';
  const m = text.match(/最新比值 [\d.]+/);
  const range = text.match(/(\d{4}-\d{2}-\d{2}) ~ (\d{4}-\d{2}-\d{2})/);
  return { latest: m ? m[0] : null, range: range ? [range[1], range[2]] : null };
});
console.log('卡片信息:', JSON.stringify(info));
await page.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_style_ratio_10y.png' });
await browser.close();
