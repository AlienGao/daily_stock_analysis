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
await page.waitForTimeout(4000);
for (const [i, name] of [[0, 'cyb'], [1, 'star']]) {
  const w = page.locator('div[title*="滚轮缩放"]').nth(i);
  await w.scrollIntoViewIfNeeded();
  await page.waitForTimeout(300);
  const card = w.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
  await card.screenshot({ path: `/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_overlap_${name}.png` });
}
await browser.close();
