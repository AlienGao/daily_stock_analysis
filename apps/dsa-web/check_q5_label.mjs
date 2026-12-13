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
const labels = await page.evaluate(() => {
  const wraps = [...document.querySelectorAll('div[title*="滚轮缩放"]')];
  const el = wraps[1];
  return [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent).filter((t) => /分位/.test(t));
});
console.log('label 元素文本:', JSON.stringify(labels));
await browser.close();
