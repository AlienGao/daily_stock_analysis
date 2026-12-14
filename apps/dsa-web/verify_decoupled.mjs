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
await page.waitForTimeout(4000);
const info = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const t = (el.closest('div.rounded-lg')?.textContent) || '';
    const latest = t.match(/最新 ([\d.]+)/)?.[1];
    const hi = t.match(/区间高 ([\d.]+)（([\d-]+)）/);
    const lastTick = [...el.querySelectorAll('.recharts-cartesian-axis-tick')].map((x) => x.textContent).pop();
    return { latest, hiDate: hi?.[2], lastXLabel: lastTick };
  });
});
console.log(JSON.stringify(info, null, 1));
await browser.close();
