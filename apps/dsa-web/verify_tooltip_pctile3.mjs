import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(3000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(5000);
const tips = [];
for (let p = 0; p < 3; p++) {
  const wrap = page.locator('div[title*="滚轮缩放"]').nth(p);
  const chart = wrap.locator('.recharts-wrapper');
  await chart.scrollIntoViewIfNeeded();
  await page.waitForTimeout(400);
  const box = await chart.boundingBox();
  await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.5);
  await page.waitForTimeout(300);
  await page.mouse.move(box.x + box.width * 0.65, box.y + box.height * 0.5);
  await page.waitForTimeout(500);
  const tip = await page.evaluate((p) => {
    const wrap = [...document.querySelectorAll('div[title*="滚轮缩放"]')][p];
    const t = wrap.querySelector('.recharts-tooltip-wrapper');
    if (!t || getComputedStyle(t).visibility === 'hidden') return null;
    return t.textContent.replace(/\s+/g, ' ').trim();
  }, p);
  tips.push(tip);
}
tips.forEach((t, i) => console.log(`面板${i + 1}:`, t));
await browser.close();
