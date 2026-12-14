// 验证 tooltip 增加历史分位
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(3000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(5000);
// 三块面板各悬停一次取 tooltip
const tips = [];
for (let p = 0; p < 3; p++) {
  const wrap = page.locator('div[title*="滚轮缩放"]').nth(p);
  await wrap.scrollIntoViewIfNeeded();
  await page.waitForTimeout(200);
  const box = await wrap.boundingBox();
  await page.mouse.move(box.x + box.width * 0.7, box.y + box.height * 0.5);
  await page.waitForTimeout(400);
  const tip = await page.evaluate(() => {
    const t = document.querySelector('.recharts-tooltip-wrapper');
    if (!t || getComputedStyle(t).visibility === 'hidden') return null;
    return t.textContent.replace(/\s+/g, ' ').trim();
  });
  tips.push(tip);
}
tips.forEach((t, i) => console.log(`面板${i + 1}:`, t));
await browser.close();
