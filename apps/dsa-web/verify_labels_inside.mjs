// 验证极值/最新值标签不超出折线图边界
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

const check = (state) =>
  page.evaluate((state) => {
    const chart = document.querySelector('div[title*="滚轮缩放"] .recharts-wrapper');
    if (!chart) return { err: 'no chart' };
    const cr = chart.getBoundingClientRect();
    const bad = [];
    const labels = [];
    for (const l of chart.querySelectorAll('.recharts-label')) {
      const t = l.textContent || '';
      if (!/^(高|低)\s[\d.]+$|^\d\.\d{4}$/.test(t)) continue;
      const r = l.getBoundingClientRect();
      labels.push(`${t}@[${Math.round(r.left - cr.left)},${Math.round(r.top - cr.top)}]`);
      if (r.left < cr.left + 2 || r.right > cr.right - 2 || r.top < cr.top + 2 || r.bottom > cr.bottom - 2) bad.push(t);
    }
    return { state, labels, overflow: bad.length ? bad : '无' };
  }, state);

console.log(JSON.stringify(await check('默认视图')));
const card = wrap.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
await card.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_labels_inside_1y.png' });
await wrap.dblclick();
await page.waitForTimeout(500);
console.log(JSON.stringify(await check('全量视图')));
await card.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_labels_inside_full.png' });
const box = await wrap.boundingBox();
for (let i = 0; i < 5; i++) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(150);
}
console.log(JSON.stringify(await check('放大5档')));
await card.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_labels_inside_zoom.png' });
await browser.close();
