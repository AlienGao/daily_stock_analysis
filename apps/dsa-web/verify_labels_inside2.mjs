// 两面板 × 三视图状态：标签出界检测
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
await page.waitForTimeout(3000);
const check = (state) =>
  page.evaluate((state) => {
    return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
      const chart = el.querySelector('.recharts-wrapper');
      const cr = chart.getBoundingClientRect();
      const bad = [];
      const labels = [];
      for (const l of chart.querySelectorAll('.recharts-label')) {
        const t = l.textContent || '';
        if (!/^(高|低)\s?\(|^\d\.\d{4}$|分位/.test(t)) continue;
        const r = l.getBoundingClientRect();
        labels.push(`${t.slice(0, 12)}@[${Math.round(r.left - cr.left)},${Math.round(r.top - cr.top)}]`);
        if (r.left < cr.left + 2 || r.right > cr.right - 2 || r.top < cr.top + 2 || r.bottom > cr.bottom - 2) bad.push(t.slice(0, 12));
      }
      return { state, panel: chart.closest('.rounded-lg').textContent.includes('科创') ? 'star' : 'cyb', overflow: bad.length ? bad : '无' };
    });
  }, state);
console.log(JSON.stringify(await check('默认视图')));
const wrap = page.locator('div[title*="滚轮缩放"]').first();
await wrap.dblclick();
await page.waitForTimeout(500);
console.log(JSON.stringify(await check('全量视图')));
const box = await wrap.boundingBox();
for (let i = 0; i < 5; i++) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(150);
}
console.log(JSON.stringify(await check('放大5档')));
await browser.close();
