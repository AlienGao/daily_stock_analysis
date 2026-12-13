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
const grab = (state) =>
  page.evaluate((state) => {
    const wraps = [...document.querySelectorAll('div[title*="滚轮缩放"]')];
    return wraps.map((el) => {
      const card = el.closest('div.rounded-lg');
      const t = card.textContent || '';
      const hdr = t.match(/区间高 [\d.]+（[\d-]+）低 [\d.]+（[\d-]+）/)?.[0] ?? null;
      const labels = [...el.querySelectorAll('.recharts-label')]
        .map((l) => l.textContent)
        .filter((x) => /^[高低]/.test(x));
      // 标签不出界检测
      const cr = el.querySelector('.recharts-wrapper')?.getBoundingClientRect();
      const overflow = cr
        ? labels.filter((_, i) => {
            const l = [...el.querySelectorAll('.recharts-label')].filter((x) => /^[高低]/.test(x.textContent))[i];
            const r = l.getBoundingClientRect();
            return r.left < cr.left + 2 || r.right > cr.right - 2 || r.top < cr.top + 2 || r.bottom > cr.bottom - 2;
          })
        : [];
      return { state, hdr, labels, overflow };
    });
  }, state);
console.log(JSON.stringify(await grab('默认视图'), null, 1));
const shot = async (idx, path) => {
  const w = page.locator('div[title*="滚轮缩放"]').nth(idx);
  const card = w.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
  await card.screenshot({ path });
};
await shot(0, '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_cyb_hiyear.png');
await shot(1, '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_star_hiyear.png');
const wrap = page.locator('div[title*="滚轮缩放"]').first();
await wrap.dblclick();
await page.waitForTimeout(500);
console.log(JSON.stringify(await grab('全量视图'), null, 1));
await browser.close();
