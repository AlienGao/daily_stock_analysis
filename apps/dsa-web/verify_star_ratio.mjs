// 验证科创50/红利曲线面板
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
  const wraps = [...document.querySelectorAll('div[title*="滚轮缩放"]')];
  return wraps.map((el) => {
    const card = el.closest('div.rounded-lg');
    const text = card.textContent || '';
    const line = card.querySelector('.recharts-line-curve');
    const stroke = line ? line.getAttribute('stroke') : null;
    const m = text.match(/当前值分位\s*(.*)$/);
    return {
      title: (card.querySelector('span')?.textContent || '').slice(0, 40),
      stroke,
      pct: m ? m[1].trim() : null,
      hasRef: text.includes('成长极致'),
    };
  });
});
console.log(JSON.stringify(info, null, 1));
const second = page.locator('div[title*="滚轮缩放"]').nth(1);
const card2 = second.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
await card2.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_star_ratio.png' });
await browser.close();
