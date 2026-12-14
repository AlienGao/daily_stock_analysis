// 验证中证2000/沪深300 比值面板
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
await page.waitForTimeout(6000);
const info = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const card = el.closest('div.rounded-lg');
    const t = card.textContent || '';
    const line = card.querySelector('.recharts-line-curve');
    const labels = [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent).filter((x) => /分位/.test(x));
    return {
      title: (card.querySelector('span')?.textContent || '').slice(0, 30),
      stroke: line ? line.getAttribute('stroke') : null,
      note: t.includes('小盘占优') ? '有大小盘说明' : null,
      quantiles: labels,
    };
  });
});
console.log(JSON.stringify(info, null, 1));
const third = page.locator('div[title*="滚轮缩放"]').nth(2);
const card3 = third.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
await card3.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_zz2000_ratio.png' });
// 双击全量也应正常
await third.dblclick();
await page.waitForTimeout(500);
const full = await page.evaluate(() => {
  const el = [...document.querySelectorAll('div[title*="滚轮缩放"]')][2];
  const t = (el.closest('div.rounded-lg')?.textContent) || '';
  return { view: t.match(/视图 (\S+) ~ (\S+)/)?.slice(1) ?? null, note: t.match(/数据 (\S+) ~ (\S+)/)?.slice(1) };
});
console.log('中证2000 面板全量视图:', JSON.stringify(full));
await browser.close();
