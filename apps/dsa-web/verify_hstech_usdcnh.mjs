// 验证第四块面板：恒生科技/USDCNH
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(3000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(8000);
const info = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const card = el.closest('div.rounded-lg');
    const t = card.textContent || '';
    const line = card.querySelector('.recharts-line-curve');
    const labels = [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent).filter((x) => /分位 \d/.test(x));
    return {
      title: (card.querySelector('span')?.textContent || '').slice(0, 34),
      stroke: line ? line.getAttribute('stroke') : null,
      quantiles: labels,
      hasNote: t.includes('人民币'),
    };
  });
});
console.log(JSON.stringify(info, null, 1));
const fourth = page.locator('div[title*="滚轮缩放"]').nth(3);
const chart = fourth.locator('.recharts-wrapper');
await chart.scrollIntoViewIfNeeded();
await page.waitForTimeout(400);
const box = await chart.boundingBox();
await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.5);
await page.waitForTimeout(500);
const tip = await page.evaluate(() => {
  const wrap = [...document.querySelectorAll('div[title*="滚轮缩放"]')][3];
  const t = wrap.querySelector('.recharts-tooltip-wrapper');
  if (!t || getComputedStyle(t).visibility === 'hidden') return null;
  return t.textContent.replace(/\s+/g, ' ').trim();
});
console.log('面板4 tooltip:', tip);
const card4 = fourth.locator('xpath=ancestor::div[contains(@class,"rounded-lg")]');
await card4.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_hstech_usdcnh.png' });
await browser.close();
