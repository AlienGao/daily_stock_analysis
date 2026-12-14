// 验证风格比值独立 Tab + 默认展示
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(3000);

// 1) 默认 tab
const seg = await page.evaluate(() => {
  const items = [...document.querySelectorAll('.ant-segmented-item')].map((i) => ({
    label: i.textContent, selected: i.classList.contains('ant-segmented-item-selected'),
  }));
  return items;
});
console.log('1) 顶层 Tab:', JSON.stringify(seg));
await page.waitForTimeout(6000);

// 2) 默认视图应直接是三块比值面板
const panels = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const card = el.closest('div.rounded-lg');
    return (card.querySelector('span')?.textContent || '').slice(0, 20);
  });
});
console.log('2) 默认视图面板:', JSON.stringify(panels));

// 3) 切到 ETF两融 → 全部，不应再有比值面板
await page.locator('.ant-segmented-item', { hasText: 'ETF两融' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.waitForTimeout(3000);
const etfPanels = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const card = el.closest('div.rounded-lg');
    return (card.querySelector('span')?.textContent || '').slice(0, 20);
  });
});
console.log('3) ETF两融全部视图面板(应无风格比值):', JSON.stringify(etfPanels));

// 4) 切回风格比值 tab
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.waitForTimeout(3000);
const back = await page.evaluate(() => document.querySelectorAll('div[title*="滚轮缩放"]').length);
console.log('4) 切回风格比值面板数:', back);
await page.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_style_tab.png' });
await browser.close();
