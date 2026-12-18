// 验证宽基 tab 选中沪深300时融资余额曲线叠加指数走势
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });
page.on('console', (m) => { if (m.type() === 'error' && !/favicon/.test(m.text())) console.log('[console.error]', m.text().slice(0, 150)); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
// 切到宽基 tab
await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(4000);
// 滚到底部趋势图并打开选择器
const sel = page.locator('.ant-select').filter({ hasText: '宽基合计' }).first();
await sel.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);
await sel.click();
await page.waitForTimeout(800);
await page.locator('.ant-select-item-option', { hasText: '沪深300' }).first().click();
await page.waitForTimeout(6000);

const info = await page.evaluate(() => {
  const wrap = [...document.querySelectorAll('div')].find((d) => /已叠加.*指数走势/.test(d.textContent || '') && d.querySelector('.recharts-wrapper'));
  const overlayNote = [...document.querySelectorAll('span')].map((s) => s.textContent || '').find((t) => t.includes('已叠加'));
  const lines = document.querySelectorAll('.recharts-line').length;
  const rightAxis = [...document.querySelectorAll('.recharts-cartesian-axis-tick text')].map((t) => t.textContent).filter((t) => /^\d{2,3}\.\d$/.test(t || ''));
  return {
    overlayNote: overlayNote?.trim(),
    lineCount: lines,
    hasOrangeLine: !!document.querySelector('.recharts-line path[stroke="#f59e0b"], .recharts-line-curve[stroke="#f59e0b"]'),
  };
});
console.log('检查结果:', JSON.stringify(info, null, 1));
// 截图底部趋势图区域
const chart = page.locator('.recharts-wrapper').last();
await chart.scrollIntoViewIfNeeded();
await page.waitForTimeout(500);
await page.screenshot({ path: 'shot_etf_overlay.png' });
console.log('saved shot_etf_overlay.png');
await browser.close();
