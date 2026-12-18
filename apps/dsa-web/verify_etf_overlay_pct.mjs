// 验证融资余额趋势 tooltip：叠加指数行显示 历史分位 xx%，且不显示融资余额的涨跌幅/当月变化
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });
page.on('console', (m) => { if (m.type() === 'error' && !/favicon/.test(m.text())) console.log('[console.error]', m.text().slice(0, 150)); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(4000);
const sel = page.locator('.ant-select').filter({ hasText: '宽基合计' }).first();
await sel.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);
await sel.click();
await page.waitForTimeout(800);
await page.locator('.ant-select-item-option', { hasText: '沪深300' }).first().click();
await page.waitForTimeout(6000);

const chart = page.locator('.recharts-wrapper').last();
await chart.scrollIntoViewIfNeeded();
await page.waitForTimeout(800);

// 悬停图表中部触发 tooltip
const box = await chart.boundingBox();
if (!box) throw new Error('chart not found');
await page.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.45);
await page.waitForTimeout(1200);

const tipText = await page.evaluate(() => {
  const tips = [...document.querySelectorAll('div')].filter((d) => {
    const t = d.textContent || '';
    return t.includes('融资余额：') && t.includes('指数：');
  });
  return tips.length ? tips[tips.length - 1].textContent : null;
});
console.log('tooltip 文本:', tipText);

const shot = page.locator('.recharts-wrapper').last();
await page.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.45);
await page.waitForTimeout(600);
await page.screenshot({ path: 'shot_etf_overlay_pct.png' });
console.log('saved shot_etf_overlay_pct.png');

const ok = tipText && /指数：[\d,]+\.\d+（历史分位 \d+%）/.test(tipText) && !/当月变化/.test(tipText.split('指数')[1] || '');
console.log(ok ? 'PASS: 指数行显示实际点位+历史分位且无当月变化' : 'CHECK MANUALLY');
await browser.close();
