// 验证宽基 tooltip PE：沪深300（tushare 全史序列按日对齐）与 深证100（蛋卷快照最新值）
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

const readTip = async () => {
  const box = await page.locator('.recharts-wrapper').last().boundingBox();
  if (!box) throw new Error('chart not found');
  await page.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.45);
  await page.waitForTimeout(1200);
  return page.evaluate(() => {
    const tips = [...document.querySelectorAll('div')].filter((d) => {
      const t = d.textContent || '';
      return t.includes('融资余额：') && t.includes('指数：');
    });
    return tips.length ? tips[tips.length - 1].textContent : null;
  });
};

for (const name of ['沪深300', '深证100']) {
  const row = page.locator('.ant-table-tbody tr.ant-table-row', { hasText: name }).first();
  await row.scrollIntoViewIfNeeded();
  await page.waitForTimeout(400);
  await row.locator('td').nth(1).click();
  await page.waitForTimeout(6000);
  const tip = await readTip();
  console.log(`[${name}] tooltip:`, tip);
}

await page.screenshot({ path: 'shot_wj_pe_tooltip.png' });
console.log('saved shot_wj_pe_tooltip.png');
await browser.close();
