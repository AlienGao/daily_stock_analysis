import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';

const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(12000);

const card = page.locator('div.rounded-lg.border', { hasText: 'ETF 融资余额合计变化' }).last();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);

// 1) 无文字标注检查：图上不应再有月度变化文字（分位线标签除外）
const markLabels = await card.locator('svg text').allTextContents();
const hasMonthLabel = markLabels.some((t) => /亿（/.test(t));
console.log('chart text labels:', JSON.stringify(markLabels));
console.log('month text on chart (expect false):', hasMonthLabel);

// 2) 圆点数量
const dots = await card.locator('.recharts-reference-dot circle').count();
console.log('month-end dots:', dots);

// 3) 悬停一个月末圆点，验证 tooltip 月度变化行
const dot = card.locator('.recharts-reference-dot circle').nth(dots - 2);
const box = await dot.boundingBox();
if (box) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 8 });
  await page.waitForTimeout(1200);
  const tip = await card.locator('.recharts-tooltip-wrapper').innerText().catch(() => '');
  console.log('tooltip content:', JSON.stringify(tip));
}
await card.screenshot({ path: 'shot_etf_card_tooltip.png' });
console.log('saved shot_etf_card_tooltip.png');
await browser.close();
