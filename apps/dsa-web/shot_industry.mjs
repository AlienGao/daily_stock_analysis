import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';

const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('行业两融', { exact: true }).first().click();
await page.waitForTimeout(15000);

const card = page.locator('div.rounded-lg.border', { hasText: '行业融资余额变化' }).last();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);

// 1) 默认选中行业（Select 中展示的 tag）
const tags = await card.locator('.ant-select .ant-select-selection-item').allTextContents();
console.log('default selected industries:', JSON.stringify(tags));

// 2) 月末圆点数（3 行业 × 12-13 月）
const dots = await card.locator('.recharts-reference-dot circle').count();
console.log('month-end dots (expect ~36-39):', dots);

// 3) 悬停一个圆点验证 tooltip
const dot = card.locator('.recharts-reference-dot circle').nth(Math.floor(dots / 2));
const box = await dot.boundingBox();
if (box) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 8 });
  await page.waitForTimeout(1200);
  const tip = await card.locator('.recharts-tooltip-wrapper').innerText().catch(() => '');
  console.log('tooltip:', JSON.stringify(tip));
}

// 4) 刷选窗口起止（brush 文本，验证近 1 年）
const brushText = await card.locator('.recharts-brush').innerText().catch(() => '');
console.log('brush ticks:', JSON.stringify(brushText.slice(0, 80)));

await card.screenshot({ path: 'shot_industry_card.png' });
console.log('saved shot_industry_card.png');
await browser.close();
