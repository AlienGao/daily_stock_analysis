import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('行业两融', { exact: true }).first().click();
await page.waitForTimeout(15000);
const card = page.locator('div.rounded-lg.border', { hasText: '行业融资余额变化' }).last();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);

const hasSection = await page.getByText('月度融资余额涨幅前 5 行业').count();
console.log('section present:', hasSection > 0);

const rows = await card.locator('span.font-mono').allTextContents();
console.log('month rows:', JSON.stringify(rows));

const cardText = await card.innerText();
const idx = cardText.indexOf('月度融资余额涨幅前 5 行业');
console.log('section text:', cardText.slice(idx, idx + 1000));

await card.screenshot({ path: 'shot_monthly_top.png' });
console.log('saved shot_monthly_top.png');
await browser.close();
