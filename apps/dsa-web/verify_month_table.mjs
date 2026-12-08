import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(12000);

const hasTitle = await page.getByText('月度融资余额变化（全量').count();
console.log('table title present:', hasTitle > 0);

const card = page.locator('div.rounded-lg.border', { hasText: 'ETF 融资余额合计变化' }).last();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);

const rows = await card.locator('tbody tr').count();
console.log('table rows (expect ~47, 2023-02..2026-12):', rows);
if (rows > 0) {
  const first = await card.locator('tbody tr').first().innerText();
  const last = await card.locator('tbody tr').last().innerText();
  console.log('newest row:', first.replace(/\n/g, ' | '));
  console.log('oldest row:', last.replace(/\n/g, ' | '));
}
await card.screenshot({ path: 'shot_month_table.png' });
console.log('saved shot_month_table.png');
await browser.close();
