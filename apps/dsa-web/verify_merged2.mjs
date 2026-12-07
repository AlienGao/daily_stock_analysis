import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(12000);
const seg = page.locator('.ant-segmented').last();
await seg.scrollIntoViewIfNeeded();
await page.waitForTimeout(1000);
const cls = await seg.locator('.ant-segmented-item').evaluateAll((els) =>
  els.map((e) => ({ label: e.textContent, selected: e.className.includes('selected') })));
console.log('segments:', JSON.stringify(cls));
const tableRows = await page.locator('tbody tr').count();
console.log('table rows:', tableRows);
if (tableRows > 0) {
  const r0 = await page.locator('tbody tr').first().innerText();
  console.log('row1:', r0.replace(/\n/g, ' | ').slice(0, 160));
}
await seg.screenshot({ path: 'shot_merged_default.png' });
await page.screenshot({ path: 'shot_merged_page.png' });
await browser.close();
