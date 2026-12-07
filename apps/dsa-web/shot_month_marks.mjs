import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';

const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
const errors = [];
page.on('console', (msg) => {
  if (msg.type() === 'error') errors.push(msg.text().slice(0, 500));
});
page.on('pageerror', (err) => errors.push('PAGEERROR: ' + String(err).slice(0, 500)));

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(15000);

const bodyText = await page.evaluate(() => document.body.innerText);
console.log('HAS ETF title:', bodyText.includes('ETF 融资余额合计变化'));
console.log('HAS loading:', bodyText.includes('融资余额趋势'));
console.log('HAS month hint:', bodyText.includes('每月末标注月度变化'));
console.log('--- console errors ---');
errors.slice(0, 10).forEach((e) => console.log(e));

// 滚动到 ETF 趋势图区域并截图
const card = page.locator('div.rounded-lg.border', { hasText: '融资余额' }).last();
const cnt = await card.count();
console.log('card count:', cnt);
if (cnt > 0) {
  await card.scrollIntoViewIfNeeded();
  await page.waitForTimeout(1000);
  await page.screenshot({ path: 'shot_etf_margin_month_marks.png' });
} else {
  await page.keyboard.press('End');
  await page.waitForTimeout(1500);
  await page.screenshot({ path: 'shot_etf_margin_month_marks.png' });
}
await browser.close();
