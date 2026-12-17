import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
const errs = [];
page.on('pageerror', (e) => errs.push('PAGEERROR: ' + e.message.slice(0, 300)));
page.on('console', (m) => { if (m.type() === 'error') errs.push('CONSOLE-ERR: ' + m.text().slice(0, 300)); });
page.on('crash', () => errs.push('*** PAGE CRASHED ***'));
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
// 观察 60 秒，期间检查页面是否仍然响应
for (let i = 0; i < 12; i++) {
  await page.waitForTimeout(5000);
  try {
    const alive = await page.evaluate(() => document.body !== null);
    const panelCount = await page.locator('div.rounded-lg.border').count();
    console.log(`t+${(i + 1) * 5}s alive=${alive} panels=${panelCount}`);
  } catch (e) {
    console.log(`t+${(i + 1) * 5}s 页面无响应: ${e.message.slice(0, 100)}`);
  }
}
console.log('\n--- 捕获的错误 ---');
errs.slice(0, 20).forEach((e) => console.log(e));
if (!errs.length) console.log('(无)');
await browser.close();
