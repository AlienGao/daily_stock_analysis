import { chromium } from 'playwright';
import fs from 'fs';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
const errs = [];
page.on('pageerror', (e) => errs.push('PAGEERROR: ' + e.message.slice(0, 200)));
page.on('console', (m) => { if (m.type() === 'error') errs.push('CONSOLE-ERR: ' + m.text().slice(0, 200)); });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1500);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('风格比值')).length >= 7,
  { timeout: 120000 },
).catch(() => {});
console.log('初始加载完成, panels =', await page.locator('div.rounded-lg.border').count());
const f = 'src/pages/PublicFundPage.tsx';
for (let i = 1; i <= 8; i++) {
  const ts = Date.now();
  fs.utimesSync(f, new Date(ts), new Date(ts)); // 触发 HMR
  await page.waitForTimeout(4000);
  try {
    const n = await page.locator('div.rounded-lg.border').count();
    const mem = await page.evaluate(() => performance.memory ? Math.round(performance.memory.usedJSHeapSize / 1048576) : -1);
    console.log(`HMR #${i}: panels=${n} heap=${mem}MB`);
  } catch (e) {
    console.log(`HMR #${i}: 页面无响应 ${e.message.slice(0, 80)}`);
  }
}
console.log('\n--- HMR 期间捕获的错误 ---');
errs.slice(0, 10).forEach((e) => console.log(e));
if (!errs.length) console.log('(无)');
await browser.close();
