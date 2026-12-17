import { chromium } from 'playwright';
import fs from 'fs';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1500);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('风格比值')).length >= 7,
  { timeout: 120000 },
).catch(() => {});
const f = 'src/pages/PublicFundPage.tsx';
const heaps = [];
for (let i = 1; i <= 30; i++) {
  const ts = Date.now();
  fs.utimesSync(f, new Date(ts), new Date(ts));
  await page.waitForTimeout(2500);
  try {
    const mem = await page.evaluate(() => performance.memory ? performance.memory.usedJSHeapSize / 1048576 : -1);
    heaps.push(mem);
    if (i % 5 === 0) console.log(`HMR #${i}: heap=${mem.toFixed(0)}MB`);
  } catch (e) { console.log(`HMR #${i}: 无响应`); break; }
}
const first5 = heaps.slice(0, 5).reduce((a, b) => a + b, 0) / 5;
const last5 = heaps.slice(-5).reduce((a, b) => a + b, 0) / 5;
console.log(`\n前5次均值 ${first5.toFixed(0)}MB → 后5次均值 ${last5.toFixed(0)}MB（增长 ${((last5 / first5 - 1) * 100).toFixed(0)}%）`);
await browser.close();
