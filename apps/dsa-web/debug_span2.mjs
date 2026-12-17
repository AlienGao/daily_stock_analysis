import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage();
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('中证1000 / 沪深300')).length >= 1,
  { timeout: 120000 },
).catch(() => {});
await page.waitForTimeout(2000);
const panel = page.locator('div.rounded-lg.border', { hasText: '中证1000 / 沪深300' }).first();
const info = await panel.evaluate((el) => {
  const out = [];
  for (const s of el.querySelectorAll('span')) {
    const t = (s.textContent ?? '').trim();
    if (/^[+-][\d.]+%$/.test(t)) {
      let ctx = '', node = s.previousSibling;
      for (let k = 0; k < 5 && node; k++) { ctx = (node.textContent ?? '') + ctx; node = node.previousSibling; }
      out.push({ text: t, color: getComputedStyle(s).color, ctx: ctx.slice(-30) });
    }
  }
  return out;
});
console.log(JSON.stringify(info, null, 1));
await browser.close();
