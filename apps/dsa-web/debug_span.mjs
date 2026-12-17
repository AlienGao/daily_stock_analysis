import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage();
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('风格比值')).length >= 7,
  { timeout: 120000 },
).catch(() => {});
await page.waitForTimeout(2000);
const info = await page.evaluate(() => {
  const out = [];
  for (const s of document.querySelectorAll('span')) {
    const t = (s.textContent ?? '').trim();
    if (/^[+-][\d.]+%$/.test(t) && (s.previousSibling?.textContent ?? '').includes('区间')) {
      const cs = getComputedStyle(s);
      out.push({ text: t, color: cs.color, weight: cs.fontWeight, cls: s.className, prevTag: s.previousSibling?.nodeType, prevText: (s.previousSibling?.textContent ?? '').slice(-20) });
    }
  }
  return out;
});
console.log(JSON.stringify(info, null, 1));
await browser.close();
