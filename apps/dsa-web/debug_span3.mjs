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
// 与 verify 完全相同的遍历方式：page 级全量 span
const info = await page.evaluate(() => {
  const out = [];
  for (const s of document.querySelectorAll('span')) {
    const t = (s.textContent ?? '').trim();
    if (!/^[+-][\d.]+%$/.test(t)) continue;
    let ctx = '', node = s.previousSibling;
    for (let k = 0; k < 5 && node; k++) { ctx = (node.textContent ?? '') + ctx; node = node.previousSibling; }
    if (/区间\s*$/.test(ctx)) out.push({ text: t, color: getComputedStyle(s).color, panelHint: s.closest('div.rounded-lg.border')?.textContent?.split('最新')[0]?.slice(-20) });
  }
  return out;
});
console.log(JSON.stringify(info, null, 1));
await browser.close();
