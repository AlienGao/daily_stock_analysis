import { chromium } from 'playwright';
import fs from 'fs';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 3200 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('风格比值')).length >= 7,
  { timeout: 120000 },
).catch(() => {});
await page.waitForTimeout(3000);
const results = await page.evaluate(() => {
  const out = [];
  for (const s of document.querySelectorAll('span')) {
    const t = (s.textContent ?? '').trim();
    if (!/^[+-][\d.]+%$/.test(t)) continue;
    let ctx = '', node = s.previousSibling;
    for (let k = 0; k < 5 && node; k++) { ctx = (node.textContent ?? '') + ctx; node = node.previousSibling; }
    if (/区间\s*$/.test(ctx)) {
      out.push({
        panel: s.closest('div.rounded-lg.border')?.textContent?.split('最新')[0]?.replace('风格比值 ·', '').trim(),
        value: parseFloat(t),
        color: getComputedStyle(s).color,
      });
    }
  }
  return out;
});
let pass = 0, fail = 0;
for (const r of results) {
  const isRed = r.color === 'rgb(239, 68, 68)', isGreen = r.color === 'rgb(34, 197, 94)';
  const ok = r.value > 20 ? isRed : r.value < -20 ? isGreen : !isRed && !isGreen;
  console.log(`${ok ? 'PASS' : 'FAIL'} ${r.panel} 区间 ${r.value > 0 ? '+' : ''}${r.value}% → ${isRed ? '红' : isGreen ? '绿' : '默认'}`);
  ok ? pass++ : fail++;
}
fs.mkdirSync('shots', { recursive: true });
await page.screenshot({ path: 'shots/chg_color.png', fullPage: true });
console.log(`\n${fail === 0 && results.length === 7 ? 'ALL PASS' : 'FAIL'} (${pass} pass / ${fail} fail / ${results.length} 面板)`);
await browser.close();
