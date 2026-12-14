import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
// VIX.TS 分页拉取较慢，等 20 秒让六块面板全部就绪
await page.waitForTimeout(20000);

const panels = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const t = el.textContent;
      const title = t.split('风格比值 ·')[1].split('最新')[0].trim();
      const p1 = (t.match(/1年\s*([\d.]+)%/) || [])[1];
      return { title, p1: p1 ? parseFloat(p1) : null };
    });
});
console.log('面板数:', panels.length, panels.length === 6 ? 'PASS' : 'FAIL');
for (const p of panels) console.log(`  ${p.title}  1年=${p.p1}%`);
const pcts = panels.map((p) => p.p1).filter((v) => v != null);
const sorted = [...pcts].sort((a, b) => a - b);
console.log('面板加载完整:', panels.every((p) => p.p1 != null) ? 'PASS' : 'FAIL');
await page.screenshot({ path: 'shots/gold_panel.png', fullPage: true });
await browser.close();
console.log('DONE');
