import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(5000);

// 抓取头部当前值分位区每个数值的颜色
const data = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const spans = [...el.querySelectorAll('span')].filter((s) => /[\d.]+%$/.test(s.textContent.trim()) && s.parentElement.textContent.includes('年') || /^[\d.]+%$/.test(s.textContent.trim()));
      return {
        title: el.textContent.split('风格比值 ·')[1].split('最新')[0].trim(),
        vals: spans.map((s) => ({ t: s.textContent.trim(), color: getComputedStyle(s).color, weight: getComputedStyle(s).fontWeight })),
      };
    });
});
for (const p of data) {
  console.log(p.title);
  p.vals.forEach((v) => console.log(`   ${v.t}  color=${v.color} weight=${v.weight}`));
}
await page.screenshot({ path: 'shots/pct_highlight.png' });
await browser.close();
console.log('DONE');
