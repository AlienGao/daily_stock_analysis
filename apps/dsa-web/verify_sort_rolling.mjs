import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(20000);

// 抓取头部 1年 与 3年 分位
const panels = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const t = el.textContent;
      const title = t.split('风格比值 ·')[1].split('最新')[0].trim();
      const p1 = (t.match(/1年\s*([\d.]+)%/) || [])[1];
      const p3 = (t.match(/3年\s*([\d.]+)%/) || [])[1];
      return { title, p1: p1 ? parseFloat(p1) : null, p3: p3 ? parseFloat(p3) : null };
    });
});
console.log('面板顺序（按 (1年分位+3年分位)/2 升序）:');
let ok = true;
const avgs = [];
for (const p of panels) {
  const avg = p.p1 != null && p.p3 != null ? (p.p1 + p.p3) / 2 : null;
  if (avg == null) ok = false;
  else avgs.push(avg);
  console.log(`  ${p.title}  1年=${p.p1}% 3年=${p.p3}% 均值=${avg == null ? '-' : avg.toFixed(1)}%`);
}
const sorted = [...avgs].sort((a, b) => a - b);
console.log('均值升序校验:', JSON.stringify(avgs) === JSON.stringify(sorted) && ok ? 'PASS' : 'FAIL');
await page.screenshot({ path: 'shots/sort_rolling.png', fullPage: true });
await browser.close();
console.log('DONE');
