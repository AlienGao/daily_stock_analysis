import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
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
console.log('伦敦金面板存在:', panels.some((p) => p.title.includes('伦敦金')) ? 'PASS' : 'FAIL');
console.log('沪金面板已移除:', !panels.some((p) => p.title.includes('黄金 / 美元指数')) ? 'PASS' : 'FAIL');
await page.screenshot({ path: 'shots/xau_panel.png', fullPage: true });
await browser.close();
console.log('DONE');
