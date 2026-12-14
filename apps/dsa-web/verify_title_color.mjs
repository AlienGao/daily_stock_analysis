import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(5000);
const titles = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const spans = [...el.querySelectorAll('span')].filter((s) =>
        s.textContent.length > 4 && el.textContent.indexOf(s.textContent) < 60 && !s.textContent.includes('最新'));
      const t = [...el.querySelectorAll('span')].find((s) => /\/|恒生科技|创业板|中证/.test(s.textContent) && s.style?.color);
      return t ? { text: t.textContent.trim(), color: getComputedStyle(t).color } : null;
    }).filter(Boolean);
});
titles.forEach((t) => console.log(`${t.text}  color=${t.color}`));
await page.screenshot({ path: 'shots/title_color.png' });
await browser.close();
console.log('DONE');
