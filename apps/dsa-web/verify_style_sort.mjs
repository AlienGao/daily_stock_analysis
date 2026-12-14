import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
// 进入公募页并等待风格比值 Tab 默认渲染
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(5000); // 等四个面板全部加载并上报分位

// 抓取四个面板标题 + 各自头部「当前值分位 · 1年 xx.x%」
const panels = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const t = el.textContent;
      const title = t.split('风格比值 ·')[1].split('最新')[0].trim();
      const m = t.match(/1年\s*([\d.]+)%/);
      return { title, pct1y: m ? parseFloat(m[1]) : null };
    });
});
console.log('面板顺序（按近1年分位应为升序）:');
panels.forEach((p, i) => console.log(`  ${i + 1}. ${p.title}  近1年分位=${p.pct1y}%`));
const pcts = panels.map((p) => p.pct1y).filter((v) => v != null);
const sorted = [...pcts].sort((a, b) => a - b);
console.log('升序校验:', JSON.stringify(pcts) === JSON.stringify(sorted) ? 'PASS' : 'FAIL');

await page.screenshot({ path: 'shots/style_sort.png', fullPage: false });
await browser.close();
