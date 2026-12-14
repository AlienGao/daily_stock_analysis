import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1500 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(20000);

// 1) 每块面板主图内应有滚动分位副曲线（recharts Line path，虚线灰色）与右轴刻度 0%/50%/100%
const res = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const t = el.textContent;
      const title = t.split('风格比值 ·')[1].split('最新')[0].trim();
      const hasRightAxis = /0%\s*50%\s*100%|50%.*100%/.test(t.replace(/\s+/g, ' '));
      const dashed = [...el.querySelectorAll('.recharts-line-dashed, path.recharts-line-curve')].length;
      return { title, hasRightAxis, paths: dashed };
    });
});
for (const r of res) console.log(`${r.title}  右轴刻度=${r.hasRightAxis}  曲线数=${r.paths}`);
console.log('面板数:', res.length, res.length === 6 ? 'PASS' : 'FAIL');
console.log('全部含右轴刻度:', res.every((r) => r.hasRightAxis) ? 'PASS' : 'FAIL');

// 2) hover 主图检查 tooltip 含 3年滚动分位
const chart = page.locator('div[title^="滚轮缩放"]').first();
const box = await chart.boundingBox();
await page.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.5);
await page.waitForTimeout(500);
const tip = await page.evaluate(() => {
  const tips = [...document.querySelectorAll('div')].filter((d) => d.textContent && d.textContent.includes('3年滚动分位') && d.offsetHeight > 0 && d.offsetWidth > 0 && d.children.length);
  return tips.length > 0 ? tips[0].textContent : null;
});
console.log('tooltip 滚动分位:', tip ? tip.match(/3年滚动分位\s*[\d.]+%/)?.[0] ?? '存在但格式异常' : 'FAIL 未捕获');
await page.screenshot({ path: 'shots/roll_line.png', fullPage: true });
await browser.close();
console.log('DONE');
