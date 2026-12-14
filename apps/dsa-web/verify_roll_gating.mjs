import { chromium } from 'playwright';

// 验证：1) 伦敦金面板取消 10%/90% 分位水平线；2) 3 年滚动分位副曲线仅在伦敦金面板展示
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(20000);

const panels = await page.$$eval('div.rounded-lg.border', (els) => {
  return els
    .filter((el) => el.textContent && el.textContent.includes('风格比值 ·'))
    .map((el) => {
      const t = el.textContent || '';
      const title = t.split('风格比值 ·')[1].split('最新')[0].trim();
      return {
        title,
        // ReferenceLine 标签是 SVG text（如 "10% 分位 1.234"），textContent 可捕获
        hasQLo: /10% 分位|5% 分位/.test(t),
        hasQHi: /90% 分位|95% 分位/.test(t),
        // 右轴百分刻度（0% 50% 100%）= 3 年滚动分位副曲线存在的标志
        hasRollAxis: t.includes('50%') && t.includes('100%'),
      };
    });
});
console.log('面板数:', panels.length, panels.length === 6 ? 'PASS' : 'FAIL');
let allPass = true;
for (const p of panels) {
  const isGold = p.title.includes('伦敦金');
  const okQ = isGold ? !p.hasQLo && !p.hasQHi : p.hasQLo || p.hasQHi;
  const okRoll = isGold ? p.hasRollAxis : !p.hasRollAxis;
  if (!okQ || !okRoll) allPass = false;
  console.log(
    `${isGold ? '[金]' : '[  ]'} ${p.title}  分位横线=${p.hasQLo || p.hasQHi}(${okQ ? 'PASS' : 'FAIL'})  滚动分位副曲线=${p.hasRollAxis}(${okRoll ? 'PASS' : 'FAIL'})`,
  );
}
console.log(allPass ? 'ALL PASS' : 'SOME FAIL');
await page.screenshot({ path: 'shots/roll_pct_gating.png', fullPage: true });
await browser.close();
console.log('DONE');
