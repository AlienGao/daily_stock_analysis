// 验证：担保比例 tab —— 新 Segmented 项在最前、点击后 MarginRatioPanel 渲染折线图与统计行
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 150)));
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(7000);

// 1) Segmented 第一项应为「担保比例」
const firstLabel = await page.locator('.ant-segmented-item').first().textContent();
console.log('第一项 tab:', firstLabel);

// 2) 点击进入担保比例 tab
await page.locator('.ant-segmented-item', { hasText: '担保比例' }).first().click();
await page.waitForTimeout(9000);

const body = await page.evaluate(() => {
  const text = document.body.innerText;
  const hasCanvas = document.querySelectorAll('canvas').length;
  // echarts y 轴刻度（如 2 0 0 的千分位或 250 之类）
  const labels = [...document.querySelectorAll('div canvas')]
    .length;
  const statMatch = text.match(/最新\s*([\d.]+%)/);
  const pctMatch = text.match(/全史分位\s*([\d.]+%)/);
  const rangeMatch = text.match(/低\s*([\d.]+%)/);
  const maxMatch = text.match(/高\s*([\d.]+%)/);
  const refLine = (text.match(/10%分位\s*([\d.]+%)/) || [])[1];
  const refLine90 = (text.match(/90%分位\s*([\d.]+%)/) || [])[1];
  // 卡片标题
  const title = [...document.querySelectorAll('h1,h2,h3,[class*=CardTitle],[class*=title]')]
    .map((el) => el.textContent || '')
    .find((t) => t.includes('维持担保比例'));
  return { hasCanvas, stat: statMatch?.[1], pct: pctMatch?.[1], low: rangeMatch?.[1], high: maxMatch?.[1], p10: refLine, p90: refLine90, title };
});
console.log(JSON.stringify(body, null, 2));

const ok =
  firstLabel?.includes('担保比例') &&
  body.hasCanvas > 0 &&
  body.stat &&
  body.pct != null &&
  body.p10 != null;
console.log(ok ? 'PASS 担保比例 tab 渲染正常' : 'FAIL 请检查输出');

await page.screenshot({ path: '/tmp/verify_margin_ratio.png', fullPage: false });
await browser.close();
