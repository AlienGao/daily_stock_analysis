// 验证：切换指数后曲线窗口保持近 1 年（antd Slider + data 切片方案）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1500 } });
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 150)));
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(7000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(3000);

const readWindow = () => page.evaluate(() => {
  const charts = [...document.querySelectorAll('.recharts-wrapper')];
  const chart = charts[charts.length - 1];
  const texts = [...chart.querySelectorAll('.recharts-surface text')]
    .map((t) => (t.textContent || '').trim())
    .filter((s) => /^\d{2}-\d{2}-\d{2}$/.test(s));
  const sliderHandles = document.querySelectorAll('.ant-slider-handle').length;
  return { first: texts[0], last: texts[texts.length - 1], sliderHandles };
});
const spanMonths = (a, b) => (Number(b.slice(0, 2)) - Number(a.slice(0, 2))) * 12 + (Number(b.slice(3)) - Number(a.slice(3)));
const report = (label, w) => {
  if (!w?.first) return console.log(`${label}: 未取到刻度`);
  const span = spanMonths(w.first, w.last);
  console.log(`${label}: ${w.first} ~ ${w.last}（${span} 个月, slider 手柄 ${w.sliderHandles}）→ ${span >= 10 && span <= 13 ? 'PASS 近1年窗口' : 'FAIL'}`);
};

report('初始(宽基合计)', await readWindow());
await page.locator('.ant-table-tbody tr.ant-table-row', { hasText: '沪深300' }).first().locator('td').nth(1).click();
await page.waitForTimeout(9000);
report('点击沪深300后', await readWindow());

await page.locator('.ant-segmented-item', { hasText: '跨境' }).first().click();
await page.waitForTimeout(3000);
await page.locator('.ant-table-tbody tr.ant-table-row', { hasText: '恒生科技' }).first().locator('td').nth(1).click();
await page.waitForTimeout(9000);
report('点击恒生科技后', await readWindow());

// 手动拖动滑块后再切换指数，确认重置为近1年
await page.locator('.ant-slider-handle').first().click(); // 简单交互确认 Slider 可用
await page.waitForTimeout(500);
await page.locator('.ant-table-tbody tr.ant-table-row', { hasText: '恒生' }).first().locator('td').nth(1).click();
await page.waitForTimeout(9000);
report('再切恒生后', await readWindow());

await page.screenshot({ path: 'shot_slider_window.png' });
console.log('saved shot_slider_window.png');
await browser.close();
