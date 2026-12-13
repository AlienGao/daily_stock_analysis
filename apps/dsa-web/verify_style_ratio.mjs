// 验证风格比值曲线：Tab 显隐 + 请求参数 + 渲染
import { chromium } from 'playwright';

const exe =
  process.env.HOME +
  '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
const reqs = [];
page.on('request', (r) => {
  if (r.url().includes('style-ratio')) reqs.push(r.url().split('?')[1] || '(no param)');
});
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(10000);

const panelCount = () => page.locator('text=/风格比值/').count();
const signalCount = () => page.locator('text=/宽基指数融资余额信号/').count();
console.log('1) 全部 tab: 比值曲线显示', await panelCount(), '· 信号面板', await signalCount(), '(应 1/0) · 请求:', JSON.stringify(reqs));

await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(3000);
console.log('2) 宽基 tab: 比值曲线', await panelCount(), '· 信号面板', await signalCount(), '(应 0/1)');

await page.locator('.ant-segmented-item', { hasText: '行业主题' }).first().click();
await page.waitForTimeout(3000);
console.log('3) 行业主题 tab: 比值曲线', await panelCount(), '(应 0)');

await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(2500);

// 折线存在性：wrapper 内 path
const line = await page.evaluate(() => {
  const wrap = [...document.querySelectorAll('div.rounded-lg')].find((d) => (d.textContent || '').startsWith('风格比值'));
  if (!wrap) return { found: false };
  const svg = wrap.querySelector('svg.recharts-surface');
  const paths = svg ? [...svg.querySelectorAll('path')].filter((p) => p.getAttribute('d')?.length > 100) : [];
  return { found: true, svg: !!svg, curves: paths.length };
});
console.log('4) 曲线渲染:', JSON.stringify(line));

await page.screenshot({ path: 'shot_style_ratio.png' });
await browser.close();
