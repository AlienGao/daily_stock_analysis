import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });

// 拦截趋势接口响应，记录 latest_date
let industryLatest = null, etfLatest = null;
page.on('response', async (r) => {
  const url = r.url();
  if (url.includes('industry-margin-trend')) {
    try { industryLatest = (await r.json()).latest_date; } catch {}
  }
  if (url.includes('etf-margin-trend')) {
    try { etfLatest = (await r.json()).latest_date; } catch {}
  }
});

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);

// 行业两融：首次加载（无缓存，直接拉新）
await page.getByText('行业两融', { exact: true }).first().click();
await page.waitForTimeout(15000);
console.log('industry trend latest:', industryLatest);

// ETF 两融：首次加载
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(12000);
console.log('etf trend latest:', etfLatest);

// 验证页面 X 轴/标题显示 12-07
const indCard = page;
const bodyText = await page.evaluate(() => document.body.innerText);
console.log('page shows 12-07 in trend title:', /最新交易日\s*2026-12-07/.test(bodyText));

await browser.close();
