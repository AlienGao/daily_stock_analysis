// 点击估值详情，抓取历史曲线接口
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const ctx = await browser.newContext({ userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36' });
const page = await ctx.newPage();
page.on('response', async (r) => {
  const u = r.url();
  if (/djapi|api/.test(u) && /danjuan/.test(u) && !/index_eva\/dj|account|public_key/.test(u)) {
    let body = '';
    try { body = (await r.text()).slice(0, 500); } catch {}
    console.log('API:', r.status(), u.slice(0, 160));
    if (body) console.log('  body:', body.replace(/\s+/g, ' ').slice(0, 300));
  }
});
await page.goto('https://danjuanfunds.com/rn/value-center', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(8000);
// 点击中概互联50的「详情」
const item = page.locator('text=中概互联50').first();
await item.click().catch(() => console.log('click 中概互联50 fail'));
await page.waitForTimeout(6000);
const txt = await page.evaluate(() => document.body.innerText.slice(0, 200).replace(/\s+/g, ' '));
console.log('URL:', page.url());
console.log('页面文本:', txt);
await browser.close();
