// 探测蛋卷新估值页 (/rn/value-center) 实际调用的接口
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const ctx = await browser.newContext({
  userAgent: 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
});
await ctx.addCookies([
  { name: 'xq_a_token', value: '0a0c9e2de570e2a8990174239093b4087f5b43e1', domain: '.danjuanfunds.com', path: '/' },
  { name: 'xq_a_token', value: '0a0c9e2de570e2a8990174239093b4087f5b43e1', domain: '.xueqiu.com', path: '/' },
]);
const page = await ctx.newPage();
page.on('response', async (r) => {
  const u = r.url();
  if (/djapi|api/i.test(u) && /danjuan|xueqiu/.test(u)) {
    console.log('API:', r.status(), u.slice(0, 150));
  }
});
await page.goto('https://danjuanfunds.com/rn/value-center', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(10000);
const txt = await page.evaluate(() => document.body.innerText.slice(0, 400).replace(/\s+/g, ' '));
console.log('页面文本:', txt);
await browser.close();
