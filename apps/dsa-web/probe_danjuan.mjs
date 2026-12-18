// 抓取蛋卷指数估值页实际调用的 djapi 接口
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
const hits = [];
page.on('response', async (r) => {
  const u = r.url();
  if (/djapi|index_eva|valuation|history/i.test(u)) {
    hits.push({ url: u.slice(0, 160), status: r.status() });
    if (/history|valuation|index_eva/.test(u) && !/index_eva\/dj/.test(u)) {
      try {
        const body = await r.text();
        console.log('--- BODY', u.slice(0, 120), '---');
        console.log(body.slice(0, 600));
      } catch {}
    }
  }
});
await page.goto('https://danjuanfunds.com/activity/indexvaluation', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(8000);
const txt = await page.evaluate(() => document.body.innerText.slice(0, 300).replace(/\s+/g, ' '));
console.log('页面文本:', txt);
console.log('捕获接口:', JSON.stringify(hits, null, 1));
await browser.close();
