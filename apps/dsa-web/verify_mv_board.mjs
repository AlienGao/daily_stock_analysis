import { chromium } from 'playwright';
import fs from 'fs';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 3600 } });
const errs = [];
page.on('pageerror', (e) => errs.push('PAGEERROR: ' + e.message.slice(0, 200)));
page.on('console', (m) => { if (m.type() === 'error') errs.push('CONSOLE-ERR: ' + m.text().slice(0, 200)); });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1500);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
// 等总市值看板
await page.waitForSelector('text=A股总市值走势', { timeout: 90000 });
await page.waitForTimeout(4000);
const stats = await page.evaluate(() => {
  const el = [...document.querySelectorAll('div')].find((c) => c.textContent?.trimStart().startsWith('A股总市值走势'));
  if (!el) return null;
  const t = el.textContent ?? '';
  return {
    latest: t.match(/最新总市值\s*([\d.]+)/)?.[1],
    pe: t.match(/PE\s*([\d.]+)/)?.[1],
    peak: t.match(/10\s*年峰值\s*([\d.]+)/)?.[1],
    drawdown: t.match(/距峰值\s*([+-][\d.]+)%/)?.[1],
    totalChg: t.match(/10\s*年涨幅\s*([+-][\d.]+)%/)?.[1],
    candles: el.querySelectorAll('svg, canvas').length,
    firstPanelAfter: [...document.querySelectorAll('div')].some((d) => /^风格比值 ·/.test(d.textContent?.trimStart() ?? '')),
  };
});
console.log('看板统计:', JSON.stringify(stats, null, 1));
// 蜡烛图用 echarts canvas 渲染
const hasCanvas = await page.evaluate(() => {
  const el = [...document.querySelectorAll('div')].find((c) => c.textContent?.trimStart().startsWith('A股总市值走势'));
  return !!el?.querySelector('canvas');
});
console.log('canvas 蜡烛图:', hasCanvas);
const okStats = stats && parseFloat(stats.latest) > 50 && parseFloat(stats.latest) < 200
  && parseFloat(stats.peak) >= parseFloat(stats.latest)
  && /^[+-]/.test(stats.drawdown ?? '');
fs.mkdirSync('shots', { recursive: true });
await page.screenshot({ path: 'shots/mv_board_fund.png', fullPage: false });
console.log('JS 错误:', errs.length ? errs.slice(0, 5) : '无');
await browser.close();
console.log(okStats && hasCanvas ? 'ALL PASS' : 'FAIL');
