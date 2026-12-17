import { chromium } from 'playwright';
import fs from 'fs';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 3200 } });
const errs = [];
page.on('pageerror', (e) => errs.push('PAGEERROR: ' + e.message.slice(0, 200)));
page.on('console', (m) => { if (m.type() === 'error') errs.push('CONSOLE-ERR: ' + m.text().slice(0, 200)); });
await page.goto('http://127.0.0.1:5173/simple-factor-backtest', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
// 等总市值卡片出现（页面自动加载最近回测缓存 → result → VIX + MV 面板）
await page.waitForSelector('text=A股总市值走势', { timeout: 60000 });
await page.waitForTimeout(3000);
const card = page.locator('div', { hasText: 'A股总市值走势' }).last();
const body = await page.textContent('body');
const hasVix = body.includes('美股恐慌曲线');
const stats = await page.evaluate(() => {
  const cards = [...document.querySelectorAll('div')];
  const el = cards.find((c) => c.textContent?.trimStart().startsWith('A股总市值走势'));
  if (!el) return null;
  return {
    latest: el.textContent.match(/最新\s*([\d.]+)\s*万亿/)?.[1],
    peak: el.textContent.match(/区间峰值\s*([\d.]+)/)?.[1],
    chg: el.textContent.match(/区间涨跌\s*([+-][\d.]+)%/)?.[1],
    areaPath: el.querySelectorAll('svg path.recharts-area-curve, svg .recharts-area').length,
    isAfterVix: (() => {
      const all = [...document.querySelectorAll('h3, .ant-card-head-title, div[class*=title]')].map((e) => e.textContent ?? '');
      return all.findIndex((t) => t.includes('A股总市值走势')) > all.findIndex((t) => t.includes('美股恐慌曲线'));
    })(),
  };
});
console.log('VIX 卡片存在:', hasVix);
console.log('MV 卡片统计:', JSON.stringify(stats));
const okStats = stats && stats.latest && parseFloat(stats.latest) > 50 && parseFloat(stats.latest) < 200;
const okChg = !stats?.chg || /^[+-]/.test(stats.chg);
console.log('统计合理:', okStats, '区间涨跌格式:', okChg);
fs.mkdirSync('shots', { recursive: true });
await page.screenshot({ path: 'shots/mv_panel.png', fullPage: true });
console.log('JS 错误:', errs.length ? errs.slice(0, 5) : '无');
await browser.close();
console.log((okStats && okChg && hasVix && stats?.isAfterVix) ? 'ALL PASS' : 'FAIL');
