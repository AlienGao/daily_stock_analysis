// 验证 tooltip 较前日差值（涨红跌绿）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(4000);
// 悬停第一个面板图表中部触发 tooltip
const wrap = page.locator('div[title*="滚轮缩放"]').first();
await wrap.scrollIntoViewIfNeeded();
await page.waitForTimeout(300);
const box = await wrap.boundingBox();
// 先看近端（末段上涨段）再看下跌段：直接扫几个 x 位置收集 tooltip
const seen = new Set();
for (const fx of [0.3, 0.5, 0.7, 0.92]) {
  await page.mouse.move(box.x + box.width * fx, box.y + box.height * 0.5);
  await page.waitForTimeout(400);
  const tip = await page.evaluate(() => {
    const t = document.querySelector('.recharts-tooltip-wrapper');
    if (!t || getComputedStyle(t).visibility === 'hidden') return null;
    return t.textContent.replace(/\s+/g, ' ').trim();
  });
  if (tip) seen.add(tip);
  console.log(`x=${fx}:`, tip);
}
// 检查文字颜色：找到含「较前日」的节点
const colorInfo = await page.evaluate(() => {
  const out = [];
  for (const n of document.querySelectorAll('.recharts-tooltip-wrapper div')) {
    if (/较前日/.test(n.textContent)) out.push({ text: n.textContent.trim(), color: getComputedStyle(n).color });
  }
  return out;
});
console.log('较前日节点颜色:', JSON.stringify(colorInfo));
await browser.close();
