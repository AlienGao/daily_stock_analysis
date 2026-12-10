// 验证 ETF 两融底部折线图的选择器：全量 → 分类（宽基）→ 单只 ETF（510300）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

const reqs = [];
page.on('request', (r) => {
  if (r.url().includes('etf-margin-trend')) reqs.push(r.url());
});

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(8000);

// 切到 ETF 两融 tab
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(15000); // etf-margin + 趋势图首次加载

const header = page.locator('text=/融资余额变化（亿元）·/').first();
console.log('initial header:', (await header.innerText().catch(() => 'NOT FOUND')).slice(0, 120));

const dd = page.locator('.ant-select-dropdown:not(.ant-select-dropdown-hidden)').first();

// ── 1. 切分类「宽基」 ──
const sel = page.locator('.ant-select').filter({ has: page.locator('.ant-select-content[title*="全量"]') }).first();
await sel.click();
await page.waitForTimeout(1000);
const groupOpt = dd.locator('.ant-select-item-option[title^="宽基"]').first();
if (await groupOpt.count() === 0) {
  console.log('dropdown html:', (await dd.evaluate((el) => el.outerHTML)).slice(0, 600).replace(/\n/g, ' '));
}
console.log('group option found:', await groupOpt.count());
await groupOpt.click();
await page.waitForTimeout(6000);
console.log('after group header:', (await header.innerText()).slice(0, 120));

// ── 2. 切单只 ETF 510300 ──
const sel2 = page.locator('.ant-select').filter({ has: page.locator('.ant-select-content[title^="宽基"]') }).first();
await sel2.click();
await page.waitForTimeout(500);
await page.keyboard.type('510300');
await page.waitForTimeout(1500);
const etfOpt = dd.locator('.ant-select-item-option[title^="510300"]').first();
console.log('etf option found:', await etfOpt.count(), '| title:', await etfOpt.getAttribute('title').catch(() => '-'));
await etfOpt.click();
await page.waitForTimeout(6000);
console.log('after etf header:', (await header.innerText()).slice(0, 140));

// 单只 ETF 量级校验：y 轴刻度应明显小于全量（几千亿）
const yTicks = await page.locator('.recharts-yAxis .recharts-cartesian-axis-tick-value').allInnerTexts();
console.log('y ticks (etf view):', yTicks.slice(0, 6).join(','));

await page.screenshot({ path: 'shot_trend_selector.png', fullPage: false });
console.log('saved shot_trend_selector.png');

const uniq = [...new Set(reqs.map((u) => {
  const q = new URL(u).searchParams;
  return `group=${q.get('group')} code=${q.get('code') ?? '-'}`;
}))];
console.log('trend requests:', JSON.stringify(uniq, null, 1));

await browser.close();
