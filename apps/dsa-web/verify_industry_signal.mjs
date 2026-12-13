// 验证：行业两融页签新增「行业融资余额信号」看板（MA3/连续 3 日），与 API 独立计算对账
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

// API 独立计算
const resp = await fetch('http://127.0.0.1:8000/api/v1/public-fund/industry-margin?days=30');
const data = await resp.json();
const expect = {};
let nInd = 0;
for (const ind of data.industries) {
  const values = data.values[ind] ?? {};
  const series = Object.entries(values).filter(([, v]) => v != null).sort(([a], [b]) => (a < b ? -1 : 1)).map(([, v]) => v);
  if (series.length < 5) continue;
  nInd++;
  const n = series.length;
  const ma3 = (i) => (series[i] + series[i - 1] + series[i - 2]) / 3;
  expect[ind] = {
    ma3Diff: ma3(n - 1) - ma3(n - 2),
    ma3Pct: (ma3(n - 1) / ma3(n - 2) - 1) * 100,
    chgPct: (series[n - 1] / series[n - 2] - 1) * 100,
  };
}

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '行业两融' }).first().click();
const header = page.locator('text=/行业融资余额信号/').first();
await header.waitFor({ timeout: 60000 });
await page.waitForTimeout(2000);

const headerText = await header.locator('..').innerText();
console.log('--- 面板头部 ---');
console.log(headerText.slice(0, 130));
const m = headerText.match(/(\d+)\s*个行业/);
console.log('面板行业数:', m?.[1], '· API 有效行业数:', nInd, '→', m && Number(m[1]) === nInd ? '一致' : 'MISMATCH');

// MA3 转降卡对账（排除外层面板容器）
const cards = page.locator('div.rounded-lg').filter({ hasNotText: '行业融资余额信号' });
const ma3Card = cards.filter({ hasText: 'MA3 转降' }).first();
const chip = ma3Card.locator('span[title]').first();
const name = (await chip.innerText()).split('\n')[0].trim();
await chip.hover();
await page.waitForTimeout(400);
const tip = await chip.getAttribute('title');
console.log(`--- MA3 转降第一个 chip: ${name} ---`);
console.log(tip);
const pcts = tip.match(/[+-]?\d+\.\d{2}%/g) ?? [];
const e = expect[name];
const ma3Ok = pcts.length >= 2 && Math.abs(parseFloat(pcts[pcts.length - 1]) - e.ma3Pct) < 0.02;
console.log(`→ MA3% 页面=${pcts[pcts.length - 1]} 期望=${e?.ma3Pct?.toFixed(2)}% ${ma3Ok ? 'OK' : 'MISMATCH'}`);
console.log('→ chip 含 ×N（不该有）?', /×\d+/.test(await chip.innerText()) ? 'YES(异常)' : 'NO(正确)');
console.log('→ tooltip 含「成员」（不该有）?', tip.includes('成员') ? 'YES(异常)' : 'NO(正确)');

await page.screenshot({ path: 'shot_industry_signal.png', fullPage: false });
await browser.close();
