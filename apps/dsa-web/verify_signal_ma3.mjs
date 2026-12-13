// 验证：MA3 卡片 chip 数字 = 最新 MA3 − 前一日 MA3（与 API 独立计算对账）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

// API 独立计算 MA3 日差
const resp = await fetch('http://127.0.0.1:8000/api/v1/public-fund/etf-margin?days=30&merged=true');
const data = await resp.json();
const expect = {};
for (const it of data.items) {
  if (it.group !== '宽基' || (it.etf_count ?? 1) <= 1) continue;
  const series = Object.entries(it.values).filter(([, v]) => v != null).sort(([a], [b]) => (a < b ? -1 : 1)).map(([, v]) => v);
  if (series.length < 5) continue;
  const n = series.length;
  const ma3 = (i) => (series[i] + series[i - 1] + series[i - 2]) / 3;
  expect[it.name] = { ma3Diff: ma3(n - 1) - ma3(n - 2), chg: series[n - 1] - series[n - 2] };
}

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
const panelHeader = page.locator('text=/宽基指数融资余额信号/').first();
await panelHeader.waitFor({ timeout: 60000 });
await page.waitForTimeout(3000);

// MA3 转降卡片：找包含「MA3 转降」标题的卡片，取其中 chips 的名称+数字
const ma3DownCard = page.locator('div.rounded-lg', { hasText: 'MA3 转降' }).first();
const chips = ma3DownCard.locator('span[title]');
const n = await chips.count();
console.log('--- MA3 转降 chips ---');
let allOk = true;
for (let i = 0; i < n; i++) {
  const chip = chips.nth(i);
  const text = (await chip.innerText()).replace(/\s+/g, ' ');
  const name = text.split('×')[0].trim();
  const num = text.match(/[+-]\d+\.\d+$/)?.[0];
  const e = expect[name];
  const ok = e && num && Math.abs(parseFloat(num) - e.ma3Diff) < 0.02;
  if (!ok) allOk = false;
  console.log(`${name}: 页面=${num} 期望MA3差=${e?.ma3Diff?.toFixed(2)} (当日chg=${e?.chg?.toFixed(2)}) ${ok ? 'OK' : 'MISMATCH'}`);
}
await page.screenshot({ path: 'shot_signal_ma3.png', fullPage: false });
console.log(allOk ? 'ALL OK' : 'HAS MISMATCH');
await browser.close();
