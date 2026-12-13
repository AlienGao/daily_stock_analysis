// 验证：提示框包含当日变化% 与 MA3 变化%，并与 API 独立计算对账
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

const resp = await fetch('http://127.0.0.1:8000/api/v1/public-fund/etf-margin?days=30&merged=true');
const data = await resp.json();
const expect = {};
for (const it of data.items) {
  if (it.group !== '宽基' || (it.etf_count ?? 1) <= 1) continue;
  const series = Object.entries(it.values).filter(([, v]) => v != null).sort(([a], [b]) => (a < b ? -1 : 1)).map(([, v]) => v);
  if (series.length < 5) continue;
  const n = series.length;
  const ma3 = (i) => (series[i] + series[i - 1] + series[i - 2]) / 3;
  expect[it.name] = {
    chgPct: (series[n - 1] / series[n - 2] - 1) * 100,
    ma3Pct: (ma3(n - 1) / ma3(n - 2) - 1) * 100,
  };
}

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
const panelHeader = page.locator('text=/宽基指数融资余额信号/').first();
await panelHeader.waitFor({ timeout: 60000 });
await page.waitForTimeout(3000);

// MA3 转降卡 / 连续 3 日下降卡（排除含面板标题的外层容器）
const cards = page.locator('div.rounded-lg').filter({ hasNotText: '宽基指数融资余额信号' });
const ma3Card = cards.filter({ hasText: 'MA3 转降' }).first();
const dailyCard = cards.filter({ hasText: '连续 3 日下降' }).first();

for (const [label, card, key] of [['MA3 转降', ma3Card, 'ma3Pct'], ['连续 3 日下降', dailyCard, 'chgPct']]) {
  const chip = card.locator('span[title]').first();
  const name = (await chip.innerText()).split('×')[0].trim();
  await chip.hover();
  await page.waitForTimeout(400);
  const tip = await chip.getAttribute('title');
  const m = tip.match(/([+-]?\d+\.\d{2}%)/g);
  const e = expect[name]?.[key];
  const shown = m?.length ? m[m.length - 1] : '(无%)';
  const ok = m?.length && Math.abs(parseFloat(shown) - e) < 0.02;
  console.log(`[${label}] ${name}\n${tip}\n→ 页面%=${shown} 期望=${e?.toFixed(2)}% ${ok ? 'OK' : 'MISMATCH'}\n`);
}
await browser.close();
