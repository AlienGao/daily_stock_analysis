// 验证：网格名称列「双信号同时出现」底色高亮与信号列表交集一致
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

// ── API 独立计算双信号名单 ──
const analyze = (values) => {
  const series = Object.entries(values).filter(([, v]) => v != null).sort(([a], [b]) => (a < b ? -1 : 1)).map(([, v]) => v);
  if (series.length < 5) return null;
  const n = series.length;
  const ma3 = (i) => (series[i] + series[i - 1] + series[i - 2]) / 3;
  const dir = ma3(n - 1) < ma3(n - 2) ? 'down' : ma3(n - 1) > ma3(n - 2) ? 'up' : 'flat';
  let consec = 0;
  for (let i = n - 1; i > 0; i--) {
    const dv = series[i] - series[i - 1];
    if (dv < 0) { if (consec <= 0) consec--; else break; }
    else if (dv > 0) { if (consec >= 0) consec++; else break; }
    else break;
  }
  return { dir, consec };
};
const etfResp = await (await fetch('http://127.0.0.1:8000/api/v1/public-fund/etf-margin?days=30&merged=true')).json();
const dualDownEtf = etfResp.items
  .filter((it) => it.group === '宽基' && (it.etf_count ?? 1) > 1)
  .map((it) => ({ name: it.name ?? it.code, s: analyze(it.values) }))
  .filter((x) => x.s && x.s.dir === 'down' && x.s.consec <= -3)
  .map((x) => `${x.name}(${x.s.consec})`);
const indResp = await (await fetch('http://127.0.0.1:8000/api/v1/public-fund/industry-margin?days=30')).json();
const dualUpInd = indResp.industries
  .map((ind) => ({ name: ind, s: analyze(indResp.values[ind] ?? {}) }))
  .filter((x) => x.s && x.s.dir === 'up' && x.s.consec >= 3)
  .map((x) => `${x.name}(${x.s.consec})`);
console.log('API 双降宽基:', dualDownEtf.join('、') || '(无)');
console.log('API 双升行业:', dualUpInd.join('、') || '(无)');

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);

const grab = async (bg, tabText) => {
  const tab = page.locator('.ant-segmented-item', { hasText: tabText }).first();
  if (tabText) { await tab.click(); await page.waitForTimeout(12000); }
  const tds = page.locator(`td.ant-table-cell-fix-start[style*="${bg}"]`);
  const n = await tds.count();
  const names = [];
  for (let i = 0; i < n; i++) names.push((await tds.nth(i).innerText()).split('\n')[0].trim());
  return names;
};

console.log('--- ETF 两融（双降绿底） ---');
const etfNames = await grab('rgba(16, 185, 129', 'ETF');
console.log('页面高亮:', etfNames.join('、') || '(无)');
console.log('一致?', JSON.stringify([...etfNames].sort()) === JSON.stringify(dualDownEtf.map((s) => s.split('(')[0]).sort()) ? 'YES' : 'NO');

console.log('--- 行业两融（双升红底） ---');
const indNames = await grab('rgba(239, 68, 68', '行业两融');
console.log('页面高亮:', indNames.join('、') || '(无)');
console.log('一致?', JSON.stringify([...indNames].sort()) === JSON.stringify(dualUpInd.map((s) => s.split('(')[0]).sort()) ? 'YES' : 'NO');

await page.screenshot({ path: 'shot_dual_signal.png', fullPage: false });
await browser.close();
