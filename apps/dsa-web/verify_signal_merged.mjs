// 验证：宽基融资余额信号面板只看指数合并行（etf_count>1），不展示具体某只 ETF
// 1) 面板请求 etf-margin 带 merged=true；2) chip 只有指数名（无 5xxxxx 代码）；
// 3) 面板数量 = API 宽基合并行中 etf_count>1 的行数；4) 悬停 chip 显示成员代码
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

const marginReqs = [];
page.on('request', (r) => {
  if (r.url().includes('/etf-margin?')) {
    const q = new URL(r.url()).searchParams;
    marginReqs.push(`days=${q.get('days')} merged=${q.get('merged')}`);
  }
});

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
const panelHeader = page.locator('text=/宽基指数融资余额信号/').first();
await panelHeader.waitFor({ timeout: 60000 });
await page.waitForTimeout(3000);

console.log('--- 1) etf-margin 请求 ---');
console.log(marginReqs.join('\n') || '(none)');

const headerText = await panelHeader.locator('..').innerText();
console.log('--- 2) 面板头部 ---');
console.log(headerText.slice(0, 120));

// 面板范围内收集 chip 文本（指数名 + ×N）
const panel = page.locator('div').filter({ has: panelHeader }).last();
const chips = page.locator('span', { hasText: /×\d+/ });
const chipTexts = await chips.allInnerTexts();
console.log('--- 3) chip 样本 ---');
console.log(chipTexts.slice(0, 12).join(' | '));
const hasEtfCode = chipTexts.some((t) => /^\d{6}/.test(t.trim()));
console.log('chip 含 6 位 ETF 代码?', hasEtfCode);

// 悬停第一个 chip 看 title
const firstChip = chips.first();
await firstChip.hover();
await page.waitForTimeout(500);
const tip = await firstChip.getAttribute('title');
console.log('--- 4) 第一个 chip title ---');
console.log(tip);

// 与 API 对账
const resp = await fetch('http://127.0.0.1:8000/api/v1/public-fund/etf-margin?days=30&merged=true');
const data = await resp.json();
const expect = data.items.filter((it) => it.group === '宽基' && (it.etf_count ?? 1) > 1);
console.log('--- 5) API 对账 ---');
console.log('API 宽基合并行(etf_count>1):', expect.length, '→', expect.map((x) => x.name).join('、'));
const m = headerText.match(/(\d+)\s*个宽基指数/);
console.log('面板显示:', m ? m[1] : '?', '→ 一致?', m && Number(m[1]) === expect.length);

await page.screenshot({ path: 'shot_signal_merged.png', fullPage: false });
await browser.close();
