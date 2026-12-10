// 验证：底部折线图分类跟随顶部 Tab（不可切换），只能切换分类内 ETF 细分
// 1) 默认全部 → group=全部；2) 顶部切宽基(合并模式) → 自动「宽基合计」，下拉仅宽基合并指数，选「沪深300」→ codes=成员；
// 3) 切「单只」→ 重置宽基合计，下拉仅宽基单只；4) 顶部切债券 → 重置「债券合计」
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1400 } });

const reqs = [];
page.on('request', (r) => {
  if (r.url().includes('etf-margin-trend')) {
    const q = new URL(r.url()).searchParams;
    const codes = (q.get('codes') || '').split(',').filter(Boolean);
    reqs.push(`group=${q.get('group')} codes_n=${codes.length} first=${codes[0] ?? '-'}`);
  }
});

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(15000);

const header = page.locator('text=/融资余额变化（亿元）·/').first();
const selBox = page.locator('.ant-select-content[title]').filter({ hasText: '合计' }).first();
const dd = page.locator('.ant-select-dropdown:not(.ant-select-dropdown-hidden)').first();
const optTitles = async () =>
  dd.locator('.ant-select-item-option').evaluateAll((els) => els.map((e) => e.getAttribute('title')));

console.log('--- 1) 默认顶部「全部」 ---');
console.log('header:', (await header.innerText()).slice(0, 90));
console.log('select value:', await selBox.getAttribute('title'));

console.log('--- 2) 顶部切「宽基」(合并模式) → 自动宽基合计 ---');
await page.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(6000);
console.log('header:', (await header.innerText()).slice(0, 90));
console.log('select value:', await selBox.getAttribute('title'));
await selBox.click();
await page.waitForTimeout(1000);
const titles = await optTitles();
console.log('含「全量（全部」(应0):', titles.filter((t) => (t || '').includes('全量（全部')).length);
console.log('合并指数候选:', titles.filter((t) => t && t !== '宽基合计').join(' / '));
await dd.locator('.ant-select-item-option[title^="沪深300"]').first().click();
await page.waitForTimeout(6000);
console.log('after pick 沪深300 header:', (await header.innerText()).slice(0, 100));

console.log('--- 3) 切「单只」→ 重置宽基合计，候选为宽基单只 ---');
await page.locator('.ant-segmented-item', { hasText: '单只' }).first().click();
await page.waitForTimeout(9000);
console.log('select value:', await selBox.getAttribute('title'));
await selBox.click();
await page.waitForTimeout(1000);
const titles2 = await optTitles();
console.log('159740(跨境,应0):', titles2.filter((t) => (t || '').startsWith('159740')).length);
console.log('510300(宽基,应1):', titles2.filter((t) => (t || '').startsWith('510300')).length);
await dd.locator('.ant-select-item-option[title^="510300"]').first().click();
await page.waitForTimeout(6000);
console.log('after pick 510300 header:', (await header.innerText()).slice(0, 100));

console.log('--- 4) 顶部切「债券」→ 重置债券合计 ---');
await page.locator('.ant-segmented-item', { hasText: '债券' }).first().click();
await page.waitForTimeout(6000);
console.log('header:', (await header.innerText()).slice(0, 90));
console.log('select value:', await selBox.getAttribute('title'));

await page.screenshot({ path: 'shot_trend_link2.png' });
console.log('saved shot_trend_link2.png');
console.log('trend requests:', JSON.stringify(reqs, null, 1));
await browser.close();
