// 验证：持仓偏移（navdev）视图 —— Segmented 有「持仓偏移」项、点击后表格渲染、列头/排序/汇总行正确
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1720, height: 1300 } });
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 200)));
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);

// 1) Segmented 中应存在「持仓偏移」
const labels = await page.locator('.ant-segmented-item').allTextContents();
console.log('tabs:', JSON.stringify(labels));
const hasNavDev = labels.some((t) => t.includes('持仓偏移'));
console.log('has 持仓偏移 tab:', hasNavDev);
if (!hasNavDev) { console.log('FAIL: no navdev tab'); process.exit(1); }

// 2) 点击进入
await page.locator('.ant-segmented-item', { hasText: '持仓偏移' }).first().click();
await page.waitForTimeout(10000);

const info = await page.evaluate(() => {
  const text = document.body.innerText;
  const headers = [...document.querySelectorAll('.ant-table-thead th')].map((th) => th.innerText.trim()).filter(Boolean);
  const firstRows = [...document.querySelectorAll('.ant-table-tbody tr')].slice(0, 4).map((tr) => tr.innerText.replace(/\s+/g, ' | ').slice(0, 180));
  const summary = (text.match(/合计[^\n]*/) || [])[0];
  const excluded = (text.match(/剔除[^\n]{0,60}/) || [])[0];
  const dateMatch = (text.match(/净值日[:：]?\s*[\d-]+/) || [])[0];
  return { headers, firstRows, summary, excluded, dateMatch, rowCount: document.querySelectorAll('.ant-table-tbody tr').length };
});
console.log('表头:', JSON.stringify(info.headers));
console.log('净值日:', info.dateMatch);
console.log('剔除说明:', info.excluded);
console.log('汇总:', info.summary);
console.log('前几行:');
info.firstRows.forEach((r) => console.log('  ', r));

// 3) 点击「偏移」列头排序
const devHeader = page.locator('.ant-table-thead th', { hasText: '偏移' }).first();
if (await devHeader.count()) {
  await devHeader.click();
  await page.waitForTimeout(6000);
  const firstDevCell = await page.locator('.ant-table-tbody tr').first().innerText();
  console.log('排序后第一行:', firstDevCell.replace(/\s+/g, ' ').slice(0, 160));
}

await page.screenshot({ path: '/tmp/verify_navdev.png', fullPage: false });
console.log('screenshot: /tmp/verify_navdev.png');
await browser.close();
console.log('DONE');
