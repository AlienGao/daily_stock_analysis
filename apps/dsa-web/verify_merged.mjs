import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
const apiCalls = [];
page.on('request', (r) => { if (r.url().includes('etf-margin') && !r.url().includes('trend')) apiCalls.push(r.url()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('ETF两融', { exact: true }).first().click();
await page.waitForTimeout(12000);

// Segmented 选中项
const seg = page.locator('.ant-segmented-item-selected').allTextContents();
console.log('segmented selected:', JSON.stringify(seg));
console.log('etf-margin api calls:', JSON.stringify(apiCalls));

// 表格首行（合并模式应显示指数级行）
const grid = page.locator('div', { hasText: 'ETF 融资余额网格' }).last();
const firstRows = await grid.locator('table tbody tr').first().innerText().catch(() => 'no table');
console.log('first row:', firstRows.slice(0, 150).replace(/\n/g, ' | '));
await browser.close();
