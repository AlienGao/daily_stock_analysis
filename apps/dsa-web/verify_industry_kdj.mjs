// 验证：行业仓位 tab 展开「半导体」行 → 显示行业 KDJ 评分卡片
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1300 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(5000);
await page.locator('.ant-segmented-item', { hasText: '行业仓位' }).first().click();
await page.waitForTimeout(4000);
// 展开第一行（默认按仓位排序，通常是银行等；用搜索框搜半导体更直接）
const search = page.locator('input[placeholder*="行业"]').first();
if (await search.count()) {
  await search.fill('半导体');
  await page.waitForTimeout(1500);
}
// 点击展开图标（第一行）
const row = page.locator('.ant-table-row').first();
await row.locator('.ant-table-row-expand-icon').first().click();
await page.waitForTimeout(6000);
await page.screenshot({ path: '/tmp/verify_industry_kdj.png' });
const text = await page.evaluate(() => document.body.innerText);
console.log('含行业 KDJ 评分?', text.includes('行业 KDJ 评分'));
console.log('含操作评级?', text.includes('操作评级'));
await browser.close();
