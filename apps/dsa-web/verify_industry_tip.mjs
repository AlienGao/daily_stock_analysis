// hover 行业评分曲线触发自定义 tooltip 截图
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1300 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(5000);
await page.locator('.ant-segmented-item', { hasText: '行业仓位' }).first().click();
await page.waitForTimeout(4000);
const row = page.locator('.ant-table-row').first();
await row.locator('.ant-table-row-expand-icon').first().click();
await page.waitForTimeout(2500);
// hover 展开行内的评分曲线（页面最后一个 recharts svg 区域）
const charts = page.locator('.recharts-wrapper');
const box = await charts.first().boundingBox();
await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.5);
await page.waitForTimeout(1200);
await page.screenshot({ path: '/tmp/verify_industry_tip.png' });
await browser.close();
