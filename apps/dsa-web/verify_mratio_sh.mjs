// 验证担保比例 tab 上证曲线淡色：截图对比
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(5000);
await page.locator('.ant-segmented-item', { hasText: '担保比例' }).first().click();
await page.waitForTimeout(6000);
const card = page.locator('.ant-card', { hasText: '全市场平均维持担保比例' }).first();
await card.waitFor({ timeout: 30000 });
await card.screenshot({ path: '/tmp/verify_mratio_sh.png' });
console.log('saved /tmp/verify_mratio_sh.png');
await browser.close();
