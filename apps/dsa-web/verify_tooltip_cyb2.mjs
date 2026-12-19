// 点击 canvas 上的「创业板指」图例（echarts 画在 canvas 上），再 hover 检查 tooltip
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(5000);
await page.locator('.ant-segmented-item', { hasText: '机会风险' }).first().click();
await page.waitForTimeout(5000);
const card = page.locator('.ant-card', { hasText: '机会与风险分析' }).first();
await card.waitFor({ timeout: 30000 });
const chart = card.locator('canvas').last();
const box = await chart.boundingBox();
console.log('canvas box:', JSON.stringify(box));

// 图例在 canvas 顶部居中一排：风险值 机会值 上证指数 创业板指，创业板指约在 59-60% 宽度处
await page.mouse.click(box.x + box.width * 0.596, box.y + 14);
await page.waitForTimeout(1500);
await card.screenshot({ path: '/tmp/verify_tip_shown.png' });
await browser.close();
