// 验证：创业板指默认隐藏 → tooltip 只显示 风险值/机会值/上证收盘 三行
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
await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.45);
await page.waitForTimeout(1200);
// tooltip DOM：echarts 默认 div 无固定 class，取卡片内全部文本判断
const text = await card.evaluate((el) => el.textContent || '');
const tipHasCyb = text.includes('创业板指收盘') || /创业板指[\d.]/.test(text);
console.log('页面文本含「创业板指」(图例名必然含，需看 tooltip 行):', text.includes('创业板指'));
await card.screenshot({ path: '/tmp/verify_tip_hidden.png' });
await browser.close();
