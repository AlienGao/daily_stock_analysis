// 验证键盘 ←/→ 平移
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);
await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(3000);
const wrap = page.locator('div[title*="滚轮缩放"]').first();
await wrap.scrollIntoViewIfNeeded();
await page.waitForTimeout(300);
const getView = () =>
  page.evaluate(() => {
    const el = document.querySelector('div[title*="滚轮缩放"]');
    const t = (el.closest('div.rounded-lg')?.textContent) || '';
    return t.match(/视图 (\S+) ~ (\S+)/)?.slice(1) ?? null;
  });
console.log('1) 默认视图:', JSON.stringify(await getView()), '(null)');
await wrap.click(); // 聚焦
await page.keyboard.press('ArrowLeft');
await page.waitForTimeout(300);
const afterL = await getView();
console.log('2) ← 一次:', JSON.stringify(afterL), '(窗口应左移 ~20%)');
for (let i = 0; i < 3; i++) await page.keyboard.press('ArrowLeft');
await page.waitForTimeout(300);
console.log('3) 再 ← 三次:', JSON.stringify(await getView()));
for (let i = 0; i < 6; i++) await page.keyboard.press('ArrowRight');
await page.waitForTimeout(300);
console.log('4) → 六次:', JSON.stringify(await getView()), '(应右移回到最近)');
// 边界：一直按 → 应停在最右（最新）
for (let i = 0; i < 10; i++) await page.keyboard.press('ArrowRight');
await page.waitForTimeout(300);
const end = await getView();
console.log('5) → 十次到边界:', JSON.stringify(end));
// 全量视图下按 ←
await wrap.dblclick();
await page.waitForTimeout(300);
console.log('6) 全量视图:', JSON.stringify(await getView()));
await page.keyboard.press('ArrowLeft');
await page.waitForTimeout(300);
console.log('7) 全量 ← 一次:', JSON.stringify(await getView()), '(10 年跨度 20% ≈ 2 年)');
await page.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_keyboard_shift.png' });
await browser.close();
