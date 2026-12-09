import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/etf-new-highs', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(15000);

const seg = page.locator('.ant-segmented').first();
const segText = await seg.innerText().catch(() => '');
console.log('segmented:', JSON.stringify(segText.replace(/\n/g, ' ')));

// 点击「宽基」分类
await seg.locator('.ant-segmented-item', { hasText: '宽基' }).first().click();
await page.waitForTimeout(2500);

const countText = await page.locator('text=/共 \\d+ 只/').first().innerText().catch(() => '');
console.log('count after filter:', countText);
await page.screenshot({ path: 'shot_etf_cat.png' });
console.log('saved shot_etf_cat.png');
await browser.close();
