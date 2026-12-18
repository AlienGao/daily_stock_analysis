// 验证恒生科技面板已隐藏、中概互联仍在
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(4000);
const titles = await page.evaluate(() => {
  return [...document.querySelectorAll('div.rounded-lg')].map((d) => d.textContent || '')
    .filter((t) => t.includes('风格比值 ·'))
    .map((t) => (t.match(/风格比值 · [^最]{1,20}/) || [''])[0].replace('风格比值 · ', '').trim());
});
console.log('面板列表:', JSON.stringify(titles));
console.log('恒生科技已隐藏:', !titles.some((t) => t.includes('恒生科技')));
console.log('中概互联仍在:', titles.some((t) => t.includes('中概互联')));
await browser.close();
