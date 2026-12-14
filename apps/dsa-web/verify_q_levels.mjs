// 验证各面板分位线水平：创业板/科创=5%/95%，中证1000=10%/90%
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(3000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(5000);
const info = await page.evaluate(() => {
  return [...document.querySelectorAll('div[title*="滚轮缩放"]')].map((el) => {
    const card = el.closest('div.rounded-lg');
    const labels = [...el.querySelectorAll('.recharts-label')].map((l) => l.textContent).filter((x) => /分位 \d/.test(x));
    return { title: (card.querySelector('span')?.textContent || '').slice(8, 26), quantileLines: labels };
  });
});
console.log(JSON.stringify(info, null, 1));
// 后端直算 10%/90% 分位核对
