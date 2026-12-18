// 验证港股通汽车面板渲染（曲线+分位+区间统计）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.waitForTimeout(6000);

const card = page.locator('div.rounded-lg', { hasText: '港股通汽车 / 美元指数' }).first();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(4000);
const info = await card.evaluate((el) => {
  const text = (el.textContent || '').replace(/\s+/g, ' ');
  return {
    hasLatest: /最新/.test(text),
    latestSnippet: (text.match(/风格比值 · [^·]{0,60}/) || [''])[0],
    hasQuantile: /当前值分位/.test(text),
    hasPE: /港股通汽车 PE/.test(text),
    hasChart: !!el.querySelector('.recharts-wrapper'),
  };
});
console.log('面板检查:', JSON.stringify(info, null, 1));
await card.screenshot({ path: 'shot_hknev_panel.png' });
console.log('saved shot_hknev_panel.png');
await browser.close();
