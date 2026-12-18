// 验证 ETF 两融：单只/合并切换已移除，网格只显示合并行
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(9000);

const info = await page.evaluate(() => {
  const text = document.body.innerText;
  const segItems = [...document.querySelectorAll('.ant-segmented-item')].map((e) => e.textContent?.trim());
  return {
    hasSingleToggle: segItems.some((t) => t === '单只' || t === '按指数合并'),
    segItems: segItems.slice(0, 12),
    gridShowsEtfCount: /\(\d+ 只\)/.test(text), // 合并行标注产品数
  };
});
console.log('检查结果:', JSON.stringify(info, null, 1));
await page.screenshot({ path: 'shot_etf_merged_only.png' });
console.log('saved shot_etf_merged_only.png');
await browser.close();
