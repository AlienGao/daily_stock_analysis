// 验证中概互联面板 PE（蛋卷快照）：头部应出现「PE 13.1（近10年分位 0.6%）」
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
page.on('console', (m) => { if (m.type() === 'error') console.log('[console.error]', m.text()); });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(3000);

// 定位中概互联面板卡片（多面板纵向排列）
const card = page.locator('div.rounded-lg', { hasText: '中概互联 / 美元指数' }).first();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(2500);

const info = await card.evaluate((el) => {
  const head = el.querySelector(':scope > div');
  const text = (el.textContent || '').replace(/\s+/g, ' ');
  return {
    hasPE: /中概互联 PE/.test(text),
    peText: (text.match(/中概互联 PE[^·]{0,40}/) || [null])[0],
    headSnippet: head ? head.textContent.replace(/\s+/g, ' ').slice(0, 260) : null,
  };
});
console.log('面板头部:', JSON.stringify(info, null, 1));
await card.screenshot({ path: 'shot_csi_panel_pe.png' });
console.log('saved shot_csi_panel_pe.png');
await browser.close();
