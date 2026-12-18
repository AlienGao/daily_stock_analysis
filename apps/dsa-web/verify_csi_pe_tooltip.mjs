// 验证中概互联面板 tooltip 显示 PE（蛋卷周频序列）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(4000);

const card = page.locator('div.rounded-lg', { hasText: '中概互联 / 美元指数' }).first();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(3000);

// 在图表中部悬停触发 tooltip
const chart = card.locator('.recharts-wrapper').first();
const box = await chart.boundingBox();
if (!box) { console.log('chart not found'); process.exit(1); }
await page.mouse.move(box.x + box.width * 0.6, box.y + box.height * 0.5, { steps: 10 });
await page.waitForTimeout(1500);
const tip = await card.locator('.recharts-tooltip-wrapper').innerText().catch(() => '');
console.log('tooltip:', JSON.stringify(tip.replace(/\s+/g, ' ')));
const hasPE = /中概互联\s*PE/.test(tip);
console.log('tooltip 含中概互联 PE:', hasPE);
// 头部 PE 仍在
const head = await card.evaluate((el) => (el.textContent || '').match(/中概互联 PE[^·]{0,30}/)?.[0] || null);
console.log('头部 PE:', head);
await card.screenshot({ path: 'shot_csi_panel_pe_tooltip.png' });
console.log('saved shot_csi_panel_pe_tooltip.png');
await browser.close();
