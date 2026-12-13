// 验证：默认展示近 1 年，双击切换全量，再双击切回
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
await page.waitForTimeout(2000);

const getInfo = () =>
  page.evaluate(() => {
    const el = document.querySelector('div[title*="滚轮缩放"]');
    if (!el) return null;
    const text = el.parentElement.textContent || '';
    const range = text.match(/视图 (\S+) ~ (\S+)/);
    const xticks = [...el.querySelectorAll('.recharts-cartesian-axis-tick')].map((t) => t.textContent).filter((t) => t && /^2\d-/.test(t));
    return { view: range ? [range[1], range[2]] : null, firstTick: xticks[0] || null, hasReset: /回近 1 年/.test(text) };
  });

console.log('1) 默认视图:', JSON.stringify(await getInfo()), '(视图应 null=默认近1年)');
const wrap = page.locator('div[title*="滚轮缩放"]');
await wrap.scrollIntoViewIfNeeded();
await page.waitForTimeout(300);
await wrap.dblclick();
await page.waitForTimeout(500);
console.log('2) 双击→全量:', JSON.stringify(await getInfo()), '(视图应 16-12 ~ 26-12)');
await wrap.dblclick();
await page.waitForTimeout(500);
console.log('3) 再双击→回默认:', JSON.stringify(await getInfo()), '(视图应 null)');
await page.screenshot({ path: '/Users/justingao/Documents/daily_stock_analysis/apps/dsa-web/shot_style_ratio_default1y.png' });
await browser.close();
