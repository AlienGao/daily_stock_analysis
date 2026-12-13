// 验证风格比值曲线交互：滚轮缩放 / 拖拽平移 / 双击重置
import { chromium } from 'playwright';

const exe =
  process.env.HOME +
  '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(10000);
await page.locator('.ant-segmented-item', { hasText: '全部' }).first().click();
await page.locator('text=/风格比值/').first().waitFor({ timeout: 60000 });
await page.waitForTimeout(2000);

// 滚动图表进入视口
const wrap = page.locator('div[title="滚轮缩放 · 按住拖动平移 · 双击重置"]');
await wrap.scrollIntoViewIfNeeded();
await page.waitForTimeout(500);
const box = await wrap.boundingBox();
console.log('图表位置:', JSON.stringify({ x: Math.round(box.x), y: Math.round(box.y), w: Math.round(box.width), h: Math.round(box.height) }));

const getView = () =>
  page.evaluate(() => {
    const el = document.querySelector('div[title*="滚轮缩放"]');
    if (!el) return null;
    const m = (el.parentElement.textContent || '').match(/视图 (\S+) ~ (\S+)/);
    return { range: m ? [m[1], m[2]] : null, zoomed: getComputedStyle(el).cursor.includes('grab') };
  });

console.log('1) 初始:', JSON.stringify(await getView()), '(range 应 null, zoomed false)');

for (let i = 0; i < 3; i++) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(200);
}
console.log('2) 上滚 3 次:', JSON.stringify(await getView()), '(应有 range 且 < 全量 5 年)');

for (let i = 0; i < 8; i++) {
  await page.mouse.wheel(0, -120);
  await page.waitForTimeout(150);
}
const afterZoom = await getView();
console.log('3) 再上滚 8 次:', JSON.stringify(afterZoom), '(范围应更窄, 最小 20 天)');

const before = afterZoom.range;
await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
await page.mouse.down();
await page.mouse.move(box.x + box.width / 2 + 200, box.y + box.height / 2, { steps: 8 });
await page.mouse.up();
await page.waitForTimeout(300);
const afterPan = await getView();
console.log('4) 向右拖 200px:', JSON.stringify(before), '→', JSON.stringify(afterPan.range), '(日期应变早)');

await wrap.dblclick();
await page.waitForTimeout(300);
console.log('5) 双击重置:', JSON.stringify(await getView()), '(range 应 null)');
await page.screenshot({ path: 'shot_style_ratio_zoom.png' });
await browser.close();
