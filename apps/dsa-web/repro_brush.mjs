import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';

const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(2000);
await page.getByText('行业两融', { exact: true }).first().click();
await page.waitForTimeout(15000);

const card = page.locator('div.rounded-lg.border', { hasText: '行业融资余额变化' }).last();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(800);

const trav = async () => {
  const els = await card.locator('.recharts-brush-traveller').all();
  return Promise.all(els.map((e) => e.boundingBox()));
};
const brushRect = async () => {
  const b = await card.locator('.recharts-brush-slide').boundingBox();
  return b ? { x: Math.round(b.x), w: Math.round(b.width) } : null;
};

const before = { trav: await trav(), slide: await brushRect() };
console.log('BEFORE:', JSON.stringify(before));

// 打开下拉，勾选一个新行业（银行），关闭
await card.locator('.ant-select').first().click();
await page.waitForTimeout(800);
await page.locator('.ant-select-dropdown .ant-select-item-option[title="银行"]').click();
await page.keyboard.press('Escape');
await page.waitForTimeout(2000);

const after = { trav: await trav(), slide: await brushRect() };
console.log('AFTER:', JSON.stringify(after));
console.log('CHANGED:', JSON.stringify(before) !== JSON.stringify(after));

await card.screenshot({ path: 'shot_brush_after.png' });
await browser.close();
