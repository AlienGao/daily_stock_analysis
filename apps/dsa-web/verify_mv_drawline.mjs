import { chromium } from 'playwright';

// 验证：总市值看板画线功能 —— 点击两点画线、清除按钮出现
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1100 } });
await page.goto('http://127.0.0.1:5173/public-fund', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(12000);

const title = page.locator('text=A股总市值走势').first();
const box = await title.boundingBox();
if (!box) { console.log('FAIL: 未找到总市值看板'); await browser.close(); process.exit(1); }

// 1) 进入画线模式
await page.locator('text=画线').first().click();
await page.waitForTimeout(500);
if (await page.locator('text=完成画线').count() === 0) { console.log('FAIL: 画线模式未激活'); await browser.close(); process.exit(1); }
console.log('画线模式激活: PASS');

// 2) 图上点两个点（蜡烛图区域约 box.y+100 ~ box.y+380）
const x1 = box.x + 250, y1 = box.y + 300;
const x2 = box.x + 1100, y2 = box.y + 180;
await page.mouse.click(x1, y1);
await page.waitForTimeout(300);
await page.mouse.click(x2, y2);
await page.waitForTimeout(500);

// 3) 截图（含按钮行 + 蜡烛图）
await page.screenshot({
  path: 'mv_drawline.png',
  clip: { x: Math.max(0, box.x - 20), y: Math.max(0, box.y - 10), width: 1460, height: 720 },
});

// 4) 检查清除按钮
const clearBtn = await page.locator('text=清除 1 条').count();
console.log('清除按钮:', clearBtn > 0 ? 'PASS' : 'FAIL');

// 5) 刷新页面验证持久化
await page.reload({ waitUntil: 'domcontentloaded' });
await page.waitForTimeout(12000);
const clearAfterReload = await page.locator('text=清除 1 条').count();
console.log('刷新后线段保留:', clearAfterReload > 0 ? 'PASS' : 'FAIL');

await browser.close();
