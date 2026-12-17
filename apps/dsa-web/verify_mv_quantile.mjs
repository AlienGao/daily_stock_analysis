import { chromium } from 'playwright';

// 验证：A股总市值看板蜡烛图渲染 10% / 90% 分位水平线（截图目视）
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1100 } });
await page.goto('http://127.0.0.1:5173/public-fund', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(12000); // 等接口返回与图表渲染

const title = page.locator('text=A股总市值走势').first();
const box = await title.boundingBox();
if (!box) { console.log('FAIL: 未找到总市值看板标题'); await browser.close(); process.exit(1); }
// 标题下方 ~700px 覆盖统计行 + 蜡烛图
await page.screenshot({
  path: 'mv_quantile.png',
  clip: { x: Math.max(0, box.x - 20), y: Math.max(0, box.y - 10), width: 1460, height: 720 },
});
console.log('screenshot saved');
await browser.close();
