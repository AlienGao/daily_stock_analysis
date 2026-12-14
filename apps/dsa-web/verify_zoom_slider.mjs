import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(5000);

const sliders = page.locator('div[title^="拖动窗口平移"]');
const cnt = await sliders.count();
console.log('滚动条数量:', cnt, cnt === 4 ? 'PASS' : 'FAIL');

const slider = sliders.first();
const box = await slider.boundingBox();
// 读取滚动条上当前窗口两端日期
const edgeDates = () => slider.locator('span.font-mono').allTextContents();

let before = await edgeDates();
console.log('初始窗口:', before.join(' ~ '));

// 1) 点击左侧空白 → 窗口居中跳到点击处
await page.mouse.click(box.x + box.width * 0.25, box.y + box.height / 2);
await page.waitForTimeout(300);
let after = await edgeDates();
console.log('点击 25% 处后窗口:', after.join(' ~ '), after.join() !== before.join() ? 'PASS(跳转生效)' : 'FAIL');

// 2) 按住窗口中间向右拖 200px → 平移
before = after;
const mid = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
await page.mouse.move(mid.x, mid.y);
await page.mouse.down();
await page.mouse.move(mid.x + 200, mid.y, { steps: 8 });
await page.mouse.up();
await page.waitForTimeout(300);
after = await edgeDates();
console.log('窗口右拖 200px 后:', after.join(' ~ '), after.join() !== before.join() ? 'PASS(平移生效)' : 'FAIL');

// 3) 抓住窗口右端手柄向左拖 → 缩小窗口
const dates2 = await edgeDates();
// 找到右边缘位置：用窗口右日期 span 的位置近似（filler 右边框）
const spans = await slider.locator('span.font-mono').all();
const rightSpanBox = await spans[spans.length - 1].boundingBox();
const gx = rightSpanBox.x + rightSpanBox.width + 3; // 右边框附近
await page.mouse.move(gx, box.y + box.height / 2);
await page.mouse.down();
await page.mouse.move(gx - 150, box.y + box.height / 2, { steps: 8 });
await page.mouse.up();
await page.waitForTimeout(300);
const dates3 = await edgeDates();
console.log('右端手柄左拖 150px 后:', dates3.join(' ~ '), dates3.join() !== dates2.join() ? 'PASS(缩放生效)' : 'FAIL');

// 4) 主图双击恢复近 1 年，检查滚动条窗口同步回到右侧
await page.mouse.click(750, 300, { clickCount: 1 });
await page.waitForTimeout(200);
await page.mouse.dblclick(750, 300);
await page.waitForTimeout(400);
const dates4 = await edgeDates();
console.log('双击全量后滚动条窗口:', dates4.join(' ~ '));
await page.mouse.dblclick(750, 300);
await page.waitForTimeout(400);

await page.screenshot({ path: 'shots/zoom_slider.png' });
await browser.close();
console.log('DONE');
