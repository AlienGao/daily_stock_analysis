import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 1400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(5000);

const slider = page.locator('div[title^="拖动窗口平移"]').first();
const box = await slider.boundingBox();
const edgeDates = () => slider.locator('span.font-mono').allTextContents();

console.log('初始窗口:', (await edgeDates()).join(' ~ '));
// 默认近 1 年窗口贴轨道右缘：在最右端内侧 2px 抓手柄，向左拖 300px → 仅右端收缩
const gx = box.x + box.width - 2;
await page.mouse.move(gx, box.y + box.height / 2);
await page.mouse.down();
await page.mouse.move(gx - 300, box.y + box.height / 2, { steps: 10 });
await page.mouse.up();
await page.waitForTimeout(300);
const [l1, r1] = await edgeDates();
console.log('右手柄左拖后:', `${l1} ~ ${r1}`);
console.log(l1 === '25-12-15' ? '左端不动 PASS' : `左端变化 FAIL(${l1})`);

// 左手柄：抓窗口左端向右拖 → 左端推进
const lbox = box.x + 2; // 窗口左端现在在轨道左缘附近？不对——左端在 25-12-15 索引处
// 通过左日期 span 无法定位 filler；改为读 filler 元素位置
const filler = slider.locator('div.absolute.inset-y-0').last();
const fb = await filler.boundingBox();
console.log('filler:', JSON.stringify(fb));
await page.mouse.move(fb.x + 1, box.y + box.height / 2);
await page.mouse.down();
await page.mouse.move(fb.x + 120, box.y + box.height / 2, { steps: 10 });
await page.mouse.up();
await page.waitForTimeout(300);
const [l2, r2] = await edgeDates();
console.log('左手柄右拖后:', `${l2} ~ ${r2}`);
console.log(l2 !== l1 ? '左端推进 PASS' : '左端未变 FAIL');

await page.screenshot({ path: 'shots/zoom_handle.png' });
await browser.close();
console.log('DONE');
