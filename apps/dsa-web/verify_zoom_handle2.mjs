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

const [l0, r0] = await edgeDates();
console.log('初始窗口:', `${l0} ~ ${r0}`);
// 默认近 1 年窗口贴右缘，filler 左端手柄处抓手柄向右拖 → 左端推进、右端不动
const filler = slider.locator('div.absolute.inset-y-0').last();
const fb = await filler.boundingBox();
await page.mouse.move(fb.x + 2, box.y + box.height / 2);
await page.mouse.down();
await page.mouse.move(fb.x + 90, box.y + box.height / 2, { steps: 10 });
await page.mouse.up();
await page.waitForTimeout(300);
const [l1, r1] = await edgeDates();
console.log('左手柄右拖后:', `${l1} ~ ${r1}`);
console.log(l1 > l0 && r1 === r0 ? '左端推进+右端不动 PASS' : 'FAIL');
await page.screenshot({ path: 'shots/zoom_handle2.png' });
await browser.close();
console.log('DONE');
