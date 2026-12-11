// 验证最大回撤红区在 Brush 缩窗后不超出绘图区（钳制到可见日期）
// 用法: node verify_mdd_area.mjs   （需 vite 5173 + 后端 8000）
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/simple-factor-backtest', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(12000);

const measure = async (tag) => {
  const r = await page.evaluate(() => {
    let main = null;
    for (const w of document.querySelectorAll('.recharts-wrapper')) {
      if (w.querySelector('.recharts-brush')) { main = w; break; }
    }
    const lines = Array.from(main.querySelectorAll('.recharts-cartesian-axis-line'));
    let axis = null, axisY = -1;
    for (const l of lines) {
      const bb = l.getBoundingClientRect();
      if (bb.y > axisY) { axisY = bb.y; axis = bb; }
    }
    const slide = main.querySelector('.recharts-brush-slide');
    const sbb = slide.getBoundingClientRect();
    const areas = Array.from(main.querySelectorAll('[class*="reference-area"]'));
    const reds = areas.map((el) => {
      const inner = el.tagName === 'g' ? el.querySelector('rect, path') : el;
      if (!inner) return null;
      const bb = inner.getBoundingClientRect();
      return { fill: inner.getAttribute('fill'), left: Math.round(bb.left), right: Math.round(bb.right) };
    }).filter(Boolean);
    return {
      axis: [Math.round(axis.left), Math.round(axis.right)],
      slide: [Math.round(sbb.left), Math.round(sbb.right)],
      reds,
    };
  });
  const red = r.reds[0];
  const inside = red ? (red.left >= r.axis[0] - 2 && red.right <= r.axis[1] + 2) : true;
  console.log(`[${tag}] slide=${r.slide} axis=${r.axis} red=${red ? JSON.stringify(red) : 'none'} inside=${inside}`);
  return inside;
};

let ok = await measure('initial');
const right = page.locator('.recharts-brush-traveller').nth(1);
const rb = await right.boundingBox();
await page.mouse.move(rb.x + rb.width / 2, rb.y + rb.height / 2);
await page.mouse.down();
await page.mouse.move(rb.x + rb.width / 2 - 380, rb.y + rb.height / 2, { steps: 20 });
await page.mouse.up();
await page.waitForTimeout(2500);
ok = (await measure('narrow-right-handle')) && ok;

let sb = await page.locator('.recharts-brush-slide').boundingBox();
await page.mouse.move(sb.x + sb.width / 2, sb.y + sb.height / 2);
await page.mouse.down();
await page.mouse.move(sb.x + sb.width / 2 + 250, sb.y + sb.height / 2, { steps: 15 });
await page.mouse.up();
await page.waitForTimeout(2500);
ok = (await measure('slide-right')) && ok;

console.log(ok ? 'ALL PASS' : 'FAIL');
await browser.close();
process.exit(ok ? 0 : 1);
