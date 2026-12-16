import { chromium } from 'playwright';
import fs from 'fs';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 3200 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForFunction(
  () => [...document.querySelectorAll('div.rounded-lg.border')].filter((d) => d.textContent.includes('风格比值')).length >= 7,
  { timeout: 120000 },
).catch(() => {});
await page.waitForTimeout(3000);

const panels = await page.locator('div.rounded-lg.border', { hasText: '风格比值 ·' }).all();
console.log('面板数:', panels.length);

let pass = 0, fail = 0;
const check = (name, cond) => {
  console.log(`${cond ? 'PASS' : 'FAIL'} ${name}`);
  cond ? pass++ : fail++;
};

for (const p of panels) {
  const title = (await p.locator('span').first().textContent()) ?? '';
  const panelName = title.replace('风格比值 ·', '').trim().slice(0, 18);
  const txt = await p.textContent();
  const svg = p.locator('svg').first();
  // 红色参考线应已取消（stroke #ef4444 的 line/path 数为 0；红点是 fill 不算）
  const redLines = await svg.locator('line, path').evaluateAll((els) =>
    els.filter((e) => e.getAttribute('stroke') === '#ef4444').length,
  );
  // 头部文字描述：前高 值（日期），相差 x.x% 或 已突破
  const m = txt.match(/前高\s*([\d.]+)（([\d-]+)），(相差\s*[-\d.]+%|已突破)/);
  check(
    `${panelName} 无红线(${redLines}条) + 文字「${m ? m[0].replace('风格比值', '') : '缺失'}」`,
    redLines === 0 && !!m,
  );
}
fs.mkdirSync('shots', { recursive: true });
await page.screenshot({ path: 'shots/prev_high_text.png', fullPage: true });
console.log(`\n${fail === 0 ? 'ALL PASS' : 'FAIL'} (${pass} pass, ${fail} fail)`);
await browser.close();
