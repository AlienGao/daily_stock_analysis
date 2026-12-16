import { chromium } from 'playwright';

// 验证：纳斯达克/VIX 面板标注单日跌幅 >20% 的点位（红点 + 窗口内跌幅前 5 的标签）
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(25000);

const panel = page.locator('div.rounded-lg.border', { hasText: '纳斯达克 / VIX' }).first();

// 近 1 年窗口：8 个暴跌点，前 5 大有标签
let txt = await panel.textContent();
const redDots1y = await panel.locator('svg circle[fill="#ef4444"]').count();
console.log('近1年: 红点数=', redDots1y, redDots1y >= 8 ? 'PASS' : 'FAIL');
for (const [label, expect] of [['↓37.8%（26-11-05）', true], ['↓34.2%（26-06-05）', true], ['↓41.4%（24-08-05）', false]]) {
  const has = txt.includes(label);
  console.log(`  标签 ${label}: ${has === expect ? 'PASS' : 'FAIL'}（实际${has ? '有' : '无'}）`);
}

// 切 5 年窗口：应出现 24-12-18 / 24-08-05 等更大跌幅标签
await panel.locator('button:has-text("5年")').first().click();
await page.waitForTimeout(800);
txt = await panel.textContent();
const redDots5y = await panel.locator('svg circle[fill="#ef4444"]').count();
console.log('近5年: 红点数=', redDots5y, redDots5y >= 12 ? 'PASS' : 'FAIL');
for (const label of ['↓44.6%（24-12-18）', '↓41.4%（24-08-05）', '↓37.6%（25-04-04）']) {
  const has = txt.includes(label);
  console.log(`  标签 ${label}: ${has ? 'PASS' : 'FAIL'}`);
}

// 其他面板不应有暴跌标记
const hkPanel = page.locator('div.rounded-lg.border', { hasText: '恒生科技 / 美元指数' }).first();
const hkTxt = await hkPanel.textContent();
console.log('恒科面板无暴跌标记:', hkTxt.includes('↓') ? 'FAIL' : 'PASS');

await panel.scrollIntoViewIfNeeded();
await page.screenshot({ path: 'shots/drop_marks.png', clip: { x: 0, y: 0, width: 1500, height: 1200 } });
await browser.close();
console.log('DONE');
