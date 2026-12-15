import { chromium } from 'playwright';

// 验证：点击「当前值分位」的 1/3/5/10 年份 → 主图框选对应区间
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1500, height: 2400 } });
await page.goto('http://127.0.0.1:5173/', { waitUntil: 'domcontentloaded' });
await page.waitForTimeout(1200);
const nav = page.locator('text=公募').first();
if (await nav.count()) await nav.click().catch(() => {});
await page.waitForTimeout(25000);

const panel = page.locator('div.rounded-lg.border', { hasText: '风格比值 ·' }).first();

for (const y of ['3年', '5年', '10年']) {
  await panel.locator(`button:has-text("${y}")`).first().click();
  await page.waitForTimeout(600);
  const headerTxt = await panel.locator('text=/视图 .*~.*回近 1 年/').first().textContent().catch(() => null);
  // 头部「视图 a ~ b」区间文字
  const viewTxt = (await panel.textContent()).match(/视图\s*([\d-]+)\s*~\s*([\d-]+)/);
  const ok = viewTxt && viewTxt[1].startsWith(y === '3年' ? '23-' : y === '5年' ? '21-' : '16-');
  console.log(`点击 ${y}: 视图起点=${viewTxt ? viewTxt[1] : '未找到'} ${ok ? 'PASS' : 'FAIL'}`);
}

// 回近 1 年按钮
await panel.locator('button:has-text("回近 1 年")').first().click();
await page.waitForTimeout(600);
const t = (await panel.textContent());
console.log('点击回近1年后仍有视图标注(应为false):', /视图\s*[\d-]+~/.test(t) ? 'FAIL(仍在缩放态)' : 'PASS(已回默认)');
await page.screenshot({ path: 'shots/year_click_view.png', fullPage: false, clip: { x: 0, y: 0, width: 1500, height: 900 } });
await browser.close();
console.log('DONE');
