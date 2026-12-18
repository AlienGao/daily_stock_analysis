// 验证总市值看板按钮在右上角（extra），画线功能仍可用
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 1200 } });
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: '风格比值' }).first().click();
await page.waitForTimeout(4000);

const card = page.locator('div.rounded-2xl', { hasText: 'A股总市值走势' }).first();
await card.scrollIntoViewIfNeeded();
await page.waitForTimeout(1500);

const info = await card.evaluate((el) => {
  const headRow = el.querySelector(':scope > div'); // 标题行
  const btn = [...el.querySelectorAll('button')].find((b) => /画线|完成画线/.test(b.textContent || ''));
  if (!headRow || !btn) return { ok: false };
  const headRect = headRow.getBoundingClientRect();
  const btnRect = btn.getBoundingClientRect();
  return {
    ok: true,
    btnText: btn.textContent,
    btnInHeadRow: headRow.contains(btn),
    sameTop: Math.abs(headRect.top - btnRect.top) < 30,
    btnRightOfTitle: btnRect.right > headRect.right - 200,
    btnCount: el.querySelectorAll('button').length,
  };
});
console.log('布局检查:', JSON.stringify(info, null, 1));

// 画线模式开关仍正常
const drawBtn = card.locator('button', { hasText: '画线' }).first();
await drawBtn.click();
await page.waitForTimeout(500);
const hint = await card.evaluate((el) => (el.textContent || '').includes('在图上点击两个点画一条线'));
console.log('画线模式提示出现:', hint);
await card.screenshot({ path: 'shot_mv_board_extra.png' });
console.log('saved shot_mv_board_extra.png');
await browser.close();
