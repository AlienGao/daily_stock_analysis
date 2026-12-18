// 验证：1) ETF 两融无债券/货币；2) 行业主题行点击叠加指数曲线 + tooltip PE（tushare 序列/蛋卷快照两条路径）
import { chromium } from 'playwright';

const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1720, height: 1080 } });

await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);
await page.locator('.ant-segmented-item', { hasText: 'ETF' }).first().click();
await page.waitForTimeout(8000);

// 1) 分组 Tab 中不应有 债券/货币；表格中不应有 511xxx(债券)/511xxx(货币) 特征行
const tabs = await page.locator('.ant-segmented-item').allTextContents();
console.log('分组Tabs:', tabs.map((t) => t.trim()).filter(Boolean).join(' | '));
const tabOk = !tabs.some((t) => /债券|货币/.test(t));
const bodyText = await page.locator('.ant-table-tbody').first().textContent();
const bodyOk = !/债券ETF|货币ETF|同业存单/.test(bodyText || '');
console.log(tabOk && bodyOk ? 'PASS: 债券/货币已隐藏' : 'FAIL: 仍存在债券/货币展示');

// 2) 行业主题 tab → 点击半导体行 → 叠加 + tooltip PE（tushare）
await page.locator('.ant-segmented-item', { hasText: '行业主题' }).first().click();
await page.waitForTimeout(3000);
await page.locator('.ant-table-tbody tr.ant-table-row', { hasText: '半导体' }).first().locator('td').nth(1).click();
await page.waitForTimeout(9000);
const info1 = await page.evaluate(() => {
  const note = [...document.querySelectorAll('span')].map((s) => s.textContent || '').find((t) => t.includes('已叠加'));
  const sel = [...document.querySelectorAll('.ant-select-selection-item')].map((s) => s.textContent || '');
  return { note, sel: sel[sel.length - 1] };
});
console.log('半导体: 选择器=', info1.sel, '| 叠加提示=', info1.note ?? '(无)');

// 悬停图表触发 tooltip
const readTip = async () => {
  const wrapper = page.locator('.recharts-wrapper').last();
  await wrapper.scrollIntoViewIfNeeded();
  await page.waitForTimeout(500);
  const box = await wrapper.boundingBox();
  if (!box) throw new Error('chart not found');
  await page.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.45);
  await page.waitForTimeout(1200);
  return page.evaluate(() => {
    const tips = [...document.querySelectorAll('div')].filter((d) => {
      const t = d.textContent || '';
      return t.includes('融资余额：') && t.includes('指数：');
    });
    return tips.length ? tips[tips.length - 1].textContent : '';
  });
};

const tip1 = await readTip();
console.log('半导体 tooltip 片段:', tip1.slice(0, 170));
const peOk1 = /PE\s*[\d.]+（全史分位\s*\d+%）/.test(tip1);
console.log(peOk1 ? 'PASS: 半导体 tooltip 有 tushare 全史 PE' : 'FAIL: 半导体 PE 缺失');

// 3) 点击医疗行 → 蛋卷快照 PE
await page.locator('.ant-table-tbody tr.ant-table-row', { hasText: /^医疗/ }).first().locator('td').nth(1).click();
await page.waitForTimeout(9000);
const tip2 = await readTip();
console.log('医疗 tooltip 片段:', tip2.slice(0, 170));
const peOk2 = /PE\s*[\d.]+（近10年分位\s*\d+(\.\d+)?%）/.test(tip2);
console.log(peOk2 ? 'PASS: 医疗 tooltip 有蛋卷快照 PE' : 'FAIL: 医疗 PE 缺失');

await page.screenshot({ path: 'shot_industry_overlay_pe.png' });
await browser.close();
