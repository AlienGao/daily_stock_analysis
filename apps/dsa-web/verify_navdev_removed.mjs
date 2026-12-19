// 验证：基金全量视图顶部散点图 —— 进入 tab、等待散点渲染、检查 canvas 与图例文案、tooltip
import { chromium } from 'playwright';
const exe = process.env.HOME + '/Library/Caches/ms-playwright/chromium-1217/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing';
const browser = await chromium.launch({ executablePath: exe, headless: true });
const page = await browser.newPage({ viewport: { width: 1720, height: 1300 } });
page.on('pageerror', (e) => console.log('[pageerror]', String(e).slice(0, 200)));
await page.goto('http://localhost:5173/public-fund', { waitUntil: 'domcontentloaded', timeout: 60000 });
await page.waitForTimeout(6000);

await page.locator('.ant-segmented-item', { hasText: '基金全量' }).first().click();
// 散点数据独立加载（后端缓存已热，应较快）
await page.waitForTimeout(9000);

const tabs = await page.locator('.ant-segmented-item').allTextContents();
console.log('tabs:', JSON.stringify(tabs), '| has 持仓偏移:', tabs.some((t) => t.includes('持仓偏移')));
const info = await page.evaluate(() => {
  const text = document.body.innerText;
  return { hasTitle: text.includes('当日收益偏移散点'), tableVisible: !!document.querySelector('.ant-table') };
});
console.log('散点在:', info.hasTitle, '| 表格在:', info.tableVisible);

// 悬停 canvas 中心附近看 tooltip
const canvas = page.locator('canvas').last();
const box = await canvas.boundingBox();
if (box) {
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.waitForTimeout(1200);
  const tip = await page.evaluate(() => {
    const el = [...document.querySelectorAll('div')].find((d) => d.style.position === 'absolute' && d.innerText.includes('偏移'));
    return el ? el.innerText.replace(/\n/g, ' | ') : null;
  });
  console.log('tooltip:', tip);
}

await page.screenshot({ path: '/tmp/verify_navdev_scatter.png' });
console.log('screenshot: /tmp/verify_navdev_scatter.png');
await browser.close();
console.log('DONE');
