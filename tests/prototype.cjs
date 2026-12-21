const { chromium } = require('playwright');
const path = require('path');
(async () => {
  const browser = await chromium.launch({ channel: 'chrome', headless: true, args: ['--no-sandbox'] });
  try {
    const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.goto('file://' + path.resolve('examples/Hisha-MCP-Workbench.html'));
    await page.screenshot({ path: 'prototype-servers.png' });
    await page.getByRole('button', { name: 'MCP を追加' }).click();
    await page.locator('#name').fill('local-demo');
    await page.locator('#title').fill('Local Demo');
    await page.locator('#transport').selectOption('stdio');
    await page.locator('#endpoint').fill('demo.exe');
    await page.getByRole('button', { name: '保存', exact: true }).click();
    await page.getByRole('row').filter({ hasText: 'Local Demo' }).click();
    await page.getByRole('button', { name: '開始', exact: true }).click();
    await page.locator('.detail').getByText('利用可能',{exact:true}).waitFor();
    await page.getByRole('button', { name: 'ツール一覧' }).click();
    await page.locator('[data-tool]').first().check();
    await page.getByRole('button', { name: 'Schema', exact: true }).first().click();
    await page.getByRole('button', { name: '閉じる', exact: true }).last().click();
    await page.getByRole('button', { name: 'フェーズ別ポリシー' }).click();
    await page.locator('[data-phase="execute"]').click();
    await page.screenshot({ path: 'prototype-policy.png' });
    await page.getByRole('button', { name: '模擬適用', exact: true }).click();
    await page.locator('#modal').getByRole('button', { name: '模擬適用', exact: true }).click();
    await page.getByRole('button', { name: '運用ログ' }).click();
    if (!(await page.locator('main').innerText()).includes('policy_changed')) throw Error('missing policy event');
    await page.setViewportSize({ width: 390, height: 844 });
    await page.getByRole('button', { name: 'サーバー', exact: true }).click();
    if (await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)) throw Error('mobile overflow');
    if (errors.length) throw Error(errors.join('\n'));
    console.log('PASS: registration, start, tool schema/allowlist, policy, logs and mobile layout');
  } finally { await browser.close(); }
})().catch(e => { console.error(e); process.exit(1); });
