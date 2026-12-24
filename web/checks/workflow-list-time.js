// 打开本机 easyflow 后运行 playwright-cli -s=<会话> run-code --filename=web/checks/workflow-list-time.js
// 检查实际列表的时间与标签，防止传入布尔值、误用入队时间或把零微秒当作缺失。
async original => {
  const origin = original.url().split('/').slice(0, 3).join('/');
  if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin)) throw new Error('仅用于本机隔离环境');
  const context = await original.context().browser().newContext({ timezoneId: 'Asia/Shanghai' });
  try {
    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    const queued_at = 1796044673460229;
    const cases = [
      ['started', { state: 'success', start_date: 1796044675460229, queued_at }, '2026/11/30 21:17:55', '开始时间'],
      ['waiting', { state: 'queued', start_date: null, queued_at }, '2026/11/30 21:17:53', '入队时间'],
      ['epoch', { state: 'success', start_date: 0, queued_at: -1000000 }, '1970/01/01 08:00:00', '开始时间'],
      ['empty', null, '尚无运行', ''],
    ];
    const responses = {
      '/api/auth/session': { username: 'check', role: 'viewer' },
      '/api/catalog': { loading: false, issues: [] },
      '/api/workflows/facets': { complete: true, groups: [] },
      '/api/workflows': { dags: cases.map(([dag_id, latest_run]) => ({ dag_id, latest_run, task_count: 1 })) },
      '/api/workflows/uptime': { workflows: {} },
    };
    await page.route('**/api/**', route => {
      const path = route.request().url().slice(origin.length).split('?')[0];
      return responses[path] ? route.fulfill({ json: responses[path] }) : route.abort();
    });
    await page.goto(`${origin}/#/`);
    const table = page.locator('.workflow-table');
    await table.waitFor();
    const column = (await table.locator('th').allTextContents()).indexOf('最近开始 / 入队');
    if (column < 0) throw new Error('缺少最近开始 / 入队列');
    for (const [id, , time, label] of cases) {
      const row = table.locator('tr').filter({ has: page.getByText(id, { exact: true }) });
      const actual = await row.locator('td').nth(column).textContent();
      if (actual !== time + label) throw new Error(`${id} 预期 ${time} ${label}，实际 ${actual}`);
    }
    return cases.map(([id]) => id);
  } finally {
    await context.close();
  }
}
