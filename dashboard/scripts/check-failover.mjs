import { chromium } from 'playwright-core';

const [origin, certPath, keyPath, leader, executablePath] = process.argv.slice(2);
if (![origin, certPath, keyPath, leader, executablePath].every(Boolean)) {
  throw new Error('Expected origin, test certificate, key, leader ID, and browser executable');
}
const browser = await chromium.launch({ executablePath, headless: true });
try {
  const context = await browser.newContext({
    // The test uses a temporary loopback CA. The Go client separately verifies it.
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath, keyPath }],
    viewport: { width: 1280, height: 900 },
  });
  const page = await context.newPage();
  page.setDefaultTimeout(45_000);
  await page.goto(origin + '/');
  await page.getByRole('heading', { name: 'Cluster overview' }).waitFor();
  const leaderValue = page.locator('.tile').filter({ hasText: 'Raft leader' }).locator('strong');
  const replicaTile = page.locator('.tile').filter({ hasText: 'Replicas running' });
  await leaderValue.filter({ hasText: new RegExp('^' + leader + '$') }).waitFor();
  await replicaTile.getByText('3 / 3', { exact: true }).waitFor();
  await page.locator('.plot circle').first().waitFor({ state: 'visible' });
  await page.getByLabel('Scope').selectOption({ label: 'web' });
  await page.getByRole('combobox', { name: 'Replica' }).selectOption('0');
  await page.locator('.log-line').first().waitFor();
  console.log('ready');

  const failedRow = page.getByRole('row').filter({ has: page.getByRole('button', { name: leader, exact: true }) });
  await failedRow.getByText('Unreachable', { exact: true }).waitFor();
  await page.getByText(new RegExp('moved from ' + leader + ' to ')).waitFor();
  await leaderValue.filter({ hasText: /^node-[abc]$/ }).filter({ hasNotText: leader }).waitFor();
  await replicaTile.getByText('3 / 3', { exact: true }).waitFor();
  // Simulate a frozen collector after the live failure and recovery checks.
  // A successful HTTP response alone must never keep stale data marked live.
  const snapshot = await (await page.waitForResponse('**/v1/overview')).json();
  snapshot.observed_at = new Date(Date.now() - 120_000).toISOString();
  await page.route('**/v1/overview', route => route.fulfill({ json: snapshot }));
  await page.getByRole('status').filter({ hasText: 'snapshot is stale' }).waitFor();
  await replicaTile.getByText('—', { exact: true }).waitFor();
  await leaderValue.filter({ hasText: /^—$/ }).waitFor();
  console.log('verified');
} finally {
  await browser.close();
}
