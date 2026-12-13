import { chromium } from 'playwright-core';

const [origin, certPath, keyPath, executablePath] = process.argv.slice(2);
const browser = await chromium.launch({ headless: true, executablePath });
try {
  const context = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [{ origin, certPath, keyPath }],
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15_000);
  await page.goto(origin + '/');
  const incidents = page.getByRole('region', { name: 'Incident log' });
  await incidents.getByRole('heading', { name: 'Incident log' }).waitFor();
  await incidents.getByText('resolved', { exact: true }).waitFor();
  await incidents.locator('p').filter({ hasText: 'No agent action was needed' }).waitFor();
  await incidents.getByText('Incident timeline', { exact: true }).click();
  await incidents.locator('li').filter({ hasText: 'diagnosis recorded' }).waitFor();
  await page.getByLabel('Scope').selectOption({ label: 'web' });
  const replica = page.getByRole('combobox', { name: 'Replica' });
  await replica.selectOption('0');
  await page.getByRole('heading', { name: 'Container logs' }).waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  if (await page.locator('body').evaluate(el => el.scrollWidth > el.clientWidth)) {
    throw new Error('Dashboard overflows a mobile viewport');
  }
} finally {
  await browser.close();
}
