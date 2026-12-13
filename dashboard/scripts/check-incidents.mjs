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
} finally {
  await browser.close();
}
