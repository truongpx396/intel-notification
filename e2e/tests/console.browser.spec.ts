import type { Page } from '@playwright/test';

import { expect, Inbox, notify, putAddresses, test } from '../support/fixtures.js';

// NR-016, D70, D71. The admin page, through a real browser against the real stack: what an operator does
// with it, by the names a person (or a screen reader) finds things by.
//
// Pending: T044c. The compose stack turns the page on (NOTIFY_ADMIN_UI) and seeds `report_ready`, an email
// topic with no template, so that a send with no copy of its own is refused (D27) and can be replayed.

const operatorToken = process.env.NOTIFY_E2E_OPERATOR_TOKEN ?? 'e2e-operator';
const authorization = { authorization: `Bearer ${operatorToken}` };

// Every test fails on a script error and on anything the page's own policy refused.
let trouble: string[] = [];
test.beforeEach(({ page }) => {
  trouble = [];
  page.on('pageerror', (e) => trouble.push(e.message));
  page.on('console', (m) => {
    // A refused sign-in is logged by the browser as a failed load; that is not the page's error.
    if (m.type() === 'error' && !m.text().startsWith('Failed to load resource')) trouble.push(m.text());
  });
});
test.afterEach(() => expect(trouble).toEqual([]));

async function signIn(page: Page): Promise<void> {
  await page.goto('/admin/ui/');
  await page.getByLabel('Operator token').fill(operatorToken);
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page.getByRole('heading', { level: 1 })).toHaveText('Failed deliveries');
}

async function open(page: Page, name: string): Promise<void> {
  await page.getByRole('navigation').getByRole('link', { name: new RegExp(name) }).click();
  await expect(page.getByRole('heading', { level: 1 })).toHaveText(name);
}

async function lookUp(page: Page, tenant: { kind: string; id: string }, recipient: { kind: string; id: string }): Promise<void> {
  await page.getByLabel('Tenant kind').fill(tenant.kind);
  await page.getByLabel('Tenant ID').fill(tenant.id);
  await page.getByLabel('Recipient kind').fill(recipient.kind);
  await page.getByLabel('Recipient ID').fill(recipient.id);
  await page.getByRole('button', { name: 'Look up' }).click();
}

test('only an operator token signs in, and signing out forgets it', async ({ page }) => {
  await page.goto('/admin/ui/');
  await page.getByLabel('Operator token').fill('not-the-token');
  await page.getByRole('button', { name: 'Sign in' }).click();
  await expect(page.getByRole('alert')).toContainText('not accepted');

  await signIn(page);
  await expect(page.getByTestId('realm')).toHaveText('local');
  await page.reload(); // the token stays for this tab
  await expect(page.getByRole('heading', { level: 1 })).toHaveText('Failed deliveries');

  await page.getByRole('button', { name: 'Sign out' }).click();
  await expect(page.getByLabel('Operator token')).toHaveValue('');
  await page.reload();
  await expect(page.getByLabel('Operator token')).toBeVisible();
});

test('a broadcast sent from the page reaches the recipient, and their history says so', async ({ page, recipients }) => {
  const tenant = recipients.tenant();
  const who = recipients.in(tenant);
  await signIn(page);
  await open(page, 'Broadcast');

  await page.getByLabel('Tenant kind').fill(tenant.kind);
  await page.getByLabel('Tenant ID').fill(tenant.id);
  await page.getByLabel('Recipients').fill(`${who.recipient.kind}:${who.recipient.id}`);
  await page.getByLabel('Topic').selectOption('ingestion_complete');
  // A producer wrote this title: the page shows it as text, whatever it looks like.
  const title = '<img src=x onerror="window.__ran = true">';
  await page.getByLabel('Title').fill(title);
  await page.getByLabel('Data (JSON)').fill('{"label": "from the admin page"}');
  let sent = 0;
  page.on('request', (r) => {
    if (r.method() === 'POST' && r.url().endsWith('/admin/notifications/broadcast')) sent += 1;
  });
  await page.getByRole('button', { name: 'Review and send' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click();
  await page.getByRole('button', { name: 'Review and send' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Send broadcast' }).click();
  await expect(page.getByTestId('receipt')).toContainText('Accepted');
  expect(sent).toBe(1); // the one that was confirmed

  await open(page, 'Find a recipient');
  await expect(async () => {
    await lookUp(page, tenant, who.recipient);
    const card = page.getByRole('article').first();
    await expect(card).toContainText('ingestion_complete', { timeout: 1000 });
    await expect(card).toContainText(title, { timeout: 1000 });
    await expect(card.locator('[data-channel="in_app"]')).toContainText('Delivered', { timeout: 1000 });
  }).toPass({ timeout: 20_000 });
  expect(await page.evaluate(() => (window as unknown as { __ran?: boolean }).__ran)).toBeUndefined();
});

test('a delivery that failed is listed, and replayed from the page', async ({ page, request, recipients }) => {
  const tenant = recipients.tenant();
  const who = recipients.in(tenant);
  // The topic has no email template and the send has no copy of its own: the email is refused (D27).
  await putAddresses(request, who, 'email', [`${who.recipient.id}@example.test`]);
  await notify(request, tenant, [who.recipient], 'report_ready', recipients.idemKey('report'));

  let id = '';
  await expect(async () => {
    const res = await request.get(`/admin/notifications/dead-letters?tenant_kind=${tenant.kind}&tenant_id=${tenant.id}`, { headers: authorization });
    const { items } = (await res.json()) as { items: Array<{ id: string }> };
    expect(items).toHaveLength(1);
    id = items[0]!.id;
  }).toPass({ timeout: 20_000 });

  await signIn(page);
  await page.getByLabel('Tenant kind').fill(tenant.kind);
  await page.getByLabel('Tenant ID').fill(tenant.id);
  await page.getByRole('button', { name: 'Apply filters' }).click();
  const row = page.locator(`tr[data-id="${id}"]`);
  await expect(row).toContainText('email');
  await expect(row).toContainText('report_ready');
  await expect(row).toContainText(who.recipient.id);
  await expect(page.locator('tbody tr')).toHaveCount(1);

  await row.getByRole('button', { name: 'report_ready' }).click();
  const details = page.getByRole('dialog');
  await expect(details).toContainText('no template');
  await details.getByRole('button', { name: 'Close' }).click();

  await row.getByRole('button', { name: 'Replay' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Replay', exact: true }).click();
  await expect(page.getByRole('status')).toContainText('queued again');
  await expect(row).toHaveCount(0);

  const res = await request.get(`/admin/notifications/dead-letters?tenant_kind=${tenant.kind}&tenant_id=${tenant.id}&include_replayed=true`, { headers: authorization });
  const all = (await res.json()) as { items: Array<{ id: string; replayed_at?: string }> };
  expect(all.items.find((d) => d.id === id)?.replayed_at).toBeTruthy();
});

test('a tenant default set on the page is kept, and binds the recipient', async ({ page, request, recipients }) => {
  const tenant = recipients.tenant();
  const who = recipients.in(tenant);
  await signIn(page);
  await open(page, 'Tenant defaults');
  const load = async () => {
    await page.getByLabel('Tenant kind').fill(tenant.kind);
    await page.getByLabel('Tenant ID').fill(tenant.id);
    await page.getByRole('button', { name: 'Load' }).click();
  };
  await load();
  const cell = page.getByLabel('ingestion_complete on in_app', { exact: true });
  await expect(cell).toHaveValue('default');
  await cell.selectOption('off');
  await page.getByRole('button', { name: 'Lock ingestion_complete on in_app' }).click();
  await page.getByRole('button', { name: 'Save changes' }).click();
  await expect(page.getByRole('status')).toContainText('Saved');

  await page.reload();
  await load();
  await expect(cell).toHaveValue('off');
  await expect(page.getByRole('button', { name: 'Lock ingestion_complete on in_app' })).toHaveAttribute('aria-pressed', 'true');

  const prefs = (await (await new Inbox(request, who).preferences()).json()) as Array<{ topic: string; channel: string; enabled: boolean; locked: boolean }>;
  expect(prefs.find((p) => p.topic === 'ingestion_complete' && p.channel === 'in_app')).toMatchObject({ enabled: false, locked: true });
});

test('selected failures are replayed together', async ({ page, request, recipients }) => {
  const tenant = recipients.tenant();
  const two = [recipients.in(tenant, 'u1'), recipients.in(tenant, 'u2')];
  for (const who of two) await putAddresses(request, who, 'email', [`${who.recipient.id}@example.test`]);
  await notify(request, tenant, two.map((w) => w.recipient), 'report_ready', recipients.idemKey('reports'));

  let ids: string[] = [];
  await expect(async () => {
    const res = await request.get(`/admin/notifications/dead-letters?tenant_kind=${tenant.kind}&tenant_id=${tenant.id}`, { headers: authorization });
    ids = ((await res.json()) as { items: Array<{ id: string }> }).items.map((d) => d.id);
    expect(ids).toHaveLength(2);
  }).toPass({ timeout: 20_000 });

  await signIn(page);
  await page.getByLabel('Tenant kind').fill(tenant.kind);
  await page.getByLabel('Tenant ID').fill(tenant.id);
  await page.getByRole('button', { name: 'Apply filters' }).click();
  await expect(page.locator('tbody tr')).toHaveCount(2);
  await page.getByRole('checkbox', { name: 'Select all listed' }).check();
  await page.getByRole('button', { name: 'Replay selected' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Replay', exact: true }).click();
  await expect(page.getByRole('status')).toContainText('2 deliveries queued again');
  for (const id of ids) await expect(page.locator(`tr[data-id="${id}"]`)).toHaveCount(0);
});

test('loading another tenant asks before dropping edits, and takes their Save away', async ({ page, recipients }) => {
  const first = recipients.tenant('a');
  const second = recipients.tenant('b');
  await signIn(page);
  await open(page, 'Tenant defaults');
  await page.getByLabel('Tenant kind').fill(first.kind);
  await page.getByLabel('Tenant ID').fill(first.id);
  await page.getByRole('button', { name: 'Load' }).click();
  await page.getByLabel('ingestion_complete on in_app', { exact: true }).selectOption('off');
  const save = page.getByRole('button', { name: 'Save changes' });
  await expect(save).toBeVisible();

  // The second tenant's answer is held back, which is when a Save left on screen would write to the wrong one.
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  await page.route(`**/admin/tenants/${second.kind}/${second.id}/preferences`, async (route) => {
    await held;
    await route.continue();
  });
  await page.getByLabel('Tenant ID').fill(second.id);
  await page.getByRole('button', { name: 'Load' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click();
  await expect(save).toBeVisible(); // kept: the first tenant is still on screen

  await page.getByRole('button', { name: 'Load' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Discard' }).click();
  await expect(save).toBeHidden();
  release();
  await expect(page.getByLabel('ingestion_complete on in_app', { exact: true })).toHaveValue('default');
});

test('a service that cannot be reached on reload does not sign the operator out', async ({ page }) => {
  await signIn(page);
  await page.route('**/admin/catalog', (route) => route.abort());
  await page.reload();
  await expect(page.getByRole('alert')).toContainText('Could not reach');
  await page.unroute('**/admin/catalog');
  await page.getByRole('button', { name: 'Try again' }).click();
  await expect(page.getByRole('heading', { level: 1 })).toHaveText('Failed deliveries');
});
