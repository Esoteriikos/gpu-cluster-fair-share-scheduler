import { test, expect } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

let run;        // what the server says about the replay
let problems;   // console errors and requests to anywhere else

test.beforeAll(async ({ request }) => {
  await expect.poll(async () => (await request.get('/api/run')).status(), { timeout: 60_000 }).toBe(200);
  run = await (await request.get('/api/run')).json();
});

test.beforeEach(async ({ page, baseURL }) => {
  problems = [];
  page.on('console', m => { if (['error', 'warning'].includes(m.type())) problems.push(m.text()); });
  page.on('pageerror', e => problems.push(e.message));
  page.on('request', r => { if (!r.url().startsWith(baseURL) && !r.url().startsWith('data:')) problems.push(`request to ${r.url()}`); });
});

test.afterEach(() => { expect(problems).toEqual([]); });

const side = (page, i) => page.locator('.side').nth(i);
const settled = page => expect(page.locator('body')).toHaveAttribute('aria-busy', 'false');
const at = k => run.from + (run.to - run.from) * k / (run.policies[0].series.used.length - 1);
const num = n => n.toLocaleString('en-US');

async function open(page, hash) {
  await page.goto('about:blank');
  await page.goto(`/${hash}`);
  await settled(page);
}

// What both sides show, as text.
const shown = page => page.locator('.sides').evaluate(e => [...e.querySelectorAll('.now, .teams tbody, .queue tbody')].map(x => x.innerText));

test('shows the state of both runs that the server computed', async ({ page }) => {
  await open(page, '');
  await expect(page.locator('#about')).toContainText('Simulator replay of philly-jobs.csv.gz: 80,436 jobs');
  await expect(page.locator('#about')).toContainText('1,962 GPUs');
  // The series and the parts are cut from the recording in different ways.
  for (const k of [150, 330, 480, 800, 1000]) {
    await open(page, `#t=${Math.ceil(at(k))}`);
    for (const i of [0, 1]) {
      const { waiting, used } = run.policies[i].series;
      const line = (await side(page, i).locator('.now').innerText()).replace(/\s+/g, ' ');
      // An event may fall in the second between the sample and the link.
      const [, w, u] = line.match(/^([\d,]+) waiting.*?([\d,]+) of 1,962 GPUs in use/).map(x => Number(x.replace(/,/g, '')));
      expect(Math.abs(w - waiting[k]), `${line}, series says ${num(waiting[k])} waiting`).toBeLessThanOrEqual(2);
      expect(Math.abs(u - used[k]), `${line}, series says ${num(used[k])} used`).toBeLessThanOrEqual(16);
    }
  }
});

test('plays, pauses, and gets to the same state as jumping there', async ({ page }) => {
  await open(page, `#t=${Math.ceil(at(400))}&speed=86400`);
  const before = await page.locator('#clock').innerText();
  await page.evaluate(() => {
    window.gaps = [];
    let last = performance.now();
    requestAnimationFrame(function f(t) { window.gaps.push(t - last); last = t; requestAnimationFrame(f); });
  });
  await page.getByRole('button', { name: 'Play' }).click();
  await page.waitForTimeout(3000);
  await page.getByRole('button', { name: 'Pause' }).click();
  await settled(page);
  const gaps = await page.evaluate(() => window.gaps.slice(2).sort((a, b) => a - b));
  const p95 = gaps[Math.floor(gaps.length * .95)];
  console.log(`${gaps.length} frames, median ${gaps[gaps.length >> 1].toFixed(1)} ms, p95 ${p95.toFixed(1)} ms`);
  expect(gaps[gaps.length >> 1]).toBeLessThan(34);
  const clock = await page.locator('#clock').innerText();
  expect(clock).not.toBe(before);
  await page.waitForTimeout(300);
  expect(await page.locator('#clock').innerText()).toBe(clock);

  // Forward to the next whole second, so that the state is the one played to.
  const t = await page.evaluate(() => Math.ceil(now));
  await page.locator('#time').evaluate((e, v) => { e.step = 1; e.value = v; e.dispatchEvent(new Event('input')); }, t);
  await settled(page);
  await page.waitForTimeout(100);
  const played = await shown(page);
  await open(page, `#t=${t}`);
  expect(await shown(page)).toEqual(played);
});

test('explains the queue and tells the story of a job', async ({ page, request }) => {
  await open(page, `#t=${Math.ceil(at(330))}`);
  const row = side(page, 0).locator('.queue tbody tr').first();
  await expect(row.locator('td').nth(4)).not.toBeEmpty();
  await expect(row.locator('td').nth(4)).toHaveAttribute('title', /\w+/);
  const id = await row.getByRole('button').getAttribute('title');
  await row.getByRole('button').click();
  await expect(page.locator('#jobname')).toHaveText(id);
  const [hit] = await (await request.get(`/api/find?q=${id}`)).json();
  const job = await (await request.get(`/api/job?i=${hit.job}`)).json();
  const stays = page.locator('#stays > div');
  await expect(stays).toHaveCount(2);
  for (const i of [0, 1]) await expect(stays.nth(i).locator('li')).toHaveCount(3 * job.policies[i].runs.length);
  await expect(stays.nth(1)).toContainText(/Waited .*Started Day \d+.*Finished Day/s);
  await page.keyboard.press('Escape');
  await expect(page.locator('#job')).toBeHidden();

  await page.getByRole('searchbox', { name: 'Job' }).fill(id);
  await page.keyboard.press('Enter');
  await expect(page.locator('#jobname')).toHaveText(id);
  await page.getByRole('button', { name: 'Go to its arrival' }).click();
  await expect.poll(async () => (await page.locator('#jobfacts').innerText()).includes(`Arrived ${await page.locator('#clock').innerText()}`)).toBe(true);
  await page.getByRole('searchbox', { name: 'Job' }).fill('<b>none</b>');
  await page.keyboard.press('Enter');
  await expect(page.locator('#note')).toHaveText('No job matches <b>none</b>');
});

test('works from the keyboard and as a table', async ({ page }) => {
  await open(page, `#t=${Math.ceil(at(330))}`);
  await side(page, 0).locator('canvas').focus();
  await page.keyboard.press('ArrowRight');
  await expect(page.locator('#tip')).toContainText(/, GPU 1: (working|held but idle|free)/);
  for (let i = 0; i < 40 && !/team/.test(await page.locator('#tip').innerText()); i++) await page.keyboard.press('ArrowRight');
  const pointed = await page.locator('#tip').innerText();
  await page.keyboard.press('Enter');
  await expect(page.locator('#jobname')).not.toBeEmpty();
  expect(pointed).toContain(await page.locator('#jobname').innerText());

  await page.getByRole('button', { name: 'Show grid as table' }).click();
  for (const i of [0, 1]) {
    const rows = side(page, i).locator('.nodes tbody tr');
    await expect(rows).toHaveCount(run.nodes.length);
    const used = await rows.evaluateAll(trs => trs.reduce((n, tr) => n + Number(tr.cells[2].textContent), 0));
    await expect(side(page, i).locator('.now')).toContainText(`${num(used)} of 1,962 GPUs in use`);
  }
});

test('a link brings back the whole view', async ({ page }) => {
  await open(page, `#t=${Math.ceil(at(330))}`);
  await page.locator('#team').selectOption({ label: '6c71a0' });
  await side(page, 0).getByRole('button', { name: 'GPUs', exact: true }).click();
  await side(page, 0).locator('.queue tbody button').first().click();
  await expect(page.locator('#job')).toBeVisible();
  await page.waitForTimeout(400);
  await page.getByRole('button', { name: 'Copy link' }).click();
  const hash = new URL(page.url()).hash;
  const before = await shown(page), job = await page.locator('#jobname').innerText();
  await open(page, hash);
  await expect(page.locator('#jobname')).toHaveText(job);
  expect(await shown(page)).toEqual(before);
  await expect(side(page, 0).locator('.queue caption')).toContainText('Queue of 6c71a0');
});

test('is accessible, in light and dark, wide and narrow', async ({ page }) => {
  for (const colorScheme of ['light', 'dark']) {
    for (const width of [1280, 390]) {
      await page.emulateMedia({ colorScheme });
      await page.setViewportSize({ width, height: 800 });
      await open(page, `#t=${Math.ceil(at(330))}&job=30000`);
      await expect(page.locator('#job')).toBeVisible();
      const { violations } = await new AxeBuilder({ page }).analyze();
      expect(violations.map(v => `${v.id}: ${v.nodes[0].target} ${v.nodes[0].failureSummary}`), `${colorScheme} at ${width}`).toEqual([]);
      const size = await page.evaluate(() => [document.documentElement.scrollWidth, document.documentElement.scrollHeight]);
      expect(size[0], 'no sideways scrolling').toBeLessThanOrEqual(width);
      if (width === 1280) expect(size[1], 'everything on one screen').toBeLessThanOrEqual(800);
    }
  }
});

test('says so when the server goes away', async ({ page }) => {
  await open(page, `#t=${Math.ceil(at(330))}`);
  await page.route('**/api/chunk*', r => r.fulfill({ status: 500, contentType: 'application/json', body: '{"error":"disk <full>"}' }));
  await page.locator('#time').evaluate((e, v) => { e.value = v; e.dispatchEvent(new Event('input')); }, at(900));
  await expect(page.locator('#about')).toContainText('Something went wrong: disk <full>');
  expect(problems.every(p => p.includes('500'))).toBe(true);
  problems = [];
});
