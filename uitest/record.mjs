// Records docs/replay.gif, the picture in the README. The day is chosen by a
// rule: of the days on which jobs arrive, the one with the median difference
// in jobs waiting between the two policies. At the end it opens the median job,
// by wait, of those that arrived that day and had to wait under the first policy.
// Needs Chrome, ffmpeg and the page on port 18080:
//   go run ./cmd/gpusched ui --port 18080
//   npm run record
import { chromium } from '@playwright/test';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const base = 'http://127.0.0.1:18080';
const json = async path => (await fetch(base + path)).json();
const median = (list, by) => list.sort((a, b) => by(a) - by(b))[Math.floor(list.length / 2)];
const DAY = 86400, FPS = 8, STEP = 900;

const run = await json('/api/run');
const series = run.policies.map(p => p.series.waiting);
const at = k => run.from + (run.to - run.from) * k / (series[0].length - 1);
const days = [];
for (let d = 0; (d + 1) * DAY <= Math.ceil(run.lastSubmit); d++) {
  const ks = series[0].map((_, k) => k).filter(k => at(k) >= d * DAY && at(k) < (d + 1) * DAY);
  const mean = s => ks.reduce((n, k) => n + s[k], 0) / ks.length;
  days.push({ d, a: mean(series[0]), b: mean(series[1]) });
}
const { d, a, b } = median(days, x => x.a - x.b);

const arrived = new Set();
for (let i = 0; i < run.chunks; i++) {
  const start = run.from + i * run.step;
  if (start + run.step <= d * DAY || start >= (d + 1) * DAY) continue;
  const part = await json(`/api/chunk?p=0&i=${i}`);
  for (const [t, kind, j] of part.events) if (kind === 0 && t >= d * DAY && t < (d + 1) * DAY && part.jobs[j][3] === t) arrived.add(j);
}
const stories = await Promise.all([...arrived].map(j => json(`/api/job?i=${j}`)));
const wait = (s, p) => s.policies[p].runs[0].start - s.submit;
const waited = [0, 1].map(p => stories.filter(s => wait(s, p) > 0));
const job = median([...waited[0]], s => wait(s, 0));
console.log(`day ${run.about.fromDay + d}: on average ${a.toFixed(0)} against ${b.toFixed(0)} jobs waiting; ${arrived.size} jobs arrived, ${waited[0].length} against ${waited[1].length} had to wait`);
console.log(`median job ${job.id}: waited ${(wait(job, 0) / 3600).toFixed(1)} h against ${(wait(job, 1) / 60).toFixed(1)} min`);

const dir = mkdtempSync(join(tmpdir(), 'gpusched-'));
const browser = await chromium.launch({ channel: 'chrome' });
const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
let n = 0;
const frames = [];
const shoot = async (times = 1) => {
  const path = join(dir, `${String(n).padStart(4, '0')}.png`);
  await page.screenshot({ path });
  for (let i = 0; i < times; i++) frames.push(path);
  n++;
};
const show = t => page.evaluate(async t => {
  const e = document.getElementById('time');
  e.value = t;
  e.dispatchEvent(new Event('input'));
  const next = () => new Promise(requestAnimationFrame);
  do { await next(); await next(); } while (document.body.getAttribute('aria-busy') === 'true');
}, t);
await page.goto(`${base}/#t=${d * DAY}`);
await page.waitForSelector('body[aria-busy=false]');
for (let t = d * DAY; t <= (d + 1) * DAY; t += STEP) { await show(t); await shoot(); }
await page.fill('#query', job.id);
await page.press('#query', 'Enter');
await page.waitForSelector('#job:not([hidden])');
await page.fill('#query', '');
await page.evaluate(() => document.activeElement.blur());
await page.waitForTimeout(400);
await shoot(FPS * 5);
await browser.close();

const list = join(dir, 'frames.txt'), out = '../docs/replay.gif';
writeFileSync(list, frames.map(f => `file '${f.replaceAll('\\', '/')}'\nduration ${1 / FPS}`).join('\n'));
execFileSync('ffmpeg', ['-y', '-v', 'error', '-f', 'concat', '-safe', '0', '-i', list, '-filter_complex',
  `fps=${FPS},split[x][y];[x]palettegen=max_colors=128:stats_mode=full[p];[y][p]paletteuse=dither=none:diff_mode=rectangle`, out]);
rmSync(dir, { recursive: true });
console.log(`${out}: ${(statSync(out).size / 1e6).toFixed(2)} MB, ${frames.length / FPS} s`);
