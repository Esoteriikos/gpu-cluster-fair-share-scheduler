// Plays two recorded scheduler runs side by side. The server cuts each run
// into six-hour parts that start with the full state; the page loads the part
// it needs and applies its events up to the moment shown.
'use strict';

const QUEUED = 0, WHY = 1, START = 2, STOP = 3, DOWN = 4, UP = 5;
const TITLES = { fifo: 'Quotas, submission order', fair: 'Fair share, this scheduler' };
const HUES = 7;          // teams beyond the seventh reuse the hues with a corner mark
const KEEP = 12;         // parts kept in memory per side
const ROWS = 100;        // queue rows shown at once

const $ = id => document.getElementById(id);
const num = n => n.toLocaleString('en-US');
const count = (n, word) => `${num(n)} ${word}${n === 1 ? '' : 's'}`;
const jobs = new Map();  // number -> { id, team, gpus, submit, duration }

let meta, sides = [], now = 0, playing = false, busy = false;
let team = -1, selected = -1, story = null, sort = 'wait', asTable = false;
let lastFrame = 0, lastLists = 0, stale = true;

function make(tag, props = {}, ...children) {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...children);
  return e;
}

function shape(tag, attrs) {
  const e = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  return e;
}

function when(t) {
  const m = Math.floor((meta.about.fromDay * 86400 + t) / 60);
  const pad = n => String(n).padStart(2, '0');
  return `Day ${Math.floor(m / 1440)}, ${pad(Math.floor(m / 60) % 24)}:${pad(m % 60)}`;
}

function span(s) {
  if (s < 7200) return `${Math.round(s / 60)} min`;
  if (s < 360000) return `${(s / 3600).toFixed(1)} h`;
  return `${(s / 86400).toFixed(1)} days`;
}

// brief keeps the end of a long id, which is the part that differs.
const brief = id => id.length > 14 ? `…${id.slice(-11)}` : id;

async function get(path) {
  const r = await fetch(path);
  const body = await r.json();
  if (!r.ok) throw new Error(body.error || r.statusText);
  return { body, waiting: r.status === 202 };
}

function fail(err) {
  playing = false;
  $('about').textContent = `Something went wrong: ${err.message}. Reload the page to try again.`;
  $('about').className = 'error';
  if (meta) $('play').textContent = 'Play';
}

// ---- one policy's run ----

class Side {
  constructor(i) {
    this.i = i;
    this.policy = meta.policies[i];
    this.title = TITLES[this.policy.name] || this.policy.name;
    this.parts = new Map();
    this.part = -1;
    this.owner = new Int32Array(meta.gpus);
    this.running = new Map();
    this.queue = new Map();
    this.down = new Set();
    this.used = new Array(meta.teams.length).fill(0);
    this.cursor = -1; // the first square, once there is a layout
    this.build();
  }

  load(i) {
    if (i < 0 || i >= meta.chunks || this.parts.has(i)) return;
    this.parts.set(i, null); // on its way
    get(`api/chunk?p=${this.i}&i=${i}`).then(({ body }) => {
      for (const k in body.jobs) {
        const [id, t, gpus, submit, duration] = body.jobs[k];
        jobs.set(+k, { id, team: t, gpus, submit, duration });
      }
      this.parts.set(i, body);
      for (const old of this.parts.keys()) {
        if (this.parts.size <= KEEP) break;
        if (old !== i && old !== this.part && this.parts.get(old)) this.parts.delete(old);
      }
      stale = true;
    }).catch(err => { this.parts.delete(i); fail(err); });
  }

  // show moves to time t and says whether the data for it is there.
  show(t) {
    const i = Math.min(meta.chunks - 1, Math.floor((t - meta.from) / meta.step));
    this.load(i);
    const part = this.parts.get(i);
    if (!part) return false;
    if (this.part !== i || t < this.time) this.open(part);
    const ev = part.events;
    while (this.next < ev.length && ev[this.next][0] <= t) this.apply(ev[this.next++]);
    this.time = t;
    this.load(i + 1);
    return true;
  }

  open(part) {
    this.part = part.i;
    this.next = 0;
    this.owner.fill(-1);
    this.running.clear();
    this.queue.clear();
    this.used.fill(0);
    this.down = new Set(part.down);
    for (const [j, start, gpus, idle] of part.running) this.start(j, start, gpus, idle);
    for (const [j, why, behind] of part.queued) this.queue.set(j, [why, behind]);
  }

  start(j, start, gpus, idle) {
    this.queue.delete(j);
    this.running.set(j, { start, gpus, idle });
    for (const g of gpus) this.owner[g] = j;
    this.used[jobs.get(j).team] += gpus.length;
  }

  apply(e) {
    const j = e[2];
    switch (e[1]) {
      case QUEUED: this.queue.set(j, [0, -1]); break;
      case WHY: if (this.queue.has(j)) this.queue.set(j, [e[3], e[4]]); break;
      case START: this.start(j, e[0], e[3], e[4]); break;
      case STOP: {
        const r = this.running.get(j);
        for (const g of r.gpus) this.owner[g] = -1;
        this.used[jobs.get(j).team] -= r.gpus.length;
        this.running.delete(j);
        break;
      }
      case DOWN: this.down.add(j); break;
      case UP: this.down.delete(j); break;
    }
  }

  idle(r) { return r.idle.some(([a, b]) => a <= this.time && this.time < b); }
  total() { return this.used.reduce((a, b) => a + b, 0); }

  // ---- drawing ----

  build() {
    const root = $('side').content.cloneNode(true).firstElementChild;
    const q = s => root.querySelector(s);
    q('h2').textContent = this.title;
    this.line = q('.now');
    this.canvas = q('canvas');
    this.canvas.setAttribute('aria-label', `GPUs under ${this.title}. Arrow keys move between GPUs, Enter shows the job. The same data is in the table view.`);
    this.nodes = q('.nodes');
    this.nodes.setAttribute('aria-label', `Nodes under ${this.title}`);
    this.nodes.querySelector('caption').textContent = `Nodes under ${this.title}`;
    q('.teams').setAttribute('aria-label', `Teams under ${this.title}`);
    q('.queue').setAttribute('aria-label', `Queue under ${this.title}`);
    this.caption = q('.queue caption');
    this.empty = q('.empty');
    this.heads = [...root.querySelectorAll('[data-sort]')];
    for (const th of this.heads) th.firstElementChild.onclick = () => { sort = th.dataset.sort; stale = true; };
    this.queueRows = new Rows(q('.queue tbody'), 5, tr => pick(tr.job));
    this.nodeRows = new Rows(this.nodes.querySelector('tbody'), 6);
    this.teamRows = meta.teams.map((t, i) => {
      const b = make('button', { type: 'button', title: `Highlight ${t.name}` }, swatch(i), t.name);
      b.onclick = () => setTeam(team === i ? -1 : i);
      const cells = [make('td', { className: 'n' }), make('td', { className: 'n', textContent: num(t.quota) }), make('td'), make('td', { className: 'n' })];
      const fill = make('b'), mark = make('u'), bar = make('span', { className: 'bar' }, fill, mark);
      fill.style.background = colour(i);
      cells[2].append(bar);
      const tr = make('tr', {}, make('td', {}, b), ...cells);
      return { tr, used: cells[0], fill, mark, waits: cells[3] };
    });
    q('.teams tbody').append(...meta.order.map(i => this.teamRows[i].tr));
    this.canvas.onpointermove = e => this.hover(this.at(e), e.clientX, e.clientY);
    this.canvas.onpointerleave = () => tip();
    this.canvas.onclick = e => { const g = this.at(e); if (g >= 0) { this.cursor = g; if (this.owner[g] >= 0) pick(this.owner[g]); stale = true; } };
    this.canvas.onkeydown = e => this.key(e);
    this.canvas.onfocus = () => { if (this.canvas.matches(':focus-visible')) this.point(); };
    this.canvas.onblur = () => { tip(); stale = true; };
    $('sides').append(root);
  }

  // layout gives every GPU a place: nodes flow in rows, large ones first, with
  // squares as large as the height allows.
  layout() {
    const w = this.canvas.clientWidth;
    if (!w) return;
    const limit = Math.max(innerWidth <= 860 ? 330 : 190, innerHeight * .34);
    const by = meta.nodes.map((n, i) => i).sort((a, b) => meta.nodes[b].gpus - meta.nodes[a].gpus || a - b);
    for (let s = 13; s >= 5; s--) {
      let x = 0, y = 0;
      const step = s + 1, row = 2 * step + 3;
      this.x = new Float32Array(meta.gpus);
      this.y = new Float32Array(meta.gpus);
      let size = meta.nodes[by[0]].gpus;
      for (const i of by) {
        const n = meta.nodes[i], cols = Math.ceil(n.gpus / 2), wide = cols * step + 3;
        if (x + wide > w + 3 || n.gpus !== size) { x = 0; y += row; size = n.gpus; }
        for (let g = 0; g < n.gpus; g++) {
          this.x[meta.first[i] + g] = x + (g % cols) * step;
          this.y[meta.first[i] + g] = y + Math.floor(g / cols) * step;
        }
        x += wide;
      }
      this.s = s;
      this.h = y + row;
      if (this.h <= limit) break;
    }
    if (this.cursor < 0) this.cursor = meta.first[by[0]];
    const d = devicePixelRatio || 1;
    this.canvas.style.height = `${this.h}px`;
    this.canvas.width = Math.round(w * d);
    this.canvas.height = Math.round(this.h * d);
    this.g = this.canvas.getContext('2d');
    this.g.setTransform(d, 0, 0, d, 0, 0);
  }

  draw() {
    const g = this.g, s = this.s;
    if (!g) return;
    g.clearRect(0, 0, this.canvas.clientWidth, this.h);
    const idle = new Set();
    for (const [j, r] of this.running) if (r.idle.length && this.idle(r)) idle.add(j);
    const c = meta.colours, small = Math.max(2, Math.round(s / 3)), at = (s - small) / 2, notch = Math.ceil(s * .45);
    for (let n = 0; n < meta.nodes.length; n++) {
      const down = this.down.has(n), end = meta.first[n] + meta.nodes[n].gpus;
      for (let i = meta.first[n]; i < end; i++) {
        const x = this.x[i], y = this.y[i], j = this.owner[i];
        if (down) {
          g.globalAlpha = 1;
          g.strokeStyle = c.bad;
          g.lineWidth = 1.5;
          g.beginPath();
          g.moveTo(x + 1, y + 1); g.lineTo(x + s - 1, y + s - 1);
          g.moveTo(x + s - 1, y + 1); g.lineTo(x + 1, y + s - 1);
          g.stroke();
        } else if (j < 0) {
          g.globalAlpha = 1;
          g.fillStyle = c.free;
          g.fillRect(x + at, y + at, small, small);
        } else {
          const t = jobs.get(j).team, k = meta.slot[t];
          g.globalAlpha = team < 0 || team === t ? 1 : .15;
          if (idle.has(j)) {
            g.strokeStyle = c.team[k % HUES];
            g.lineWidth = 1.5;
            g.strokeRect(x + .75, y + .75, s - 1.5, s - 1.5);
          } else {
            g.fillStyle = c.team[k % HUES];
            g.fillRect(x, y, s, s);
          }
          if (k >= HUES) g.clearRect(x + s - notch, y, notch, notch);
        }
      }
    }
    g.globalAlpha = 1;
    g.lineWidth = 2;
    g.strokeStyle = c.text;
    const r = this.running.get(selected);
    if (r) for (const i of r.gpus) g.strokeRect(this.x[i] - .5, this.y[i] - .5, s + 1, s + 1);
    if (document.activeElement === this.canvas && this.canvas.matches(':focus-visible')) {
      g.strokeStyle = c.accent;
      g.strokeRect(this.x[this.cursor] - 1.5, this.y[this.cursor] - 1.5, s + 3, s + 3);
    }
  }

  lists() {
    const used = this.total(), waits = new Array(meta.teams.length).fill(0);
    let oldest = 0, wanted = 0;
    const list = [];
    for (const [j, [why, behind]] of this.queue) {
      const m = jobs.get(j);
      waits[m.team]++;
      wanted += m.gpus;
      oldest = Math.max(oldest, now - m.submit);
      if (team < 0 || team === m.team) list.push({ j, m, why, behind });
    }
    this.line.replaceChildren(make('b', { textContent: `${num(this.queue.size)} waiting` }), this.queue.size ? ` for ${count(wanted, 'GPU')}, longest ${span(oldest)}. ` : '. ',
      make('b', { textContent: num(used) }), ` of ${num(meta.gpus)} GPUs in use${this.down.size ? `, ${count(this.down.size, 'node')} failed` : ''}.`);

    const most = Math.max(...meta.teams.map(t => t.quota), ...this.used, 1);
    this.teamRows.forEach((r, i) => {
      r.used.textContent = num(this.used[i]);
      r.fill.style.width = `${100 * this.used[i] / most}%`;
      r.mark.style.left = `calc(${100 * meta.teams[i].quota / most}% - 1px)`;
      r.waits.textContent = num(waits[i]);
      r.tr.className = i === team ? 'on' : '';
    });

    const by = { wait: (a, b) => a.m.submit - b.m.submit, gpus: (a, b) => b.m.gpus - a.m.gpus || a.m.submit - b.m.submit,
      team: (a, b) => meta.slot[a.m.team] - meta.slot[b.m.team] || a.m.submit - b.m.submit }[sort];
    list.sort((a, b) => by(a, b) || a.j - b.j);
    for (const th of this.heads) th.dataset.sort === sort ? th.setAttribute('aria-sort', sort === 'team' ? 'ascending' : 'descending') : th.removeAttribute('aria-sort');
    this.caption.textContent = `Queue${team < 0 ? '' : ` of ${meta.teams[team].name}`}: ${list.length > ROWS ? `first ${ROWS} of ${count(list.length, 'job')}` : count(list.length, 'job')}`;
    this.empty.hidden = list.length > 0;
    this.queueRows.fill(list.slice(0, ROWS), (tr, r) => {
      tr.job = r.j;
      tr.className = r.j === selected ? 'on' : '';
      text(tr.cells[0].firstElementChild, brief(r.m.id), r.m.id);
      if (tr.team !== r.m.team) { tr.cells[1].replaceChildren(swatch(r.m.team), meta.teams[r.m.team].name); tr.team = r.m.team; }
      text(tr.cells[2], num(r.m.gpus));
      text(tr.cells[3], span(now - r.m.submit));
      text(tr.cells[4], ...this.why(r, used));
    });
    if (asTable) this.table();
  }

  why({ j, m, why, behind }, used) {
    const t = meta.teams[m.team], other = jobs.get(behind);
    const free = meta.gpus - used - [...this.down].reduce((a, n) => a + meta.nodes[n].gpus, 0);
    switch (why) {
      case 1: return [`Quota: ${num(this.used[m.team])} of ${num(t.quota)}`, `Team ${t.name} holds ${count(this.used[m.team], 'GPU')}; ${num(m.gpus)} more would exceed its quota of ${num(t.quota)}`];
      case 2: return [`Only ${count(free, 'GPU')} free`, `It needs ${count(m.gpus, 'GPU')}; ${num(free)} are free in the whole cluster`];
      case 3: return ['Would delay another', `It would delay ${other ? other.id : 'a job'}, which has a place reserved`];
      case 4: return ['Waits for one node', 'Enough GPUs are free, but only spread over several nodes; it waits a while for one node with room'];
      case 5: return ['No node has room', 'Enough GPUs are free, but not where its pods fit'];
      case 6: return ['Behind a blocked job', `Nothing may pass ${other ? other.id : 'the blocked job before it'}`];
      case 7: return ['Far down the queue', 'The scheduler looks at a limited number of jobs and did not reach it'];
      case 8: return ['Next, place reserved', 'It is blocked, and later jobs may not delay it'];
      default: return ['Just arrived', 'The scheduler has not looked at it yet'];
    }
  }

  table() {
    this.nodeRows.fill(meta.nodes, (tr, n, i) => {
      const down = this.down.has(i), teams = new Set();
      let used = 0, idle = 0;
      for (let g = meta.first[i]; g < meta.first[i] + n.gpus; g++) {
        const j = this.owner[g];
        if (j < 0) continue;
        used++;
        if (this.idle(this.running.get(j))) idle++;
        teams.add(meta.teams[jobs.get(j).team].name);
      }
      const row = [n.id, n.gpus, used, idle, down ? 'Failed' : used === 0 ? 'Free' : used < n.gpus ? 'Partly used' : 'Full', [...teams].join(', ')];
      row.forEach((v, k) => { tr.cells[k].className = k > 0 && k < 4 ? 'n' : ''; text(tr.cells[k], String(v)); });
    });
  }

  // ---- pointing at a GPU ----

  at(e) {
    const r = this.canvas.getBoundingClientRect(), x = e.clientX - r.left, y = e.clientY - r.top;
    for (let i = 0; i < meta.gpus; i++) if (x >= this.x[i] && x <= this.x[i] + this.s + 1 && y >= this.y[i] && y <= this.y[i] + this.s + 1) return i;
    return -1;
  }

  hover(i, x, y) {
    if (i < 0) return tip();
    let n = 0;
    while (n + 1 < meta.nodes.length && meta.first[n + 1] <= i) n++;
    const j = this.owner[i], r = this.running.get(j), m = jobs.get(j);
    let s = `${meta.nodes[n].id}, GPU ${i - meta.first[n]}: `;
    if (this.down.has(n)) s += 'node failed';
    else if (!r) s += 'free';
    else s += `${this.idle(r) ? 'held but idle' : 'working'}\n${m.id}, team ${meta.teams[m.team].name}, ${count(m.gpus, 'GPU')}\nrunning for ${span(now - r.start)}, waited ${span(r.start - m.submit)}`;
    tip(s, x, y);
  }

  point() {
    const r = this.canvas.getBoundingClientRect();
    this.hover(this.cursor, r.left + this.x[this.cursor] + 8, r.top + this.y[this.cursor] + 8);
    stale = true;
  }

  key(e) {
    const dir = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] }[e.key];
    if (e.key === 'Enter' && this.owner[this.cursor] >= 0) { e.preventDefault(); return pick(this.owner[this.cursor]); }
    if (!dir) return;
    e.preventDefault();
    const x = this.x[this.cursor], y = this.y[this.cursor];
    let best = -1, least = 1e9;
    for (let i = 0; i < meta.gpus; i++) { // the nearest one in that direction
      const along = (this.x[i] - x) * dir[0] + (this.y[i] - y) * dir[1];
      const off = Math.abs((this.x[i] - x) * dir[1]) + Math.abs((this.y[i] - y) * dir[0]);
      if (along > 0 && along + 4 * off < least) { least = along + 4 * off; best = i; }
    }
    if (best >= 0) this.cursor = best;
    this.point();
  }
}

// Rows keeps table rows and only changes what differs, so that a list can be
// updated several times a second without losing focus.
class Rows {
  constructor(body, cells, onpick) { Object.assign(this, { body, cells, onpick }); }

  fill(items, set) {
    while (this.body.rows.length > items.length) this.body.lastElementChild.remove();
    items.forEach((item, i) => {
      let tr = this.body.rows[i];
      if (!tr) {
        tr = this.body.insertRow();
        for (let k = 0; k < this.cells; k++) tr.insertCell();
        if (this.onpick) {
          const b = make('button', { type: 'button' });
          b.onclick = () => this.onpick(tr);
          tr.cells[0].append(b);
          tr.cells[2].className = tr.cells[3].className = 'n';
        }
      }
      set(tr, item, i);
    });
  }
}

function text(e, s, title) {
  if (e.textContent !== s) e.textContent = s;
  if (title && e.title !== title) e.title = title;
}

const colour = t => `var(--t${meta.slot[t] % HUES})`;

function swatch(t) {
  const e = make('i', { className: meta.slot[t] >= HUES ? 'sw mark' : 'sw' });
  e.style.background = colour(t);
  return e;
}

function tip(s, x, y) {
  const t = $('tip');
  t.hidden = !s;
  if (!s) return;
  if (t.textContent !== s) t.textContent = s;
  t.style.left = `${Math.min(x + 12, innerWidth - t.offsetWidth - 4)}px`;
  t.style.top = `${y + 14 + t.offsetHeight > innerHeight ? y - t.offsetHeight - 6 : y + 14}px`;
}

function say(s) {
  $('note').textContent = s;
  clearTimeout(say.timer);
  say.timer = setTimeout(() => { $('note').textContent = ''; }, 4000);
}

// ---- charts over the whole run ----

function chart(id, key, top, words) {
  const box = $(id), svg = shape('svg', { viewBox: `0 0 ${meta.points - 1} 100`, preserveAspectRatio: 'none', role: 'img', 'aria-label': words });
  meta.policies.forEach((p, i) => svg.append(shape('polyline', { class: i ? 'b' : 'a', points: p.series[key].map((v, k) => `${k},${(100 - 97 * v / top).toFixed(1)}`).join(' ') })));
  const line = make('i');
  box.append(svg, line);
  const time = e => { const r = box.getBoundingClientRect(); return meta.from + (meta.to - meta.from) * Math.min(1, Math.max(0, (e.clientX - r.left) / r.width)); };
  box.onpointermove = e => {
    const t = time(e), k = Math.round((t - meta.from) / (meta.to - meta.from) * (meta.points - 1));
    tip(`${when(t)}\n${meta.policies.map((p, i) => `${num(p.series[key][k])}  ${sides[i].title}`).join('\n')}`, e.clientX, e.clientY);
  };
  box.onpointerleave = () => tip();
  box.onclick = e => seek(time(e));
  return line;
}

// ---- a selected job ----

async function pick(j) {
  selected = j;
  stale = true;
  try {
    const { body } = await get(`api/job?i=${j}`);
    if (selected !== j) return;
    story = body;
    showJob();
    link();
  } catch (err) { fail(err); }
}

const ENDS = ['Finished', 'Preempted, back in the queue', 'Its node failed, back in the queue', 'Idle GPUs taken back'];

function showJob() {
  const h = story;
  $('job').hidden = false;
  document.body.classList.add('picked');
  $('jobname').textContent = h.id;
  $('jobfacts').textContent = `Team ${h.team}, ${count(h.gpus, 'GPU')}, runs for ${span(h.duration)}. Arrived ${when(h.submit)}.`;
  const ends = h.policies.flatMap(p => p.runs.map(r => r.end < 0 ? meta.to : r.end));
  const last = Math.max(h.submit + h.duration, ...ends), wide = last - h.submit || 1;
  $('stays').replaceChildren(...h.policies.map((p, i) => {
    const svg = shape('svg', { viewBox: '0 0 1000 14', preserveAspectRatio: 'none', 'aria-hidden': 'true' });
    const x = t => 1000 * (t - h.submit) / wide;
    const list = make('ol');
    let from = h.submit;
    p.runs.forEach((r, k) => {
      const end = r.end < 0 ? last : r.end;
      svg.append(shape('line', { class: 'a', x1: x(from), x2: x(r.start), y1: 7, y2: 7 }));
      svg.append(shape('rect', { class: r.end >= 0 && r.how === 0 ? 'run' : 'cut', x: x(r.start), y: 1, width: Math.max(2, x(end) - x(r.start)), height: 12 }));
      const nodes = r.nodes.length > 4 ? `${r.nodes.slice(0, 4).join(', ')} and ${r.nodes.length - 4} more` : r.nodes.join(', ');
      list.append(make('li', { textContent: `Waited ${span(r.start - from)}` }),
        make('li', { textContent: `${k === 0 ? 'Started' : r.moved ? 'Moved, restarted' : 'Restarted'} ${when(r.start)} on ${nodes}` }));
      if (r.end >= 0) list.append(make('li', { textContent: `${ENDS[r.how]} ${when(r.end)}` }));
      from = end;
    });
    if (!p.runs.length) list.append(make('li', { textContent: 'Never started' }));
    return make('div', {}, make('h3', { textContent: sides[i].title }), svg, list);
  }));
}

function dropJob() {
  selected = -1;
  story = null;
  $('job').hidden = true;
  document.body.classList.remove('picked');
  stale = true;
}

function closeJob() {
  dropJob();
  link();
}

// ---- controls ----

function setTeam(i) {
  team = i;
  $('team').value = i < 0 ? '' : String(i);
  stale = true;
  link();
}

function seek(t) {
  now = Math.min(meta.to, Math.max(meta.from, t));
  stale = true;
  link();
}

function play(on) {
  if (on && now >= meta.to) now = meta.from;
  playing = on;
  stale = true;
  lastFrame = 0;
  $('play').textContent = on ? 'Pause' : 'Play';
  link();
}

function setView(table) {
  asTable = table;
  $('view').setAttribute('aria-pressed', String(table));
  for (const s of sides) { s.canvas.hidden = table; s.nodes.hidden = !table; if (!table) s.layout(); }
  stale = true;
}

// link keeps the address in step with what is shown, so it can be shared.
function link() {
  const q = new URLSearchParams({ t: Math.round(now), speed: $('speed').value });
  if (team >= 0) q.set('team', meta.teams[team].name);
  if (selected >= 0) q.set('job', selected);
  if (asTable) q.set('view', 'table');
  if (sort !== 'wait') q.set('sort', sort);
  history.replaceState(null, '', `#${q}`);
}

function restore() {
  const q = new URLSearchParams(location.hash.slice(1));
  const t = Number(q.get('t'));
  now = q.has('t') && Number.isFinite(t) ? Math.min(meta.to, Math.max(meta.from, t)) : meta.from + (meta.lastSubmit - meta.from) / 3;
  if ([...$('speed').options].some(o => o.value === q.get('speed'))) $('speed').value = q.get('speed');
  team = meta.teams.findIndex(x => x.name === q.get('team'));
  $('team').value = team < 0 ? '' : String(team);
  sort = ['gpus', 'team'].includes(q.get('sort')) ? q.get('sort') : 'wait';
  const j = Number(q.get('job'));
  if (q.has('job') && Number.isInteger(j) && j >= 0 && j < meta.jobs) pick(j);
  else dropJob();
  setView(q.get('view') === 'table');
}

async function find(e) {
  e.preventDefault();
  const q = $('query').value.trim();
  if (!q) return;
  try {
    const { body } = await get(`api/find?q=${encodeURIComponent(q)}`);
    if (!body.length) return say(`No job matches ${q}`);
    say(body.length > 1 ? `${body.length === 20 ? '20 or more' : body.length} jobs match, showing the first` : '');
    pick(body[0].job);
  } catch (err) { fail(err); }
}

// ---- the clock ----

function frame(ts) {
  requestAnimationFrame(frame);
  if (playing && !busy) {
    const dt = lastFrame ? Math.min(.1, (ts - lastFrame) / 1000) : 0;
    now = Math.min(meta.to, now + dt * Number($('speed').value));
    stale = stale || dt > 0;
    if (now >= meta.to) play(false);
  }
  lastFrame = ts;
  if (!stale) return;
  // Both sides show the same moment or neither moves.
  const there = sides.map(s => s.show(now));
  busy = there.includes(false);
  document.body.setAttribute('aria-busy', String(busy));
  if (busy) return;
  for (const s of sides) if (!asTable) s.draw();
  const part = `${100 * (now - meta.from) / (meta.to - meta.from)}%`;
  for (const l of meta.lines) l.style.left = part;
  $('clock').textContent = when(now);
  $('time').value = now;
  $('time').setAttribute('aria-valuetext', when(now));
  if (!playing || ts - lastLists > 250) {
    for (const s of sides) s.lists();
    lastLists = ts;
  }
  stale = false;
}

function colours() {
  const css = getComputedStyle(document.documentElement), v = n => css.getPropertyValue(n).trim();
  meta.colours = { bad: v('--bad'), free: v('--free'), text: v('--text'), accent: v('--accent'), team: Array.from({ length: HUES }, (_, i) => v(`--t${i}`)) };
  stale = true;
}

async function main() {
  let answer;
  for (;;) {
    answer = await get('api/run');
    if (!answer.waiting) break;
    $('about').textContent = `Replaying ${answer.body.about.trace}. This takes a few seconds.`;
    await new Promise(r => setTimeout(r, 300));
  }
  meta = answer.body;
  if (!meta.jobs || meta.policies.length < 2) { $('about').textContent = 'This replay has no jobs to show.'; return; }
  meta.first = [];
  meta.gpus = meta.nodes.reduce((sum, n) => { meta.first.push(sum); return sum + n.gpus; }, 0);
  meta.points = meta.policies[0].series.used.length;
  meta.order = meta.teams.map((_, i) => i).sort((a, b) => meta.teams[b].quota - meta.teams[a].quota || a - b);
  meta.slot = [];
  meta.order.forEach((t, k) => { meta.slot[t] = k; });
  const a = meta.about, days = Math.round((meta.lastSubmit - meta.from) / 86400 * 10) / 10;
  $('about').textContent = `Simulator replay of ${a.trace}: ${num(meta.jobs)} jobs that arrived over ${days} days from day ${a.fromDay}, on ${num(meta.gpus)} GPUs in ${num(meta.nodes.length)} nodes${a.load ? `, demand ${Math.round(a.load * 100)}% of capacity` : ''}.`;
  document.title = `${a.trace}: GPU scheduler replay`;
  $('main').hidden = false;
  $('time').min = Math.floor(meta.from / 60) * 60; // so that its steps are whole minutes
  $('time').max = Math.ceil(meta.to);
  for (const i of meta.order) $('team').append(make('option', { value: String(i), textContent: meta.teams[i].name }));
  colours();
  sides = meta.policies.slice(0, 2).map((_, i) => new Side(i));
  $('keya').textContent = sides[0].title;
  $('keyb').textContent = sides[1].title;
  const most = Math.max(...meta.policies.flatMap(p => p.series.waiting), 1);
  $('waitmax').textContent = `(up to ${num(most)})`;
  $('usedmax').textContent = `(of ${num(meta.gpus)})`;
  meta.lines = [
    chart('waiting', 'waiting', most, `Jobs waiting over time: at most ${meta.policies.map((p, i) => `${num(Math.max(...p.series.waiting))} under ${sides[i].title}`).join(', ')}`),
    chart('used', 'used', meta.gpus, 'GPUs in use over time under both policies'),
  ];
  $('play').onclick = () => play(!playing);
  $('speed').onchange = link;
  $('time').oninput = e => seek(Number(e.target.value));
  $('team').onchange = e => setTeam(e.target.value === '' ? -1 : Number(e.target.value));
  $('find').onsubmit = find;
  $('view').onclick = () => { setView(!asTable); link(); };
  $('link').onclick = async () => {
    link();
    try { await navigator.clipboard.writeText(location.href); say('Link copied'); } catch { say('Copy the address of this page'); }
  };
  $('close').onclick = closeJob;
  $('arrival').onclick = () => seek(story.submit);
  addEventListener('keydown', e => { if (e.key === 'Escape' && selected >= 0) closeJob(); });
  addEventListener('resize', () => { for (const s of sides) s.layout(); stale = true; });
  addEventListener('hashchange', restore);
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', colours);
  restore();
  requestAnimationFrame(frame);
}

main().catch(fail);
