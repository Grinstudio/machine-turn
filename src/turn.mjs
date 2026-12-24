#!/usr/bin/env node
// One heavy job at a time on this machine, for every process that asks: a lock with a fair queue, in plain files.
//
// Use it for a resource that cannot be shared: a video card, a licence for one seat, a benchmark that must run alone.
// There is no server. The state is one folder:
//   holder.json    who has the turn (created with the 'wx' flag, so only one process can win it)
//   queue/*.json   one ticket per waiter; the file name sorts by arrival
//   last.json      who had the turn last, for groups (below)
//   history.log    one line per event: who got the turn, when, after how long
//
// - The holder and every waiter touch their file on every beat. A holder whose process is gone, or that stopped
//   beating (it froze), is pushed out by the next in line.
// - Tasks of one group (a CI job, a terminal, an agent session) run one after another: the turn is kept for a short
//   pause after each task of the group, and once the group has had the turn for `seriesMs` the others go first.
//
// Command line:
//   machine-turn run [--label <text>] [--max-wait <minutes>] -- <command> [args...]   (exit 7: waited too long)
//   machine-turn status      who has the turn, who waits, the last events
//   machine-turn clean       break a stale lock now
// Module: acquireTurn(options) -> { token, nested, lost, release() }; turnStatus(options); queueOrder(...).
//
// A command started by `run` gets MACHINE_TURN_HELD=<token>, so a nested `run` or acquireTurn does not wait for itself.
import { spawn, execFileSync } from 'node:child_process';
import {
  openSync, writeSync, closeSync, readFileSync, writeFileSync, appendFileSync, readdirSync, renameSync, unlinkSync,
  mkdirSync, statSync, utimesSync, realpathSync,
} from 'node:fs';
import { join } from 'node:path';
import { homedir } from 'node:os';
import { randomBytes } from 'node:crypto';
import { fileURLToPath } from 'node:url';

const env = process.env;
const num = (v, d) => (Number(v) > 0 ? Number(v) : d);

function config(o = {}) {
  const dir = o.dir || env.MACHINE_TURN_DIR || join(env.LOCALAPPDATA || join(homedir(), '.cache'), 'machine-turn');
  const beatMs = o.beatMs || num(env.MACHINE_TURN_BEAT_MS, 10_000);
  return {
    dir, holder: join(dir, 'holder.json'), queue: join(dir, 'queue'), last: join(dir, 'last.json'), beatMs,
    staleMs: o.staleMs || num(env.MACHINE_TURN_STALE_MS, 90_000),        // no beat for this long: the holder froze
    graceMs: o.graceMs ?? num(env.MACHINE_TURN_GRACE_MS, 30_000),        // the pause for the group's next task
    seriesMs: o.seriesMs ?? num(env.MACHINE_TURN_SERIES_MS, 5 * 60_000), // after this long the other groups go first
    pollMs: o.pollMs || Math.min(1000, beatMs),
    sayMs: o.sayMs || 30_000,                                            // how often a waiter repeats who it waits for
    maxWaitMs: o.maxWaitMs ?? 0,                                         // 0: wait as long as it takes
    log: o.log || ((m) => console.log(m)),
  };
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const alive = (pid) => { if (!pid) return false; try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; } };
const readJson = (f) => { try { return JSON.parse(readFileSync(f, 'utf8')); } catch { return null; } };
const age = (f) => { try { return Date.now() - statSync(f).mtimeMs; } catch { return Infinity; } };
const touch = (f) => { try { const t = new Date(); utimesSync(f, t, t); return true; } catch { return false; } };
const rm = (f) => { try { unlinkSync(f); } catch { /* gone already */ } };
const clock = (ms) => new Date(ms).toTimeString().slice(0, 8);
const span = (ms) => (ms < 90_000 ? `${Math.round(ms / 1000)} s` : `${Math.round(ms / 60_000)} min`);
const who = (r) => `"${r.label}" (pid ${r.pid}, ${r.cwd}) since ${clock(r.since)}, ${span(Date.now() - r.since)} ago`;
const tag = (r) => `"${r.label}" pid ${r.pid} in ${r.cwd}`;
function waitError(msg) { const e = new Error(msg); e.code = 'TURN_WAIT'; return e; }

// One line per event, local time. The file starts over after 1 MB; the previous one is kept as history.old.log.
function note(c, line) {
  try {
    const f = join(c.dir, 'history.log');
    if ((statSync(f, { throwIfNoEntry: false })?.size || 0) > 1 << 20) renameSync(f, join(c.dir, 'history.old.log'));
    appendFileSync(f, `${new Date().toLocaleString('sv-SE')} ${line}\n`);
  } catch { /* the history is a convenience */ }
}

// The lock file: null when the turn is free; stale when its process is gone or it stopped beating.
function holderState(c) {
  const a = age(c.holder);
  if (a === Infinity) return null;
  const rec = readJson(c.holder);
  if (!rec) return { rec: null, stale: a > c.staleMs, why: 'its file cannot be read' }; // just created, or broken
  if (!alive(rec.pid)) return { rec, stale: true, why: `its process ${rec.pid} is gone` };
  if (a > c.staleMs) return { rec, stale: true, why: `no heartbeat for ${span(a)}` };
  return { rec, stale: false };
}

// Moves a stale lock aside. Several waiters may try at once: a rename succeeds for one of them only.
function breakStale(c, st) {
  const aside = join(c.dir, `stale-${Date.now()}-${randomBytes(3).toString('hex')}.json`);
  try { renameSync(c.holder, aside); } catch { return; } // another waiter broke it first
  const rec = readJson(aside);
  if (st.rec && rec && rec.token !== st.rec.token) {     // a fresh lock replaced it meanwhile: put it back
    try { renameSync(aside, c.holder); } catch { /* the turn is taken again anyway */ }
    return;
  }
  c.log(`machine-turn: broke the stale lock of ${rec ? who(rec) : 'an unknown holder'}: ${st.why}`);
  note(c, `broke the stale lock of ${rec ? tag(rec) : 'an unknown holder'}: ${st.why}`);
  rm(aside);
}

// Live tickets, oldest first; tickets of waiters that are gone or frozen are removed on the way.
function liveTickets(c) {
  let names = [];
  try { names = readdirSync(c.queue).filter((n) => n.endsWith('.json')).sort(); } catch { /* no queue yet */ }
  return names.filter((n) => {
    const f = join(c.queue, n), pid = Number(n.split('-')[1]);
    if (alive(pid) && age(f) < c.staleMs) return true;
    rm(f);
    return false;
  });
}

// The order of the queue: a group's tasks together, the groups by their oldest task, and the group that just had the
// turn first while its series is under seriesMs. tickets: [{ name, group }]; a ticket without a group stands alone.
export function queueOrder(tickets, last, now, seriesMs) {
  const key = (t) => t.group || t.name;
  const groups = new Map();
  for (const t of [...tickets].sort((a, b) => (a.name < b.name ? -1 : 1))) {
    if (!groups.has(key(t))) groups.set(key(t), []);
    groups.get(key(t)).push(t);
  }
  const order = [...groups.values()];
  const i = last?.group && now - last.series < seriesMs ? order.findIndex((g) => key(g[0]) === last.group) : -1;
  if (i > 0) order.unshift(...order.splice(i, 1));
  return order.flat().map((t) => t.name);
}

export async function acquireTurn(options = {}) {
  const c = config(options);
  const held = env.MACHINE_TURN_HELD;
  if (held && readJson(c.holder)?.token === held) return { token: held, nested: true, lost: false, release() {} };
  mkdirSync(c.queue, { recursive: true });
  const token = randomBytes(8).toString('hex');
  const group = options.group ?? env.MACHINE_TURN_GROUP ?? '';
  const rec = { v: 1, token, pid: process.pid, label: options.label || `pid ${process.pid}`, cwd: process.cwd(), since: Date.now(), group };
  const name = `${String(Date.now()).padStart(15, '0')}-${process.pid}-${token.slice(0, 6)}.json`, ticket = join(c.queue, name);
  const writeTicket = () => writeFileSync(ticket, JSON.stringify(rec));
  writeTicket();
  const dropTicket = () => rm(ticket);
  process.on('exit', dropTicket);
  const beat = setInterval(() => { if (!touch(ticket)) writeTicket(); }, c.beatMs);
  const t0 = Date.now();
  let saidKey = '', saidAt = 0, lastHolder = 'nobody';
  const say = (key, msg) => {
    if (key === saidKey && Date.now() - saidAt < c.sayMs) return;
    saidKey = key; saidAt = Date.now();
    c.log(`machine-turn: ${msg} (waiting ${span(Date.now() - t0)}${c.maxWaitMs ? ` of at most ${span(c.maxWaitMs)}` : ''})`);
  };
  try {
    for (;;) {
      if (c.maxWaitMs && Date.now() - t0 > c.maxWaitMs) {
        note(c, `gave up waiting: ${tag(rec)} after ${span(Date.now() - t0)}; the turn is held by ${lastHolder}`);
        throw waitError(`waited ${span(Date.now() - t0)} for the turn; it is held by ${lastHolder}`);
      }
      // Read the holder before last.json. A release writes last.json and then removes the holder, so a turn seen free
      // comes with the series of the run that freed it. Read the other way round, a waiter could pair the old
      // last.json with the free turn and jump ahead of that group's next task.
      const st = holderState(c);
      if (st?.rec) lastHolder = who(st.rec);
      const now = Date.now(), prev = readJson(c.last);
      const tickets = liveTickets(c).map((n) => ({ name: n, group: n === name ? group : readJson(join(c.queue, n))?.group || '' }));
      if (!tickets.some((t) => t.name === name)) tickets.push({ name, group });
      const order = queueOrder(tickets, prev, now, c.seriesMs), ahead = order.slice(0, order.indexOf(name));
      if (age(ticket) === Infinity) writeTicket(); // removed while this process was frozen: back in place
      if (st?.stale && !ahead.length) { breakStale(c, st); continue; }
      if (!st && !ahead.length) {
        // The group that just gave the turn back may have its next task on the way: wait for it a little.
        if (prev?.group && prev.group !== group && now - prev.releasedAt < c.graceMs && now - prev.series < c.seriesMs) {
          say(`kept ${prev.releasedAt}`, `the turn is kept up to ${span(c.graceMs)} for the next task of the group of "${prev.label}"`);
          await sleep(c.pollMs);
          continue;
        }
        const continues = prev?.group && prev.group === group && now - prev.releasedAt < c.graceMs + 30_000;
        const series = continues ? prev.series : now;
        try {
          const fd = openSync(c.holder, 'wx');
          writeSync(fd, JSON.stringify({ ...rec, since: now, series }));
          closeSync(fd);
          rec.series = series;
          break;
        } catch (e) { if (e.code !== 'EEXIST') throw e; continue; }
      }
      if (st && !st.stale) say(st.rec?.token || 'unreadable', `busy: ${st.rec ? who(st.rec) : 'a holder that is starting'}${ahead.length ? `; ${ahead.length} more ahead of you` : ''}`);
      else if (ahead.length) say(`ahead ${ahead.length}`, `${ahead.length} ahead of you in the queue`);
      await sleep(c.pollMs);
    }
  } finally {
    clearInterval(beat);
    dropTicket();
    process.off('exit', dropTicket);
  }

  const got = Date.now();
  note(c, `got the turn: ${tag(rec)}, after waiting ${span(got - t0)}${rec.series < got - 1000 ? `; its group's series has run ${span(got - rec.series)}` : ''}`);
  let lost = false, released = false;
  const heartbeat = setInterval(() => {
    if (readJson(c.holder)?.token === token) touch(c.holder);
    else if (!lost) { lost = true; c.log('machine-turn: WARNING this run lost the lock (it froze for longer than the stale limit, or the lock was cleaned): another run may have the turn now'); }
  }, c.beatMs);
  heartbeat.unref();
  const release = () => {
    if (released) return;
    released = true;
    clearInterval(heartbeat);
    process.off('exit', release);
    if (readJson(c.holder)?.token !== token) return; // someone else's lock now: leave it alone
    try { writeFileSync(c.last, JSON.stringify({ group, label: rec.label, series: rec.series, releasedAt: Date.now() })); } catch { /* the series is a convenience */ }
    rm(c.holder);
    note(c, `released: ${tag(rec)}, held ${span(Date.now() - got)}`);
  };
  process.on('exit', release);
  if (Date.now() - t0 > 2000) c.log(`machine-turn: your turn after ${span(Date.now() - t0)}`);
  return { token, nested: false, get lost() { return lost; }, release };
}

// { free, holder: { label, since, stale, why } | null, waiting: [{ label, since }] }. A stale lock is reported here and
// broken by the next run, not by this call.
export function turnStatus(options = {}) {
  const c = config(options), st = holderState(c);
  const holder = st ? { label: st.rec?.label ?? null, since: st.rec?.since ?? null, stale: st.stale, why: st.why ?? null } : null;
  const recs = new Map(liveTickets(c).map((n) => [n, readJson(join(c.queue, n))]).filter(([, r]) => r));
  const order = queueOrder([...recs].map(([name, r]) => ({ name, group: r.group || '' })), readJson(c.last), Date.now(), c.seriesMs);
  return { free: !st || st.stale, holder, waiting: order.map((n) => recs.get(n)).map((r) => ({ label: r.label, since: r.since })) };
}

// The process and everything it started.
function killTree(pid) {
  if (!pid) return;
  try {
    if (process.platform === 'win32') execFileSync('taskkill', ['/T', '/F', '/PID', String(pid)], { stdio: 'ignore', windowsHide: true, timeout: 20_000 });
    else process.kill(-pid, 'SIGKILL'); // `run` starts its command in a process group of its own
  } catch { try { process.kill(pid, 'SIGKILL'); } catch { /* gone already */ } }
}

const USAGE = 'usage: machine-turn status | clean | run [--label <text>] [--max-wait <minutes>] -- <command> [args...]';

async function runJob(argv) {
  const sep = argv.indexOf('--');
  const opts = sep < 0 ? argv : argv.slice(0, sep), job = sep < 0 ? [] : argv.slice(sep + 1);
  const opt = (k) => { const i = opts.indexOf(k); return i < 0 ? undefined : opts[i + 1]; };
  const maxWait = opt('--max-wait');
  if (!job.length || (maxWait !== undefined && !(Number(maxWait) > 0))) { console.error(USAGE); return 2; }
  const label = opt('--label') || job.join(' ').slice(0, 120);
  let turn;
  try {
    turn = await acquireTurn({ label, maxWaitMs: maxWait ? Number(maxWait) * 60_000 : 0 });
  } catch (e) {
    if (e.code !== 'TURN_WAIT') throw e;
    console.error(`machine-turn: giving up: ${e.message}`);
    return 7;
  }
  const child = spawn(job[0], job.slice(1), {
    stdio: 'inherit', windowsHide: true, detached: process.platform !== 'win32',
    env: { ...env, MACHINE_TURN_HELD: turn.token },
  });
  const stop = () => killTree(child.pid);
  process.on('exit', stop);
  for (const sig of ['SIGINT', 'SIGTERM', 'SIGHUP', 'SIGBREAK']) process.on(sig, () => process.exit(130));
  const code = await new Promise((res) => {
    child.on('error', (e) => { console.error(`machine-turn: cannot start ${job[0]}: ${e.message}`); res(127); });
    child.on('exit', (exit, sig) => res(exit ?? (sig ? 128 : 1)));
  });
  process.off('exit', stop);
  turn.release();
  return code;
}

function printStatus(clean) {
  const c = config();
  const before = holderState(c);
  if (clean && before?.stale) breakStale(c, before);
  const st = holderState(c);
  console.log(`folder: ${c.dir}`);
  console.log(st ? `holder: ${st.rec ? who(st.rec) : 'unreadable file'}${st.stale ? `, STALE: ${st.why}` : ''}` : 'holder: none, the turn is free');
  const { waiting } = turnStatus();
  console.log(waiting.length ? `waiting, in this order: ${waiting.map((w) => `"${w.label}" since ${clock(w.since)}`).join('; ')}` : 'waiting: nobody');
  let history = [];
  try { history = readFileSync(join(c.dir, 'history.log'), 'utf8').trim().split('\n').slice(-6); } catch { /* none yet */ }
  if (history.length) console.log(`last events:\n  ${history.join('\n  ')}`);
  return 0;
}

async function main([command, ...argv]) {
  if (command === 'status' || command === 'clean') return printStatus(command === 'clean');
  if (command === 'run') return runJob(argv);
  console.error(USAGE);
  return 2;
}

// Through npm the script is started by a symlink, so compare real paths.
const isMain = () => { try { return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)); } catch { return false; } };
if (isMain()) process.exit(await main(process.argv.slice(2)));
