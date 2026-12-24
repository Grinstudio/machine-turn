// Every test uses its own temporary folder, so the real queue of the machine is never touched.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, readdirSync, utimesSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { acquireTurn, queueOrder, turnStatus } from '../src/turn.mjs';

const CLI = fileURLToPath(new URL('../src/turn.mjs', import.meta.url));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const fast = (dir, log = () => {}) => ({ dir, beatMs: 100, staleMs: 3000, pollMs: 50, log });
// A long stale limit for child processes: on a loaded machine a process can miss seconds of beats.
const childEnv = (dir) => ({ ...process.env, MACHINE_TURN_DIR: dir, MACHINE_TURN_BEAT_MS: '100', MACHINE_TURN_STALE_MS: '60000', MACHINE_TURN_HELD: '', MACHINE_TURN_GROUP: '' });
const holder = (dir) => JSON.parse(readFileSync(join(dir, 'holder.json'), 'utf8'));
const queued = (dir) => { try { return readdirSync(join(dir, 'queue')).filter((n) => n.endsWith('.json')).length; } catch { return 0; } };
const events = (out) => readFileSync(out, 'utf8').trim().split('\n');
async function waitFor(what, ok) {
  for (let i = 0; i < 1200 && !ok(); i++) await sleep(50);
  assert.ok(ok(), `waited 60 s for ${what}`);
}
function folder(t) {
  const dir = mkdtempSync(join(tmpdir(), 'machine-turn-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 5 }));
  return dir;
}

// A job that writes "<name> start" and "<name> end". It ends only when `n` other tickets wait in the queue, so the
// order of arrival does not depend on how fast the other processes start.
function jobFile(dir) {
  const f = join(dir, 'job.mjs');
  writeFileSync(f, `import { appendFileSync, readdirSync } from 'node:fs';
const [out, name, queue, n] = process.argv.slice(2);
appendFileSync(out, name + ' start\\n');
const t0 = Date.now();
const tick = () => {
  let k = 0;
  try { k = readdirSync(queue).filter((x) => x.endsWith('.json')).length; } catch {}
  if (k >= Number(n) || Date.now() - t0 > 60000) appendFileSync(out, name + ' end\\n');
  else setTimeout(tick, 50);
};
setTimeout(tick, 100);
`);
  return f;
}
function run(dir, name, out, { env = {}, untilQueued = 0 } = {}) {
  const p = spawn(process.execPath, [CLI, 'run', '--label', `test ${name}`, '--', process.execPath, jobFile(dir), out, name, join(dir, 'queue'), String(untilQueued)],
    { env: { ...childEnv(dir), ...env }, windowsHide: true });
  let text = '';
  p.stdout.on('data', (d) => { text += d; });
  p.stderr.on('data', (d) => { text += d; });
  return new Promise((res) => p.on('exit', (code) => res({ code, text })));
}

test('runs from several processes go one at a time, in arrival order', async (t) => {
  const dir = folder(t), out = join(dir, 'events.txt');
  const a = run(dir, 'A', out, { untilQueued: 2 });
  await waitFor('A to start', () => existsSync(out));
  const b = run(dir, 'B', out);
  await waitFor('B to queue', () => queued(dir) >= 1);
  const c = run(dir, 'C', out);
  const all = await Promise.all([a, b, c]);
  assert.deepEqual(all.map((r) => r.code), [0, 0, 0], all.map((r) => r.text).join(''));
  assert.deepEqual(events(out), ['A start', 'A end', 'B start', 'B end', 'C start', 'C end']);
  assert.match(all[1].text, /busy: "test A"/);
  assert.ok(!existsSync(join(dir, 'holder.json')), 'the lock is released after the last run');
  assert.equal(queued(dir), 0, 'no tickets are left');
});

test('tasks of one group go one after another, ahead of another group that came between them', async (t) => {
  const dir = folder(t), out = join(dir, 'events.txt');
  const X = { MACHINE_TURN_GROUP: 'X', MACHINE_TURN_GRACE_MS: '400' }, Y = { MACHINE_TURN_GROUP: 'Y', MACHINE_TURN_GRACE_MS: '400' };
  const x1 = run(dir, 'X1', out, { env: X, untilQueued: 2 });
  await waitFor('X1 to start', () => existsSync(out));
  const y1 = run(dir, 'Y1', out, { env: Y });
  await waitFor('Y1 to queue', () => queued(dir) >= 1);
  const x2 = run(dir, 'X2', out, { env: X });
  const all = await Promise.all([x1, y1, x2]);
  assert.deepEqual(all.map((r) => r.code), [0, 0, 0], all.map((r) => r.text).join(''));
  assert.deepEqual(events(out), ['X1 start', 'X1 end', 'X2 start', 'X2 end', 'Y1 start', 'Y1 end']);
});

test('the turn waits a little for the next task of the group that just had it, and only while its series is short', async (t) => {
  const dir = folder(t), o = (group, extra = {}) => ({ ...fast(dir), group, graceMs: 700, seriesMs: 60_000, ...extra });
  (await acquireTurn(o('X'))).release();
  const t0 = Date.now();
  let yGot = 0;
  const y = acquireTurn(o('Y')).then((l) => { yGot = Date.now(); return l; });
  await sleep(150);
  const x2 = await acquireTurn(o('X'));
  assert.equal(yGot, 0, 'Y still waits while X continues');
  x2.release();
  (await y).release();
  assert.ok(yGot - t0 >= 700, `Y waited for the pause after X (${yGot - t0} ms)`);
  // A series over its limit gets no pause.
  writeFileSync(join(dir, 'last.json'), JSON.stringify({ group: 'X', label: 'x', series: Date.now() - 120_000, releasedAt: Date.now() }));
  const t1 = Date.now();
  (await acquireTurn(o('Y', { graceMs: 5000 }))).release();
  assert.ok(Date.now() - t1 < 2500, 'no pause once the series ran past its limit');
});

test('queue order: groups by their first task, the continuing group first within its limit', () => {
  const ticket = (name, group) => ({ name, group });
  const tickets = [ticket('1', 'A'), ticket('2', 'B'), ticket('3', 'A'), ticket('4', ''), ticket('5', 'B'), ticket('6', '')];
  assert.deepEqual(queueOrder(tickets, null, 0, 300_000), ['1', '3', '2', '5', '4', '6']);
  assert.deepEqual(queueOrder(tickets, { group: 'B', series: 0 }, 60_000, 300_000), ['2', '5', '1', '3', '4', '6']);
  assert.deepEqual(queueOrder(tickets, { group: 'B', series: 0 }, 400_000, 300_000), ['1', '3', '2', '5', '4', '6']);
});

test('a holder that was killed without any cleanup does not block the queue', async (t) => {
  const dir = folder(t), pidFile = join(dir, 'job.pid');
  const p = spawn(process.execPath, [CLI, 'run', '--label', 'test victim', '--', process.execPath, '-e',
    'require("fs").writeFileSync(process.argv[1], String(process.pid)); setTimeout(() => {}, 120000)', pidFile],
  { env: childEnv(dir), windowsHide: true, stdio: 'ignore' });
  const gone = new Promise((r) => p.on('exit', r));
  const jobPid = () => { try { return Number(readFileSync(pidFile, 'utf8')); } catch { return 0; } };
  try {
    await waitFor('the job to start', () => jobPid() > 0);
    assert.equal(holder(dir).label, 'test victim');
  } finally {
    p.kill('SIGKILL');
    await gone;
    if (jobPid()) try { process.kill(jobPid(), 'SIGKILL'); } catch { /* ended by itself */ } // the victim's own child outlives it
  }
  assert.ok(existsSync(join(dir, 'holder.json')), 'the killed holder left its lock behind');
  const said = [];
  const turn = await acquireTurn({ ...fast(dir, (m) => said.push(m)), maxWaitMs: 15_000 });
  assert.match(said.join('\n'), /broke the stale lock of "test victim".*is gone/);
  assert.equal(holder(dir).token, turn.token);
  turn.release();
  assert.ok(!existsSync(join(dir, 'holder.json')));
});

test('a holder that stopped beating is pushed out, even though its process is alive', async (t) => {
  const dir = folder(t), file = join(dir, 'holder.json'), old = new Date(Date.now() - 3_600_000);
  writeFileSync(file, JSON.stringify({ v: 1, token: 'frozen', pid: process.pid, label: 'test frozen', cwd: dir, since: +old }));
  utimesSync(file, old, old);
  const said = [];
  const turn = await acquireTurn(fast(dir, (m) => said.push(m)));
  assert.match(said.join('\n'), /broke the stale lock of "test frozen".*no heartbeat/);
  turn.release();
});

test('a live holder keeps the turn; a waiter gives up after its limit and names the holder', async (t) => {
  const dir = folder(t);
  const first = await acquireTurn({ ...fast(dir), staleMs: 1500, label: 'test keeper' });
  await sleep(2000); // longer than the stale limit: the heartbeat keeps it
  await assert.rejects(acquireTurn({ ...fast(dir), staleMs: 1500, maxWaitMs: 400 }), (e) => e.code === 'TURN_WAIT' && /"test keeper"/.test(e.message));
  assert.equal(queued(dir), 0, 'the waiter that gave up left no ticket');
  first.release();
  (await acquireTurn(fast(dir))).release();
});

test('a holder notices that it lost the lock and does not remove the new holder\'s lock', async (t) => {
  const dir = folder(t), said = [];
  const turn = await acquireTurn(fast(dir, (m) => said.push(m)));
  writeFileSync(join(dir, 'holder.json'), JSON.stringify({ v: 1, token: 'someone-else', pid: process.pid, label: 'other', cwd: dir, since: Date.now() }));
  await waitFor('the holder to notice', () => turn.lost);
  assert.match(said.join('\n'), /lost the lock/);
  turn.release();
  assert.equal(holder(dir).token, 'someone-else');
});

test('a run inside a held run does not queue behind itself', async (t) => {
  const dir = folder(t);
  const outer = await acquireTurn(fast(dir));
  process.env.MACHINE_TURN_HELD = outer.token;
  try {
    const inner = await acquireTurn({ ...fast(dir), maxWaitMs: 300 });
    assert.equal(inner.nested, true);
    inner.release();
    assert.equal(holder(dir).token, outer.token, 'the inner release leaves the outer lock alone');
  } finally { delete process.env.MACHINE_TURN_HELD; }
  outer.release();
});

test('tickets of waiters that died are skipped and removed', async (t) => {
  const dir = folder(t), deadPid = spawnSync(process.execPath, ['-e', '']).pid;
  mkdirSync(join(dir, 'queue'));
  const ghost = join(dir, 'queue', `000000000000001-${deadPid}-abcdef.json`);
  writeFileSync(ghost, '{}');
  const turn = await acquireTurn({ ...fast(dir), maxWaitMs: 1000 });
  assert.ok(!existsSync(ghost));
  turn.release();
});

test('the status names the holder, and the history keeps who had the turn and for how long', async (t) => {
  const dir = folder(t);
  assert.deepEqual(turnStatus(fast(dir)), { free: true, holder: null, waiting: [] });
  const turn = await acquireTurn({ ...fast(dir), label: 'render' });
  const st = turnStatus(fast(dir));
  assert.deepEqual([st.free, st.holder.label, st.holder.stale], [false, 'render', false]);
  turn.release();
  assert.equal(turnStatus(fast(dir)).free, true);
  const log = readFileSync(join(dir, 'history.log'), 'utf8');
  assert.match(log, /got the turn: "render" pid \d+ in .+, after waiting \d+ s$/m);
  assert.match(log, /released: "render" pid \d+ in .+, held \d+ s$/m);
});

test('the command line passes the exit code on and refuses a wrong call', (t) => {
  const dir = folder(t), cli = (...args) => spawnSync(process.execPath, [CLI, ...args], { env: childEnv(dir), encoding: 'utf8' });
  assert.equal(cli('run', '--', process.execPath, '-e', 'process.exit(3)').status, 3);
  assert.equal(cli('run', '--', 'no-such-program-here').status, 127);
  assert.equal(cli('run').status, 2);
  assert.equal(cli('run', '--max-wait', 'soon', '--', process.execPath, '-e', '').status, 2);
  assert.equal(cli('nonsense').status, 2);
  assert.match(cli('status').stdout, /holder: none, the turn is free/);
});
