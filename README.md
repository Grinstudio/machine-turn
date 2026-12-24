# machine-turn

One heavy job at a time on a machine: a lock with a fair queue, in plain files. For things that cannot
be shared, such as a video card, a single-seat licence or a benchmark that must run alone.

Node.js 22 or later, no dependencies, no server. One file: [`src/turn.mjs`](src/turn.mjs).

## In plain words

Think of one meeting room and several teams. Without a booking list people walk in on each other. This
is the booking list for a computer: a heavy job takes a ticket, waits for its turn, runs alone and
leaves. If a job crashes, the next one notices and goes in.

Useful when several people, scripts or AI agents share one machine with one video card, and tests fail
or slow down only because something else was running.

## The problem

Several terminals, scripts and AI coding agents work on one computer and start GPU or browser jobs
whenever they like. Together the jobs slow each other down and tests fail for no real reason. A plain
lock file is not enough: a killed process leaves it behind, and whoever polls fastest wins.

## Use

```
node src/turn.mjs run --label "render tests" --max-wait 30 -- node render-tests.mjs
node src/turn.mjs status
node src/turn.mjs clean
```

`run` waits for its turn, runs the command, passes its exit code on and gives the turn back. Exit code 7
means that it waited longer than `--max-wait` minutes. The command is started without a shell, so on Windows
`.cmd` tools need one: `-- cmd /c npm run render-tests`.

```js
import { acquireTurn } from './src/turn.mjs';

const turn = await acquireTurn({ label: 'render', maxWaitMs: 60_000 });
try { await render(); } finally { turn.release(); }
```

## How it works

| Situation | What happens |
|---|---|
| Two processes want the turn at once | `holder.json` is created with the exclusive `wx` flag: one wins |
| Order | each waiter has a ticket file whose name sorts by arrival |
| The holder was killed | its process is gone; the next in line moves the lock aside and takes the turn |
| The holder froze | it stopped touching its file; after 90 seconds it is pushed out, and it warns if it wakes up |
| Several waiters break a stale lock at once | they rename the file, and a rename succeeds for only one |
| A job inside a job | the child gets the holder's token and does not wait for its parent |
| One script runs ten short jobs in a row | jobs with the same `MACHINE_TURN_GROUP` go together, for at most 5 minutes; then others go first |

All times can be changed through options or `MACHINE_TURN_*` variables; see `config()` in the source.

## Why it is built this way

- **Plain files, no server.** A queue service would have to be installed, started and kept alive, and it
  could crash too. A folder is always there, and you can open it and see who holds the turn.
- **The operating system settles the races.** Creating a file exclusively and renaming a file succeed for
  one process only. The two dangerous moments, taking the turn and breaking a dead lock, rest on these.
- **Two signs of life.** A process id shows at once that the holder died. A heartbeat shows that it froze,
  which a process id cannot show.
- **Fair, but not wasteful.** Strict order would make a script with ten short jobs wait ten times. A group
  keeps the turn between its jobs, with a time limit so that others are not starved.
- **Nothing to change in the job.** Put `run … --` in front of an existing command and its exit code still
  comes through.

The price: it relies on good manners. A program that does not ask is not stopped.

## Tests

```
npm test
```

12 tests. They start real processes, kill one of them without cleanup, freeze a holder and check the
order. Every test uses its own temporary folder.

## Limits

- It is cooperative: a program that does not ask for the turn is not stopped.
- If the `run` process itself is killed by force, the job that it started can outlive it, and the next in
  line starts next to that job.
- One machine and a local disk. Network folders are not supported: process ids mean nothing on another
  computer.
- After a lock has been judged stale there is a very short window in which a frozen holder can wake up
  and work next to the new one. It notices on its next heartbeat (`turn.lost`).

## Where it comes from

Extracted and generalised from the tooling of a larger private product, where several AI agents share
one computer. The code was written with AI coding agents under my direction.

## Licence

[MIT](LICENSE)
