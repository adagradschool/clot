# How fast clot is

Restate's own benchmark, run against clot, Restate and Temporal, on one machine and as clusters, and a few measurements of clot alone. Each part says what
it doesn't show. Read that before quoting a number. All of it was run by those who wrote clot, on small machines, with the versions from December 2026.

**The comparisons with Restate and Temporal are older than 0.1.0.** They're from 26 to 28 December, and the SDKs were rewritten on the 29th. For 10 steps at 7,000
workflows a second, the TypeScript workers now need about 15% more CPU than then, and the engine about as much as before. We haven't run the comparisons again.


[restatedev/durable-execution-benchmark](https://github.com/restatedev/durable-execution-benchmark)
(Apache 2.0, and [Restate's post about it](https://restate.dev/blog/durable-execution-benchmark)), with its load generator unchanged, against clot, one Restate 1.8.2 server and [Temporal](#temporal-too-27-december-2026).
There's also one with [clusters of all three](#clusters-of-clot-restate-and-temporal-28-december-2026).

## The same TypeScript for both, 26 December 2026

The fairest comparison this machine allows. The highest rate held for 30 s, in workflows a second:

| Workload | Clot | Restate | |
|---|---|---|---|
| W1a: 3 steps in a row | 8,438 | 1,250 | 6.8× |
| W1b: 10 steps in a row | 7,594 | 675 | 11× |
| W3a: 8 steps side by side | 7,500 | 788 | 9.5× |
| W3b: 8 branches of 3 steps | 8,438 | 300 | 28× |
| W4: 8 child workflows of 3 steps | 4,641 | 150 | 31× |
| A1: keyed counters, 100,000 keys | 8,438 | 2,362 | 3.6× |

What was the same: the TypeScript steps (`bench/app.ts` runs the same function in both), Node.js v22, 2 Node processes that
talk to the server over a connection, a flush before anything is acknowledged, and 3 cores for the whole system. The load generator had
the fourth. The systems took turns, and nothing else ran.

Restate had its best settings of those tried: 3 partitions, 2 Node processes, and no request log (`RESTATE_LOGGING=WARN`).
They were picked with W1b. 1 and 6 partitions, and the default, were slower there. 1 or 3 processes made no difference.

### Read this before quoting it

- **One small machine, one server each.** Restate is made for clusters, where it would have to do less per machine. This says nothing about
  how the two compare as clusters.
- **Not the same guarantees for a workflow's code.** Clot's workers do one workflow at a time and are sent its whole history when it
  moves to another. Restate calls the app over HTTP/2, which lets it run anywhere, also on serverless platforms.
- **The load generator was usually clot's limit**: it couldn't keep up in any of the runs where clot failed. Restate's ended because all 3 cores were busy.
- **30 s is short**, so W1b also ran for ten minutes, at 80% of what each had held. See below.
- **W4's children run in the same processes as their parents.** The benchmark wants a separate pool.
- Clot's W4 was measured twice, because something else ran briefly during the first, which gave 3,375. Restate's was measured once.
- Flushes on this machine take about 0.13 ms. A slower disk would hurt clot's latency more.

### Ten minutes, and the same rate for both

W1b, 10 steps in a row, all on the same day, with results and waiting workflows on disk:

| | Rate | Half within | 99% within | Slowest | Cores |
|---|---|---|---|---|---|
| Clot, 10 minutes | 6,000 a second | 3.2 ms | 10.5 ms | 411 ms | 1.2 |
| Restate, 10 minutes | 540 a second | 34 ms | 167 ms | 611 ms | 2.3 |
| Clot, 1 minute | 500 a second | 2.1 ms | 3.5 ms | 9 ms | 0.3 |
| Restate, 1 minute | 500 a second | 25 ms | 60 ms | 151 ms | 2.2 |

For these, the load generator's own memory management runs less often (`GOGC=1000`), for both systems, because its pauses were counted as
theirs. Something held clot up for 0.4 s once in those ten minutes. We don't know what.

Earlier runs, without that setting:

| | Rate | Half within | 99% within | Slowest | Cores |
|---|---|---|---|---|---|
| Clot, 10 minutes, everything in memory | 6,000 a second | 8.1 ms | 23 ms | 86 ms | 1.3 |
| Clot, 10 minutes, keeping results for a minute | 6,000 a second | 4.3 ms | 23 ms | 86 ms | 1.0 |
| Clot, 10 minutes, results on disk for 24 hours | 6,000 a second | 10.8 ms | 46 ms | 186 ms | 1.5 |
| Restate, 10 minutes | 540 a second | 36 ms | 117 ms | 307 ms | 2.4 |
| Clot, 1 minute | 500 a second | 3.4 ms | 6.6 ms | 23 ms | 0.5 |
| Restate, 1 minute | 500 a second | 32 ms | 95 ms | 170 ms | 2.3 |

Neither fell behind. In the first of the earlier ones, clot couldn't forget a workflow yet: after 3.6 million of them it used 1.6 GB of memory and
6 GB of disk, and both were still growing. Restate's memory levelled off at about 2.5 GB.

The second is newer. With `KEEP_SECONDS=60`, clot's memory levelled off at 133 MB and its log stayed under 135 MB, while the log was
rewritten again and again. That's 360,000 results at a time, and each took about 300 bytes of memory.

In the third, results are on disk, and none was forgotten. After 3.6 million of them, clot used 51 MB of memory, its log was never over 7 MB when sampled every 10 s,
and the results took 635 MB. That's about 5 bytes of memory and 176 bytes of disk for each, so 24 hours at this rate would need about 2.7 GB of
memory and 90 GB of disk. It ran on another day, when the machine was slower. In runs of 40 s right after each other, the version before had
a p99 of 73 and 67 ms, and this one 79 and 61 ms.

Starting a workflow again that ended long ago has to read its file. With 2,000,000 results in 63 files:

| | One client | p50 | p99 |
|---|---|---|---|
| Asked about one that never was | 17,800 a second | 52 µs | 90 µs |
| Started again | 15,500 a second | 60 µs | 110 µs |
| Started again, and the file isn't in the page cache | 5,600 a second | 158 µs | 649 µs |

The engine does nothing else while it reads, so many repeats at once on a slow disk hold up the others.

```sh
bench/setup.sh
export SYSTEM_CORES=0-2 LOADGEN_CORES=3 HOLD=30 NODE_PROCESSES=2
bench/run.py max clot-far w1b 3000
bench/run.py max restate w1b 400
```

## Temporal too, 27 December 2026

Temporal's official server 1.32.2 with its TypeScript SDK 1.25, on the same 3 cores and with the same steps, workers and load generator that
Restate's benchmark has for it. The highest rate held for 30 s, in workflows a second:

| Workload | Clot | Restate | Temporal |
|---|---|---|---|
| W1a: 3 steps in a row | 8,438 | 1,250 | 45 |
| W1b: 10 steps in a row | 9,375 | 750 | 19 |
| W3a: 8 steps side by side | 7,500 | 788 | 35 |
| W3b: 8 branches of 3 steps | 8,438 | 300 | 15 |
| W4: 8 child workflows of 3 steps | 4,641 | 150 | 4 |
| A1: keyed counters | 8,438 | 2,362 | 156 |

W1b was measured on that day for all three. For the others, clot's and Restate's numbers are those of the day before, from above.

| W1b | Rate | Half within | 99% within | Cores |
|---|---|---|---|---|
| Clot, 10 s | 10 a second | 4.4 ms | 7.6 ms | 0.1 |
| Restate, 10 s | 10 a second | 23 ms | 30 ms | 0.3 |
| Temporal, 10 minutes | 10 a second | 204 ms | 605 ms | 1.7 |

- **It's PostgreSQL, and not what Restate measured.** Their Temporal runs on Cassandra and OpenSearch, on three machines with 16 cores each. That's too much for this
  one. There it held 207 a second for W1b, on 48 cores. Here it needs somewhat less CPU for each workflow than that, so this isn't a broken setup.
- **Temporal is made to grow by adding machines.** This only shows what one small one can do.
- **Why it's so much:** each step changes the workflow's row and adds to its history about three times, each in a transaction of its own. Clot writes
  what all workflows did in a round at once.
- **It got the benchmark's settings** (no rate limits, 512 shards) and a PostgreSQL that's set up for the memory here. Of 4, 64 and 512 shards, 1 and 2 Node processes, and 15, 40 and 100
  connections, those that held the most in quick runs with W1b were used, but those runs vary by more than most of the differences.
- **It got some help:** 20 to 40 s to warm up, because it's about three times slower right after it starts, another worker process for W4's children, 10,000 keys instead of
  100,000 for A1, and more time for an answer, because the benchmark allows 10 times what it takes when idle. W1b, W4 and A1 were measured twice, and the better one counts.
  W1b held 13 the first time. W4 had to be repeated because the first run was set up wrong.
- **Waiting for the disk isn't what's slow.** With `PG_COMMIT=off`, which can lose the last moments in a power cut, it held 16.
- Its ten minutes were at about half of what it held, and those of the other two at 80%.

In the first of these runs, clot's server stopped at 11,250 a second, because clients had taken all 20,000 files that it could open. It turns them away now.

```sh
TEMPORAL=1 bench/setup.sh
WARM_RATE=1 IDLE_RATE=1 NODE_PROCESSES=1 bench/run.py max temporal w4 3
```

### A million that wait

`bench/waiting.py bin/clot 1000000` starts orders that charge a card and then wait for a signal for up to 30 days.

| | 100,000, all in memory | 100,000 | 1,000,000 |
|---|---|---|---|
| Memory while they wait | 93 MB | 18 MB | 29 MB |
| Disk | 20 MB | 28 MB | 273 MB |
| Until a new process answers | 0.11 s | 0.05 s | 0.05 s |
| One gets its signal, runs and has ended: half within | 0.42 ms | 0.41 ms | 0.69 ms |
| 99% within | 0.90 ms | 0.97 ms | 7.6 ms |

The first is clot with nothing idle for long enough to go to disk. These ran while tests used the other cores, one signal at a time, and the
files were in the page cache. A disk that has to be read takes longer, and the engine does nothing else meanwhile.

### A long queue

`backlog.py` starts workflows while there's no worker, and then lets two Python processes catch up. One engine, on a machine with 4 cores (28 December 2026):

| In line | Memory with the queue in memory | Memory with the queue on disk | On disk | Done after |
|---|---|---|---|---|
| 300,000 | 233 MB | 30 MB | 43 MB | 6 s (5 s in memory) |
| 1,000,000 | not measured | 35 MB | 143 MB | 9 s |

While it catches up, it takes at most 56 MB. After a `kill -9` with a million in line, it answers again within 0.05 s. These workflows do nothing but return, and their input is 40 bytes long. With longer ones, there's more on disk, but not in memory.

## Workflows in Blood

What clot can do when the workflows are compiled. **This isn't a comparison of like with like:** clot runs Blood, inside the engine or in 3
worker processes ("isolated"), and Restate calls Node.js. Restate also ran with default settings and its request log on in this one, which held it back.

| Workload | Clot | Clot, isolated | Restate, untuned |
|---|---|---|---|
| W1a | 18,000 | 20,250 | 1,392 |
| W1b | 18,000 | 15,000 | 562 |
| W3a | 20,250 | 20,250 | 1,012 |
| W3b | 15,000 | 11,250 | 250 |
| W4 | 12,000 | 5,000 | 200 |
| A1 | 17,000 | 12,000 | 1,012 |

All 4 cores were shared with the load generator, which was often clot's limit. For A1, every counter was compared with what was
acknowledged: clot at 17,000 a second, isolated at 12,000, Restate at 500.

Not run: W2, soak and overload tests, and the real failover tests, which need several machines.

## How to compare two versions

- **Give every process its own core**, for example with `taskset`. When everything shares 4 cores, Linux moves the processes around, and then the
  same Python worker needs anything from 335 to 550 µs for a workflow. With fixed cores it's 280 to 288.
- **Count instructions as well.** `bench/instructions.sh ./clot-bench` says how many the engine needs for a workflow with 10 compiled steps. That's nearly
  the same on every run, and GitHub's checks fail if it gets much more. It went from 665,000 to 104,000 on 30 December: every call moved all of the engine's
  state out of its lock and back, so everything that was added there made every step slower.

## Several engines on one machine

One engine is one thread. With [`--engines`](../docs/run.md#using-more-cores), there are several, each with its own log and its own part of the
workflows. They leave each other messages in those logs. On a computer with 4 cores, `clot-bench cores FILE ENGINES WORKFLOWS WAVE KIND` runs
10 compiled steps for each workflow, with nothing else on the machine: no workers, no HTTP. Workflows a second with 2,000 at a time in each
engine, the middle one of three runs:

| Engines | Without keys | With a key | Each starts one more with a key, and waits for it |
|---|---|---|---|
| 1 | 86,900 | 82,800 | 59,800 |
| 2 | 158,300 | 150,300 | 78,500 |
| 3 | 228,700 | 210,800 | 105,200 |
| 4 | 285,000 | 266,900 | 129,700 |

The table is from 30 December. The comparisons below are older, from when one engine did about 60,000 a second:

- **A key costs next to nothing**, because it's part of the workflow's name, and so says by itself which engine has it.
- **Before, the id decided for itself where it belongs.** With 4 engines, three of four workflows with a key then ran at another engine than the one with
  their id, and those two had to message each other. The version from then did 61,200, 92,000, 124,000 and 151,600 a second with keys, taking turns with this one.
- **It costs a little with one engine:** about 4% with keys and 7% in the last column. Clot also looks for names from before this, and the new ones are longer.
- **Children elsewhere still take a message each way.** The last column counts pairs, so it's twice as many workflows.
- **More engines than cores cost next to nothing.** With 8,000 at a time in all, 4, 8 and 16 engines did 208,000, 197,000 and 211,000 a second
  without keys. That was one run each, before this change.

With TypeScript, 2 Node.js processes and the load generator on the same 4 cores. Two runs where there's a range, otherwise one:

| | Engines | Half done within | 99% within | Cores for Clot |
|---|---|---|---|---|
| 10 steps, 8,000 a second | 1 | 2.9–3.0 ms | 7.5–7.9 ms | 0.6 |
| | 2 | 4.1–4.7 ms | 8.8–13.2 ms | 0.9–1.0 |
| 10 steps, 13,000 a second | 1 | 5.8–6.5 ms | 22.8–25.5 ms | 0.6 |
| | 2 | 7.7–10.5 ms | 26.0–31.2 ms | 1.0 |
| | 3 | 16.2 ms | 46.9 ms | 1.07 |
| Keyed counters, 14,000 a second | 1 | 0.7 ms | 3.4 ms | 0.56 |
| | 2 | 1.0 ms | 3.8 ms | 0.95 |

These are from before the key was part of the name. Afterwards, the first and the last pair were run again, twice each and taking turns with the version
from before: 8,000 a second took 2.6–2.8 ms with one engine and 3.9 ms with two, and the counters 0.5–0.6 ms and 0.6–0.7 ms. That's no slower.

**So on 4 cores, several engines don't help with TypeScript.** Node.js and the load generator need the cores, and one engine isn't busy yet. Each
engine flushes for itself, so two of them do more work for the same workflows. [With 16 cores](#several-engines-on-real-servers-28-december-2026), 8 engines did
3.5 times as much as one.

Before this, one log for all engines was tried. It stopped at about twice as much as one engine: 53,600, 97,500, 103,000 and 111,000 a second for 1 to 4.
Its thread was busy for only about a third of the time; the engines waited for one flush after another.

What came out of that is that an engine in a cluster doesn't stand still any more while the others save what it did. It goes on, and holds
back only what it has to say. In two runs each, one after the other, a cluster of three did 21,100–21,800 workflows of three steps a second, up from
16,700–17,200.

## When the leader dies

`bench/failover.py bin/clot` runs three steps of the same TypeScript in each workflow, on 2 Node.js processes, first with one machine and then with
a cluster of three. All of it shares this computer's 4 cores, so **there's no network between the machines, and this isn't Restate's failover test.**

| | One machine | Three |
|---|---|---|
| One workflow at a time | 0.7–0.8 ms | 1.4 ms |
| 200 at a time | 23,000–30,000 a second | 21,000–22,000 a second |

Then half of that load goes on for 35 s, while the leader gets a `kill -9` six times. In three such runs, all 1,150,000 workflows were done
and no request failed, because clients try again. Something new was done between 0.5 and 1.7 s after a kill. The new leader reads the whole log first, so this
takes longer the more there is to remember:

| After 2,000,000 workflows, one step each | Log | Something new done after |
|---|---|---|
| Before clot could forget | 1,344 MB | 2.7 s |
| Results kept for 24 hours, in memory | 508 MB | 1.2–1.4 s |
| Results kept for 24 hours, on disk | 1 MB | 0.3–1.2 s |
| Results kept for 10 seconds | 82 MB | 0.4–1.3 s |

That's four kills each, with little else going on. The next table has everything measured again, with `ENGINES=3` for
[an engine led by each machine](../docs/run.md#several-engines-in-a-cluster), three runs each on 28 December 2026:

| | One engine | Three |
|---|---|---|
| One machine, 200 at a time | 32,500–34,700 a second | 22,200–34,200 a second |
| Three machines, 200 at a time | 25,100–26,100 a second | 14,700–17,200 a second |
| Something new done after a kill, 18 kills each | 0.2–1.0 s | 0.2–0.9 s |

**So here, three leaders are slower than one.** All three machines, Node.js and the load generator share 4 cores, so there's no spare
core for the other leaders to use, and each of them flushes and sends for itself. With a computer for each machine [it's the other way around](#several-engines-on-real-servers-28-december-2026).

When a machine loses power or its network, nobody hears that
its connections are gone. That's in the next part.

## With a network in between

`conformance/network_check.py` gives each of three machines its own network stack, and passes on every packet between them itself, late or not at all. It's
still one computer, so this shows what distance and loss do, not what a real network can carry.

| Delay of each packet | A new client connects, and its request is saved (typical) |
|---|---|
| 0.2–0.3 ms, like in one building | 3 ms |
| 1–2 ms, like across a city | 12 ms |
| 15–18 ms, like across a country | 103 ms |
| 1–2 ms, and 1 to 5% of packets lost | 12–13 ms |

That's three round trips: one to connect, one for the request, and one from the leader to the others. For a step inside a workflow it's only the last one.

- **The leader's network goes away:** another one works after 0.2 to 0.4 s, with 1–2 ms of delay.
- **It comes back:** after 4 s or 25 s, the machine that was cut off has everything again within about a second.
- **Loss alone never changed the leader.**

## On real servers, 27 December 2026

Four servers at Hetzner (CCX23: 4 dedicated vCPUs, 16 GB, Ubuntu 24.04), three for the cluster and one that creates the work and breaks things.
First all in Falkenstein, then with one machine each in Falkenstein, Nuremberg and Helsinki. `conformance/servers/` has the scripts, and
[real-servers/](real-servers) all that they printed.

**Nothing was lost.** Over all runs, 1.2 million starts were acknowledged while things were being broken, and every one was still there. No step that mustn't be
repeated ran twice in 820,000 workflows, with more than 100 changes of the leader. The checks were tried first with a lost start and a doubled step, and noticed both.

| What was broken | New work accepted after, in one place | In three cities |
|---|---|---|
| The leader's process killed | 0.2–0.5 s | 0.35–0.5 s |
| The leader loses power | 0.2–0.5 s | 0.45–0.55 s |
| The leader cut off, completely or in one direction | 0.5–0.95 s | 0.45–0.66 s |
| The leader freezes | 0.9–1.5 s | 0.6 s |
| Only one machine is left, so everything waits until a second one is back | 0.9–2.2 s after that | 0.7 s |
| All three lose power at once | 12–19 s, most of it for starting the machines again | 11–18 s |
| Ten minutes of all that at random | | never more than 0.8 s without |

"Loses power" is a reset of the virtual machine without warning, and without writing anything first. The disk behind it kept its power.

| Three steps for each workflow | One machine | Three in one place | Three cities |
|---|---|---|---|
| Round trip between the machines | | 0.1–0.5 ms | 2.6 and 25 ms |
| One workflow at a time | 1.0 ms | 2.1–2.2 ms | 13 ms, or 23 ms (see below) |
| 200 at a time | 18,600–20,400 a second | 16,000–16,700 a second | 5,900–6,800 a second |

The load came from one Python process that was close to its limit on one machine and in one place, so clot may do more there. Which machine leads made a difference
in the cities: 13 ms was with Falkenstein, where the load came from, and 23 ms with Nuremberg.

Then half of that load for two minutes, with six kills and one loss of power. All 2,700,000 workflows of the four runs were done. New work was *done* (not only accepted)
after 0.4–1.0 s in one place and 0.9–2.2 s in the cities when the leader was killed. When it lost power, that took 9 and 13 s with the old SDKs, and 3.5 s with the new ones (see below).

### What it found

- **Clients and workers stayed with a machine that had lost its power** for up to 15 and 20 s, though another one had taken over after half a second. It can't close its connections. Now they ask whether it's still there, and leave after about 3 and 5 s. On the servers it was a second faster: clients were
  back after 2.1 s. Then the time to answer went from one second to two, for leaders that are far away. That was only tried on one computer.
- **A new machine far away got its files slowly**, because it waited for each piece before it asked for the next. In Helsinki it took 39 s, and 8 s after the change, though maybe not for the same amount of data.
- **Mistakes in the test itself:** in run 1 it ran out of ports, so the "longest gap" there is too long. Until run 4, "caught up" was too strict for a distance, so those times are too long, one loss of power came too late to count ("never"), and the run stopped early. Run 5 repeated what was missing.

### What it doesn't show

It was one afternoon, on one kind of server, with small workflows. No disk was damaged there, and the network didn't lose packets by itself: that's only been simulated.
It isn't Restate's failover test either, which is much larger.

## Several engines on real servers, 28 December 2026

At Hetzner again, with three steps of TypeScript for each workflow. The load, and Node.js where it says so, ran on another server with 16 shared cores (CPX62).
All that was printed is in [real-servers/](real-servers), runs 6 to 8.

**A cluster of three** (CCX23, 4 dedicated cores each, all in one place, Node.js on the load's server). Each was measured twice, taking turns:

| Clients at a time | [One leader](../docs/run.md#running-a-cluster) | [A leader on each machine](../docs/run.md#several-engines-in-a-cluster) |
|---|---|---|
| 450 | 27,900–28,900 a second, half within 15–16 ms | 39,600–40,100 a second, half within 11 ms |
| 950 | 29,600–31,500 a second, 28–30 ms | 56,500–56,900 a second, 16 ms |
| 1,900 | more than one engine takes | 68,600–69,000 a second, 27 ms |
| 2,850 | | 62,400–64,000 a second, 43–44 ms |

- **That's 2.2 times as much at best.** The one leader's engine was busy for 0.83 of a core, and with three leaders it was 0.8 on each machine, so both were near their limit.
- **With few clients it matters less:** 200 at a time did 17,300–19,100 a second with one leader and 20,900–21,300 with three. One workflow alone takes the same time, 3 to 4 ms.
- **Six engines on these machines were no better than one**, with up to 800 clients.
- In this test each client only talks to one engine. An engine takes 1000 connections, so that one with a connection to each couldn't be tried with as many.

**One machine** (CCX43, 16 dedicated cores, with Node.js on it):

| Engines | At best | Half within | The busiest engine |
|---|---|---|---|
| 1 | 33,900–34,100 a second | 27 ms | 0.75–0.83 of a core |
| 2 | 55,300 | 16 ms | 0.76 |
| 4 | 87,500–91,400 | 20–39 ms | 0.76–0.86 |
| 8 | 120,500 | 28 ms | 0.65 |

With 8, the load was at its own limit (0.92 of a core for each of its processes), so there may be more. 1 and 4 engines were tried three times, 2 and 8 once.
4 or 8 processes of Node.js made no clear difference.

**The same things were broken as the day before, with three engines on each machine.** Nothing acknowledged was lost, and nothing that mustn't be repeated ran twice:

| What was broken | All engines accept new work again after |
|---|---|
| A machine's process killed | 0.23–0.27 s |
| A machine loses power | 0.46–0.97 s |
| A machine cut off, completely or in one direction | 0.32–0.48 s |
| A machine freezes | 0.5 s |
| Only one machine is left, so everything waits until a second one is back | 0.35 s after that |
| All three lose power at once | 12–19 s, most of it for starting the machines again |
| Ten minutes of all that at random, 25 times | never more than 1.0 s without |

At 17,900 workflows a second for two minutes, with six kills and one loss of power, all 2,146,080 were done. New work was *done* by the engines of the
broken machine after 0.21–0.29 s, and after 3.3 s when it had lost its power.

Those times are for clients that connect anew for each request. One that keeps its connection noticed nothing of a killed process (less than 0.05 s), but waited 2.1–2.9 s
when the machine at the other end lost its power, froze or was cut off completely, because nothing tells it that the machine is gone. In the two minutes at
17,900 a second, the slowest workflow took 5.7 s.

## Clusters of clot, Restate and Temporal, 28 December 2026

The same three servers for each, one after the other: Hetzner CCX23 with 4 dedicated cores and 16 GB, all in one place. The workers (10 Node.js processes on 10 cores) and
Restate's load generator (6 cores) were on a fourth, with 16 shared cores (CPX62). `cluster/` has all of it. Everything it printed is in [real-servers/](real-servers): run 9 is
all three, with clot as it was then, and run 10 is clot with the changes for [overload](../docs/run.md#more-than-the-workers-can-do) that came out of it.

The highest rate held for one minute, in workflows a second:

| Workload | Clot, run 9 | Restate | Temporal | Clot, run 10 |
|---|---|---|---|---|
| W1a: 3 steps in a row | 27,844 | 4,734 | 124 | 42,609 |
| W1b: 10 steps in a row | 25,312 | 2,025 | 47 | 30,375 |
| W2a: 3 steps, each in a pool of its own | 16,875 | 1,575 | 84 | 16,875 |
| W2b: 10 steps, each in a pool of its own | 5,000 | 453 | 41 | 5,000 |
| W3a: 8 steps side by side | 26,438 | 3,375 | 93 | 32,273 |
| W3b: 8 branches of 3 steps | 25,629 | 1,519 | 40 | 28,477 |
| W4: 8 child workflows of 3 steps | 5,625 | 417 | 5 | 5,625 |
| A1: keyed counters | 22,781 | 5,438 | 463 | 37,969 |

"Held" means that at least 99% were done, none failed, and 99% took less than a second, or less than ten times what half take with nothing else to do, if that's more (3.3 s for Temporal's W1b).
All counters were right for all of them.

Ten a second, which is hardly any load, half within:

| | W1a | W1b | W3b | A1 |
|---|---|---|---|---|
| Clot, run 9 | 9 ms | 24 ms | 11 ms | 5 ms |
| Restate | 16 ms | 36 ms | 21 ms | 10 ms |
| Temporal | 155 ms | 327 ms | 288 ms | 32 ms |

**Ten minutes of W1b**, at 80% of what each had held:

| | Rate | Done | Half within | 99% within | Slowest | Cores of the three |
|---|---|---|---|---|---|---|
| Clot, run 9 | 20,250 a second | **1,750 a second** | 10.8 s | 26 s | 42 s | 6.8 |
| Restate | 1,620 a second | 1,621 a second | 64 ms | 220 ms | 1.0 s | 10.7 |
| Temporal | 38 a second | 37 a second | 578 ms | 2.1 s | 3.3 s | 9.7 |
| Clot, run 10 | 24,300 a second | 24,288 a second | 73 ms | 148 ms | 0.6 s | 8.1 |

**Clot fell over in run 9**, after about ten seconds, and didn't get up again. 900,000 workflows weren't done in time, and 10 million couldn't even be asked for. Whoever waited for a result kept a connection, and once
none were left, clients gave up and came back, which made more work than the workflows did. It held the same rate for a minute before, so a minute wasn't enough to show it.
In run 10, all 14,572,967 were done.

**A machine killed** 20 s into W1a at 30 a second, and back after another 25 s. None of the 2,324 workflows failed for anyone:

| | Longest without any result | Slowest | Took over a second |
|---|---|---|---|
| Clot, run 9 | 0.3 s | 0.4 s | 0 |
| Restate | 0.3 s | 6.3 s | 54 |
| Temporal | 0.8 s | 11.2 s | 210 |
| Clot, run 10 | 0.3 s | 0.6 s | 0 |

### More than it can do

Clot in run 10 gets slower beyond what it holds, but goes on. Of 34,172 a second for W1b it did 21,044, with 99% of those within 15 s. 0.01% took longer than the 20 s they had, and the load generator had to leave out the rest, because it had too many open already. **That's still less than what it does
with less to do**, and it's worse where it has more to pass on: of 9,112 a second for W2b it did 6,628, and 18% of all took too long.

It isn't only clot. After 1,898 a second for W3b, Restate did nothing for the next two tries at lower rates, a minute each. Each try came 8 s after the one before, on the same servers, so what a system
hadn't finished yet counts against its next one. That may have made some of the numbers above lower, for all of them.

### Read this before quoting it, too

- **These are small machines.** Restate and Temporal are made for bigger ones, and more of them. With 16 cores each, Restate says it holds 11,751 a second for W1b, and Temporal 207. That isn't compared here.
- **Whoever made clot set all of this up.** Restate and Temporal have the settings that Restate's benchmark gives them, with less memory. Of 12, 24 and 48 partitions, 128 and 512 shards, and 1, 3 and 6 engines, those that did most in quick runs
  with W1b were used: 24, 512 and 6.
- **Clot does more before it says that something is saved.** It waits until two machines have it on their disk. Restate (two copies) and Cassandra (three, answered by two) are set up as in the benchmark and say so before it's on any disk. A power cut of
  several machines at once could take the last moments from them.
- **Restate keeps no snapshots here.** Its benchmark does, in S3. That saves it some work.
- **Temporal got two minutes to warm up**, the others 20 s. Its four services run in one process on each machine, next to Cassandra and OpenSearch.
- **Run 9 to 10 isn't only the changes.** The fourth server was a new one, and clot's own numbers move: W1b held between 25,312 and 30,375 in three runs before the changes. W2a, W2b and W4 stayed the same.
- **Each number is one run.** The rates that were tried are about 6 to 12% apart, so smaller differences mean nothing.
- **Clot is days old.** The others have been used in earnest for years.
