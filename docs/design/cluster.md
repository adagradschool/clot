# Clot on several machines

It works: [how to run one](../run.md#running-a-cluster). This is what it has to promise, why it's built the way
it is, and what's missing. The protocol is in [replica/](../../replica/README.md), and `server/cluster.blood` connects it
to the engine.

## What "reliable" has to mean

With 3 machines in 3 zones:

| | Promise | Checked by |
|---|---|---|
| 1 | Anything acknowledged survives the loss of any one machine and its disk | simulation, and [real servers](../../bench/README.md#on-real-servers-27-december-2026) that are deleted and replaced |
| 2 | Anything acknowledged survives all machines losing power at once | simulation, and real servers |
| 3 | A recorded step never runs again, and its answer never changes | real processes, and real servers |
| 4 | Two machines never both get to decide what happened | simulation, and a model of the protocol |
| 5 | An answer to "how is my workflow doing?" is never older than one already given | simulation |
| 6 | One damaged disk loses nothing and is repaired from the others. Damage that can't be repaired stops the machine and says so | simulation |
| 7 | With any two machines able to talk, work goes on, whatever the third can or can't reach | simulation, real network stacks, and real servers |
| 8 | After losing a zone at half load: no failed requests, and new work accepted within 15 s | a smaller test on real servers: all done, and new work after 3.5 s. Restate's F2 test isn't run yet |
| 9 | Overload ends when the load does | Restate's S3 test, not run yet |

For 8, Restate's published result is no failures in 3.5 million requests, and up to 13 to 16 s before
new work was accepted again. That's the bar.

Not promised: surviving two of three machines, or machines that lie.

## From first principles

**Clot already has the right shape.** All state comes from one log, `apply` is deterministic, and
`settle` lets nothing out before the history behind it is saved. That is the *output commit* rule.
Going distributed changes one definition: *saved* means "flushed on a majority", not "flushed here".
A round is one frame, so it's one trip to the other machines, shared by every workflow in it.

**The log can't stop the outside world.** This is the hard part, and it's particular to workflow
engines. A machine that has been replaced but doesn't know it can't add to the log any more. It can
still be halfway through charging a card. A consensus protocol doesn't help: the payment service
isn't part of it. So:

- `Retry.Safe` effects can run on two machines *at the same time*. `Journal.key` makes that harmless.
- `Retry.Never` gets weaker. On one machine, `Interrupted` means "it may have happened", because the
  old process is dead. On several, it means "it may have happened, **or may still happen**".
- A lease narrows this gap and can't close it. The process can pause between checking the lease and
  sending the request.
- Only the receiver can close it, by refusing old senders. So effects should get a *fencing number*
  (the leader's term) next to the key.

**Losing the lead has to be a restart.** Clot applies records before they are saved, so a replaced
leader has state that never happened. Throwing it away and reading the log again uses the recovery
path that is already tested the most.

**Time needs a rule.** Clocks differ. A new leader with a slower clock could call a deadline early or
late by the difference. The log carries the time, and a leader never goes below the last time in it.

**Every machine has the same bug.** Replication doesn't help against a workflow that crashes the
engine: it would take down each new leader in turn. A workflow that was running when the engine died
several times has to be set aside.

## What the research says

| Finding | So clot should |
|---|---|
| Acknowledging before flushing loses data. One crash plus late messages is enough, not a whole-cluster power cut. NATS lost 131,418 of 930,005 messages in one test ([Jepsen 2025](https://jepsen.io/analyses/nats-2.12.1)) | Flush on every machine that counts towards the majority |
| Three published ways to recover a machine without its disk, Viewstamped Replication Revisited among them, are unsafe ([Michael et al. 2017](https://www.drkp.net/papers/recovery-disc17.pdf)) | Keep votes and terms on disk. A machine that lost its disk is a new machine |
| A damaged log can't be repaired by "ask someone else" or by cutting it off. The repair has to know what was committed ([Alagappan et al. 2018](https://www.usenix.org/conference/fast18/presentation/alagappan)) | Change recovery: today it drops a bad last frame, which is only right on one machine |
| After a failed flush, a second one proves nothing ([Rebello et al. 2020](https://www.usenix.org/conference/atc20/presentation/rebello)) | Already does this. The machine must also stop voting until it has restarted |
| Partly broken networks stop Raft from settling on a leader, as in Cloudflare's 2020 outage. Failure and slowness detection belong inside the protocol ([HoliPaxos 2025](https://www.vldb.org/pvldb/vol18/p2505-charapko.pdf)) | Test every pattern of broken links between 3 machines, and slow disks |
| Raft leases are often implemented wrongly, and a leader with a dead disk can keep its lease for ever. Tie the lease to committed entries ([LeaseGuard 2025](https://arxiv.org/abs/2512.15659)) | Start without leases: confirm with a majority before answering. Add this later |
| Failing over makes requests pile up, which can keep a system down after the cause is gone ([same](https://arxiv.org/abs/2512.15659)) | Limit how much runs at once after a failover |
| Running ahead of the flush, and holding back only what's visible outside, cuts latency by up to 10 times ([Li et al. 2024, OSDI '26](https://arxiv.org/abs/2412.13314)) | Clot does a simple form of this inside one engine. Extend it between partitions, later |
| A 1-trip fast path saves the client's trip to the leader ([Jetpack, OSDI '26](https://www.usenix.org/system/files/osdi26-tang.pdf)) | Skip it. Clot's steps start at the leader, so they already take 1 trip |
| Splitting the log from the choice of who runs it makes changing machines simple ([Delos 2020](https://www.usenix.org/system/files/osdi20-balakrishnan.pdf)). Restate does this | Not at first: it needs a second, consensus-based store. Keep the log behind an interface so it stays possible |
| Checking the real program's traces against a TLA+ model found six subtle bugs in one consensus system ([CCF 2025](https://www.usenix.org/system/files/nsdi25-howard.pdf)) | Do both: simulate the real code, and check its traces against a model |

## The choice

**Raft's rules, one group per partition, with the frame as the entry.** It's not the newest option.
It has the most published mistakes to learn from, existing TLA+ models, and frames are already
numbered and in order, as Raft needs. On top of the basic protocol:

- a machine asks whether it could win before it starts an election, and a leader without a majority steps down
- a leader that can't flush, or is much slower than the others, hands over
- a repair rule for damaged frames
- machines compare a running checksum of their state, to notice if they ever differ

**The protocol does no I/O.** It's a function from a message, a finished flush or a tick to messages
to send and frames to write. The simulator then owns all of the network, the clocks and the disks.
Half of the simulations keep the machines' disks as real bytes, in the format of the real file.

**Each partition gets its own log.** Sharing one was tried, and stops at about twice what one engine does ([numbers](../../bench/README.md#several-engines-on-one-machine)).

**Partitions come after replication.** Each workflow belongs to one, by a hash of its key or id. A
message between partitions is kept in the sender's log until the receiver's log has it, and the
receiver drops repeats by number.

## One machine

Each machine runs one program with three threads. With [several engines](#partitions-in-a-cluster), it has three for each:

| Thread | Does |
|---|---|
| the engine | HTTP, workers and workflows. Only on the leader. On the others it sends everyone there |
| the keeper | the protocol, and the connections to the other machines |
| the writer | writes and flushes, so that a slow disk doesn't keep the keeper from answering |

The engine doesn't know that there are other machines. It saves a round by handing it to a `Paper`, which is either a
file or the keeper. The keeper answers when most of the machines have flushed it. If it answers that this
machine has been replaced, the engine is thrown away, and with it everything it had only in memory.

**Reads need it too.** A leader that was replaced without noticing would give old answers. So before a round's
answers go out, the keeper makes sure that most of the machines still follow this one. If the round
saved something, that already proves it.

## Order of work

1. ~~A simulated cluster and the checks in the first table~~ Done for promises 1, 2 and 4 to 7. Promise 3
   needs the engine on top.
2. ~~The protocol, in that simulation, with planted bugs to test the tests~~ Done
3. ~~A TLA+ model~~ Done. Checking the real code's traces against it isn't.
4. ~~Damaged disks, slow disks and partly broken networks~~ Done, but a slow leader doesn't hand over yet
5. ~~A real network, then real `kill -9` and cut links on 3 processes~~ Done, on one computer with a network stack for each, and on real servers in three cities. The engine on top of the
   simulated cluster isn't
6. Fencing numbers for effects
7. ~~Shrinking the log, and helping a machine that was away for longer than it goes back~~ Done, see [below](#dropping-the-start-of-the-log)
8. ~~Partitions and messages between them~~ Done, [on one machine](#partitions) and [in a cluster](#partitions-in-a-cluster)
9. ~~Replacing machines~~ Done, see [below](#replacing-a-machine). Adding them isn't
10. Restate's F2 and S3 tests

## Dropping the start of the log

Most systems keep a snapshot next to the log, and need a second way to send it to a machine that's behind.
Restate puts it in shared storage like S3. Here **the snapshot is in the log**:

1. The leader's engine picks a moment, and copies everything it still needs as it was then, a piece at a time.
   Each piece is an entry like any other, and ordinary frames go in between.
2. The last piece says: once I'm committed, nothing up to that moment is needed. Each machine then drops it,
   when it likes.
3. A machine that needs something from before that is told where the log starts now. It throws away what it
   has and goes on from there, with ordinary messages.

**Why that's safe.** Someone who starts over is missing the copy until it has caught up, and mustn't lead before.
It can't: nobody drops anything until the last piece is committed, so most of the machines have the whole copy.
A machine without it has a log that's behind theirs, and loses every election. That's Raft's own rule, with nothing added.

**On disk**, what's still needed is carried over to a new file, a piece per flush, and that one then takes the
place of the old one in one step. If there's no room for it, the old one stays, and it tries again after a minute.

**A copy that was never finished means nothing.** The next leader ignores the pieces, and makes its own when the log
has grown enough. It never makes one before it starts to work, so that taking over stays quick.

## Replacing a machine

The number of places is fixed. Each has a machine in it: one of the first, or one with a random number that it made up
when it was new. A machine with an empty disk is always someone else, because the one before it may have promised
something that only that disk knew.

Who's in which place is in the log, as an entry like any other, and counts from the moment a machine has it, committed or
not. One place changes at a time, in two steps:

1. The new machine gets the place, but doesn't count yet. The old one is out. A majority is still two of three, so now the other two have to agree on everything.
2. Once the new one has the log, it counts.

**Why that's safe.** Any majority before a step and any after it have a machine in common, so two leaders can't both
have one. That's only true for a single step, so the next one waits until the last is committed. A leader also
has to commit something of its own first. Raft's first version of this forgot that, and [was wrong](https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E).
Here it comes for free: every leader starts its term with an entry that says again who's in.

What isn't in the Raft paper:

- **An answer names the machine that it's meant for.** The old machine and the new one share a place, and messages can reach both. The
  simulator found a replaced machine that took a vote for the new one as its own.
- **Whoever starts over from a copy doesn't know who's in**, until the first entry after it says so. Until then it can't stand for election,
  also after a restart. Before each copy is an entry with that.
- **Only silence makes room.** The leader gives the place away once it hasn't heard from the old one for 10 seconds. So a new machine that's
  started by mistake waits, and changes nothing.

An old machine that comes back asks around, and hears that it's out from any machine where that's committed. That one
might know less than the one that asks. So it says how far it knows, and is only told if the change is newer than that.

## Between the machines

Each machine calls each other one, and only talks on its own calls. A call starts with `Noise_NNpsk0_25519_ChaChaPoly_SHA256`: both
show that they have the secret and make a key for this connection only. Everything after that is in encrypted records, numbered, so nothing can be
changed, repeated or left out. The first message of a call can be recorded and played back, so it means nothing until the first record comes.

There's no certificate for each machine. Whoever has the secret can be any of them.

**A connection that nobody hears is given up after a second.** Whoever listens sends a byte back now and then. Without that, TCP tries again ever more seldom
while a link is down. After it had been down for 4 seconds, it took up to 3.5 more to come back, and after a minute it could have been another one. Now it's about one
second, however long it was down.

## Files next to the log

Results of workflows that have ended are in files, and so are workflows that wait for long, so that they need neither memory nor space in the log. In a cluster, whoever leads next needs them too: without one, it can't tell whether a workflow has run.

**A machine only takes an entry once it has every file that the entry mentions.** So whatever Raft says about entries is true for files as well: once an entry is committed, most machines have its files, and only a machine that has all committed entries can win. The protocol itself doesn't know about files. While something is missing, the keeper tells it only that the leader is still there.

- **The leader offers a new file first.** Each machine fetches it, 256 KB at a time, and says when it's safe on its disk. The leader mentions it once all machines that it hears from have it, or most of them after 10 seconds.
- **A file's name is a hash of what's in it**, so it doesn't matter who it comes from, and a damaged copy can't spread.
- **A file goes once nothing in the log on that disk mentions it.** Each machine decides that for itself. A leader rewrites the log early if too much of what it mentions has expired.
- **If a disk loses a file**, that machine doesn't lead until it has it again from another one. If it finds out while it leads, it stops, and asks the others after it has started again. A disk can also change a file without saying so. Whoever gets that file sees it, and tells
  the machine that it came from, which then looks at its own again. Otherwise a leader with the only copy of a file, and a damaged one, would
  go on leading while nobody could take its entries.

## Telling damage from a write that was cut off

After a power cut, a bad last entry may be one that nobody acknowledged, or a damaged one that was. Dropping
the second kind loses data. So each entry says how much of the log was surely flushed when it was written,
and about every 50 ms a machine notes how far it has flushed. Nothing waits for that note, so it costs no
extra time. A bad entry below either of those was damaged. The machine then still votes by everything it may have
vouched for, but it can't lead until another machine has repaired it.

Each entry also names the term of the one before it. A power cut can keep a later write and lose an earlier
one, and this shows it.

**The simulator found a hole in the first version.** During a repair the log looked whole before it was
flushed, so the routine note overwrote the only sign of the damage. After a crash the machine had forgotten
what it vouched for, and committed entries were lost. Now the note never goes backwards, and no repair
starts before the promise is on disk.

## Partitions

[Several engines](../run.md#using-more-cores) on one machine are partitions: each has a log, a thread and some of the workflows. `clot/split.blood` says
who has what, and `clot/mail.blood` is how they reach each other.

- **Where something is:** `hash(id) % N`, up to the first `/` in the id. One with a key is called `@KEY/ID`, so it's always where its key is.
  Children stay with their parent unless they have a key. This isn't consistent hashing,
  because N never changes. To use more threads or machines, whole partitions move, with their logs, so nothing has to be sorted into other logs.
  That needs more partitions than threads from the start, and a table that says where each one runs. For now each has a thread of its own.
- **A message is saved together with whatever caused it**, and it only leaves once that's safe. It has a number. Whoever gets it saves that number
  together with what it did about it, so if it comes again, it's skipped. Then the sender may forget it.
- **No partition acts on what another one hasn't saved.** Netherite tried that and took it out again, because one crash then takes others along.
- **If a log is older than what the others know of it**, that partition stops instead of guessing.
- **A key is part of what a workflow is called**, so its partition knows by itself whether a start is a repeat. Before, ids and keys lived apart. The
  partition with the id had to keep a placeholder, and each start with a key took two messages. Restate has the same rule.
- **A child with a key elsewhere takes one message each way:** one that starts it, and one with how it ended, which goes into the step that started it.

The simulation runs 2 to 4 partitions with disk errors, power cuts, restarts and disks that are late, and checks that every message, charge and
result is there once.

## Partitions in a cluster

Each partition is a group of its own on the same machines, with everything that's above: a log, votes, a leader, a keeper and a writer. They only share the
port for the other machines, and the one for clients.

- **A call between machines first says which group it's for**, and how many the caller has. If that isn't the same number, it's turned away.
- **A leader hands over to where the partition belongs** once that machine has kept up for 5 seconds. First the engine finishes what's under way, then
  the leader asks the other one to call an election right away, and adds nothing for up to 0.3 seconds, or the other one would lack that and lose. If nothing comes of it,
  the old leader goes on, and waits twice as long before the next try, up to 10 minutes.
- **A message to a partition that's led elsewhere goes there between the keepers**, and it may get lost. The sender still has it in its log, so it
  sends it again: after half a second without an answer, then less often, and at once when the other partition has a new leader.
  Whoever gets it twice skips it, as on one machine.
- **A request for a partition that's led here** moves to its thread with its connection. Otherwise the answer is `307`, with the address of the leader.

The simulation of the groups checks each group and the handing over. That messages between them get lost, come twice or late, and that all of
it works with real programs, `conformance/engines_check.py` and `conformance/network_check.py` check with `kill -9` and with networks that are cut or lose packets.

## Not settled

- **What two zones' distance costs.** Each round adds a trip to another zone. Not measured.
- **Slow effects.** HTTP calls have a process of their own now. In a cluster, all other effects happen in workers, so
  nothing slow is left on the engine's thread. The keeper has a thread of its own anyway, so a busy engine doesn't cost the lead.
