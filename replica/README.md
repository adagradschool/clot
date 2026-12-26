# replica

Keeps one log on several machines. This is the protocol only: it isn't connected to clot's engine yet,
and there's no real network. [DISTRIBUTED.md](../DISTRIBUTED.md) says why it's built this way.

- `node.blood`: one machine's part. It does no I/O. You hand it messages, ticks and finished flushes,
  and it leaves messages to send and writes to make.
- `cluster_tests.blood`: a whole cluster in one thread, where one seed decides everything.
- `tla/`: a model of the same rules, for TLC.

## The simulator

```
blood test replica/cluster_tests.blood
blood test 'replica.nothing acknowledged is lost, whatever goes wrong' --release --seeds 0:5000
```

Each seed makes 3 or 5 machines and goes on for a few simulated seconds. Messages are late, lost,
repeated and out of order. Links are cut in one direction or both. Machines crash, freeze, lose power
alone or together, and have clocks up to 10% fast or slow. Flushes are slow or fail. After a power cut, each
unflushed write is there, gone or torn, in any combination. Half the seeds have one disk that keeps going bad,
and a quarter lose one machine for good.

It checks all the time that:

- no two machines ever disagree about a committed entry
- there's one leader per term, and the newest one has everything that was ever committed
- a read is never older than what anyone had already been told
- once the trouble ends, all machines agree, are repaired, and take new work

A second test tries all 64 ways to cut the links between 3 machines, with each machine leading. If any two
can still talk both ways, work has to go on.

## The model

```
TLA_JAR=tla2tools.jar replica/tla/check.sh 2 1 1 1     # terms, log length, power cuts, damage
TLA_JAR=tla2tools.jar replica/tla/flaws.sh             # does it catch mistakes?
```

The simulator runs the real code in big, random worlds. TLC tries every order of events, in small ones.
The model leaves out timers, reads and the notes on disk, which the simulator covers.

Worlds that TLC has gone through completely, without finding a mistake:

| Terms | Log length | Power cuts | Damage | Different states |
|---|---|---|---|---|
| 2 | 2 | 0 | 0 | 388,843 |
| 3 | 1 | 0 | 0 | 224,936 |
| 2 | 1 | 1 | 1 | 300,976 |

Not finished: `2 2 1 0` was stopped after 25 minutes and 5.3 million states, with no mistake found and 237,000 states
to go. `2 2 0 1` was stopped after 25 minutes too.

To check the checkers, mistakes are planted on purpose. TLC finds 7 of the 10 in `flaws.sh`. An eighth, "asks before
flushing", was in the model by accident once, and TLC found that too. "Commits an older term's entry" and "ignores the
chain" need bigger worlds than it could finish here. Direct tests in `cluster_tests.blood` cover both. Of
22 mistakes planted in the code itself, the tests catch all but one, which only makes repairs rarer.

What this found, before there was any network:

- A restart rewrote what it found on disk in a different form. A power cut in the middle lost entries that were safe.
- During a repair, the routine note of how far the disk was good went backwards, and hid that anything was missing.
  That could lose committed entries. 40,000 seeds had missed it, until the simulator was made rougher.

## What it assumes

- **The newest flushed entries don't go bad in the short time before they're noted down.** A bad last slot is
  either a write that a power cut broke off, or damage. The node writes down how far it has flushed about
  every 50 ms, without anything waiting for it, and that tells the two apart. In between, it can't.
- Slots have checksums, and the notes and votes are each written in two places in turn. Whoever connects a
  real disk has to do that.
- Only one machine's disk goes bad at a time.
- A machine whose whole disk is gone is a new machine. There's no way to add one yet.
