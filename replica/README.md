# replica

Keeps one log on several machines, for clot's [clusters](../docs/run.md#running-a-cluster). It knows nothing about workflows. [docs/design/cluster.md](../docs/design/cluster.md) says why it's built this way.

- `node.blood`: one machine's part. It does no I/O. You hand it messages, ticks and finished flushes,
  and it leaves messages to send and writes to make.
- `shelf.blood`: where everything goes in the file, and what a file still says after a crash.
- `wire.blood`: messages as bytes.
- `noise.blood`: how two machines make sure of each other, and encrypt what they say.
- `keeper.blood`: the real thing around those three: connections, clocks, the file, and an `Office` where the engine leaves its orders.
- `stock.blood`: files that go with the log and are too big for it. A machine only takes an entry once it has the files that it mentions.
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
unflushed write is there, gone or torn, in any combination. Machines lose their disks and are replaced, and sometimes the old one is still there. Half the seeds have one disk that keeps going bad,
and a quarter lose one machine for good. In every other seed the disks are real bytes, in the real file format.

It checks all the time that:

- no two machines ever disagree about a committed entry
- there's one leader per term, and the newest one has everything that was ever committed
- a read is never older than what anyone had already been told
- once the trouble ends, all machines agree, are repaired, and take new work

A second test tries all 64 ways to cut the links between 3 machines, with each machine leading. If any two
can still talk both ways, work has to go on.

`stock_tests.blood` runs three whole keepers, with real files, that make, fetch and delete files while messages get lost, machines crash and one disk loses or damages a file. Whoever has an entry must have its files.

```
blood test 'replica.whoever has an entry has its files, and in the end everyone has the same' --release --seeds 0:1000
```

`keeper_tests.blood` plays the other machines and the disk by hand. `shelf_tests.blood` crashes the file alone, thousands of times a second:

```
blood test replica/shelf_tests.blood --release --seeds 0:60000
```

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
| 2 | 2 | 1 | 0 | 5,536,846 |
| 2 | 2 | 0 | 0, with the start of the log dropped | 697,716 |

Not finished: `2 2 0 1` was stopped after 25 minutes and 6.4 million states, with no mistake found and 553,000 states
to go.

`SPARES=d` adds a machine that can take the place of another one. With 2 terms and 2 entries, TLC went through more than 4 million different states without finding a mistake, but not through all of them.

To check the checkers, mistakes are planted on purpose. TLC finds 7 of the 10 in `flaws.sh`. An eighth, "asks before
flushing", was in the model by accident once, and TLC found that too. "Commits an older term's entry" and "ignores the
chain" need bigger worlds than it could finish here. Direct tests in `cluster_tests.blood` cover both. Of
22 mistakes planted in the code itself, the tests catch all but one, which only makes repairs rarer.

What this found, before there was any network:

- A restart rewrote what it found on disk in a different form. A power cut in the middle lost entries that were safe.
- During a repair, the routine note of how far the disk was good went backwards, and hid that anything was missing.
  That could lose committed entries. 40,000 seeds had missed it, until the simulator was made rougher.

What it found once there was a real file, before anyone used it:

- Votes are written in two places in turn, so that a power cut in the middle of one leaves the other. But two votes before the
  same flush went to both places, so a power cut could take the old one too. A machine could then vote twice.
- After the log had been cut and written again, an old entry could be found behind the new ones and taken for the next one.

31 more mistakes were planted, in the file format, the notes, the messages, the keeper and the server's side. Many got past the tests at
first, so there are more tests now, and 29 are caught. Of the other two, one changes nothing, and one lets a machine speak in
another's name, which only one that has the secret could do.

Once it cut the power in the middle of flushes more often, the simulator found one in the protocol too:

- The note about how far the disk was good outlived the part of the log it was about. If a leader had the end of a log replaced and the
  power went in the middle of that, it looked like damage. Such a machine won't lead until it's repaired. With real damage on another
  one, nobody could lead any more, and the cluster stood still for good. Now the note is taken back first, but
  only by a machine that has everything it vouched for.
- The test of the file alone then found the same thing by another way: entries that had been cut off could still be there after a
  power cut, next to half of the new ones, and they say how far the disk was good too. So the cut now has a flush of its own, before
  the first new entry is written. Both only happen when a new leader has something replaced that was already on disk.

Then came [dropping the start of the log](../docs/design/cluster.md#dropping-the-start-of-the-log). TLC also checks that whoever leads has
the whole copy, and finds it broken when machines drop too early (`COPIES=TRUE`). 33 more mistakes were planted. Eight got past the tests at first. Now
32 are caught, and the last one changes nothing. What was found before anyone used it:

- When an entry replaces an older one, a write that's cut off can leave the first bytes of the old one in front of the new one. They say
  whether the entry drops anything, and the checksum didn't cover them. So an ordinary entry could turn into one that drops
  part of the log. It took the test of the file alone 12,000 seeds to find that.
- With a full disk, making the new file and putting it in place could be one step. That can't be taken back, so the machine stopped
  instead of going on with the old file.

Then came [replacing machines](../docs/design/cluster.md#replacing-a-machine). TLC finds what goes wrong if that's done in one step, or if a change doesn't wait for the last one.
The simulator found one mistake before there was any code around it: a machine that had been replaced took a vote for the new one as its own.
28 more were planted. 26 are caught. The other two change nothing: one leaves out a rule that follows from another one, and one only makes the new machine wait longer.

`conformance/cluster_check.py` runs three real processes and kills, freezes and isolates them. It also stops only the keeper's
thread, so that the engine goes on without knowing that it was replaced: that's how it finds a leader that gives old answers.

## What it assumes

- **The newest flushed entries don't go bad in the short time before they're noted down.** A bad last slot is
  either a write that a power cut broke off, or damage. The node writes down how far it has flushed about
  every 50 ms, without anything waiting for it, and that tells the two apart. In between, it can't.
- Only one machine's disk goes bad at a time.
- A machine whose whole disk is gone is a new machine, and is started like one.
