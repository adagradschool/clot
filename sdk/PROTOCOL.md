# The worker protocol

How the engine talks to a worker: a program, in any language, that runs workflows. `clot/desk.blood` is
the original. `python/clot.py` and `typescript/clot.ts` do the same in other languages.

The engine starts the program and talks to it over stdin and stdout. So nothing else may be printed to
stdout. When stdin ends, the worker should exit. It can be killed at any time, and has nothing to save.

A worker can also be started by someone else, on any machine, and [connect to the engine](#from-another-machine).

## Frames

The worker first says what it has:

| | |
|---|---|
| 4 bytes | `ELLO`. If this protocol ever changes in a way that old workers can't handle, these will too |
| text | its version of the code, or nothing. At most 200 bytes, without spaces or control characters |
| `u32` | how many workflows it has, and then the name of each as a text. Or `0xFFFFFFFF`: it doesn't say |
| `u32` | how many signals its workflows wait for, and then the name of each as a text. Or `0xFFFFFFFF`: it doesn't say |

With a version, it only gets workflows that began on that version, and new ones while it's the current one. An SDK takes it as an
option, and otherwise from `CLOT_VERSION`.

It only gets the workflows it has, so other workers can have others. One that doesn't say gets every workflow. That's at most 10000 names
of each, and 1 MiB in all.

The engine remembers the names, also after a restart. If someone starts a workflow or sends a signal that no worker ever had, the
engine refuses that and says which ones there are. It doesn't if a worker is here that doesn't say, or if there are functions, because
nobody knows what a function has before it's called.

After that, both sides send frames: the length as a `u32`, then that many bytes. The engine sends jobs and
the worker sends one reply for each, in the same order. **It has to send a reply before it starts on the
next job**, because that one might crash it. The worker can also say [how a slow step ended](#slow-steps), at any time between two replies.

All numbers are little-endian. *Text* is its length in bytes as a `u32`, then UTF-8. Times are in
nanoseconds since 1970, and `FOREVER` is 2^63 - 1. *Places* are a `u32` count, then a lane and a step
as `u32`s for each.

## A job

| | |
|---|---|
| `u64` | a number for the workflow |
| `u32` | where to keep it, or `0xFFFFFFFF` to not keep it |
| `u64` | the time when it was sent. See [What time it is](#what-time-it-is) |
| `u8` | 1: carry on with what you kept there. Everything is saved, also the lanes that the job before said weren't, and there's nothing more in this job. 0: here's all of it |
| places | steps that are begun but surely not attempted: *fresh* |
| places | lanes that did something that isn't saved yet. The step is 0 |
| records | the workflow, up to the end |

## Records

Each starts with a tag. *Entry* is a `u64` that's 0 here, lane `u32`, step `u32`, and a text that says what the step
is. Steps count from 1 in each lane. Lane 0 is the workflow itself, and each branch gets one of its own.

| Tag | Record | What follows | In a job | In a reply |
|---|---|---|---|---|
| 70 | after how many steps a loop has a checkpoint. It comes before the workflow, and it's 500 if it's not there | `u64` | yes | |
| 1 | the workflow. Always first, but for that | id, key, kind, input: texts | yes | |
| 11 | a value of its key | key, name, value: texts | yes | |
| 3 | set a step | entry, answer: text, state: `u8` | yes | yes |
| 13 | a step failed, and is tried again | entry, answer: text, attempts so far: `u64` | yes | yes |
| 8 | a split | entry, number of branches: `u32` | yes | yes |
| 68 | a loop begins, or has a [checkpoint](#loops) | `u64` 0, lane, step: `u32`, rounds so far, steps between checkpoints: `u64`, `u64` 0 (in a job it can be anything), `u8` 1 if there's a state, and then the state: text | yes | yes |
| 69 | which number the next new lane gets. Only if some are missing | `u64` 0, lane: `u32`, `u64` that's not for you | yes | |
| 2, 12 | an unread signal, or a rejection | `u64`, name, payload: texts | yes | |
| 16 | the workflow is cancelled | `u64` | yes | |
| 4 | take the first signal with this name | entry, name: text | | yes |
| 10 | set a value | entry, name, value: texts | | yes |
| 45 | remove a value | entry, name: text | | yes |
| 46 | remove all values | entry | | yes |
| 57 | what the workflow is part of | `u64`, a W3C `traceparent`: text | yes | |
| 61 | room for a step: see *Limits* | entry, a number: `u64`, `u8` 1 if it has it by now | yes | |
| 62 | what went into a step. Right after the first record of that step, whichever that is | `u64` 0, lane, step: `u32`, input: text | yes | yes |
| 63 | how far the workflow says it is, for people | `u64` 0, text | | yes |
| 58 | how long a step took | lane, step: `u32`, from, to: `u64` | | yes |

States: 0 begun, 1 done, 2 lost, 3 asked, 4 waiting for the next attempt, 5 failed, 6 cancelled, 7 patched, 8 another engine was asked, 9 it goes on
outside of the run (only in jobs), 10 it has a lock (only in jobs), 11 it gave a lock back, 12 a loop.

Applying a record, for both sides:

- **3** makes the step what it says. Its attempts stay.
- **13** makes the state *waiting* and sets the attempts. The answer is when it's due, a space, `-`, and why.
  (In a job it can be `+`: an earlier attempt of a call may have got through.)
- **8** makes the step done. The answer is the number of the first new lane. New ones count on from the last one there ever was, also if that one is gone.
- **4** takes the signal out and makes the step done. The answer is `+` or, if it was rejected, `!`, and the payload.
- **68** gives the step the state 12 and one new lane, for the rounds that follow. If the loop was there already, its old lane goes, with every lane that came from that one.
- **10** makes the step done with an empty answer. Without a key, the value goes nowhere.
- **45** and **46** make the step done with an empty answer, and remove that value, or all of them.

## What time it is

Every time in here is the engine's, and its clock may differ from yours. A job says when it was sent, but it may have waited behind others, and
steps take time too. So with a clock of your own that never jumps, keep how far the engine is *ahead*: when a job is read, that's when it was sent, less
your clock. Of all jobs, the largest is the best, because that one waited least. Now is your clock plus that. Let it shrink by 1/4096 of the time that
passes, because clocks drift, and begin anew if a job was sent earlier than the one before it. Then the engine's clock was set back.

If you use the time in the job instead, sleeps after a slow step end too soon.

## Traces

Only needed for OpenTelemetry. If a job has a record 57, the workflow is part of that trace, and it's sampled if the last digit is odd. Spans have
these ids, as 16 hex digits, and 1 instead of 0:

- the workflow: `xxh64("TRACE ID")`, with the 32 digits of the trace, and the workflow's id
- a step: `xxh64("TRACE ID LANE STEP")`

So a step can tell others what they're part of: `00-TRACE-SPAN-FLAGS`. If it's sampled, send a record 58 right before the record 3 that ends an effect, with when it
began and ended. The engine makes the spans, and doesn't keep the record.

## A run

Run the workflow's code from the top. Each step it takes is compared with the same step in the history:

- **It isn't there yet:** do it, and add records.
- **It's there, and it's called the same:** use its answer.
- **It's there, and it's called something else:** the code has changed. The workflow is broken, and why.
- **It's there, and something else went into it** (62), if both the history and the code say what: the same.

Say what was there and what's there now, because someone has to find the place. The reasons that the SDKs give:

    charge: input was {"id":"0.71"}, now {"id":"0.82"}
    after "charge", the code now does "check", but this workflow did signal "go". If you added "check", put it in: if patched("…")

Before each comparison, skip any steps in the history that are *patched* (7): the code no longer asks about those changes.

The SDKs here only have effects, sleeps, signals, children, cancelling, results, splits and loops. The rest is for others, and Blood uses it.

| Step | Called | Without an answer |
|---|---|---|
| an effect | anything | see below |
| sleep | `sleep NS` | set done, with when it's due. Then, also on later runs, stop as *suspended* until then |
| wait for a signal | `wait NAME NS` | set begun, with when it's due. If there's one, take it (4). If it's not due yet, stop until then. Otherwise set done, with `-` |
| read a value | `get NAME` | set done, with `+` and the value, or `-` |
| set a value | `put NAME VALUE` | 10 |
| read all values | `values` | set done, with a name and a value for each, in the order they were first set. Each text is its length in bytes, `:`, and the text |
| remove a value | `remove NAME` | 45 |
| remove all values | `clear values` | 46 |
| split | `split COUNT` | 8 |
| do something again and again | `loop` | 68, without a state. See [Loops](#loops) |
| signal another | `send TO NAME PAYLOAD` | ask 1. Then the answer is `sent` or `gone` |
| start another | `call ID KIND` | ask 2, or 5 to have it begin later, or 8 in another pool |
| cancel another | `cancel ID` | ask 6. Then the answer is `sent` or `gone` |
| another's result | `result ID` | ask 3, or 7 if it's cancelled and doesn't know. Then it's `+` and the result, `-` and why it failed, or `?` |
| a call | `fetch METHOD URL` | ask 4 |

**What another is called.** The SDKs here have no keys, and use the id that the workflow gives them as it is. Otherwise, a child without a key is `PARENT/NAME`. One with a key is `@KEY//PARENT/NAME`, with `%25` for a `%` in the key and
`%2F` for a `/`. Workflows from before that rule have children with a key that are called `PARENT/NAME`. So look at the next step that isn't a
patch first: if it's `call PARENT/NAME KIND`, that's what it's called. A workflow that a client started as `ID` with a key is `@KEY/ID`.

**Another engine was asked** (8). An engine can be one of several, each with its own workflows. After an ask 1, 6 or 3 about a workflow of
another one, the step is there with this state, and its answer is nothing a worker needs. Stop as *suspended* until `FOREVER`, for signals
and cancels even if this workflow is cancelled: they're on their way. When the answer is there, it's done as usual.

**An effect** is what the worker does itself:

1. If it mustn't be repeated, set it begun, and note that it's fresh.
2. If this lane has records that aren't saved, stop as *saving*. The engine sends the job again once they are.
3. If it was begun, is not fresh and mustn't be repeated: set it lost, and tell the workflow.
4. Do it. It's no longer fresh. Then set it done, or failed, or note that it's tried again (13) and stop until then. If it isn't
   done within a moment, [hand it over](#slow-steps).

If it's there with the state 9, stop as *suspended* until `FOREVER`.

A lane has unsaved records if it added any since the job came, or if the job said so. A branch starts with
its parent's. After a split, the parent has those of its branches too.

**Branches** run one after another, each until it ends or has to stop. Hand over their effects at once unless they end right away, and they go on side by side. If any had to stop, so does the
workflow after the last one: as *diverged* if any is, or else *saving* if any is, or else *suspended* until the first is due.

**Races** are a split with one more step after it, called `first of COUNT` for the first one that ends, `first good of COUNT`
for the first that ends well, or `first bad of COUNT` for the first that doesn't. Run the branches in order, and as soon as one wins, set that step
done, with the number of the winner, from 0. The rest never run again. If the step is there already, run
only the winner, to get its answer. If they all end and none wins, there's no such step. After a race, the parent has the unsaved records of the winner only.

**Loops** are described [below](#loops). Their rounds are in a lane of their own, like the one branch of a split.

**Patches.** `patched(name)` lets the code ask whether it may do something in a new way. It never stops the run, and isn't compared
with the history like a step. Look at the next steps in the history:

1. As long as they're *patched* (7), look for `patched NAME`. If it's there, go on after it: *true*.
2. If any other step follows, it's *false*, and the position stays where it was before.
3. If this is a branch, and its parent has any step after that split (or the parent's parent, and so on), it's *false* too: the branch had
   ended, and what came next depends on what it said.
4. Otherwise set a new step `patched NAME` with an empty answer and the state 7: *true*.

**Cancelling.** A workflow is told once, and only where it would have to wait. If the job has a record 16, and
a sleep, a wait, or a step that's waiting for its next attempt (or would have to, because it just failed) would stop as *suspended*:

1. Set that step cancelled (6), with the answer `cancelled`.
2. From now on it *knows*. Make the step fail with `cancelled`.

A step that's cancelled in the history does the same: it fails, and the workflow knows. So whether it knows always
follows from the history. A branch starts out knowing what its parent did at the split. After the split, the parent knows if any of its
branches does, and after a race, if the winner does. A *call* is never cut off: if it waits for its next attempt, set it done, with
`unsure` if its answer has a `+` and `not sent` otherwise, and the reason `cancelled`. The workflow still doesn't know then.

The wait after attempt `n` is `first * factor^(n-1)`, at most `longest`, less
`crc32c("ID#LANE.STEP n") % (wait / 2 + 1)`.

**Failures with data.** Wherever a failure is one text (the answer of a step that failed, why the workflow failed, or what follows the `-` in
`result ID`), it's just the reason if nothing came with it. Otherwise, or if the reason starts with a byte 1, it's a byte 1, the length of the reason in
bytes, `:`, the reason, and the data. If what follows the byte 1 makes no sense, all of it is the reason. A signal's rejection has no data.

## A reply

| | |
|---|---|
| `u8`, `u64` | how it stopped. 0: suspended, until when. 1: saving. 2: diverged, at which step. 3: it ended |
| `u8`, `u64` | 6 and 0 |
| `u8`, text | how it ended. 0: done, and the result. 1: failed, and why. 2: it's broken, and why (with 3 for how it stopped); it's set aside until someone fixes the code and retries it. 3: it didn't end |
| places | fresh steps |
| `u32`, asks | what only the engine can do. The engine ignores those of branches that lost a race. If it ended, done or failed, there can't be any others. If it's broken there can, and the engine does those too |
| records | everything it did, in order, up to the end |

An ask is a tag, an entry and what follows. In the entry, what the step is called is replaced as shown:

| Tag | Entry says | What follows |
|---|---|---|
| 1 | who to signal | name, payload: texts |
| 2 | id | key, kind, input: texts |
| 5 | id | key, kind, input: texts, when it begins: `u64` |
| 8 | id | key, kind, input: texts, when it begins or 0: `u64`, pool: text |
| 6 | id | |
| 3 | id | |
| 7 | id | The engine doesn't wait: without a result, the step is cancelled |
| 4 | what the step is called | request: text, time limit `u64`, `u8` 1 if it may be repeated, then `first`, `factor`, `longest`, `attempts`: `u64`s |
| 9 | what the step is called | the worker's own number for it: `u64`, time limit `u64`, `u8` 1 if it may be repeated, then `first`, `factor`, `longest`, `attempts`: `u64`s |
| 10 | what the lock is called | |
| 11 | what the step is called | how many may do it at once: `u64` |

After an ask, that lane stops as suspended until `FOREVER`. The answer comes with a later job.

A call's request is these texts, each as its length in bytes, `:`, and the text: method, URL, time limit,
the most bytes to accept, body, then a name and a value for each header. Its answer looks the same: `got`, status, body, or `other`,
status, or `not sent`, why, or `unsure`, why.

The engine checks everything. A reply that makes no sense only sets that workflow aside.

## Slow steps

While a worker runs a workflow it can do nothing else, and a run may only take so long. So an effect that takes longer than a moment
is handed over: it goes on by itself, and the run ends.

1. If the step isn't *begun* already, set it begun.
2. Add an ask 9 with a number that you haven't used on this connection. That lane stops as suspended until `FOREVER`.
3. Send the reply. From now on the worker can get other jobs, also for the same workflow. In those the step has the state 9.
4. When it ends, send how, but never before that reply. The engine writes it down, and the workflow runs again.

| | |
|---|---|
| `u8` | 4, where a reply says how it stopped |
| `u64` | the number |
| `u8`, text | 0: done, and the answer. 1: it failed, and why. The engine tries it again after a while, unless it was the last attempt. 2: it failed for good, and why. 3: it mustn't be repeated and nobody knows whether it happened. 4: what it returned makes no sense, and why; the workflow is set aside |
| `u64`, `u64` | when it began and ended |

The engine sends nothing back. It ignores numbers that it doesn't know, so a step that ends twice does no harm.

- **The worker sees to the time limit.** After that, it says 1, or 3 if the step mustn't be repeated. If it says nothing for 5 more seconds, the
  engine does that itself.
- **If the worker goes away, its steps count as cut off.** They're done again after a pause, or if they mustn't be repeated they're lost. That
  counts as an attempt, but never as the last one.
- **After a goodbye** the worker still says how its steps end. The engine hangs up once it has heard of all.
- Code that keeps the whole process busy can't be handed over. It counts as part of the run.

## Locks

A lock is for one workflow at a time. `lock NAME` and `unlock NAME` are steps.

1. If this lane already has a lock, or had one where it split, it's broken: `lock "NAME" is inside another lock, and then two workflows could wait for each other`.
2. `lock NAME`. If it's not there, add an ask 10. With the state 8, stop as *suspended* until `FOREVER`, or if the workflow is cancelled, set the step
   cancelled like a wait. With 10 or 11, go on. With any other state, the code has changed.
3. `unlock NAME`. If it's not there, set it with an empty answer and the state 11. Say this whichever way the part between them ends, unless the run stops
   there.

The engine sees to the rest: it hands the lock on, also when the workflow ends or the branch loses a race. It refuses an `unlock` from a lane that doesn't
have the lock.

## Loops

A loop does rounds, and each gets a state from the one before. Once in a while the state is written down. That's a checkpoint, and a run begins there instead of
going through everything before it.

1. The step is called `loop`. If it's not there, add a record 68 with 0 rounds, no state, and the steps between checkpoints that the job said. If it's there without
   the state 12, the code has changed.
2. Go into its lane, like into a branch. Begin with the state from the record, or the one that the workflow gave if there's none, and count rounds on from the record.
3. After a round that isn't the last: if there's already a next step in this lane (patches don't count), or a record 61 about it, or if a lane that this one came from has any step after that place, go on without a checkpoint. An
   earlier run was there and did the same.
4. Otherwise there's a checkpoint if both are true:
   - **It's long.** In this lane and all that came from it, there are at least as many steps as the *record of the loop* says, not the job. Or what those steps are called, what
     went into them and their answers (only in the states 1 and 5) take at least 1 MiB, and at least as much as the state at the last checkpoint. Lanes that lost a race don't count.
   - **Nothing has to stay.** No step in there is *cancelled* (6). And no `lock NAME` with the state 8 or 10 is without an `unlock NAME` with the state 11 later in the same lane, but for lanes
     that lost a race.
5. A checkpoint is a record 68 with the rounds so far, the steps between checkpoints that the *job* said, and the state. Go on in the new lane, from step 1. Everything
   you did in the old one still has to be saved before the next effect, like after a step.
6. After the last round, leave the lane like a branch. What comes next in the parent has to wait until everything in there is saved.

This has to come out the same whenever a run gets to that point, because the lane is a part of a step's key. Turn the state into JSON and back at a checkpoint, so that the next round
gets what a later run would.

A lane of a race that's lost, and all that came from it, never counts again. So note that when `first …` is set.

## Limits

At most so many of a step are under way at once, in all workflows. This leaves nothing in the history.

Before a step with a limit begins, that is if it isn't there, is *begun*, or has waited long enough to be tried again, look for a record 61 about it:

- **It has room.** Begin.
- **It has none yet.** Stop as *suspended* until `FOREVER`, or if the workflow is cancelled and the step hasn't begun, set it cancelled.
- **There's no record**, or it's called something other than `room ` and what the step is called: add an ask 11 for that step, whether it's there or not. If
  the workflow is cancelled and the step hasn't begun, set it cancelled instead.

If it's cancelled here, what goes into it is noted (62) like with any other step.

A step that's *begun*, mustn't be repeated and isn't fresh needs no room, because it isn't done again. Whatever a step becomes other than *begun* gives the room back.

## From another machine

The worker opens a connection to the engine's HTTP port and sends:

```
GET /worker HTTP/1.1
Host: ...
Connection: Upgrade
Upgrade: clot-worker-1
Clot-Ahead: 4                    (if you want that many workflows at once at most, instead of 256 waiting and 1000 in all)
Authorization: Bearer TOKEN      (if the engine has a CLOT_TOKEN)
```

The engine answers with `101`, and `Clot-Limit-Ms` says how long a workflow may run without waiting. From then on
the connection takes the place of stdin and stdout: first what the worker has, then the same frames. Any other 4xx means
no, and trying again won't help. After a 5xx, or when the connection breaks, connect again after a moment.

In a cluster, a machine that doesn't lead answers `307` with the leader's address in `Location`, or `503` while there's none.
Go there with the same token, but never from `https` to `http`. When a connection breaks, try the next address you were given.

A server can have several engines, each with some of the workflows and workers of its own. Then the answer also has
`Clot-Engines: N`. That connection is with one of them. So connect to the others as well, with `GET /worker?engine=0` up to
`N-1`, or their workflows only get the workers that others start for them. In a cluster, each engine can have its leader on another machine, so
follow the `307` of each connection by itself, and ask `/health?engine=I` whether that one has a leader.

Two frames without contents are new:

| Length | From | |
|---|---|---|
| 0 | worker | "Still here." Send it every 5 seconds, or every second to a cluster. If a machine of a cluster says nothing for longer, and its `/health` does not answer within two seconds while the one of another machine names a leader, go there. The engine sends one back. After 20 seconds of silence without work, either side can hang up |
| `0xFFFFFFFF` | worker | "Goodbye. I won't start on anything I haven't answered." Then finish the steps that you handed over, and wait for the engine to hang up |

- **One connection has one job at a time**, like a process does, and as many slow steps as `Clot-Ahead` allows. To run several jobs at once, open several.
- **When a connection breaks, the engine counts its first unanswered job as crashed.** The others go to
  other workers without a mark against them. But an answer can get lost with the connection, and the worker may still go on with
  what it has. So the steps in them that mustn't be repeated are no longer fresh. After a goodbye they still are.
- **It gets at most four jobs with fresh steps at a time**, so that no more than these are in doubt. The next ones come when it answers.
- **After `Clot-Limit-Ms` without an answer, the engine hangs up**, but it can't stop the process. The worker
  should see to that itself, also if a workflow never pauses.
- **The engine keeps nothing about a connection that's closed.** Workflows it had kept there are sent whole to the next one.

### When it's a function

With `--function URL`, the engine sends `POST URL` with `Authorization: Bearer TOKEN` and no body whenever there's work that nobody takes.
Check the token, and then connect to the engine like above. Where that is has to come from your own settings, never from the request.
Say goodbye when there's been nothing to do for a moment and no step goes on, or when your time is nearly up. Then answer with 200. The engine
takes any other status as a failure, also a 200 if no worker with that function's version came, and waits longer each time before it calls again.

## Is yours right?

`conformance/check.py` makes up programs and runs them in your worker and in Blood at the same time. The
replies have to be the same, byte for byte. `conformance/far_check.py` does things to workers that connect.
