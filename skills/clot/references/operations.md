# Running and repairing clot

## Commands

```sh
clot dev worker.ts                                   # while you write: prints what workflows do, starts again on changes
clot --log shop.log --workers 4 -- node worker.ts    # a server that starts its workers. HTTP on 127.0.0.1:7878
clot --log shop.log --listen 0.0.0.0:7878            # a server whose workers connect: CLOT_URL=… node worker.ts

clot list                                            # what hasn't ended. What needs someone comes first
clot list --doing stuck
clot show order-17                                   # each step, with what went in and what came out
clot retry order-17                                  # a stuck one goes on, after a fix
clot patches                                         # which `patched` can go from the code
```

`CLOT_URL` and `CLOT_TOKEN` say which server. `list`, `show` and `patches` take `--json`. The server's address in a browser is a dashboard. `clot --help` has everything.

**To stop, back up or move it:** it can be killed at any time. `shop.log` and the files next to it that begin with `shop.log` belong together.

## A workflow that doesn't get further

Start with `clot list`, then `clot show ID`.

| It says | It means | Do |
|---|---|---|
| `stuck`: `charge: input was … now …` | The code does something else than it did before: a random value, the clock, or an edit while it was running | Move what differs into a step, or put the edit behind `patched`. Then `retry` |
| `stuck`: an error like `TypeError: …` | A mistake in the workflow | Fix it, deploy, `retry` |
| `stuck` after its worker crashed three times | It takes its process down: out of memory, `process.exit`, a loop without an end | Fix it, `retry` |
| `retrying` | A step keeps failing. It says how, and when it's next | Usually nothing: it goes on once the other side is back. If trying can't help, throw `Failure` there |
| `no worker` | No worker that's connected has this workflow, or this version | Start one that has it in `serve([…])`. Look for a misspelled name |
| `waiting`: `signal "x"` | Nobody sent it yet | Send it. Is the name the same on both sides? |
| `waiting` for a lock | It says who has it. One that's stuck keeps its lock | Repair or `kill` that one |
| `paused` | Someone paused it | `resume`, from a `Client` or the dashboard |

**Never repair one by starting the same work under another id.** Its steps would be done again.

**`[long history: 6,000 steps]` in `clot list`** means that it goes through all of them whenever something happens, so it's slow. Loops without an end belong in `loop`. Those that already run would get stuck with it, so pick between the old workflow and the new one with `patched` at the top.

**A `loop` shows only what came after its last checkpoint.** `clot show ID --checkpoint 12` has what was before the twelfth, for 24 hours unless `--keep` says otherwise.

`cancel` lets a workflow undo things. `kill` ends it at once, and nothing gets undone.

## Changing code while workflows run

1. `clot list --kind order` says whether any are running. If none are, just change it.
2. A step's inside, its `tries`, `timeout` and `limit` can change at any time.
3. For anything else in the workflow, use `patched`:

   ```ts
   if (patched("check first")) await check(item);
   await charge(item);
   ```

   To take a step out: `if (!patched("no letter")) await letter(item);`
4. Once `clot patches` says it can go, take the `if` out and leave the new way.
5. Forgot it? Workflows get stuck and lose nothing. Add `patched`, deploy, `retry`.

## Something happened twice

- **Did the step pass `key()` on, and does the other side look at it?** After a crash a step runs again. That's how it's meant to be.
- **Was the workflow started with the same id again after more than 24 hours?** Then nobody remembered it. Use `--keep 30d`, or `--keep order=30d` for one kind.
- **Was it started under two ids?** The id should come from the work, not from chance.
