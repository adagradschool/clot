# The HTTP API

For programs in other languages, and for a few things that the SDKs leave out. The engine serves it on `127.0.0.1:7878`, or where `--listen` says.

```sh
curl -X PUT 'localhost:7878/workflows/order-1?kind=order' -d '{"id":"dune"}'
curl -X POST localhost:7878/workflows/order-1/signals/approval -d true
curl 'localhost:7878/workflows/order-1?wait=20'
```

If `CLOT_TOKEN` is set, send it as `Authorization: Bearer TOKEN`. Inputs, signals and results are JSON when the workflows are in TypeScript or Python.

| Request | |
|---|---|
| `PUT /workflows/ID?kind=KIND&key=KEY&after=SECONDS&keep=SECONDS&pool=POOL` | Start a workflow. The body is its input, as it is. Only `kind` is required |
| `GET /workflows/ID` | `{"id":…,"status":…}`: `running`, `done` with a `result`, or `failed` or `stuck` with a `reason`, and `data` if the failure came with any |
| `POST /workflows/ID/signals/NAME` | Send it a signal. The body is what's in it. One that's stuck or paused gets it too, and reads it once it goes on |
| `POST /workflows/ID/rejections/NAME` | Tell it that a signal won't come. The body says why |
| `POST /workflows/ID/cancel` | Ask it to stop. It can undo what it did |
| `POST /workflows/ID/kill` | End it at once |
| `POST /workflows/ID/retry` | Run a stuck one again |
| `POST /workflows/ID/pause`, `…/resume` | Have it do nothing [for a while](run.md#pausing-and-stopping) |
| `POST /workflows/ID/move?to=VERSION` | Run it on another [version](run.md#versions-of-the-code) of the code |
| `GET /workflows/ID/history` | What it did, step by step, and what it waits for. See [Looking into it](run.md#looking-into-it) |
| `GET /workflows/ID/history/N` | What it did before checkpoint `N` of its [loops](../README.md#when-it-grows), since the one before that. They count from 1, and `checkpoints` in its history says how many there were. Kept as long as a [result](run.md#how-long-workflows-are-remembered) |
| `GET /workflows/ID/progress` | How far it says it is, if it does |
| `POST /workflows/ID/restart?as=NEWID&steps=N` | [Start one that has ended once more](#starting-over), as `NEWID`. It doesn't do the first `N` steps again |
| `GET /workflows` | List workflows, a page at a time: `?status=`, `kind=`, `key=`, `version=`, `prefix=`, `limit=`. `status=unfinished` is everything that hasn't ended. `doing=` takes what's in each one's `doing`: `running`, `retrying`, `waiting`, `no-worker`, `paused` or `stuck`. `why` says why it isn't further. `without_patch=NAME&before=MS`: those that never took that patch and began before then |
| `GET /metrics` | Numbers for Prometheus and the like |
| `GET /openapi.json` | All this as an [OpenAPI](https://www.openapis.org) 3.0 description, to make clients in other languages, or for tools like Postman |
| `GET /versions` | Every version with workers or unfinished workflows, how many of each, and which is current |
| `POST /versions/VERSION/promote` | New workflows get this version |
| `POST /versions/VERSION/move?to=OTHER` | Workers with `OTHER` run what began on `VERSION` |
| `PUT /limits?pool=POOL&most=N` | At most `N` of this [pool](#limits-on-whole-workflows) run at once. `DELETE /limits?pool=POOL` takes that away |
| `GET /limits` | All limits, how many run, and how many wait |
| `GET /locks/NAME` | Who has a lock, and how many wait for it |
| `GET /rooms/STEP` | How many are at a step that has a limit, and how many wait |
| `GET /patches?engine=N` | Which patches workflows took, when first and when last. Each engine only knows its own workflows |
| `GET /keys/KEY` | `{"values":{…}}`: what the workflows of a [key](#keys) keep |
| `GET /keys/KEY/NAME` | One of them, as it is |
| `PUT /keys/KEY/NAME` | Set it to the body. If a workflow has the key, the answer is 202, with its id as `after`: the change waits for it |
| `DELETE /keys/KEY/NAME`, `DELETE /keys/KEY` | Remove one, or all. The same goes for that |

- **`GET` and `PUT /workflows/ID` take `wait=SECONDS`**, up to 60, to answer as soon as it ended. If the answer has `later_ms`, the server is too crowded for you to wait there: ask again after that long.
- **A `503` with `"again":true` means nothing happened**, so try again after a moment.
- **Starting is safe to repeat**, for as long as the workflow is [remembered](run.md#how-long-workflows-are-remembered). The same id with the same input is the same workflow. With something else, it's refused with a 409.
- **Signals aren't.** Two are two. If the connection breaks while one is sent, nobody knows whether it arrived.
- **A kind or a signal that no worker has ever had is refused** with a 400, which says what there is.

## Keys

Workflows with the same `key` run one at a time from beginning to end, and share values. The SDKs have [locks](../README.md#when-it-grows) instead, which only cover a part. **A workflow belongs to its key**, so everything about it needs the key too: `PUT /workflows/order-1?kind=order&key=alice`.

- **Ids only have to differ within a key.** `order-1` of `bob` is another workflow, and so is an `order-1` without a key.
- **Its full id is `@alice/order-1`.** That's what lists, histories and `id()` say, and it works everywhere without the key, written as `%40alice%2Forder-1`. In the key, `%` is written as `%25` and `/` as `%2F`.
- **So an id like `@alice/order-1` always means that key**, also if you start it without one.
- **With several engines, a workflow with a key is where its key is.** One busy key doesn't get faster.
- **A workflow can rely on nobody changing the values while it has the key.** So if one has it, a change waits until that one has ended, and the answer gives its id. It's on disk by then, so it isn't lost.
- **The values stay until someone removes them.**

## Starting later

With `after=SECONDS`, a workflow begins after that. It gets in line for its key when it's due, so it doesn't hold up the others until then. In a workflow, `sleep` does it.

## Saying no to a signal

`POST /workflows/ID/rejections/NAME` makes a workflow's wait for that signal throw `Failure`, with the body as its reason. In the SDKs, send a signal that says no.

## Limits on whole workflows

The SDKs have [limits on steps](../README.md#when-it-grows). These are for workflows:

```sh
curl -X PUT 'localhost:7878/limits?pool=payment&most=10'       # at most 10 payments at once
curl -X PUT 'localhost:7878/limits?pool=payment/*&most=2'      # and at most 2 for each shop
curl -X PUT 'localhost:7878/workflows/p-1?kind=payment&pool=payment/acme' -d '{}'
```

- **Every workflow is in a pool:** the one it was started with, or else the one named after its kind. A workflow in `payment/acme` counts for `payment` too. `payment/*` is a limit for each pool right below `payment`, on its own; one that has a limit of its own doesn't follow it.
- **A workflow counts while a worker has it or a step of its own goes on.** While it waits for anything else (a timer, a signal, another workflow, the next try) it makes room, and gets in line again afterwards. So workflows in the same pool can wait for each other without blocking for ever, but there can be more than 10 *unfinished* payments. For one at a time from beginning to end, use a [key](#keys) or a lock.
- **Those that have begun go before those that haven't.** Otherwise whoever came first goes first.
- **Limits are in the log**, so set them once. They can change at any time. Lowering one doesn't stop anyone who's running. `DELETE` takes it away, and 0 holds everyone back.
- **`history` says `doing: "waiting"`**, why, and which pool it's `behind`. `clot_limit_waiting` in `/metrics` says how many that are.
- **With [several engines](run.md#using-more-cores), "first come, first served" is about engines**: a free place goes to the engine that has waited longest, which then chooses. When a machine takes over an engine, it can take up to 3 seconds before that one lends places again, if another engine can't be reached.
- After a crash or when another machine takes over, workers and calls of the old engine may still be busy for a moment. The new one can't know about them, so there can be more than the limit until they're done. The same goes if an engine starts again and can't reach another one for 3 seconds: then it goes on without knowing what runs there.
- **Those that wait for room stay in memory.**

## Starting over

`POST /workflows/ID/restart?as=NEWID&steps=N` starts a workflow that has ended once more, for example after a bug is fixed. **It needs the steps**, because the input is with them: those of failed workflows are kept, and all with `--history all`. The new one has the same kind, key and input, and runs on the current version. Its steps have keys of their own, so **everything you don't keep really happens again**. Steps that hadn't ended, or that started a child, can't be kept. A `loop` that had checkpoints goes on from its last one if you keep its step, and does what came after that again. With several engines, `NEWID` has to begin with the old id and a `/`.
