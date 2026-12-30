---
name: clot
description: Write, test, change and debug durable workflows with clot (the package `useclot`, `import clot` in Python, the program `clot`), in TypeScript, Python or Blood. Use it when code imports useclot or clot, when someone wants work that survives crashes, deploys and long waits (orders, payments, sign-ups, approvals, agents, jobs with many steps), or when a clot workflow is stuck, does something twice, or fails with "input was … now …".
---

# clot

A workflow is an ordinary function that carries on where it was after a crash. Clot writes down what each of its steps gave.

## The one thing to know

**A workflow runs again from the top whenever there's something to do.** Steps it already did are answered from the history instead of being done again. Everything below follows from that.

| Where code goes | |
|---|---|
| **In a step** | Everything that touches the outside or differs from run to run: HTTP, databases, files, random numbers, environment, passwords and keys |
| **In the workflow** | Order, decisions, waiting. Given the same answers from its steps, it must do the same again |

A workflow has no `fetch`, no `Math.random()`, no database. For the time it has `now()`, for its id `id()`, for printing `log()`.

## How to go about it

1. **Read the page for the language first:** [TypeScript](references/typescript.md), [Python](references/python.md) or [Blood](references/blood.md). Each has a whole program and its test that you can start from. Don't guess names from other engines: there's no `ctx`, no `Promise.all`, no activity and no decorator that isn't on that page.
2. **Put workflows and steps in one file, and `serve` in another.** Whoever starts a workflow or tests it imports the first.
3. **For each step, decide what a repeat would do** (next section).
4. **Test it with `simulate` and `crashes`.** That runs it once for each place where a crash could hurt, against the real engine, in milliseconds. Do this for every workflow that does something that counts.
5. **Try it:** `clot dev FILE` runs it and prints what it does.

To run, change or repair workflows that are live, read [operations](references/operations.md).

## Every step can happen twice, unless you say otherwise

If a crash comes between doing something and writing it down, nobody knows that it was done. So the step runs again.

| The step | Do this |
|---|---|
| Reads, or sets something to a value | Nothing |
| Moves money, creates something, sends something, and the other side knows idempotency keys | Pass it `key()`. It's the same each time this step runs |
| Has no such key, and twice is worse than not at all, like a text message | `once`, and handle `Interrupted`: it may or may not have happened |
| Writes to your own database | Store `key()` with it, under a unique constraint |

**Don't make up a key in the workflow or the step.** `randomUUID()` in a step gives a new one each time, so it spots nothing.

## Errors

- **Any error in a step is tried again**, for as long as it takes, unless `tries` says otherwise. The workflow doesn't see it.
- **Throw `Failure` when trying again can't help**, like a declined card. The workflow can catch it, and undo what it did before.
- **Any other error in the workflow itself is a mistake in the code**, and makes it stuck. It keeps what it did and goes on after a fix.
- **Being cancelled is also a `Failure`**, so what undoes things works for that too.
- **In a workflow, catch only `Failure` and `Interrupted`.** Never swallow everything. Only the calls of steps belong in the `try`.

## Changing a workflow that's live

Some workflows are in the middle of the old code. Before you add, take out, reorder or rename a step, or change what goes into one, ask whether any can be running. If so, put the change behind `patched("name")`: those that had already passed there get a no. What a step does inside can change at any time, and so can its `tries`, `timeout` and `limit`.

## Mistakes to look for in a review

- Something outside of a step: a call, a write, a random number, `Date.now()`, `datetime.now()`, reading a file or a variable of the environment that decides what happens.
- A step that charges or creates without `key()`.
- `once` without handling `Interrupted`.
- `Promise.all`, `asyncio.gather` or threads in a workflow instead of `all`.
- `race` with a loser that leaves something half done. Nothing cleans up after it.
- An id with something random in it. An id says what the work is, like `order-17`, so that starting it twice does no harm.
- Passwords, keys or whole documents as the input of a workflow or a step. Inputs are stored and shown. Pass an id.
- `while (true)` or a loop of thousands of rounds. It gets slower with each one. Use `loop` (`clot.loop`, in Blood `clot.rounds`), which has checkpoints.
- A round of `loop` that changes a variable outside of it, or reads one that an earlier round changed. That's gone after a checkpoint. It has to be in the state.
- Relying on an id being remembered for ever. A result is kept for 24 hours, unless `--keep` says otherwise. After that the same id runs again.

## What it's not for

Clot is a prototype. Say so if someone wants to trust it with something that matters. It's also not for work that has to answer within a few milliseconds, or as a sandbox for code you don't trust.
