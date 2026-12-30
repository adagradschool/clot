# Working on clot

Bug reports are the most useful thing right now, above all when a workflow did something twice, lost something, or got stuck without a good reason. Say which version of clot, what the workflow looked like, and what `clot show ID` prints. Leave out anything private: that shows what went into each step.

## Setting it up

You need [Blood](https://github.com/anomalyco/blood) 0.0.27, clang 16 or later, Node 22.18 or later, [Bun](https://bun.sh) and Python 3.10 or later. Linux is where everything has been tried. On a Mac, `blood test` works, but some of the checks in `conformance/` don't: they need `/proc` or `strace`. `all.sh` also needs `timeout` there, which coreutils from Homebrew has as `gtimeout`.

```sh
blood pkg fetch
blood check && blood test             # the engine, in memory, with simulated crashes and disk errors
conformance/all.sh quick              # real programs, a few minutes
conformance/all.sh                    # all of them, about 6 minutes on 4 cores
```

[docs/develop.md](docs/develop.md) says how clot works, what each file is for, and what every check does. [docs/design](docs/design) says why it's like this.

## What a change needs

- **A test that fails without it.** For anything that a crash could break, that's the simulation in `clot/dst_tests.blood` or the one in `replica/`, because it finds what nobody thought of. Run it with a few hundred new seeds: `blood test 'clot.anything can go wrong' --release --seeds 123000:500`.
- **All three languages, if it's something that workflows can do.** The SDKs send the same bytes as Blood does for the same workflow, and `conformance/check.py` compares them.
- **The docs.** Every example in the README, in `docs/blood.md` and in `skills/clot` is run by a check.
- **Talk first if it adds a feature.** There's one way to do each thing, and [that's on purpose](docs/design/experience.md).

Both SDKs are one file each, without dependencies, and stay that way. In the docs, short words and short sentences are better.
