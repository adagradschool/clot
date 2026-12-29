# Changes

## Not released yet: 0.1.0

The first version.

- Workflows in TypeScript, Python and Blood: steps, signals, sleeps, locks, limits, `all` and `race`, workflows that start others, `patched`, and undoing after a failure or a cancel.
- `simulate` tests them against the real engine, with a crash before and after every step.
- The program `clot`: one file for its log, an HTTP API, a dashboard, `dev`, `list`, `show`, `retry` and `patches`, metrics and traces.
- Workers next to the engine, on other machines, in serverless functions, or clot inside your program with `open`.
- Clusters of three or more machines, and several engines on each.

The format of the log can still change from one version to the next.
