# Changes

## Unreleased

- **Python: many slow steps at once no longer stop a worker for good.** With the usual 512 MB, that happened from about 60 on. Now those that don't fit wait for their turn. `--memory` makes room for more.

## 0.1.0, 30 December 2026

The first version.

- Workflows in TypeScript, Python and Blood: steps, signals, sleeps, locks, limits, `all` and `race`, workflows that start others, `patched`, and undoing after a failure or a cancel.
- `loop`, for workflows that go on for ever. It writes down its state every 500 steps, and what was before that goes to disk and never runs again.
- `simulate` tests them against the real engine. It can crash before and after every step.
- The program `clot`: one file for its log, an HTTP API, a dashboard, `dev`, `list`, `show`, `retry` and `patches`, metrics and traces.
- Workers next to the engine, on other machines, in serverless functions, or clot inside your program with `open`.
- Clusters of 3, 5 or 7 machines, and several engines on each.

The format of the log can still change from one version to the next.
