# Security

**To report a hole, use "Report a vulnerability" in the Security tab of this repository**, not an issue. It's private.

Clot is a prototype, so only the newest version gets fixes.

## What it protects, and what it doesn't

- **Without `CLOT_TOKEN`, only programs on the same machine get in**, and any of them can do everything. Web pages can't, other than the dashboard.
- **With it, whoever has the token can do everything**: start, read, change and end any workflow, and connect as a worker.
- **There's no TLS.** Put a proxy that has it in front if anything leaves the machine. Between the machines of a cluster, everything is encrypted, with `CLOT_SECRET`.
- **Inputs, answers and signals are on disk as they are**, and `clot show`, the dashboard and the logs of `clot dev` print them. Read passwords and keys inside a step, and pass ids instead of private data.
- **Workers aren't a sandbox.** They run as the same user as the engine, so only run code that you trust.
- **HTTP calls that the engine makes for a workflow** go to public addresses over HTTPS only, unless `--allow-private` or `--allow-http` says otherwise. Their TLS is Blood's own, which its authors call unaudited, so make calls with secrets in a step, in your own program.
