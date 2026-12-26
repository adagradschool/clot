# Restate's benchmark, on one machine

[restatedev/durable-execution-benchmark](https://github.com/restatedev/durable-execution-benchmark)
(Apache 2.0), with its load generator unchanged, against clot and one Restate 1.8.2 server.

```sh
bench/setup.sh
bench/run.py max clot w1b 8000      # the highest rate it holds
bench/run.py at restate w1b 100     # latency at one rate
```

## Results, 26 December 2026

The highest rate held for 30 s, in workflows a second, on 4 cores shared with the load generator.

| Workload | Clot | Clot, isolated | Restate |
|---|---|---|---|
| W1a: 3 steps in a row | 18,000 | 20,250 | 1,392 |
| W1b: 10 steps in a row | 18,000 | 15,000 | 562 |
| W3a: 8 steps side by side | 20,250 | 20,250 | 1,012 |
| W3b: 8 branches of 3 steps | 15,000 | 11,250 | 250 |
| W4: 8 child workflows of 3 steps | 12,000 | 5,000 | 200 |
| A1: keyed counters, 100,000 keys | 17,000 | 12,000 | 1,012 |

"Isolated" runs the workflows in 3 worker processes (`WORKERS=3`). Where it looks as fast or faster,
that's the load generator's limit and noise: the same work takes more CPU that way.

For A1, every counter was compared with what was acknowledged: clot at 17,000 a second, isolated at
12,000, Restate at 500. Clot's numbers are the highest rates checked that way, not its limits.

## Read this before quoting them

- **They aren't the same kind of system.** Clot runs compiled workflows inside the engine, or
  in its own worker processes over pipes. Restate calls Node.js processes over HTTP, which can be on
  other machines, and uses most of its CPU here.
- **Clot has no replication.** Restate is made for clusters, and ran here as a single node with default settings.
- **The load generator was often clot's limit**, so clot's numbers are mostly lower bounds.
- **The runs are short.** The real benchmark holds each rate for 10 minutes, with a full-size cluster.
  These numbers can't be compared with its published ones.
- **W4's children run in the same process in clot.** The benchmark wants a separate pool.
- Flushes on this machine take about 0.13 ms. A slower disk would hurt clot's latency more.

Not run: W2, soak and overload tests, and the failover tests, which need several machines.
