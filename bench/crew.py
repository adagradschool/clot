#!/usr/bin/env python3
"""Kills real workers and the real engine at random, then checks what's left.

    bench/crew.py ./clot-bench [ROUNDS] [WORKFLOWS]

Each workflow sends one email that must never be repeated. In every round the engine is killed
several times, and its workers more often. At the end every workflow must be finished, no email
sent twice, and nobody told "sent" about an email that wasn't.
"""
import collections, os, random, re, signal, subprocess, sys, tempfile, time

program = os.path.abspath(sys.argv[1])
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 10
count = int(sys.argv[3]) if len(sys.argv) > 3 else 20000


def children(pid):
    try:
        return [int(c) for c in open(f"/proc/{pid}/task/{pid}/children").read().split()]
    except FileNotFoundError:
        return []


def one_round(seed):
    rng = random.Random(seed)
    engines = workers = 0
    with tempfile.TemporaryDirectory() as folder:
        sent = open(folder + "/sent", "ab")
        while True:
            engine = subprocess.Popen([program, "mail", str(count)], cwd=folder, stdout=open(folder + "/out", "wb"), stderr=sent)
            ends = time.time() + rng.uniform(0.02, 0.4) if engines < 8 else time.time() + 60
            while engine.poll() is None and time.time() < ends:
                time.sleep(rng.uniform(0.001, 0.02))
                crew = children(engine.pid)
                if crew and workers < 200:
                    try:
                        os.kill(rng.choice(crew), signal.SIGKILL)
                        workers += 1
                    except ProcessLookupError:
                        pass
            if engine.poll() is None:
                engine.kill()
                engines += 1
                engine.wait()
                if engines > 8:
                    return f"seed {seed}: never finished"
                continue
            if engine.returncode != 0:
                return f"seed {seed}: the engine ended with {engine.returncode}"
            break
        emails = collections.Counter(re.findall(r"^m\d+$", open(folder + "/sent").read(), re.M))
        said = dict(re.findall(r"^(m\d+) .*?(sent|unsure|Stuck|Running|Failed)", open(folder + "/out").read(), re.M))
    twice = [m for m, n in emails.items() if n > 1]
    lies = [m for m, s in said.items() if s == "sent" and emails[m] != 1]
    odd = [m for m, s in said.items() if s not in ("sent", "unsure")]
    if len(said) != count or twice or lies or odd:
        return f"seed {seed}: {len(said)} known, sent twice {twice[:3]}, not sent {lies[:3]}, not finished {[(m, said[m]) for m in odd[:3]]}"
    unsure = [m for m, s in said.items() if s == "unsure"]
    print(f"seed {seed}: ok. {engines} engines and {workers} workers killed, {len(unsure)} unsure, of which {sum(emails[m] for m in unsure)} were sent")


bad = [b for b in map(one_round, range(rounds)) if b]
print("\n".join(bad) if bad else "all ok")
sys.exit(bool(bad))
