"""A worker that's two workers: every job goes to both, and their replies have to be the same, byte for byte.

    shadow.py REPORT COMMAND A -- COMMAND B        B's replies go to the engine
"""
import os, subprocess, sys

report, words = sys.argv[1], sys.argv[2:]
cut = words.index("--")
both = [subprocess.Popen(c, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env={**os.environ, "FROZEN": "1"}) for c in (words[:cut], words[cut + 1:])]


def frame(f):
    head = f.read(4)
    return head and head + f.read(int.from_bytes(head, "little"))


def differs(job, a, b):
    with open(report, "a") as f:
        f.write(f"DIFFERENT\n job {job!r}\n   A {a!r}\n   B {b!r}\n")


def hello(f):
    """`ELLO`, the version, and the names of its workflows and signals."""
    said = f.read(4) + frame(f)
    for _ in range(2):
        count = f.read(4)
        said += count
        if count != b"\xff" * 4: said += b"".join(frame(f) for _ in range(int.from_bytes(count, "little")))
    return said


hellos = [hello(p.stdout) for p in both]
if hellos[0] != hellos[1]:
    differs(b"", *hellos)
os.write(1, hellos[1])
jobs = 0
while job := frame(sys.stdin.buffer):
    for p in both:
        p.stdin.write(job)
        p.stdin.flush()
    a, b = (frame(p.stdout) for p in both)
    jobs += 1
    if a != b:
        differs(job, a, b)
    sys.stdout.buffer.write(b)
    sys.stdout.buffer.flush()
    with open(report + f".{os.getpid()}", "w") as f:
        f.write(str(jobs))
