"""What an SDK does when the workflow itself is wrong, and how fast it is. Talks to the worker directly.

    sdk_check.py python|typescript|bun
"""
import os, struct, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
LANGUAGE = sys.argv[1]
WORKER = {"python": [sys.executable, f"{HERE}/mistakes.py"], "typescript": ["node", f"{HERE}/mistakes.ts"], "bun": ["bun", f"{HERE}/mistakes.ts"]}[LANGUAGE]
SUSPENDED, SAVING, ENDED, DONE, FAILED, STUCK, RUNNING = 0, 1, 3, 0, 1, 2, 3


def text(s): return struct.pack("<I", len(s.encode())) + s.encode()


def job(kind, begun=False, place=0xFFFFFFFF, unsaved=False):
    """A new workflow, or one whose first step `a` was noted as begun and may be done now."""
    fresh = struct.pack("<III", 1, 0, 1) if begun else struct.pack("<I", 0)
    b = struct.pack("<QIQB", 7, place, 10**18, 0) + fresh + (struct.pack("<III", 1, 0, 0) if unsaved else struct.pack("<I", 0)) + b"\x01" + text("w") + text("") + text(kind) + text("")
    if begun: b += struct.pack("<BQII", 3, 0, 0, 1) + text("a") + text("") + b"\x00"
    return struct.pack("<I", len(b)) + b


p = subprocess.Popen(WORKER, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE if len(sys.argv) < 3 else None)
assert p.stdout.read(4) == b"ELLO"


def hear():
    r = p.stdout.read(int.from_bytes(p.stdout.read(4), "little"))
    (how, detail), status, n = struct.unpack_from("<BQ", r), r[18], int.from_bytes(r[19:23], "little")
    return how, status, r[23:23 + n].decode(), r[23 + n:]


def ask(kind, begun):
    p.stdin.write(job(kind, begun))
    p.stdin.flush()
    return hear()


wrong = 0


def expect(kind, how, status, *parts, begun=False):
    global wrong
    h, s, t, rest = ask(kind, begun)
    ok = (h, s) == (how, status) and all(x in t or x.encode() in rest for x in parts)
    wrong += not ok
    if not ok: print(f"WRONG {LANGUAGE} {kind}: how {h}, status {s}, {t!r}, {rest!r}")


for _ in range(2):  # One mistake mustn't spoil what comes after it.
    expect("swallow", SUSPENDED, RUNNING)
    expect("swallow all", SUSPENDED, RUNNING)
    expect("nested", ENDED, STUCK, "one step at a time")
    expect("outer", ENDED, STUCK, "one step at a time")
    expect("json", ENDED, DONE, '{"b":[1,null],"é":"☃"}')
    expect("bug", ENDED, STUCK, "missing" if LANGUAGE == "python" else "TypeError")
    expect("step bug", SUSPENDED, RUNNING, "missing" if LANGUAGE == "python" else "undefined")
    expect("no retry", ENDED, STUCK, "retry")
    expect("unsure", SAVING, RUNNING)
    expect("unsure", ENDED, FAILED, "interrupted at step 1", begun=True)
    expect("nothing", ENDED, DONE)
    expect("no such kind", ENDED, STUCK, "no workflow called")
    if LANGUAGE != "python":
        expect("no await", ENDED, STUCK, "await")
        expect("two at once", ENDED, STUCK, "one step at a time")
# What led to a step isn't saved yet, so it waits. Then the worker is told to carry on, with nothing new.
p.stdin.write(job("unsure", begun=True, place=3, unsaved=True))
p.stdin.flush()
waited = hear()
p.stdin.write(struct.pack("<IQIQB", 21, 7, 3, 10**18, 1))
p.stdin.flush()
went_on = hear()
if waited[:2] != (SAVING, RUNNING) or went_on[:2] != (ENDED, FAILED):
    wrong += 1
    print(f"WRONG {LANGUAGE}: an unsaved lane: {waited}, then {went_on}")
N, batch, t = 20000, job("fast") * 200, time.time()
for _ in range(N // 200):
    p.stdin.write(batch)
    p.stdin.flush()
    for _ in range(200):
        h, s, answer, _ = hear()
        assert (h, s, answer) == (ENDED, DONE, "1")
rate = N / (time.time() - t)
# A run that stops is dropped, and nothing may hold on to it.
def megabytes(): return int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4 // 1024
batch, sizes = job("branches") * 100, []
for i in range(300):
    p.stdin.write(batch)
    p.stdin.flush()
    for _ in range(100): hear()
    if i in (99, 299): sizes.append(megabytes())
if sizes[1] > sizes[0] + 60: wrong += 1; print(f"WRONG {LANGUAGE} keeps runs that are over: {sizes} MB after 10,000 and 30,000")
p.stdin.close()
if p.wait(5) != 0: wrong += 1; print(f"WRONG exit code {p.returncode}")
print(f"{LANGUAGE}: {'mistakes are handled' if not wrong else f'{wrong} WRONG'}; {rate:.0f} one-step workflows a second in one process")
sys.exit(bool(wrong))
