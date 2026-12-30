"""What an SDK does when the workflow itself is wrong, and how fast it is. Talks to the worker directly.

    sdk_check.py python|typescript|bun
"""
import os, struct, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
LANGUAGE = sys.argv[1]
WORKER = {"python": [sys.executable, f"{HERE}/mistakes.py"], "typescript": ["node", f"{HERE}/mistakes.ts"], "bun": ["bun", f"{HERE}/mistakes.ts"]}[LANGUAGE]
SUSPENDED, SAVING, ENDED, DONE, FAILED, STUCK, RUNNING = 0, 1, 3, 0, 1, 2, 3


def text(s): return struct.pack("<I", len(s.encode())) + s.encode()


def job(kind, begun=False, place=0xFFFFFFFF, unsaved=False, sent=10**18, input=""):
    """A new workflow, or one whose first step `a` was noted as begun and may be done now."""
    fresh = struct.pack("<III", 1, 0, 1) if begun else struct.pack("<I", 0)
    b = struct.pack("<QIQB", 7, place, sent, 0) + fresh + (struct.pack("<III", 1, 0, 0) if unsaved else struct.pack("<I", 0)) + b"\x01" + text("w") + text("") + text(kind) + text(input)
    if begun: b += struct.pack("<BQII", 3, 0, 0, 1) + text("a") + text("") + b"\x00"
    return struct.pack("<I", len(b)) + b


p = subprocess.Popen(WORKER, env={**os.environ, "CLOT_STDIO": "1"}, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE if len(sys.argv) < 3 else None)
assert p.stdout.read(4) == b"ELLO"


def number(): return int.from_bytes(p.stdout.read(4), "little")


assert number() == 0
has = [p.stdout.read(number()).decode() for _ in range(number())]
assert "swallow" in has and "json" in has, has
assert [p.stdout.read(number()).decode() for _ in range(number())] == ["never"]


def hear():
    r = b"\4"
    # On a busy machine, any step can be a slow one. How it ended comes between two replies.
    while r[:1] == b"\4": r = p.stdout.read(int.from_bytes(p.stdout.read(4), "little"))
    (how, detail), status, n = struct.unpack_from("<BQ", r), r[18], int.from_bytes(r[19:23], "little")
    return how, status, r[23:23 + n].decode(), r[23 + n:]


def ask(kind, begun, input=""):
    p.stdin.write(job(kind, begun, input=input))
    p.stdin.flush()
    return hear()


wrong = 0


def expect(kind, how, status, *parts, begun=False, input="", without=None):
    global wrong
    h, s, t, rest = ask(kind, begun, input)
    ok = (h, s) == (how, status) and all(x in t or x.encode() in rest for x in parts) and not (without and text(without) in rest)
    wrong += not ok
    if not ok: print(f"WRONG {LANGUAGE} {kind}: how {h}, status {s}, {t!r}, {rest!r}")


for _ in range(2):  # One mistake mustn't spoil what comes after it.
    expect("swallow", SUSPENDED, RUNNING, without="more")
    expect("swallow_all", SUSPENDED, RUNNING)
    expect("nested", ENDED, STUCK, '"more" is a step inside the step "a"')
    expect("json", ENDED, DONE, '{"b":[1,null],"é":"☃"}')
    expect("bug", ENDED, STUCK, "missing" if LANGUAGE == "python" else "TypeError")
    expect("step_bug", SUSPENDED, RUNNING, "missing" if LANGUAGE == "python" else "undefined")
    expect("unsure", SAVING, RUNNING)
    expect("unsure", ENDED, FAILED, "interrupted at step 1", begun=True)
    expect("nothing", ENDED, DONE)
    expect("no such kind", ENDED, STUCK, "no workflow called")
    expect("random", ENDED, STUCK, "random() in a workflow: call it in a step", without="more")
    expect("uuid", ENDED, STUCK, "in a workflow: call it in a step", without="more")
    expect("key", ENDED, STUCK, "key() only works in a step")
    expect("wait_in_step", ENDED, STUCK, 'sleep() only works in a workflow, and "a" is a step', without="a")
    expect("time", ENDED, STUCK, "3 days", "isn't a time")
    expect("not_json", ENDED, STUCK, 'what "a" returned', "JSON", without="a")
    expect("id", ENDED, DONE, '"w true"')
    expect("round_nothing", ENDED, STUCK, "a round of loop() returned nothing: it has to return the state for the next one")
    expect("round_not_json", ENDED, STUCK, "the state of a loop", "JSON")
    expect("round_no_function", ENDED, STUCK, "loop() takes a state and a function")
    expect("rounds", ENDED, DONE, "[3,null]")
    if LANGUAGE == "python":
        expect("round_async", ENDED, STUCK, "can't be an `async def`")
        expect("loop", ENDED, STUCK, "each of them uses the last n. Write `lambda n=n: …`")
        expect("loop_well", ENDED, DONE, "[0,1,2]")
        expect("on_purpose", ENDED, DONE, "[1,1,1]")
        expect("thread", ENDED, STUCK, "can't use threads", without="more")
        expect("typed", ENDED, DONE, '"tea 2"', input='{"name":"tea","count":2}')
        expect("typed", ENDED, DONE, '"tea 1"', input='{"name":"tea"}')
        expect("typed", ENDED, STUCK, 'the input of typed: count should be an int, not "two"', input='{"name":"tea","count":"two"}')
        expect("typed", ENDED, STUCK, "the input of typed should be an Item with `name`, not {}", input="{}")
        expect("typed", ENDED, STUCK, "the input of typed should be an Item, not null")
        expect("wrong_answer", ENDED, STUCK, 'what "a" returned: count should be an int, not "two"')
    else:
        expect("no_await", ENDED, STUCK, "await")
        if LANGUAGE == "typescript": expect("uuid_by_name", ENDED, STUCK, "in a workflow: call it in a step")
        expect("two_at_once", ENDED, STUCK, "two steps at once")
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
# Sleeps go by the engine's clock, and that goes on while a job waits here and while its steps run. It can also be set back.
def naps(sent, *kinds):
    """When each sleep of a second ends, in seconds after the jobs were sent."""
    p.stdin.write(b"".join(job(k, sent=sent) for k in kinds))
    p.stdin.flush()
    out = []
    for _ in kinds:
        rest = hear()[3]
        at = rest.index(text("sleep 1000000000")) + len(text("sleep 1000000000"))
        n = int.from_bytes(rest[at:at + 4], "little")
        out.append((int(rest[at + 4:at + 4 + n]) - sent) / 1e9)
    return out
start, began = 2 * 10**18, time.monotonic_ns()
def now(): return start + time.monotonic_ns() - began
def close(a, b): return b - 0.002 <= a < b + 0.08
one, late, behind = naps(now(), "nap")[0], *naps(now(), "late_nap", "nap")
back = naps(now() - 3600 * 10**9, "nap")[0]
if not (close(one, 1) and close(late, 1.1) and close(behind, 1.1) and close(back, 1)):
    wrong += 1
    print(f"WRONG {LANGUAGE}: sleeps of a second end after {one}, {late} (behind a step), {behind} (behind another job) and {back} (with the clock set back)")
# A slow step is handed over, and the next job doesn't wait for it. How it ended comes later, by itself.
p.stdin.write(job("slow") + job("fast") + job("slow_bad", begun=True) + job("fast"))
p.stdin.flush()
said, sent = [], time.time()
while len(said) < 6:
    f = p.stdout.read(int.from_bytes(p.stdout.read(4), "little"))
    said.append((f, time.time() - sent))
replies, news = [f for f in said if f[0][0] != 4], [f for f in said if f[0][0] == 4]
ends = {}
for f, _ in news:
    ticket, how, n = struct.unpack_from("<QBI", f, 1)
    ends[ticket] = (how, f[14:14 + n].decode(), struct.unpack_from("<QQ", f, 14 + n))
asks = []
for f, _ in replies[::2]:
    at = f.index(struct.pack("<BQII", 9, 0, 0, 1) + text("a"))
    asks.append(struct.unpack_from("<QQB", f, at + 17 + len(text("a"))))
good = (len(replies) == 4 and [f[0] for f, _ in replies] == [SUSPENDED, ENDED, SUSPENDED, ENDED] and max(t for _, t in replies) < 0.15 and [a[1:] for a in asks] == [(60 * 10**9, 1), (2 * 10**9, 0)]
        and ends[asks[0][0]][:2] == (0, '"done"') and ends[asks[1][0]][0] == 3 and all(0.19 < (e[2][1] - e[2][0]) / 1e9 < 0.3 for e in ends.values()))
if not good: wrong += 1; print(f"WRONG {LANGUAGE}: slow steps: {said}")
# If it ends before the run does, that's only said after the answer that hands it over.
p.stdin.write(job("slow_beside")); p.stdin.flush()
said = [p.stdout.read(int.from_bytes(p.stdout.read(4), "little")) for _ in range(2)]
at = said[0].find(struct.pack("<BQII", 9, 0, 1, 1) + text("a"))
if not (said[0][0] == SUSPENDED and at > 0 and said[1][:1] == b"\4" and said[1][1:9] == said[0][at + 17 + len(text("a")):][:8] and said[1][9] == 0): wrong += 1; print(f"WRONG {LANGUAGE}: a slow step that ends early: {said}")
slow, N, batch, t = 0, 20000, job("fast") * 200, time.time()
for _ in range(N // 200):
    p.stdin.write(batch)
    p.stdin.flush()
    for _ in range(200):
        h, s, answer, rest = hear()
        # The machine can be busy with something else for longer than a moment. Then the worker hands the step over.
        if h == SUSPENDED and struct.pack("<BQII", 9, 0, 0, 1) in rest: slow += 1
        else: assert (h, s, answer) == (ENDED, DONE, "1"), (h, s, answer, rest)
assert slow < 20, slow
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
