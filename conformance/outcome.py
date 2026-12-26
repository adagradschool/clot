"""Compares what clients were told with what really happened."""
import collections, json


def judge(d, count):
    """What went wrong, and how many workflows ended, signals nobody was sure about, and effects too."""
    did = collections.Counter(open(f"{d}/effects").read().split("\n")[:-1])
    lines = [json.loads(x) for x in open(f"{d}/out")]
    wrong, unsure = [], 0
    for n, sent, out, kept, again in lines:
        unsure += sum(ok is None for _, ok in sent)
        # What was acknowledged arrived once and in order. What wasn't may have.
        left, fine = list(kept), True
        for m, ok in sent:
            if left and left[0] == m: left.pop(0)
            elif ok: fine = False
        if left or not fine or any(ok is False for _, ok in sent): wrong.append(f"{n}: sent {sent}, got {kept}")
        if out != ("seven" if n % 10 == 7 else kept): wrong.append(f"{n}: ended with {out}, not {kept}")
        if again: wrong.append(f"{n}: started twice")
        if did[str(n)] > 1 or did[str(n)] + (did[f"{n} unsure"] > 0) == 0: wrong.append(f"{n}: did it {did[str(n)]} times")
    if sorted(x[0] for x in lines) != list(range(count)): wrong.append(f"{len(lines)} of {count} finished")
    return wrong, len(lines), unsure, sum(k.endswith("unsure") for k in did)
