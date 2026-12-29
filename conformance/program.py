"""The programs of `main.blood`, in Python. With EFFECTS set, `never` and `once` steps leave a line in that file."""
import os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

if os.environ.get("FROZEN"):
    # No time passes, so that everyone says the same.
    time.monotonic_ns = lambda: 0

URL, EFFECTS = os.environ.get("SLOW_SERVER", ""), os.environ.get("EFFECTS")
EDITION = os.environ.get("EDITION", "1")


def leave(line):
    if EFFECTS:
        with open(EFFECTS, "a") as f:
            f.write(line + "\n")
        # So that a kill can get in between.
        time.sleep(0.01)


def quick(attempts):
    return clot.Backoff(first=0.001, factor=3, longest=0.02, attempts=int(attempts))


def refuse(kind, *why):
    raise kind(*why)


def caught(do):
    try:
        return do()
    except clot.Failure as e:
        return f"failed {e.reason}" + (f" ({e.data})" if e.data else "")


def steps(ctx, program, by):
    return by.join(step(ctx, op) for op in program.split(by))


def kid(ctx, w):
    """What the child `w[1]` with the key `w[2]` is called."""
    return f"@{w[2]}//{ctx.id}/{w[1]}" if len(w) > 2 and w[2] else f"{ctx.id}/{w[1]}"


def branch(program):
    def run(ctx):
        return steps(ctx, program, ",")
    return run


def may_fail(program):
    """Its last step may be `fail`, or it was cancelled."""
    def run(ctx):
        out = steps(ctx, program, ",")
        if "cancelled" in out:
            raise clot.Failure(out)
        return out
    return run


def step(ctx, op):
    w = op.split(" ")
    match w[0]:
        case "run":
            return str(ctx.run(op, lambda key: (leave(f"run {key}"), int(w[1]))[1], retry="safe"))
        case "never":
            return str(ctx.run(op, lambda key: (leave(f"never {key}"), int(w[1]))[1], retry="never"))
        case "once":
            try:
                return str(ctx.run(op, lambda key: (leave(f"never {key}"), int(w[1]))[1], retry="never"))
            except clot.Interrupted:
                return "unsure"
        case "patch":
            # The code before the change, with it, and after the old way is gone.
            if EDITION == "0" or EDITION == "1" and not ctx.patched(w[1]):
                return "old"
            return "new"
        case "fails":
            return caught(lambda: ctx.run(op, lambda key: refuse(ValueError, "no ☃"), retry="safe", backoff=quick(w[1])))
        case "again":
            return caught(lambda: ctx.run(op, lambda key: refuse(clot.NotDone, "no ☃"), retry="never", backoff=quick(w[1])))
        case "giveup":
            return caught(lambda: ctx.run(op, lambda key: refuse(clot.Failure, "never"), retry="safe"))
        case "sleep":
            return caught(lambda: ctx.sleep(int(w[1]) / 1000) or "slept")
        case "wait":
            try:
                got = ctx.wait(w[1], timeout=int(w[2]) / 1000)
            except clot.Failure as e:
                return f"rejected {e.reason}"
            return "nothing" if got is None else f"got {got}"
        case "send":
            return "sent" if ctx.send(w[1], w[2], " ".join(w[3:])) else "gone"
        case "put":
            ctx.set(w[1], " ".join(w[2:]))
            return "put"
        case "get":
            got = ctx.get(w[1])
            return "none" if got is None else got
        case "remove":
            ctx.remove(w[1])
            return "removed"
        case "clear":
            ctx.clear()
            return "cleared"
        case "values":
            return "&".join(f"{name}={value}" for name, value in ctx.values().items())
        case "sorry":
            return caught(lambda: ctx.run(op, lambda key: refuse(clot.Failure, "é:x", w[1]), retry="safe"))
        case "child":
            return ctx.start(w[1], "program", " ".join(w[3:]).replace("_", " ").replace("~", ";"), key=w[2])
        case "later":
            return ctx.start(w[2], "program", " ".join(w[4:]).replace("_", " ").replace("~", ";"), key=w[3], after=int(w[1]) / 1000)
        case "cancel":
            return "cancelled" if ctx.cancel(kid(ctx, w)) else "gone"
        case "answer":
            return caught(lambda: ctx.answer(kid(ctx, w)))
        case "fetch":
            r = ctx.fetch(f"{URL}/{w[1]}/x", method="POST", body="hé", retry=w[2], backoff=quick(w[3]))
            return {"got": f"{r.status} {r.body}", "other": f"other {r.status}"}.get(r.kind, r.kind)
        case "all":
            out = ctx.all_settled([branch(b) for b in " ".join(w[1:]).split("|")])
            return "[" + "|".join("broke" if isinstance(o, Exception) else o for o in out) + "]"
        case "race":
            try:
                return ctx.race([may_fail(b) for b in " ".join(w[1:]).split("|")])
            except (clot.Failure, clot.Interrupted):
                return "broke"
        case "any":
            try:
                return ctx.any([may_fail(b) for b in " ".join(w[1:]).split("|")])
            except clot.Failure:
                return "none"
        case "good":
            try:
                return "|".join(ctx.all_good([may_fail(b) for b in " ".join(w[1:]).split("|")]))
            except (clot.Failure, clot.Interrupted):
                return "bad"
        case "failwith":
            raise clot.Failure(" ".join(w[2:]), w[1])
        case "fail":
            raise clot.Failure(" ".join(w[1:]))
    return "what?"


# Printing is allowed, and mustn't reach the engine.
clot.serve({"program": lambda ctx, program: (print("hello"), steps(ctx, program, ";"))[1]})
