"""The programs of `main.blood`, in Python. With EFFECTS set, `never` and `once` steps leave a line in that file."""
import json, os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

if os.environ.get("FROZEN"):
    # No time passes, so that everyone says the same.
    time.monotonic_ns = lambda: 0
    # So no step is a slow one either.
    clot._Hands._look = lambda self: None

EFFECTS, EDITION = os.environ.get("EFFECTS"), os.environ.get("EDITION", "1")


def leave(kind, n):
    if EFFECTS:
        with open(EFFECTS, "a") as f:
            f.write(f"{kind} {clot.key()}\n")
        # So that a kill can get in between.
        time.sleep(0.01)
    return n


@clot.step
def run(n: int) -> int:
    return leave("run", n)


@clot.step(once=True)
async def never(n: int) -> int:
    return leave("never", n)


@clot.step(limit=2)
def few(n: int) -> int:
    return leave("run", n)


@clot.step
def giveup():
    raise clot.Failure("never")


@clot.step
def sorry(word: str):
    raise clot.Failure("é:x", word)


def failing(name, error, tries, once=False):
    def act():
        raise error
    act.__name__ = f"{name}{tries}"
    return clot.step(tries=tries, once=once)(act)


fails = [failing("fails", ValueError("no ☃"), n) for n in range(1, 5)]
again = [failing("again", clot.NotDone("no ☃"), n, once=True) for n in range(1, 5)]
signals = {n: clot.signal(n, str) for n in "mn"}


def caught(act, how="failed"):
    try:
        return str(act())
    except clot.Failure as e:
        return f"{how} {e.reason}" + ("" if e.data is None else f" ({e.data})")


def steps(program, by):
    return by.join([one(op) for op in program.split(by)])


def may_fail(program):
    """Its last step may be `fail`, or it was cancelled."""
    out = steps(program, ",")
    if "cancelled" in out:
        raise clot.Failure(out)
    return out


def or_broke(act):
    try:
        return act()
    except (clot.Failure, clot.Interrupted):
        return "broke"


def slept(ms):
    clot.sleep(f"{ms}ms")
    return "slept"


def waited(name, ms):
    got = signals[name].wait(f"{ms}ms")
    return "nothing" if got is None else f"got {got}"


def looped(rounds, program):
    def one_more(state):
        if state["at"] == rounds:
            return clot.done(state["out"])
        return {"at": state["at"] + 1, "out": f"{state['out']}<{steps(program, ',')}>"}
    return clot.loop({"at": 0, "out": ""}, one_more)


def locked(name, program):
    with clot.lock(name):
        return steps(program, ",")


def one(op):
    w = op.split(" ")

    def after(n):
        return " ".join(w[n:])

    def inner(comma):
        return after(2).replace("_", " ").replace("~", comma)

    def kid():
        return f"{clot.id()}/{w[1]}"
    match w[0]:
        case "run":
            return str(run(int(w[1])))
        case "never":
            return str(never(int(w[1])))
        case "few":
            return str(few(n=int(w[1])))
        case "once":
            try:
                return str(never(int(w[1])))
            except clot.Interrupted:
                return "unsure"
        case "patch":
            # The code before the change, with it, and after the old way is gone.
            return "old" if EDITION == "0" or EDITION == "1" and not clot.patched(w[1]) else "new"
        case "fails":
            return caught(fails[int(w[1]) - 1])
        case "again":
            return caught(again[int(w[1]) - 1])
        case "giveup":
            return caught(giveup)
        case "sorry":
            return caught(lambda: sorry(w[1]))
        case "sleep":
            return caught(lambda: slept(w[1]))
        case "now":
            return "now" if clot.now().tzinfo else "what?"
        case "progress":
            clot.progress(w[1])
            return "said"
        case "wait":
            return caught(lambda: waited(w[1], w[2]), "rejected")
        case "send":
            return "sent" if clot.get(program, w[1]).send(signals[w[2]], after(3)) else "gone"
        case "child":
            return clot.start(program, kid(), inner(";")).id
        case "cancel":
            clot.get(program, kid()).cancel()
            return "cancelled"
        case "answer":
            return caught(clot.get(program, "nobody" if w[1] == "nobody" else kid()).result)
        case "lock":
            return caught(lambda: locked(w[1], inner(",")))
        case "loop":
            return caught(lambda: looped(int(w[1]), after(2).replace("+", " ").replace("*", ",")))
        case "all":
            return or_broke(lambda: "[" + "|".join(clot.all(*[lambda p=p: may_fail(p) for p in after(1).split("|")])) + "]")
        case "pair":
            return or_broke(lambda: "[" + "|".join(clot.all(*[lambda p=p: may_fail(p) for p in (f"run {w[1]}", "sleep 5")])) + "]")
        case "race":
            return or_broke(lambda: clot.race(*[lambda p=p: may_fail(p) for p in after(1).split("|")]))
        case "failwith":
            raise clot.Failure(after(2), json.loads(w[1]))
        case "fail":
            raise clot.Failure(after(1))
    return "what?"


@clot.workflow
def program(its: str) -> str:
    # Printing is allowed, and mustn't reach the engine.
    print("hello")
    return steps(its, ";")


clot.serve([program])
