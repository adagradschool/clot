"""Workflows with mistakes in them, for `sdk_check.py`."""
import dataclasses, os, random as chance, sys, threading, time, uuid as uuids

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

never = clot.signal("never")
flows = []


def flow(act):
    flows.append(clot.workflow(act))


def a(**options):
    """A step called `a`."""
    def named(act):
        act.__name__ = "a"
        return clot.step(**options)(act)
    return named


one = a()(lambda: 1)


@clot.step
def more():
    return 1


@flow
def swallow():
    try:
        never.wait()
    except Exception:
        pass
    more()
    return "carried on"


@flow
def swallow_all():
    try:
        never.wait()
    except:  # noqa: E722
        return "carried on"


@flow
def nested():
    a()(lambda: more())()


@flow
def json():
    return a()(lambda: {"b": (1, None), "é": "☃"})()


@flow
def bug():
    return {}["missing"]


@flow
def step_bug():
    a()(lambda: {}["missing"])()


@flow
def unsure():
    a(once=True)(lambda: 1 / 0)()


@flow
def branches():
    clot.all(*[lambda: (one(), never.wait())] * 8)


@flow
def nothing():
    pass


@flow
def nap():
    clot.sleep("1s")


@flow
def late_nap():
    time.sleep(0.1)
    clot.sleep("1s")


@flow
def slow():
    return a()(lambda: time.sleep(0.2) or "done")()


@flow
def slow_bad():
    def do():
        time.sleep(0.2)
        raise ValueError("who knows")
    return a(once=True, timeout="2s")(do)()


@flow
def slow_beside():
    """The slow step ends while the other branch still keeps the run going."""
    def busy():
        more()
        time.sleep(0.1)
        never.wait()
    clot.all(a()(lambda: time.sleep(0.03) or "done"), busy)


@flow
def fast():
    return one()


# Catching these doesn't help, and no step runs after them.
@flow
def random():
    try:
        return chance.random()
    except:  # noqa: E722
        return more()


@flow
def uuid():
    try:
        return uuids.uuid4()
    finally:
        more()


@flow
def key():
    return clot.key()


@flow
def wait_in_step():
    def do():
        try:
            clot.sleep("1s")
        except:  # noqa: E722
            pass
        return 1
    a()(do)()


@flow
def time_():
    clot.sleep("3 days")


flows[-1].name = "time"


@flow
def not_json():
    a()(lambda: {1, 2})()


@flow
def id():
    return f"{clot.id()} {'true' if clot.now().tzinfo else 'false'}"


# Only here:
@flow
def loop():
    try:
        clot.all(*[lambda: a()(lambda n: n)(n) for n in range(3)])
    except Exception:
        return "caught"


@flow
def loop_well():
    return clot.all(*[lambda n=n: a()(lambda n: n)(n) for n in range(3)])


@flow
def on_purpose():
    return clot.all(*[lambda: one()] * 3)


@flow
def thread():
    t = threading.Thread(target=more)
    t.start()
    t.join()
    return "done"


@dataclasses.dataclass
class Item:
    name: str
    count: int = 1


@flow
def typed(it: Item) -> str:
    return f"{it.name} {it.count}"


@flow
def wrong_answer():
    def do() -> Item:
        return {"name": "tea", "count": "two"}
    return a()(do)()


for bad, why in ((lambda: clot.step(limit=0), "whole number"), (lambda: clot.step(timeout="soon"), "isn't a time"), (lambda: clot.step(lambda: 1), "name")):
    def anything(): pass
    try:
        out = bad()
        out(anything)
        raise SystemExit(f"{why}: nobody minded")
    except ValueError as e:
        assert why in str(e), e
try:
    @clot.workflow
    async def waits(): pass
    raise SystemExit("nobody minded an async workflow")
except TypeError as e:
    assert "plain `def`" in str(e)


@flow
def round_nothing():
    clot.loop(0, lambda n: None)


@flow
def round_async():
    async def later(n): return clot.done(n)
    return clot.loop(0, later)


@flow
def round_not_json():
    return clot.loop(0, lambda n: {1, 2} if n == 0 else object())


@flow
def round_no_function():
    return clot.loop(0, 5)


@flow
def rounds():
    return [clot.loop(0, lambda n: clot.done(n) if n == 3 else n + 1), clot.loop("", lambda s: clot.done())]


clot.serve(flows)
