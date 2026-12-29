"""The workers of `rolling_check.py`. Every version does the same steps under different names, so a workflow that
runs on another version than before gets stuck.

    rolling.py URL VERSION [KIND]        with KIND, it only has that one, and other workers have the other
"""
import os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

URL, VERSION, *ONLY = sys.argv[1:]


def named(name):
    """A step that says its version, and whose name does."""
    def act() -> str: return VERSION
    act.__name__ = f"{VERSION}_{name}"
    return clot.step(act)


charge, pack, ship = map(named, ("charge", "pack", "ship"))
go = clot.signal("go")


@clot.workflow
def kid() -> str:
    clot.sleep("200ms")
    return pack()


@clot.workflow
def order() -> list[str]:
    first = charge()
    child = clot.start(kid, f"{clot.id()}/kid")
    go.wait()
    clot.sleep("300ms")
    return [first, ship(), child.result()]


workflows = {"order": order, "kid": kid}
clot.serve([workflows[k] for k in ONLY or workflows], url=URL.split(","), at_once=2, version=VERSION)
