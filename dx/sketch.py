"""The same sketch as sketch.ts, in Python. Not for use.

    CLOT_ENGINE=./clot-server python3 dx/sketch.py
"""
import contextvars
import functools
import hashlib
import json
import os
import sys
import tempfile
from random import random  # Before anything could guard it.

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sdk", "python"))
import clot  # noqa: E402

_place = contextvars.ContextVar("place", default=None)


def _within(ctx, act, *input):
    before = _place.set(ctx)
    try:
        return act(*input)
    finally:
        _place.reset(before)


def step(act):
    @functools.wraps(act)
    def call(*input):
        ctx = _place.get()
        if ctx is None:
            return act(*input)
        if ctx == "step":
            raise RuntimeError(f"{act.__name__} is a step inside a step")
        what = hashlib.sha256(json.dumps(input).encode()).hexdigest()[:12]
        return ctx.run(f"{act.__name__} {what}", lambda key: _within("step", act, *input), retry="safe")
    return call


def workflow(act):
    return lambda ctx, input: _within(ctx, act, json.loads(input))


# ---- What a user writes

emails = []


@step
def charge(id, qty):
    return {"txn": f"t-{qty}"}


@step
def email(id):
    emails.append(id)


@workflow
def good(item):
    receipt = charge(item["id"], item["qty"])
    email("good")
    return receipt["txn"]


@workflow
def hidden(item):
    id = random()
    charge(id, item["qty"])
    email(id)


# ---- Does it work?

with tempfile.TemporaryDirectory() as dir, clot.open(os.path.join(dir, "s.log"), {"good": good, "hidden": hidden}) as c:
    book = {"id": "Dune", "qty": 1}
    c.start("good", "good", book)
    print("good:", c.result("good", 5))
    emails.clear()
    caught = 0
    for i in range(40):
        c.start(f"hidden-{i}", "hidden", book)
        try:
            c.result(f"hidden-{i}", 5)
        except clot.Stuck:
            caught += 1
    print(f"hidden: stopped {caught} of 40, emails sent: {len(emails)}")
    email("plain")
    print("a step outside a workflow just runs:", emails[-1])
