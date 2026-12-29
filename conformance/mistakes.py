"""Workflows with mistakes in them, for `sdk_check.py`."""
import os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot


def swallow(ctx, _):
    try:
        ctx.wait("never comes")
    except Exception:
        pass
    ctx.run("more", lambda key: 1, retry="safe")
    return "carried on"


def swallow_all(ctx, _):
    try:
        ctx.wait("never comes")
    except BaseException:
        return "carried on"


def nested(ctx, _):
    ctx.run("a", lambda key: ctx.run("b", lambda key: 1, retry="safe"), retry="safe")


def outer(ctx, _):
    ctx.all([lambda own: ctx.now()])


def json(ctx, _):
    return ctx.run("a", lambda key: {"b": (1, None), "é": "☃"}, retry="safe")


def late_nap(ctx, _):
    ctx.run("a", lambda key: time.sleep(0.1), retry="safe")
    ctx.sleep(1)


clot.serve({
    "swallow": swallow, "swallow all": swallow_all, "nested": nested, "outer": outer, "json": json,
    "bug": lambda ctx, _: {}["missing"],
    "step bug": lambda ctx, _: ctx.run("a", lambda key: {}["missing"], retry="safe"),
    "no retry": lambda ctx, _: ctx.run("a", lambda key: 1, retry="perhaps"),
    "unsure": lambda ctx, _: ctx.run("a", lambda key: 1 / 0, retry="never"),
    "branches": lambda ctx, _: ctx.all([lambda own: (own.run("a", lambda key: 1, retry="safe"), own.wait("never comes"))] * 8),
    "nothing": lambda ctx, _: None,
    "nap": lambda ctx, _: ctx.sleep(1),
    "late nap": late_nap,
    "fast": lambda ctx, _: ctx.run("a", lambda key: 1, retry="safe"),
})
