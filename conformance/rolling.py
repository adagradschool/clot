"""The workers of `rolling_check.py`. Every version does the same steps under different names, so a workflow that
runs on another version than before gets stuck.

    rolling.py URL VERSION
"""
import os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../sdk/python"))
import clot

URL, VERSION = sys.argv[1:]


def order(ctx, _):
    steps = [ctx.run(f"{VERSION} charge", lambda key: VERSION, retry="safe")]
    kid = ctx.start("kid", "kid", "")
    steps.append(ctx.wait("go"))
    ctx.sleep(0.3)
    steps.append(ctx.run(f"{VERSION} ship", lambda key: VERSION, retry="safe"))
    steps.append(ctx.answer(kid))
    return " ".join(steps)


def kid(ctx, _):
    ctx.sleep(0.2)
    return ctx.run(f"{VERSION} pack", lambda key: VERSION, retry="safe")


clot.connect({"order": order, "kid": kid}, URL.split(","), at_once=2, version=VERSION)
