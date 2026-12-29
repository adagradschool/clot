"""What the HTTP API can do and the SDKs don't: keys and their values, limits on workflows, starting over."""
import json, os, sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sdk", "python"))
import clot


class Raw:
    """`raw("PUT", "workflows", "w1", kind="order", key="k", body=...)` gives the answer, or `None` if there's no such thing. It finds the leader and tries
    again like the client does, and raises the same."""

    def __init__(self, urls, token=None):
        self.engine = clot.Client(urls, token=token)._engine

    def __call__(self, method, *path, body="", **query):
        status, text = self.engine.call(method, list(path), {k.rstrip("_"): str(v) for k, v in query.items() if v not in (None, "")}, body, 404)
        return None if status == 404 else json.loads(text)
