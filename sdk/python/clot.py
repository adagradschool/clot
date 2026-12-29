"""Write clot workflows in Python. No packages needed.

    import clot

    def order(ctx, item):
        charge = ctx.run("charge", lambda key: pay(item, key), retry="safe")
        if ctx.wait("approval", timeout=3600) != "yes":
            ctx.run("refund", lambda key: refund(charge, key), retry="safe")
            raise clot.Failure("not approved")
        return "shipped"

    clot.serve({"order": order})

A workflow runs again from the top whenever there's something to do, and every step it already did is
answered from its history. So all it does to the outside, and all it learns from there, has to go
through `ctx`. The engine starts this program and talks to it as PROTOCOL.md says. With `connect` instead of
`serve`, you start it yourself, on any machine that can reach the engine.
"""
import contextvars as _contextvars
import dataclasses as _dataclasses
import hmac as _hmac
import http.client as _http
import json as _json
import os as _os
import random as _random
import re as _re
import signal as _signal
import secrets as _secrets
import selectors as _selectors
import socket as _socket
import ssl as _ssl
import struct as _struct
import subprocess as _subprocess
import sys as _sys
import threading as _threading
import time as _time
import traceback as _traceback
import urllib.parse as _urls

__all__ = ["serve", "connect", "lend", "on_lambda", "on_request", "Cluster", "Failure", "Cancelled", "Interrupted", "NotDone", "Backoff", "Response", "Result", "Context", "Client", "Stuck", "Refused", "Unsure"]

FOREVER = 2**63 - 1
_NOWHERE = 0xFFFFFFFF
_BEGUN, _DONE, _LOST, _ASKED, _WAITING, _FAILED, _CANCELLED, _PATCHED, _POSTED, _AWAY = range(10)
_SUSPENDED, _SAVING, _DIVERGED, _ENDED = range(4)


class Failure(Exception):
    """It can't be done, and trying again won't help. A workflow that raises this ends as failed.

    `data` is for whoever looks into it with code. It's kept as text: what isn't text already, as JSON."""

    def __init__(self, reason="", data=""):
        super().__init__(reason)
        self.reason, self.data = str(reason), _as_text(data)

    def _text(self):
        """As one text. Most have no data, and then it's just the reason."""
        r = self.reason
        return f"\1{len(r.encode())}:{r}{self.data}" if self.data or r.startswith("\1") else r


def _failure(text):
    size, colon, rest = text[1:].partition(":")
    rest = rest.encode()
    if not text.startswith("\1") or not colon or not (size.isascii() and size.isdigit()) or int(size) > len(rest):
        return Failure(text)
    try:
        return Failure(rest[:int(size)].decode(), rest[int(size):].decode())
    except UnicodeDecodeError:
        return Failure(text)


class Cancelled(Failure):
    """The workflow was asked to stop. It's a `Failure`, so whatever undoes things after one works for this too."""

    def __init__(self, reason="cancelled"):
        super().__init__(reason)


class Interrupted(Exception):
    """A `never` step was cut off, and nobody knows whether it happened."""

    def __init__(self, step):
        super().__init__(f"interrupted at step {step}")


class NotDone(Exception):
    """Raise this in a `never` step if it surely didn't happen. Then it can be tried again."""


class _Stop(BaseException):
    """Ends a run that has to wait. Not an `Exception`, so `except Exception` lets it through."""


class _Gone(BaseException):
    """This thread was in a step for longer than a moment, so another one goes on with the workflow. See `_Hands`."""


class _Misuse(BaseException):
    """A mistake that trying again won't fix, so `run` mustn't catch it."""


def _ns(seconds):
    return round(seconds * 1000000) * 1000


class Backoff:
    """How long to wait between attempts, in seconds: `first`, then `factor` times as long each time, up
    to `longest`. `attempts` counts the first one too; `None` is no limit."""

    def __init__(self, first=0.1, factor=2, longest=60, attempts=None):
        self.first, self.factor, self.longest = _ns(first), int(factor), _ns(longest)
        self.attempts = 2**64 - 1 if attempts is None else int(attempts)

    def _after(self, n, key):
        longest = max(self.longest, 0)
        ns, factor = min(max(self.first, 0), longest), min(self.factor, 1000000)
        for _ in range(1, n):
            if ns == 0 or factor <= 1 or ns >= longest:
                break
            ns = longest if ns > longest // factor else ns * factor
        return ns - _crc32c(f"{key} {n}".encode()) % (ns // 2 + 1)


_USUAL, _MINUTE = Backoff(), _ns(60)


class Response:
    """How a call went. `kind` is `got`, `other` (it answered, but not with text), `not sent` (it certainly
    didn't happen) or `unsure` (it may have)."""

    def __init__(self, kind, status=0, body="", reason=""):
        self.kind, self.status, self.body, self.reason = kind, status, body, reason

    def __repr__(self):
        return f"Response({self.kind!r}, status={self.status}, body={self.body!r}, reason={self.reason!r})"


class Result:
    """How another workflow ended: its answer in `text`, or if `failed`, the reason, and in `data` what came with it."""

    def __init__(self, failed, text, data=""):
        self.failed, self.text, self.data = failed, text, data


class _Entry:
    __slots__ = ("what", "answer", "state", "fresh", "tries")

    def __init__(self, what, answer, state, tries=0):
        self.what, self.answer, self.state, self.fresh, self.tries = what, answer, state, False, tries


class _Lane:
    __slots__ = ("history", "last")

    def __init__(self, last=0):
        self.history, self.last = [], last


class _Desk:
    """One workflow: what the engine said about it, and what happened since."""

    def __init__(self):
        self.lanes, self.inbox, self.values = [_Lane()], [], {}
        self.count = self.saved = 0
        self.pending, self.asks = bytearray(), bytearray()
        self.asked, self.stop, self.cancelled = 0, None, False
        # What it's part of, if it's traced.
        self.trace, self.clock = "", None
        # Counts runs, so that a thread that was left behind can't change anything later.
        self.run, self.hands = 0, None
        # The asks that hand steps over, and how many. They stay when the run is done over.
        self.handed, self.handed_count = bytearray(), 0

    @property
    def now(self):
        """What time it is at the engine, in nanoseconds."""
        return _time.monotonic_ns() + self.clock.ahead

    def took(self, lane, step, began):
        """From when to when it was busy with a step, on the engine's clock, if anyone wants to know. Belongs right before the
        step itself."""
        if self.trace and int(self.trace[53:], 16) & 1:
            self.pending += _struct.pack("<BIIQQ", 58, lane, step, began + self.clock.ahead, self.now)

    def change(self, tag, lane, step, what, *rest):
        """Applies a record, the way the engine will, and sends it along."""
        self.pending += _entry(tag, lane, step, what)
        if tag == 3:
            self.pending += _text(rest[0]) + bytes([rest[1]])
        elif tag == 4:
            self.pending += _text(rest[0])
        elif tag == 8:
            self.pending += _struct.pack("<I", rest[0])
        elif tag == 10:
            self.pending += _text(rest[0]) + _text(rest[1])
        elif tag == 45:
            self.pending += _text(rest[0])
        elif tag == 13:
            self.pending += _text(rest[0]) + _struct.pack("<Q", rest[1])
        self.apply(tag, lane, step, what, *rest)

    def apply(self, tag, lane, step, what, *rest):
        self.count += 1
        if tag == 3:
            self.write(lane, step, what, rest[0], rest[1])
        elif tag == 4:
            at = next(i for i, m in enumerate(self.inbox) if m[0] == rest[0])
            _, payload, bad = self.inbox.pop(at)
            self.write(lane, step, what, ("!" if bad else "+") + payload, _DONE)
        elif tag == 8:
            last = self.lanes[lane].last
            self.write(lane, step, what, str(len(self.lanes)), _DONE)
            self.lanes += [_Lane(last) for _ in range(rest[0])]
        elif tag == 10:
            self.write(lane, step, what, "", _DONE)
            if self.key:
                self.values[rest[0]] = rest[1]
        elif tag in (45, 46):
            self.write(lane, step, what, "", _DONE)
            if tag == 45:
                self.values.pop(rest[0], None)
            else:
                self.values.clear()
        elif tag == 13:
            self.write(lane, step, what, rest[0], _WAITING)
            self.lanes[lane].history[step - 1].tries = rest[1]

    def write(self, lane, step, what, answer, state):
        history = self.lanes[lane].history
        if step <= len(history):
            history[step - 1] = _Entry(what, answer, state, history[step - 1].tries)
        else:
            history.append(_Entry(what, answer, state))
        self.lanes[lane].last = self.count

    def ask(self, tag, lane, step, what, rest):
        self.asked += 1
        self.asks += _entry(tag, lane, step, what) + rest

    def reply(self, status, text):
        how, detail = self.stop or (_ENDED, 0)
        fresh = [(n, i + 1) for n, l in enumerate(self.lanes) for i, e in enumerate(l.history) if e.fresh and e.state == _BEGUN]
        out = _struct.pack("<BQ", how, detail) + b"\x06" + _struct.pack("<QB", 0, status) + _text(text)
        out += _struct.pack("<I", len(fresh)) + b"".join(_struct.pack("<II", *p) for p in fresh)
        return out + _struct.pack("<I", self.asked) + self.asks + self.pending


# ---- OpenTelemetry, if this program has it. If nobody has imported it, nothing is traced here, so it isn't imported for that.

def _otel():
    return _sys.modules.get("opentelemetry.trace")


def _running_trace():
    """What the program is in the middle of, as a W3C `traceparent`."""
    t = _otel()
    its = t and t.get_current_span().get_span_context()
    return f"00-{its.trace_id:032x}-{its.span_id:016x}-{its.trace_flags:02x}" if its and its.is_valid else None


class _Within:
    """Does it as a part of this `traceparent`. The engine reports that span itself, so what's put in place here only has its name."""

    def __init__(self, traceparent):
        self.of = traceparent

    def __enter__(self):
        self.token, t = None, self.of and _otel()
        if t:
            its = t.SpanContext(int(self.of[3:35], 16), int(self.of[36:52], 16), True, t.TraceFlags(int(self.of[53:], 16)))
            self.context = _sys.modules["opentelemetry.context"]
            self.token = self.context.attach(t.set_span_in_context(t.NonRecordingSpan(its)))

    def __exit__(self, *_):
        if self.token is not None:
            self.context.detach(self.token)


class Context:
    """What a workflow uses to do things that last."""

    def __init__(self, desk, lane=0, knows=False, past=False):
        # Whoever started this branch has gone on after it ended.
        self._past = past
        # It has been told that it's cancelled. That follows from its history.
        self._knows = knows
        self._desk, self._lane, self._step, self._busy, self._run = desk, lane, 0, False, desk.run
        # It's inside a step right now.
        self._inside = False
        #: The workflow's id.
        self.id = desk.id

    @property
    def traceparent(self):
        """For OpenTelemetry: what everything done here is part of, as a W3C `traceparent`. Inside a step it's that step, and
        otherwise the workflow. `None` if it isn't traced. `ctx.fetch` and workflows started from here pass it on by themselves."""
        t = self._desk.trace
        if not t:
            return None
        name = f"{t[3:35]} {self.id} {self._lane} {self._step}" if self._inside else f"{t[3:35]} {self.id}"
        return f"00-{t[3:35]}-{_hash(name.encode(), 0) or 1:016x}-{t[53:]}"

    # ---- Steps

    def run(self, what, do, *, retry, backoff=None, timeout=60):
        """Does `do(key)` once and remembers what it returned, which has to fit in JSON.

        If a crash gets in between, `retry="safe"` does it again: use that if repeating is harmless, or if
        whoever does it can spot the repeat by `key`. With `retry="never"` you get `Interrupted`.

        If `do` raises, it's tried again after a while. `Failure` ends that at once. A `never` step is only
        tried again after `NotDone`; anything else could mean that it happened, so that's `Interrupted` too.

        After `timeout` seconds it's tried again like after any error, or with `never` it's `Interrupted`. Nothing can stop what
        `do` has begun, so the old try may still end. While it takes long, this process does other things in other threads."""
        never, backoff, limit = _never(retry), backoff or _USUAL, _MINUTE if timeout == 60 else _ns(timeout)
        if limit <= 0:
            raise _Misuse("a step's timeout has to be more than 0")
        e = self._begin(what, never)
        if e is not None:
            return _json.loads(e)
        self._busy = self._inside = True
        hands, step = self._desk.hands, _Step(self._lane, self._step, self._key(), what, never, backoff, limit)
        hands.enter(step)
        why = None
        try:
            with _Within(self.traceparent):
                got = do(step.key)
            how, text = 0, _json.dumps(got, ensure_ascii=False, separators=(",", ":"))
        except Failure as e:
            how, text, why = 2, e._text(), e
        except Exception as e:
            how, text, why = (3, "", e) if never and not isinstance(e, NotDone) else (1, str(e) or type(e).__name__, e)
        except BaseException as e:
            if hands.back(step):
                raise
            how, text, why = 4, str(e) or type(e).__name__, e
        if not hands.back(step):
            hands.ended(step, how, text, why)
            raise _Gone()
        self._busy = self._inside = False
        if how != 1:
            self._desk.took(self._lane, self._step, step.began)
        if how == 1:
            self._again(what, text, backoff, type(why).__name__)
        if how == 2:
            self._give_up(what, text)
        if how == 3:
            self._set(what, "", _LOST)
            raise Interrupted(self._step) from why
        self._set(what, text, _DONE)
        # What a later run gets too.
        return _json.loads(text)

    def sleep(self, seconds):
        ns = _ns(seconds)
        due = int(self._record(f"sleep {ns}", str(self._desk.now + ns)))
        if self._desk.now < due:
            self._rest(due)

    def wait(self, name, timeout=None):
        """The next signal called `name`, or `None` after `timeout` seconds. `Failure` if it was rejected."""
        d, ns = self._desk, FOREVER if timeout is None else _ns(timeout)
        what = f"wait {name} {ns}"
        if not self._advance(what):
            self._set(what, str(FOREVER if ns >= FOREVER - d.now else d.now + ns), _BEGUN)
        if self._entry().state != _DONE:
            due = int(self._entry().answer)
            if any(m[0] == name for m in d.inbox):
                d.change(4, self._lane, self._step, what, name)
            elif d.now < due:
                self._rest(due)
            else:
                self._set(what, "-", _DONE)
        got = self._entry().answer
        if got.startswith("!"):
            raise Failure(got[1:])
        return got[1:] if got.startswith("+") else None

    def send(self, to, name, payload="", *, key=""):
        """Signals another workflow, exactly once. `False` if it isn't running. If it was started with a key, say which."""
        to = _with_key(to, key)
        payload = _as_text(payload)
        what = f"send {to} {name} {payload}"
        if not self._advance(what):
            self._ask(1, to, _text(name) + _text(payload))
        self._hear_first()
        return self._entry().answer == "sent"

    def start(self, name, kind, input="", *, key="", after=0, pool=""):
        """Starts another workflow, exactly once, and gives its id. Those with the same `key` run one at a time, and it's in
        their id. With `after`, it only begins after that many seconds. With `pool`, limits for that pool count for it,
        and not those for its kind."""
        id = self._child_id(name, kind, key)
        if not self._advance(f"call {id} {kind}"):
            when = _struct.pack("<Q", self._desk.now + _ns(after) if after > 0 else 0) if after > 0 or pool else b""
            self._ask(8 if pool else 5 if when else 2, id,
                      _text(key) + _text(kind) + _text(_as_text(input)) + when + (_text(pool) if pool else b""))
        return id

    def _child_id(self, name, kind, key):
        """Before a child's key was in its id, it was called like one without. If that's what's written down, it still is."""
        old = f"{self.id}/{name}"
        if not key:
            return old
        history, at = self._desk.lanes[self._lane].history, self._step
        while at < len(history) and history[at].state == _PATCHED:
            at += 1
        return old if at < len(history) and history[at].what == f"call {old} {kind}" else f"@{_escaped(key)}//{old}"

    def cancel(self, id, *, key=""):
        """Cancels another workflow, as `Client.cancel` does. `False` if it isn't running."""
        id = _with_key(id, key)
        if not self._advance(f"cancel {id}"):
            self._ask(6, id, b"")
        self._hear_first()
        return self._entry().answer == "sent"

    def result(self, id, *, key=""):
        """Waits for a workflow to end. The id that `start` gave has the key in it already."""
        id = _with_key(id, key)
        if not self._advance(f"result {id}"):
            self._ask(7 if self._cancelled() else 3, id, b"")
        if self._entry().state == _POSTED:
            self._rest(FOREVER)
        got = self._entry().answer
        if got.startswith("+"):
            return Result(False, got[1:])
        why = _failure(got[1:] if got.startswith("-") else "no such workflow")
        return Result(True, why.reason, why.data)

    def answer(self, id, *, key=""):
        """The same, but if that one failed, so does this."""
        r = self.result(id, key=key)
        if r.failed:
            raise Failure(r.text, r.data)
        return r.text

    def get(self, name):
        """A value that belongs to this workflow's key, or `None`."""
        what = f"get {name}"
        if not self._advance(what):
            v = self._desk.values.get(name)
            self._set(what, "-" if v is None else "+" + v, _DONE)
        got = self._entry().answer
        return got[1:] if got.startswith("+") else None

    def set(self, name, value):
        value = _as_text(value)
        what = f"put {name} {value}"
        if not self._advance(what):
            self._desk.change(10, self._lane, self._step, what, name, value)

    def values(self):
        """All values that belong to this workflow's key, in the order they were first set."""
        t = _split(self._record("values", _join_texts([x for v in self._desk.values.items() for x in v])))
        return dict(zip(t[::2], t[1::2]))

    def remove(self, name):
        what = f"remove {name}"
        if not self._advance(what):
            self._desk.change(45, self._lane, self._step, what, name)

    def clear(self):
        """Removes all values that belong to this workflow's key."""
        if not self._advance("clear values"):
            self._desk.change(46, self._lane, self._step, "clear values")

    def now(self):
        """Seconds since 1970, the same on every run."""
        return int(self._record("now", str(self._desk.now // 1000000))) / 1000

    def random(self):
        """At least 0 and less than 1, the same on every run."""
        return float(self._record("random", repr(_random.random())))

    def fetch(self, url, *, retry, method="GET", headers=None, body="", timeout=30, most_bytes=1048576, backoff=None):
        """An HTTP call that the engine makes, so this process is free meanwhile. It carries an
        `Idempotency-Key` that's the same on every try. One attempt, unless you give a `backoff`."""
        never, b, limit = _never(retry), backoff or Backoff(attempts=1), _ns(timeout)
        what = f"fetch {method} {url}"
        if self._advance(what):
            e = self._entry()
            if e.state == _DONE:
                return _response(e.answer)
            self._stopped_for_good(e)
            if e.state == _WAITING and self._desk.now < _due(e):
                if not self._cancelled():
                    self._halt(_SUSPENDED, _due(e))
                # It isn't tried again. The workflow learns what's known about this one, and that it's cancelled
                # when it waits for something else.
                known = b"unsure" if e.answer.split(" ")[1].startswith("+") else b"not sent"
                self._set(what, b"".join(b"%d:%b" % (len(t), t) for t in (known, b"cancelled")).decode(), _DONE)
                return _response(self._entry().answer)
        texts = [method, url, str(limit), str(most_bytes), body]
        for name, value in (headers or {}).items():
            texts += [name, value]
        request = _join_texts(texts).encode()
        rest = _struct.pack("<I", len(request)) + request + _struct.pack("<QBQQQQ", limit, 0 if never else 1, b.first, b.factor, b.longest, b.attempts)
        self._ask(4, what, rest)

    # ---- Side by side

    def all(self, branches):
        """Runs functions side by side, each with a context of its own. While one waits, the others carry on.
        Gives their answers, or raises the first one's `Failure` or `Interrupted` once all of them ended."""
        out = self.all_settled(branches)
        for o in out:
            if isinstance(o, Exception):
                raise o
        return out

    def all_settled(self, branches):
        """The same, with the exceptions among the answers."""
        branches = list(branches)
        first, worst, any_knows, out = self._split(len(branches)), None, self._knows, []
        for i, branch in enumerate(branches):
            ended, stop, knows = self._branch(first + i, branch)
            out += ended
            worst, any_knows = _worse(worst, stop), any_knows or knows
        self._join(worst, any_knows, first, len(branches))
        return out

    def race(self, branches):
        """Runs functions side by side until the first one ends, and gives its answer or raises its exception.
        The others stop where they are, and nothing cleans up after them. A workflow that one of them started or
        waited for goes on, unless you cancel it."""
        branches = list(branches)
        if not branches:
            raise _Misuse("a race needs someone in it")
        first = self._contest(f"first of {len(branches)}", lambda o: True, branches)[0]
        if isinstance(first, Exception):
            raise first
        return first

    def any(self, branches):
        """The same, but until the first one ends well. If none of them does, that's `Failure`."""
        branches = list(branches)
        first = self._contest(f"first good of {len(branches)}", lambda o: not isinstance(o, Exception), branches)
        if not first:
            raise Failure("none of them ended well")
        return first[0]

    def all_good(self, branches):
        """Runs functions side by side until the first one fails, and raises its exception. Then the others stop
        where they are, as in `race`. Otherwise gives everyone's answers."""
        branches, out = list(branches), []

        def failed(o):
            if not isinstance(o, Exception):
                out.append(o)
            return isinstance(o, Exception)
        for bad in self._contest(f"first bad of {len(branches)}", failed, branches):
            raise bad
        return out

    def _contest(self, what, wins, branches):
        """Runs branches until `wins` says so, and gives a list with that one. Empty if they all ended without."""
        first, worst, any_knows = self._split(len(branches)), None, self._knows
        # Once it's decided, only the winner runs again, to get at its answer.
        winner, history = None, self._desk.lanes[self._lane].history
        if self._step < len(history):
            # If they all ended and none of them won, that isn't written down. Running them again shows it.
            if history[self._step].what == what:
                winner = int(history[self._step].answer)
            elif history[self._step].what.startswith("first "):
                self._halt(_DIVERGED, self._step + 1)
        for i, branch in enumerate(branches):
            if winner not in (None, i):
                continue
            ended, stop, knows = self._branch(first + i, branch)
            worst, any_knows = _worse(worst, stop), any_knows or knows
            if not ended or not wins(ended[0]):
                continue
            self._record(what, str(i))
            self._join(None, knows, first + i, 1)
            return ended
        self._join(worst, any_knows, first, len(branches))
        return []

    def _split(self, count):
        """Gives the number of the first branch's lane."""
        what = f"split {count}"
        if not self._advance(what):
            self._desk.change(8, self._lane, self._step, what, count)
        return int(self._entry().answer)

    def _branch(self, lane, branch):
        past = self._past or len(self._desk.lanes[self._lane].history) > self._step
        own, ended, self._busy = Context(self._desk, lane, self._knows, past), [], True
        try:
            ended = [branch(own)]
        except (Failure, Interrupted) as e:
            ended = [e]
        except _Stop:
            pass
        self._busy, stop, self._desk.stop = False, self._desk.stop, None
        return [] if stop else ended, stop, own._knows

    def _join(self, stop, knows, first, count):
        """What comes next depends on everything that these lanes did."""
        if stop:
            self._halt(*stop)
        self._knows, lanes = knows, self._desk.lanes
        lanes[self._lane].last = max([lanes[self._lane].last] + [l.last for l in lanes[first:first + count]])

    # ---- Inside

    def _entry(self):
        return self._desk.lanes[self._lane].history[self._step - 1]

    def _key(self):
        return f"{self.id}#{self._step}" if self._lane == 0 else f"{self.id}#{self._lane}.{self._step}"

    def _halt(self, how, detail=0):
        self._desk.stop = (how, detail)
        raise _Stop()

    def _cancelled(self):
        return self._desk.cancelled and not self._knows

    def _give_in(self, what):
        """Tells the workflow that it's cancelled, instead of waiting. Only once, so it can wait while it cleans up."""
        self._set(what, "cancelled", _CANCELLED)
        self._knows = True
        raise Cancelled()

    def _hear_first(self):
        """Another engine was asked, and hasn't answered yet. Being cancelled changes nothing about that."""
        if self._entry().state == _POSTED:
            self._halt(_SUSPENDED, FOREVER)

    def _rest(self, until):
        """Has nothing to do before then."""
        if self._cancelled():
            self._give_in(self._entry().what)
        self._halt(_SUSPENDED, until)

    def _advance(self, what):
        """Moves to the next step. `True` if it has been here before."""
        if self._run != self._desk.run:
            raise _Gone()
        if self._desk.stop:
            raise _Stop()
        if self._busy:
            raise _Misuse("one step at a time: inside `run` or a branch, this context can't be used")
        self._step += 1
        history = self._desk.lanes[self._lane].history
        # The code doesn't ask for these changes any more.
        while self._step <= len(history) and history[self._step - 1].state == _PATCHED:
            self._step += 1
        if self._step > len(history):
            return False
        if history[self._step - 1].what != what:
            self._halt(_DIVERGED, self._step)
        if history[self._step - 1].state == _CANCELLED:
            self._knows = True
            raise Cancelled()
        return True

    def patched(self, name):
        """Changes the code of a workflow while some of them run. `True` for those that hadn't come this far, and
        from then on it stays that way. `False` for those that did something else here:

            if ctx.patched("ask first"): new_way() else: old_way()

        Once no workflow from before is left, take out the call and the old way. Don't use the same name twice."""
        if self._run != self._desk.run:
            raise _Gone()
        if self._desk.stop:
            raise _Stop()
        if self._busy:
            raise _Misuse("one step at a time: inside `run` or a branch, this context can't be used")
        what, history, at = f"patched {name}", self._desk.lanes[self._lane].history, self._step
        while at < len(history) and history[at].state == _PATCHED:
            at += 1
            if history[at - 1].what == what:
                self._step = at
                return True
        # It did something else here, or this branch had ended and what came after it depends on what it said.
        if at < len(history) or self._past:
            return False
        self._step = at + 1
        self._set(what, "", _PATCHED)
        return True

    def _set(self, what, answer, state):
        self._desk.change(3, self._lane, self._step, what, answer, state)

    def _record(self, what, first):
        if not self._advance(what):
            self._set(what, first, _DONE)
        return self._entry().answer

    def _ask(self, tag, what, rest):
        self._desk.ask(tag, self._lane, self._step, what, rest)
        self._halt(_SUSPENDED, FOREVER)

    def _settle(self):
        """Nothing may reach the outside before everything that led to it is on disk."""
        if self._desk.lanes[self._lane].last > self._desk.saved:
            self._halt(_SAVING)

    def _fresh(self, what):
        self._set(what, "", _BEGUN)
        self._entry().fresh = True

    def _until_due(self, e):
        if self._desk.now < _due(e):
            self._rest(_due(e))

    def _stopped_for_good(self, e):
        if e.state == _LOST:
            raise Interrupted(self._step)
        if e.state == _FAILED:
            raise _failure(e.answer)

    def _begin(self, what, never):
        """The recorded answer, or `None` to do it now."""
        if self._advance(what):
            e = self._entry()
            if e.state == _DONE:
                return e.answer
            self._stopped_for_good(e)
            if e.state == _AWAY:
                self._halt(_SUSPENDED, FOREVER)
            if e.state == _ASKED:
                self._halt(_DIVERGED, self._step)
            if e.state == _BEGUN:
                self._settle()
                if not never or e.fresh:
                    e.fresh = False
                    return None
                self._set(what, "", _LOST)
                raise Interrupted(self._step)
            self._until_due(e)
        if never:
            self._fresh(what)
        self._settle()
        return None

    def _again(self, what, why, backoff, kind):
        d, history = self._desk, self._desk.lanes[self._lane].history
        tries = 1 + (history[self._step - 1].tries if self._step <= len(history) else 0)
        if tries >= backoff.attempts:
            self._give_up(what, why)
        if self._cancelled():
            self._give_in(what)
        wait = backoff._after(tries, f"{self.id}#{self._lane}.{self._step}")
        due = FOREVER if wait > FOREVER - d.now else d.now + wait
        # Or a mistake in the code would be tried for ever, and nobody would know.
        print(f"clot: {self._key()} {what}, attempt {tries}: {kind}: {why}. Again in {wait / 1e9:.1f} s", file=_sys.stderr)
        d.change(13, self._lane, self._step, what, f"{due} -{why}", tries)
        self._halt(_SUSPENDED, due)

    def _give_up(self, what, why):
        self._set(what, why, _FAILED)
        raise _failure(why) from None


# ---- Bytes


def _never(retry):
    if retry not in ("safe", "never"):
        raise ValueError('retry has to be "safe" or "never"')
    return retry == "never"


def _due(entry):
    """When a step that failed is due again."""
    return int(entry.answer.split(" ")[0])


def _as_text(value):
    """Text goes as it is, and anything else as JSON."""
    return value if isinstance(value, str) else _json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _text(s):
    b = s.encode()
    return _struct.pack("<I", len(b)) + b


def _entry(tag, lane, step, what):
    return _struct.pack("<BQII", tag, 0, lane, step) + _text(what)


def _worse(a, b):
    """Which of two stops the whole run ends with."""
    if not a or not b:
        return a or b
    for how in (_DIVERGED, _SAVING):
        for x in (a, b):
            if x[0] == how:
                return x
    return b if b[1] < a[1] else a


def _join_texts(texts):
    return b"".join(b"%d:%b" % (len(t), t) for t in (x.encode() for x in texts)).decode()


def _split(text):
    data, at, t = text.encode(), 0, []
    while at < len(data):
        colon = data.index(b":", at)
        end = colon + 1 + int(data[at:colon])
        t.append(data[colon + 1:end].decode())
        at = end
    return t


def _response(text):
    t = _split(text)
    if t[0] == "got":
        return Response("got", int(t[1]), t[2])
    return Response("other", int(t[1])) if t[0] == "other" else Response(t[0], reason=t[1])


def _crc_table():
    for n in range(256):
        for _ in range(8):
            n = n >> 1 ^ (0x82F63B78 if n & 1 else 0)
        yield n


_CRC = tuple(_crc_table())


def _crc32c(data):
    c = 0xFFFFFFFF
    for b in data:
        c = _CRC[(c ^ b) & 255] ^ c >> 8
    return c ^ 0xFFFFFFFF


class _Reader:
    def __init__(self, data):
        self.data, self.at = data, 0

    def take(self, form):
        out = _struct.unpack_from("<" + form, self.data, self.at)
        self.at += _struct.calcsize("<" + form)
        return out if len(out) > 1 else out[0]

    def text(self):
        n = self.take("I")
        self.at += n
        return self.data[self.at - n:self.at].decode()

    def places(self):
        return [self.take("II") for _ in range(self.take("I"))]


def _unpack(r):
    d = _Desk()
    fresh, unsaved = r.places(), r.places()
    if r.take("B") != 1:
        raise ValueError("a job starts with its workflow")
    d.id, d.key, d.kind, d.input = r.text(), r.text(), r.text(), r.text()
    while r.at < len(r.data):
        tag = r.take("B")
        if tag in (2, 12):
            r.take("Q")
            d.inbox.append((r.text(), r.text(), tag == 12))
        elif tag == 11:
            r.text()
            name = r.text()
            d.values[name] = r.text()
        elif tag == 16:
            r.take("Q")
            d.cancelled = True
        elif tag == 57:
            r.take("Q")
            d.trace = r.text()
        else:
            _, lane, step = r.take("QII")
            what = r.text()
            if tag == 3:
                d.apply(tag, lane, step, what, r.text(), r.take("B"))
            elif tag == 8:
                d.apply(tag, lane, step, what, r.take("I"))
            elif tag == 13:
                d.apply(tag, lane, step, what, r.text(), r.take("Q"))
            else:
                raise ValueError(f"record {tag} is new to this version")
    for l in d.lanes:
        l.last = 0
    for lane, _ in unsaved:
        d.lanes[lane].last = d.count + 1
    for lane, step in fresh:
        d.lanes[lane].history[step - 1].fresh = True
    return d


class _Clock:
    """What time it is at the engine. A job says when it was sent, but it may have waited here behind others, and steps take
    time too. Without counting that, a sleep after them would end too soon. The job that waited least knows best."""

    def __init__(self):
        self.ahead, self.sent, self.read = None, 0, 0

    def hear(self, sent):
        read = _time.monotonic_ns()
        fresh = sent - read
        # Clocks don't run at exactly the same speed, so what was known only holds for a while. And jobs come in order, so if
        # this was sent earlier than the last one, the engine's clock was set back.
        self.ahead = fresh if self.ahead is None or sent < self.sent else max(fresh, self.ahead - (read - self.read) // 4096)
        self.sent, self.read = sent, read


class _Step:
    """A step that's under way."""
    __slots__ = ("lane", "step", "key", "what", "never", "backoff", "limit", "began", "ticket", "away", "told", "end")

    def __init__(self, lane, step, key, what, never, backoff, limit):
        self.lane, self.step, self.key, self.what, self.never, self.backoff, self.limit = lane, step, key, what, never, backoff, limit
        self.began, self.ticket, self.away, self.told, self.end = _time.monotonic_ns(), 0, False, False, None


class _Hands:
    """Runs what the engine sends, one workflow after the other. A step that takes longer than a moment doesn't hold up the others:
    a second thread, which is always looking, then takes over. It hands the step over to the engine, runs the workflow again to
    see what else there is to do, and goes on with the next one. The first thread only finishes its step. So as long as
    steps are quick, everything stays in one thread, and nothing has to change hands."""

    MOMENT = 0.005

    def __init__(self, workflows, send, tally=None):
        self.workflows, self.send, self.tally = workflows, send, tally
        self.desks, self.clock, self.desk = {}, _Clock(), None
        # When the workflow that's running began, for `_Line.look`.
        self.since = None
        self.lock, self.step = _threading.Lock(), None
        self.away, self.untold, self.news, self.tickets, self.first = {}, [], [], 0, FOREVER
        self.awake, self.asleep = _threading.Event(), False
        self.over, self.why = _threading.Event(), None
        self.context = _contextvars.copy_context()
        self.hears, self.wakes = _os.pipe()
        _os.set_blocking(self.hears, False)
        _os.set_blocking(self.wakes, False)

    def work(self, loop):
        """Runs `loop`, which gives jobs to `run`, until it returns. That may be in another thread by then."""
        self.loop = loop
        _threading.Thread(target=self._look, daemon=True).start()
        try:
            self._go()
            self.over.wait()
        finally:
            self.over.set()
            self.awake.set()
        if self.why:
            raise self.why

    def _go(self, first=None):
        try:
            if first:
                first()
            self.loop()
        except _Gone:
            return
        except BaseException as e:
            self.why = e
        self.over.set()

    def run(self, job):
        r = _Reader(job)
        who, place, sent, carry_on = r.take("QIQB")
        self.clock.hear(sent)
        if carry_on:
            d = self.desks[place]
            d.pending, d.asks, d.asked, d.stop = bytearray(), bytearray(), 0, None
            # The job before may have said that some lanes weren't saved. That's over, even if nothing was added since.
            for lane in d.lanes:
                lane.last = 0
        else:
            d = _unpack(r)
            if place != _NOWHERE:
                self.desks[place] = d
        d.saved, d.clock, d.hands, d.handed, d.handed_count = d.count, self.clock, self, bytearray(), 0
        self.desk = d
        if self.tally:
            self.tally.start()
        self._run()

    def _run(self):
        d, self.since = self.desk, _time.monotonic()
        d.run += 1
        try:
            if d.kind not in self.workflows:
                raise LookupError(f"no workflow called {d.kind!r}")
            out = self.workflows[d.kind](Context(d), d.input)
            status, text = 0, _as_text("" if out is None else out)
        except _Stop:
            status, text = 3, ""
        except (Failure, Interrupted) as e:
            status, text = 1, e._text() if isinstance(e, Failure) else str(e)
        except (Exception, _Misuse) as e:
            # A mistake in the code. Set aside, so that it can be fixed and tried again.
            _traceback.print_exc()
            status, text, d.stop = 2, str(e) if isinstance(e, _Misuse) else f"{type(e).__name__}: {e}", None
        if d.stop:
            status, text = 3, ""
        out = d.reply(status, text)
        self.since = None
        # Before the next one starts, because that might be the last thing this process does.
        self.send(_struct.pack("<I", len(out)) + out)
        if self.tally:
            self.tally.did(1)
        if self.untold:
            # Only now does the engine know about them.
            with self.lock:
                for s in self.untold:
                    s.told = True
                    if s.end:
                        self._close(s)
                self.untold = []
            self.tell()

    # ---- Steps that go on by themselves

    def enter(self, step):
        self.step = step
        if self.asleep:
            self.awake.set()

    def back(self, step):
        """`False` if someone else has taken over."""
        with self.lock:
            if step.away:
                return False
            self.step = None
            return True

    def _look(self):
        seen, quiet = None, 0
        while not self.over.is_set():
            s = self.step
            if s and s is seen:
                with self.lock:
                    if self.step is not s:
                        continue
                    self.step, s.away, self.tickets = None, True, self.tickets + 1
                    s.ticket = self.tickets
                    self.away[s.ticket] = s
                    self.untold.append(s)
                    self.first = min(self.first, s.began + s.limit)
                if self.tally:
                    self.tally.step(1)
                _threading.Thread(target=self._look, daemon=True).start()
                self.context.copy().run(self._go, lambda: self._take_over(s))
                return
            seen, quiet = s, 0 if s else quiet + 1
            now = _time.monotonic_ns()
            if now >= self.first:
                self._too_late(now)
            if quiet < 200:
                # The next branches are waiting for this one.
                _time.sleep(0.001 if s and s.lane else self.MOMENT)
                continue
            self.awake.clear()
            self.asleep = True
            if not self.step:
                self.awake.wait(None if self.first == FOREVER else max(self.first - now, 0) / 1e9)
            self.asleep, quiet = False, 0

    def _take_over(self, s):
        d = self.desk
        # Whatever the other thread still does with it counts for nothing.
        d.run += 1
        history = d.lanes[s.lane].history
        if s.step > len(history) or history[s.step - 1].state != _BEGUN:
            d.change(3, s.lane, s.step, s.what, "", _BEGUN)
        history[s.step - 1].state = _AWAY
        b = s.backoff
        d.handed += _entry(9, s.lane, s.step, s.what) + _struct.pack("<QQBQQQQ", s.ticket, s.limit, 0 if s.never else 1, b.first, b.factor, b.longest, b.attempts)
        d.handed_count += 1
        # The rest is asked again.
        d.asks, d.asked, d.stop = bytearray(d.handed), d.handed_count, None
        self._run()

    def _too_late(self, now):
        with self.lock:
            late = [s for s in self.away.values() if not s.end and s.began + s.limit <= now]
            self.first = min((s.began + s.limit for s in self.away.values() if not s.end and s not in late), default=FOREVER)
        for s in late:
            self.ended(s, 3 if s.never else 1, "" if s.never else f"it took longer than {s.limit / 1e9:g} s", None)

    def ended(self, s, how, text, why):
        """Only the first time counts: a step can still end after it took too long."""
        text = _text(text)
        with self.lock:
            if s.end:
                return
            s.end = _struct.pack("<BQB", 4, s.ticket, how) + text + _struct.pack("<QQ", s.began + self.clock.ahead, _time.monotonic_ns() + self.clock.ahead)
            if s.told:
                self._close(s)
        if how != 0:
            print(f"clot: {s.key} {s.what}: {type(why).__name__ + ': ' + str(why) if why else 'it took too long'}", file=_sys.stderr)
        try:
            _os.write(self.wakes, b".")
        except (BlockingIOError, OSError):
            pass

    def _close(self, s):
        del self.away[s.ticket]
        self.news.append(s.end)
        if self.tally:
            self.tally.step(-1)

    def tell(self):
        """Sends how steps ended. Only for the thread that runs workflows, because a connection can't be shared."""
        if self.news:
            with self.lock:
                news, self.news = self.news, []
            self.send(b"".join(_struct.pack("<I", len(n)) + n for n in news))

    def close(self):
        # Steps that are still going may want to say something later. So nobody else may get this number.
        with self.lock:
            hears, self.hears = self.hears, None
        if hears is not None:
            _os.close(hears)


class _Inbox:
    """What came in, cut into frames."""

    def __init__(self, have=b""):
        self.have, self.at = bytearray(have), 0

    def add(self, data):
        if self.at:
            del self.have[:self.at]
            self.at = 0
        self.have += data

    def take(self):
        """The next frame, or `None` if it isn't all there."""
        if len(self.have) - self.at < 4:
            return None
        size = int.from_bytes(self.have[self.at:self.at + 4], "little")
        if len(self.have) - self.at - 4 < size:
            return None
        self.at += 4 + size
        return bytes(self.have[self.at - size:self.at])


def _hello(version, some=None):
    """How a worker says that it's here, and which version of the workflows it has. If it only wants some of them, also which."""
    version = _os.environ.get("CLOT_VERSION", "") if version is None else version
    if not version and some is None:
        return b"ELLO"
    name = version.encode()
    if len(name) > 200 or any(b < 33 or b == 127 for b in name):
        raise ValueError(f"{version!r} can't be a version: at most 200 bytes, without spaces")
    if some is None:
        return b"ELLV" + _struct.pack("<I", len(name)) + name
    if not 0 < len(some) <= 1000:
        raise ValueError("a partial worker needs at least one workflow, and at most 1000")
    kinds = [kind.encode() for kind in some]
    hello = b"ELLK" + _struct.pack("<I", len(name)) + name + _struct.pack("<I", len(kinds)) + b"".join(_struct.pack("<I", len(k)) + k for k in kinds)
    if len(hello) > 1 << 20:
        raise ValueError("the names of these workflows are too long")
    return hello


def serve(workflows, version=None, partial=False):
    """Runs workflows for the engine that started this program, until it goes away. `workflows` maps each kind to a function that gets
    a `Context` and the input, and returns the answer.

    `version` says which version of the code this is, for example its commit. If it isn't given, it's CLOT_VERSION.
    A workflow stays with the version that it began on, so give it another name whenever the workflows change.

    `partial` says that other workers have other workflows, so this one only wants those it has. Then all of them have to say
    this, because one that doesn't gets every workflow. One that no worker has waits until there is one, also if its name is only a typo."""
    hello = _hello(version, workflows if partial else None)
    # Anything else that prints would garble what the engine hears, so that goes to stderr.
    hears, says = _os.dup(0), _os.dup(1)
    _os.dup2(2, 1)
    nothing = _os.open(_os.devnull, _os.O_RDONLY)
    _os.dup2(nothing, 0)
    _os.close(nothing)
    _say(says, hello)
    inbox, hands, ready = _Inbox(), _Hands(workflows, lambda data: _say(says, data)), _selectors.DefaultSelector()
    ready.register(hears, _selectors.EVENT_READ)
    ready.register(hands.hears, _selectors.EVENT_READ)

    def loop():
        while True:
            while job := inbox.take():
                hands.run(job)
            hands.tell()
            # If no step goes on by itself, none can begin to while this waits.
            for fd in [key.fd for key, _ in ready.select()] if hands.away or hands.news else (hears,):
                data = _os.read(fd, 1 << 20)
                if fd == hears:
                    if not data:
                        return
                    inbox.add(data)

    hands.work(loop)
    _sys.stderr.flush()


def _say(to, data):
    data = memoryview(data)
    while data:
        try:
            data = data[_os.write(to, data):]
        except BrokenPipeError:
            _sys.exit(0)  # The engine is gone, and it has all that matters.


_PROTOCOL = "clot-worker-1"
# Instead of a length: "still here", and "I won't start on anything I haven't answered".
_HERE, _GOODBYE = b"\0\0\0\0", b"\xff\xff\xff\xff"


_P1, _P2, _P3, _P4, _P5 = 0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9, 0x85EBCA77C2B2AE63, 0x27D4EB2F165667C5
_LOW = (1 << 64) - 1


def _hash(b, seed):
    """XXH64."""
    def turn(n, by):
        n &= _LOW
        return (n << by | n >> (64 - by)) & _LOW

    def mix(total, v):
        return turn(total + v * _P2, 31) * _P1 & _LOW

    h, at = seed + _P5, 0
    if len(b) >= 32:
        v = [seed + _P1 + _P2, seed + _P2, seed, seed - _P1]
        while at + 32 <= len(b):
            v = [mix(n, int.from_bytes(b[at + 8 * i:at + 8 * i + 8], "little")) for i, n in enumerate(v)]
            at += 32
        h = turn(v[0], 1) + turn(v[1], 7) + turn(v[2], 12) + turn(v[3], 18)
        for n in v:
            h = ((h & _LOW) ^ mix(0, n)) * _P1 + _P4
    h = h + len(b) & _LOW
    while at + 8 <= len(b):
        h = turn(h ^ mix(0, int.from_bytes(b[at:at + 8], "little")), 27) * _P1 + _P4 & _LOW
        at += 8
    if at + 4 <= len(b):
        h = turn(h ^ int.from_bytes(b[at:at + 4], "little") * _P1 & _LOW, 23) * _P2 + _P3 & _LOW
        at += 4
    for c in b[at:]:
        h = turn(h ^ c * _P5 & _LOW, 11) * _P1 & _LOW
    h = (h ^ h >> 33) * _P2 & _LOW
    h = (h ^ h >> 29) * _P3 & _LOW
    return h ^ h >> 32


def _home_of(path, key, engines):
    """Which engine has it, if there are several. This only saves a detour: whichever machine is asked knows where to go."""
    def with_key(k):
        return "@" + k.replace("%", "%25").replace("/", "%2F")
    own = path[1].split("/")[0]
    if path[0] == "keys":
        own = with_key(path[1])
    elif key and not path[1].startswith(with_key(key) + "/"):
        own = with_key(key)
    return _hash(own.encode(), 1) % engines


class _Where:
    """Where the engine is. Any machine of a cluster says which one leads. If there are several engines, each has its own leader."""

    def __init__(self, urls, token=None):
        self._headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._looks, self._looking = {}, _threading.Lock()
        self.all = [u.rstrip("/") for u in ([urls] if isinstance(urls, str) else urls)]
        for u in self.all:
            at = _urls.urlsplit(u)
            if at.scheme not in ("http", "https") or not at.hostname:
                raise ValueError(f"{u!r} isn't the address of an engine")
        if not self.all:
            raise ValueError("there's no address")
        self.ats = {}  # For each engine, where it was last.

    def at(self, engine=0):
        return self.ats.get(engine, self.all[0])

    def gone(self, at, engine=0):
        """Whether the machine at `at` is gone while another one works. One that lost its power never closes a connection, so
        whoever hears nothing asks this. A slow one still says that it's there,
        and it gets enough time for that from the other side of the world."""
        if len(self.all) < 2:
            return False
        # The others wait for whoever asks first.
        with self._looking:
            when, gone = self._looks.get((engine, at), (0, False))
            if not when or _time.monotonic() - when > 1:
                gone = self._ask(at, engine) is None and any((self._ask(u, engine) or {}).get("leader") for u in self.all if u != at)
                self._looks[engine, at] = _time.monotonic(), gone
            return gone

    def _ask(self, url, engine):
        at, c = _urls.urlsplit(url), None
        try:
            c = (_http.HTTPSConnection if at.scheme == "https" else _http.HTTPConnection)(at.hostname, at.port, timeout=2)
            c.request("GET", at.path + "/health" + (f"?engine={engine}" if engine else ""), headers=self._headers)
            said = c.getresponse().read()
            return _json.loads(said)
        except ValueError:
            return {}
        except (OSError, _http.HTTPException):
            return None
        finally:
            if c:
                c.close()

    def next(self, at, engine=None):
        """Where to try after `at`. Without an `engine`, nobody remembers it. A machine that was gone just now is left out, because
        it takes seconds to find that out again."""
        # Someone else may have found it meanwhile.
        if engine is not None and self.at(engine) != at:
            return self.at(engine)
        first = self.all.index(at) + 1 if at in self.all else 0
        others = [u for u in self.all[first:] + self.all[:first] if u != at] or self.all
        when = lambda u: self._looks.get((engine or 0, u), (0, False))
        found = next((u for u in others if not when(u)[1] or _time.monotonic() - when(u)[0] > 10), others[0])
        if engine is not None:
            self.ats[engine] = found
        return found

    def follow(self, at, to, target, engine=None):
        """After `at` has said to go to `to` for `target`. Gives where that is, and what to ask for there: another machine may need to
        know what this one said. The token goes along, so never to an unsafe place."""
        path, its = target.split("?")[0], (to or "").split("?")[0]
        if not to or not its.endswith(path) or not to.startswith("https://" if at.startswith("https:") else ("http://", "https://")):
            return None
        base = its[:len(its) - len(path)]
        if engine is not None:
            self.ats[engine] = base
        return base, to[len(base):]


def _stay_awake(s):
    """If the other side has forgotten this connection, and the network lost the only packet that said so, nobody would ever hear it.
    So while nothing comes, the system asks every second."""
    s.setsockopt(_socket.SOL_SOCKET, _socket.SO_KEEPALIVE, 1)
    # Not every system has these.
    for name, value in (("TCP_KEEPIDLE", 2), ("TCP_KEEPALIVE", 2), ("TCP_KEEPINTVL", 1), ("TCP_KEEPCNT", 15)):
        if hasattr(_socket, name):
            s.setsockopt(_socket.IPPROTO_TCP, getattr(_socket, name), value)


class _Moved(Exception):
    pass


def connect(workflows, url="http://127.0.0.1:7878", token=None, at_once=1, version=None, ahead=None, partial=False):
    """Runs workflows for an engine somewhere else, until this program is told to stop.

    For a cluster, give a list with the addresses of all its machines.

    It connects again whenever the connection breaks. It only raises if the engine says no. On SIGTERM and
    SIGINT it finishes the steps it's on, and then returns. Call it from the main thread.

    `at_once` is how many workflows to run at the same time, each in a thread with its own connection. More
    than one helps if they wait inside `run` steps. But if one crashes this process, the engine can't tell
    which one it was. `token` is what the engine has as `CLOT_TOKEN`. `version` is as in `serve`. Workers with a
    new version only get new workflows after `Client.promote`. The old ones have to stay until `Client.versions` says that nothing
    of theirs is unfinished. `ahead` is how many workflows each connection can have at once,
    including those whose slow steps go on here. The next ones go to whoever has room first. Usually that's 1000, of which 256 can be waiting.
    `partial` is as in `serve`."""
    hello = _hello(version, workflows if partial else None)
    token = _os.environ.get("CLOT_TOKEN", "") if token is None else token
    leaving, no = _threading.Event(), []
    lines, threads, lock = [], [], _threading.Lock()

    def stay(line):
        try:
            line.stay()
        except Refused as e:
            no.append(e)
            leaving.set()

    def spread(engines):
        """Each engine only has some of the workflows, so it needs connections to all of them."""
        with lock:
            for engine in range(len(lines) // at_once, engines):
                for _ in range(at_once):
                    line = _Line(_Where(url, token), token, workflows, leaving, hello, ahead, engine, spread)
                    t = _threading.Thread(target=stay, args=(line,), daemon=True)
                    lines.append(line)
                    t.start()
                    threads.append(t)

    before = [(s, _signal.signal(s, lambda *_: leaving.set())) for s in (_signal.SIGTERM, _signal.SIGINT)]
    try:
        spread(1)
        while any(t.is_alive() for t in list(threads)):
            _time.sleep(0.1)
            for line in list(lines):
                line.look()
    finally:
        for s, was in before:
            _signal.signal(s, was)
    _sys.stderr.flush()
    if no:
        raise no[0]


class _Line:
    """One connection to an engine, and the thread that works for it."""

    def __init__(self, where, token, workflows, leaving, hello, ahead=None, engine=0, spread=None):
        self.engine, self.spread = engine, spread
        self.where, self.token, self.workflows, self.leaving, self.hello, self.ahead = where, token, workflows, leaving, hello, ahead
        self.hands = self.limit = self.tally = None
        self.nap, self.met = 0.5, 0

    def look(self):
        """The main thread calls this all the time, also while this line's own thread is busy."""
        since = self.hands and self.hands.since
        if since and self.limit and _time.monotonic() - since > self.limit:
            # Nothing else can stop a thread. The engine has given up on it already.
            print(f"clot: a workflow ran for more than {self.limit:g} s without waiting, so this process ends", file=_sys.stderr, flush=True)
            _os._exit(1)

    def stay(self):
        # Leaders of a cluster come and go within half a second, and whatever they have waits for workers.
        first, grows, longest = (0.05, 1.5, 0.5) if len(self.where.all) > 1 else (0.1, 2, 5)
        pause = first
        while not self.leaving.is_set():
            self.met = 0
            self.url = self.where.at(self.engine)
            self.at = _urls.urlsplit(self.url)
            try:
                self.visit()
            except _Moved as e:
                # Unless it's sent back and forth, it can go there at once.
                if self.where.follow(self.url, e.args[0], "/worker", self.engine) and pause < 0.4:
                    pause *= 2
                    continue
            except OSError as e:
                if self.leaving.is_set():
                    return
                print(f"clot: {self.at.netloc}: {e}. Connecting again", file=_sys.stderr, flush=True)
                self.where.next(self.url, self.engine)
            # They shouldn't all come back at the same moment.
            # One that worked for a while says nothing about the next.
            pause = first if self.met and _time.monotonic() - self.met > 1 else min(pause * grows, longest)
            self.leaving.wait(pause * (0.5 + _random.random() / 2))

    def visit(self):
        secure = self.at.scheme == "https"
        s = _socket.create_connection((self.at.hostname, self.at.port or (443 if secure else 80)), timeout=2 if len(self.where.all) > 1 else 10)
        try:
            s.setsockopt(_socket.IPPROTO_TCP, _socket.TCP_NODELAY, 1)
            if secure:
                s = _ssl.create_default_context().wrap_socket(s, server_hostname=self.at.hostname)
            auth = f"Authorization: Bearer {self.token}\r\n" if self.token else ""
            ahead = f"Clot-Ahead: {self.ahead}\r\n" if self.ahead else ""
            s.sendall(f"GET {self.at.path.rstrip('/')}/worker{f'?engine={self.engine}' if self.engine else ''} HTTP/1.1\r\nHost: {self.at.netloc}\r\nConnection: Upgrade\r\nUpgrade: {_PROTOCOL}\r\n{auth}{ahead}\r\n".encode())
            have = bytearray()
            while (stop := have.find(b"\r\n\r\n")) < 0:
                if len(have) > 65536 or not (data := s.recv(65536)):
                    raise ConnectionError("that's not an engine")
                have += data
            first, *headers = have[:stop].decode("latin-1").split("\r\n")
            status = int(first.split(" ")[1]) if first.startswith("HTTP/1.1 ") else 500
            if status == 307:
                raise _Moved(next((h[9:].strip() for h in headers if h.lower().startswith("location:")), None))
            # A proxy says 5xx while the engine is away.
            if status >= 500:
                raise ConnectionError(first)
            if status != 101:
                raise Refused(status, have[stop + 4:].decode(errors="replace") or first)
            for name, value in (h.split(":", 1) for h in headers if ":" in h):
                if name.lower() == "clot-limit-ms":
                    self.limit = int(value) / 1000
                elif name.lower() == "clot-engines" and self.spread:
                    self.spread(int(value))
            del have[:stop + 4]
            self.met = _time.monotonic()
            s.sendall(self.hello)
            if self.tally:
                self.tally.did(0)
            self.work(s, have)
        finally:
            s.close()

    def work(self, s, have):
        # In a cluster another machine takes over in less than a second, so then it looks more often.
        often = 1 if len(self.where.all) > 1 else 5
        s.settimeout(30)
        inbox, hands, ready = _Inbox(have), _Hands(self.workflows, s.sendall, self.tally), _selectors.DefaultSelector()
        ready.register(s, _selectors.EVENT_READ)
        ready.register(hands.hears, _selectors.EVENT_READ)
        self.hands = hands
        left, heard, spoke = False, _time.monotonic(), _time.monotonic()

        def loop():
            nonlocal left, heard, spoke
            while True:
                while not self.leaving.is_set() and (job := inbox.take()) is not None:
                    if job:
                        hands.run(job)
                        heard = _time.monotonic()
                hands.tell()
                if self.leaving.is_set() and not left:
                    # The engine gives the rest to others, but it still wants to hear how the steps end that go on here.
                    left = True
                    s.sendall(_GOODBYE)
                if left and not hands.away and not hands.news:
                    return
                # Some of it may have been read from the socket already.
                came = [s] if isinstance(s, _ssl.SSLSocket) and s.pending() else [key.fileobj for key, _ in ready.select(self.nap)]
                if hands.hears in came:
                    _os.read(hands.hears, 1 << 16)
                if s in came:
                    data = s.recv(1 << 20)
                    if not data:
                        raise ConnectionError("the connection closed")
                    heard = _time.monotonic()
                    if not left:
                        inbox.add(data)
                elif _time.monotonic() - heard > 20:
                    raise ConnectionError("it's gone silent")
                elif _time.monotonic() - heard > 1.2 * often and self.where.gone(self.url, self.engine):
                    raise ConnectionError("it's gone")
                # While there's work, nobody expects this.
                if _time.monotonic() - spoke > often:
                    spoke = _time.monotonic()
                    s.sendall(_HERE)

        try:
            hands.work(loop)
        finally:
            self.hands = None
            if self.tally:
                self.tally.step(-len(hands.away))
            ready.close()
            hands.close()
        # The engine hangs up. If we did, it might not get the last answers.
        s.settimeout(2)
        try:
            while s.recv(1 << 20):
                pass
        except OSError:
            pass


class Stuck(Exception):
    """The workflow was set aside: its code has a mistake, or kept crashing. Fix it, then `retry`."""


class Refused(Exception):
    """The server said no."""

    def __init__(self, status, why):
        super().__init__(f"{why} ({status})")
        self.status = status


class Unsure(Exception):
    """The connection broke, and nobody knows whether the signal arrived."""


def _escaped(key):
    """The first `/` is where the key ends, so it can't have one itself."""
    return key.replace("%", "%25").replace("/", "%2F")


def _with_key(id, key):
    """What the workflow `id` of `key` is called everywhere. The key may be in there already."""
    its = f"@{_escaped(key)}/"
    return id if not key or id.startswith(its) else its + id


def _of(key):
    return {"key": key} if key else {}


class Client:
    """Starts workflows and talks to them, from any program. Threads can share one.

        clot = Client()
        clot.start("order-1", "order", "a book")
        clot.signal("order-1", "approval", "yes")
        print(clot.result("order-1"))

    A workflow with a key belongs to it, and another key can have one with the same id. So everything about it needs the key too:

        clot.start("order-1", "order", "a book", key="alice")
        print(clot.result("order-1", key="alice"))

    Or use the id that's in `status` and `list`, which has the key in it: `@alice/order-1`.

    For a cluster, give a list with the addresses of all its machines. If the server can't be reached, it keeps trying for `patience` seconds."""

    def __init__(self, url="http://127.0.0.1:7878", token=None, patience=30):
        self._where, self._patience, self._mine = _Where(url, token), patience, _threading.local()
        self._engines = 1  # As far as it knows.
        self._headers = {"Authorization": f"Bearer {token}"} if token else {}

    def start(self, id, kind, input="", *, key="", after=0, keep=None, pool="", traceparent=None):
        """Starts a workflow. `False` if it was there already, so it's safe to repeat. If there's a different
        one with this id and key, that's `Refused`. One with a `key` waits until those before it with that key ended.
        With `after`, it only begins after that many seconds, rounded up. With `keep`, its result is remembered
        for that many seconds once it has ended, instead of a day or whatever the server was told. After that,
        starting it again runs it again. With `pool`, limits for that pool count for it, and not those for
        its kind. With `traceparent`, it's part of that OpenTelemetry trace."""
        query = {"kind": kind, **({"key": key} if key else {}), **({"pool": pool} if pool else {}), **({"after": str(-int(-after // 1))} if after > 0 else {}),
                 **({} if keep is None else {"keep": str(-int(-max(keep, 0) // 1))})}
        return self._call("PUT", ["workflows", id], query, _as_text(input), headers={"traceparent": traceparent} if (traceparent := traceparent or _running_trace()) else None)[0] == 201

    def status(self, id, *, key=""):
        """`{"id": ..., "status": "running"}`, or `done` with a `result`, or `failed` or `stuck` with a `reason`.
        `None` if there's no such workflow."""
        got = self._call("GET", ["workflows", id], _of(key), "", 404)
        return None if got[0] == 404 else _json.loads(got[1])

    def result(self, id, timeout=None, *, key=""):
        """Waits until it ends, and gives its result. Raises `Failure`, `Stuck`, or `TimeoutError` after
        `timeout` seconds."""
        began = _time.monotonic()
        end = None if timeout is None else began + timeout
        while True:
            left = 30 if end is None else max(0, min(30, end - _time.monotonic()))
            wait = -int(-left // 1)
            s = _json.loads(self._call("GET", ["workflows", id], {**_of(key), "wait": str(wait)}, "")[1])
            if s["status"] == "done":
                return s["result"]
            if s["status"] == "failed":
                raise Failure(s["reason"], s.get("data", ""))
            if s["status"] == "stuck":
                raise Stuck(s["reason"])
            now = _time.monotonic()
            if end is not None and now >= end:
                raise TimeoutError(f"{id} is still running")
            if s.get("later_ms"):
                # The server has too few connections to let everyone wait. If it's wrong about when, the result is at most
                # about a quarter late.
                nap = min(max(s["later_ms"] / 1000, (now - began) / 4) * _random.uniform(0.75, 1.25), 12)
                _time.sleep(nap if end is None else min(nap, end - now))

    def signal(self, id, name, payload="", *, key=""):
        """Sends a signal. `False` if that workflow isn't running. It's never sent twice, so if the
        connection breaks, it raises `Unsure`."""
        return self._call("POST", ["workflows", id, "signals", name], _of(key), _as_text(payload), 404, 409)[0] == 202

    def reject(self, id, name, reason="", *, key=""):
        """Tells a workflow that a signal won't come. Its `wait` raises `Failure`."""
        return self._call("POST", ["workflows", id, "rejections", name], _of(key), reason, 404, 409)[0] == 202

    def cancel(self, id, *, key=""):
        """Asks a workflow to stop. The next time it would have to wait, that raises `Cancelled` instead, so it can
        undo what it did. It's told once, so it can still wait while it cleans up. One that hasn't begun never does."""
        self._call("POST", ["workflows", id, "cancel"], _of(key), "")

    def kill(self, id, *, key=""):
        """Ends a workflow at once, stuck or not, without telling it. Nothing gets undone."""
        self._call("POST", ["workflows", id, "kill"], _of(key), "")

    def retry(self, id, *, key=""):
        """Runs a stuck workflow again."""
        self._call("POST", ["workflows", id, "retry"], _of(key), "")

    def pause(self, id, *, key=""):
        """Has a workflow do nothing until `resume`. Whatever it's in the middle of gets finished first. Signals and
        results still reach it, but it only looks at them later. If it has a key, those behind it wait too."""
        self._call("POST", ["workflows", id, "pause"], _of(key), "")

    def resume(self, id, *, key=""):
        self._call("POST", ["workflows", id, "resume"], _of(key), "")

    def list(self, *, status="", kind="", key="", version="", prefix=""):
        """Every workflow that fits, one after the other: `{"id": ..., "status": ..., "kind": ..., "began": ...}`, with
        `ended` or `wakes`, and times in milliseconds since 1970. `status` is `running`, `stuck`, `done`,
        `failed` or `paused`, and `prefix` is what the id begins with. They come in no useful order, and one that ends
        meanwhile can come twice."""
        query = {k: v for k, v in dict(status=status, kind=kind, key=key, version=version, prefix=prefix).items() if v}
        while query is not None:
            page = _json.loads(self._call("GET", ["workflows"], query, "")[1])
            yield from page["workflows"]
            query = {**query, "from": page["next"]} if "next" in page else None

    def history(self, id, *, key=""):
        """What a workflow did and what it waits for, or `None` if there's no such workflow. Once it has ended, it only
        has `steps` if it failed, or if the server was told to keep them."""
        status, body = self._call("GET", ["workflows", id, "history"], _of(key), "", 404)
        return None if status == 404 else _json.loads(body)

    def restart(self, id, new, *, steps=0, key=""):
        """Starts a workflow that has ended once more, as another one called `new` that has the same key. It doesn't
        do the first `steps` steps again, but takes them from the old one. It's safe to repeat."""
        self._call("POST", ["workflows", id, "restart"], {**_of(key), "as": new, **({"steps": str(steps)} if steps else {})}, "")

    def versions(self):
        """Every version that has workers or unfinished workflows: `{"version": ..., "current": ..., "workers": ...,
        "unfinished": ..., "ready": ...}`. Once nothing is unfinished and it isn't current, its workers can go."""
        return _json.loads(self._call("GET", ["versions"], {}, "")[1])["versions"]

    def promote(self, version):
        """New workflows get this version. Those that began stay with theirs."""
        self._call("POST", ["versions", version, "promote"], {}, "")

    def move_version(self, version, to):
        """Has the workers with version `to` run what began on `version`. Workflows that did something that `to`
        wouldn't have done get stuck. To undo it, move `version` to itself, and `retry` those."""
        self._call("POST", ["versions", version, "move"], {"to": to}, "")

    def move(self, id, to, *, key=""):
        """The same for one workflow. If it was stuck, `retry` it afterwards."""
        self._call("POST", ["workflows", id, "move"], {**_of(key), "to": to}, "")

    def limit(self, pool, most):
        """From now on, at most `most` workflows of this pool run at once. A workflow is in the pool it was
        started with, or else in the one named after its kind. One in `payment/acme` counts for `payment` too,
        and a limit for `payment/*` is for each of the pools right below. Only those that a worker has or whose
        `fetch` is under way count: one that waits makes room. `None` takes the limit away, and 0 holds them
        all back."""
        self._call("DELETE" if most is None else "PUT", ["limits"], {"pool": pool, **({} if most is None else {"most": str(most)})}, "")

    def limits(self):
        """Every limit: `{"pool": ..., "most": ..., "running": ..., "waiting": ...}`."""
        return _json.loads(self._call("GET", ["limits"], {}, "")[1])["limits"]

    def value(self, key, name):
        """A value that the workflows with this key keep, or `None`."""
        status, body = self._call("GET", ["keys", key, name], {}, "", 404)
        return None if status == 404 else body

    def values(self, key):
        return _json.loads(self._call("GET", ["keys", key], {}, "")[1])["values"]

    def set_value(self, key, name, value):
        """Changes a value of a key from outside. If a workflow has the key, that waits until it has ended, because it
        relies on nobody else changing them. Then this gives its id."""
        return _json.loads(self._call("PUT", ["keys", key, name], {}, _as_text(value))[1]).get("after")

    def remove_value(self, key, name=None):
        """The same, to remove one. Without `name`, that's all of them."""
        return _json.loads(self._call("DELETE", ["keys", key] + ([] if name is None else [name]), {}, "")[1]).get("after")

    def _call(self, method, path, query, body, *fine, headers=None):
        target = "".join("/" + _urls.quote(p, safe="") for p in path) + ("?" + _urls.urlencode(query) if query else "")
        # What it asked the server to wait for doesn't count, or one lost answer would use up all the patience.
        where, end, pause, sent_on = self._where, _time.monotonic() + self._patience + float(query.get("wait", 0)), 0.05, 0
        # The others go to all engines, so there's no place to remember.
        about = len(path) > 1 and path[0] in ("workflows", "keys")
        engine = 0 if self._engines == 1 else _home_of(path, query.get("key"), self._engines) if about else None
        here, asks = where.at(engine or 0), target
        connections = self._mine.__dict__.setdefault("connections", {})
        while True:
            at = _urls.urlsplit(here)
            # A signal can't be repeated, so it doesn't risk a connection that the server may have closed.
            c = None if method == "POST" else connections.pop(here, None)
            # `http.client` leaves one without a socket if the other side closed it after its last answer.
            if c and c.sock is None:
                c.close()
                c = None
            sent, patience, cluster = False, 15 + float(query.get("wait", 0)), len(where.all) > 1
            try:
                if c is None:
                    c = (_http.HTTPSConnection if at.scheme == "https" else _http.HTTPConnection)(at.hostname, at.port, timeout=2 if cluster else patience)
                    c.connect()
                    _stay_awake(c.sock)
                c.sock.settimeout(patience)
                sent = True
                c.request(method, at.path + asks, body.encode(), {**self._headers, **(headers or {})})
                if cluster:
                    with _selectors.DefaultSelector() as s:
                        s.register(c.sock, _selectors.EVENT_READ)
                        late = _time.monotonic() + patience
                        while not s.select(1):
                            if _time.monotonic() >= late:
                                raise TimeoutError(f"{here} doesn't answer")
                            if where.gone(here, engine or 0):
                                raise ConnectionError(f"{here} is gone")
                r = c.getresponse()
                status, text = r.status, r.read().decode()
                if status not in (307, 503) or _time.monotonic() >= end:
                    break
                if status == 307:
                    its, of = map(int, r.getheader("clot-engine", "0/1").split("/"))
                    if of > 1:
                        self._engines, engine = of, its if about else None
                    if not (to := where.follow(here, r.getheader("location"), target, engine)):
                        break
                    was, (here, asks) = here, to
                    sent_on += 1
                    wait, busy = sent_on % 3 == 0, False
                else:
                    if '"again":true' not in text:
                        break
                    # If it's only busy, no other machine can do it instead.
                    busy = '"busy":true' in text
                    was, here, asks = here, here if busy else where.next(here, engine), target
                    wait = True
                if method == "POST":
                    c.close()
                else:
                    connections[was] = c
                if wait:
                    # Those who were told so at the same moment shouldn't all come back at the same moment.
                    _time.sleep(pause * _random.uniform(0.5, 1.5) if busy else pause)
                    pause = min(pause * 2, 1)
            except (OSError, _http.HTTPException) as e:
                if c:
                    c.close()
                here, asks = where.next(here, engine), target
                if sent and method == "POST" and len(path) == 4:
                    raise Unsure(str(e)) from e
                if _time.monotonic() >= end:
                    raise
                _time.sleep(pause)
                pause = min(pause * 2, 1)
        if method == "POST":
            c.close()
        else:
            connections[here] = c
        if status < 300 or status in fine:
            return status, text
        try:
            why = _json.loads(text)["error"]
        except (ValueError, KeyError, TypeError):
            why = text[:200]
        raise Refused(status, why)


class Clot(Client):
    """What `open` gives: a client for an engine that belongs to this program."""

    def __init__(self, path, workflows, engine, at_once, version, args, engines, cluster, token, listen):
        self._engine = engine or _os.environ.get("CLOT_ENGINE") or "clot-server"
        self._token = token or cluster and _os.environ.get("CLOT_TOKEN") or _secrets.token_hex(24)
        self._env, self._first, where = {}, [], []
        args = ["--engines", str(engines), *args]
        if cluster:
            if not 1 <= cluster.me <= len(cluster.members):
                raise ValueError(f"me has to say which of the {len(cluster.members)} members this is, from 1")
            # The others send clients and workers here, and this sends its own to them.
            if not (token or _os.environ.get("CLOT_TOKEN")):
                raise ValueError("the machines of a cluster need the same token, in CLOT_TOKEN or as token=")
            own = cluster.members[cluster.me - 1][1]
            listen = listen or _re.sub(r"^localhost(?=:|$)", "127.0.0.1", _urls.urlsplit(own).netloc)
            args += ["--member", str(cluster.me), "--members", ",".join(f"{peer}={url}" for peer, url in cluster.members)]
            if cluster.secret:
                self._env["CLOT_SECRET"] = cluster.secret
            self._first = ["--first-time"] * cluster.first_time + ["--replace"] * cluster.replace
            # Any of them can be the leader.
            where = [own, *(url for _, url in cluster.members if url != own)]
        # The workflows run in here, so a time limit would only end this program. An hour is for connections that hang.
        self._args = ["--embedded", "--log", _os.fspath(path), "--limit", "3600", *args]
        self._leaving, self._closing = _threading.Event(), _threading.Lock()
        hello = _hello(version)
        self._launch(listen or "127.0.0.1:0")
        # Only this once. If it has to start again, it has a file.
        self._first = []
        where = where or f"http://{self._at}"
        super().__init__(where, self._token)
        self._threads, lock = [], _threading.Lock()

        def spread(engines):
            with lock:
                for engine in range(len(self._threads) // at_once, engines):
                    for _ in range(at_once):
                        line = _Line(_Where(where, self._token), self._token, workflows, self._leaving, hello, 4, engine, spread)
                        t = _threading.Thread(target=line.stay, daemon=True)
                        t.start()
                        self._threads.append(t)

        spread(1)
        self._keeper = _threading.Thread(target=self._keep, daemon=True)
        self._keeper.start()

    def _launch(self, at):
        try:
            self._child = _subprocess.Popen([self._engine, "--listen", at, *self._args, *self._first], stdin=_subprocess.PIPE, stdout=_subprocess.PIPE,
                                            stderr=_subprocess.PIPE, env={**_os.environ, "CLOT_TOKEN": self._token, **self._env})
        except OSError as e:
            raise RuntimeError(f"can't start {self._engine}: {e.strerror}") from None
        said = self._child.stdout.readline().decode().strip()
        if not said:
            why = self._child.communicate()[1].decode(errors="replace").strip()
            raise RuntimeError(why or f"{self._engine} ended with {self._child.returncode}")
        self._at = said

    def _keep(self):
        """If the engine is killed or breaks, nothing is lost. So start it once more, where the others look for it."""
        while True:
            for line in self._child.stderr:
                _sys.stderr.write(line.decode(errors="replace"))
            self._child.wait()
            for tries in range(1, 1 << 30):
                with self._closing:
                    if self._leaving.is_set():
                        return
                    print("clot: the engine ended. Starting it again", file=_sys.stderr, flush=True)
                    try:
                        self._launch(self._at)
                        break
                    except RuntimeError as e:
                        print(e, file=_sys.stderr, flush=True)
                self._leaving.wait(min(tries * 0.2, 5))

    def close(self):
        """Finishes the steps that are under way, and stops the engine. Everything else goes on after the next `open`."""
        with self._closing:
            self._leaving.set()
        for t in self._threads:
            t.join()
        try:
            self._child.stdin.close()
        except OSError:
            pass
        try:
            self._child.wait(10)
        except _subprocess.TimeoutExpired:
            self._child.kill()
        self._keeper.join()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


@_dataclasses.dataclass
class Cluster:
    """The machines that keep a file together, each with a copy. It works as long as more than half of them do. For `open`.

        clot.Cluster(me=1, members=[("10.0.0.1:7979", "http://10.0.0.1:7878"), ("10.0.0.2:7979", "http://10.0.0.2:7878"), ...])

    `members` are all of them, the same everywhere: where the others reach each one, and where clients and workers do. `me` says
    which one this is, from 1. They need the same `secret`, or `CLOT_SECRET`, of at least 16 random characters.

    `first_time` lets it start without a file. That's only for the first machines of a new cluster. `replace` is for one that comes
    for a machine that's gone for good, or that has lost its file."""
    me: int
    members: list
    secret: str = None
    first_time: bool = False
    replace: bool = False


def open(path, workflows, *, engine=None, at_once=8, version=None, args=(), engines=1, cluster=None, token=None, listen=None):
    """Runs workflows in this very program, and keeps them in a file. There's no server to set up.

        with clot.open("app.log", {"order": order}) as c:
            c.start("order-1", "order", "a book")
            print(c.result("order-1"))

    Whatever was going on when the program last ended, however it did, goes on now. Only one program can have the file open. If
    another one has it, this raises `RuntimeError`.

    The workflows run in `at_once` threads. `engine` is the engine's program. Otherwise it's `CLOT_ENGINE`, or `clot-server` from the
    `PATH`. `args` are more of its own options, like `["--keep", "7d"]`.

    With `engines`, so many threads share the workflows, each with a file of its own next to this one. It can't change later, and
    each has `at_once` threads here.

    With a `Cluster`, this program is one of its machines. Workflows run on all of them, so they all need the same workflows. All need
    the same `token`, or `CLOT_TOKEN`. It listens where its URL says, or at `listen`."""
    return Clot(path, workflows, engine, at_once, version, args, engines, cluster, token, listen)


class _Tally:
    """What the connections of a function do. `last` is when one of them last did something."""

    def __init__(self):
        self.lock, self.busy, self.jobs, self.last, self.met = _threading.Lock(), 0, 0, 0, False

    def start(self):
        with self.lock:
            self.busy += 1

    def step(self, by):
        with self.lock:
            self.busy, self.last = self.busy + by, _time.monotonic()

    def did(self, n):
        with self.lock:
            self.busy, self.jobs, self.last, self.met = self.busy - n, self.jobs + n, _time.monotonic(), True


def lend(workflows, url=None, token=None, version=None, at_once=8, idle=0.3, most=50, engine=0):
    """Is a worker for as long as there's something to do, and then returns how much it did. For functions that run
    somewhere they're paid for by the second. `on_lambda` and `on_request` do this when the engine calls them.

    `url` is where the engine is: `CLOT_URL`, unless you say so. For a cluster, all its machines, in `CLOT_URL` with commas between them.
    After `idle` seconds without work it ends. You pay for those, but starting anew takes time too. After `most` seconds it starts on
    nothing new, even if there's more to do. Leave enough of what the platform allows for the longest step.

    `engine` is which engine to work for, if there are several. A call says which one made it. The others get one connection each."""
    url = url or [u.strip() for u in _os.environ.get("CLOT_URL", "").split(",") if u.strip()]
    if not url:
        raise ValueError("set CLOT_URL to where the engine is")
    token = _os.environ.get("CLOT_TOKEN", "") if token is None else token
    leaving, tally, hello, why = _threading.Event(), _Tally(), _hello(version), []

    def stay(engine):
        line = _Line(_Where(url, token), token, workflows, leaving, hello, 4, engine, spread)
        line.tally, line.nap = tally, 0.02
        for _ in range(2 * len(line.where.all) + 1):
            if leaving.is_set():
                return
            line.url = line.where.at(engine)
            line.at = _urls.urlsplit(line.url)
            try:
                return line.visit()
            except _Moved as e:
                if not line.where.follow(line.url, e.args[0], "/worker", engine):
                    line.where.next(line.url, engine)
            except Exception as e:
                why.append(e)
                # The engine calls again if it needs to.
                if isinstance(e, Refused) or tally.met:
                    return
                line.where.next(line.url, engine)

    threads, lock, known = [], _threading.Lock(), {engine}

    def go(to):
        t = _threading.Thread(target=stay, args=(to,), daemon=True)
        t.start()
        threads.append(t)

    def spread(engines):
        """What it does for the first one may give the others something to do, and then they needn't call as well."""
        with lock:
            for other in set(range(engines)) - known:
                known.add(other)
                go(other)

    began = _time.monotonic()
    for _ in range(at_once):
        go(engine)
    while any(t.is_alive() for t in list(threads)):
        now = _time.monotonic()
        if now - began > most or (not tally.busy and now - tally.last > idle if tally.met else now - began > 10):
            leaving.set()
        _time.sleep(0.02)
    if not tally.met:
        raise why[-1] if why else ConnectionError("the engine can't be reached")
    return tally.jobs


def _answer_call(method, auth, caller, workflows, options):
    """What a call from the engine gets. Whoever doesn't know the token can't make this run."""
    token = options.get("token") or _os.environ.get("CLOT_TOKEN", "")
    if not token:
        return 500, "set CLOT_TOKEN to what the engine has"
    if not _hmac.compare_digest((auth or "").encode(), f"Bearer {token}".encode()):
        return 401, "that isn't the token"
    if method != "POST":
        return 405, "only POST"
    try:
        caller = (caller or "").split("/")[0]
        return 200, f"did {lend(workflows, **{'engine': int(caller) if caller.isdecimal() else 0, **options})}"
    except Exception as e:
        _traceback.print_exc()
        return 502, f"{options.get('url') or _os.environ.get('CLOT_URL', 'no CLOT_URL')}: {e}"


def on_lambda(workflows, **options):
    """A function for AWS Lambda with a function URL. Set its auth type to NONE, because this checks the token itself.

        handler = clot.on_lambda({"order": order})

    Give its URL to the engine with `--function`. The options are those of `lend`."""
    def handler(event, context=None):
        said = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        mine = dict(options)
        if "most" not in mine and hasattr(context, "get_remaining_time_in_millis"):
            # Half of its time, or all but 10 s of it, so that a step that's under way can end.
            left = context.get_remaining_time_in_millis() / 1000
            mine["most"] = max(left / 2, left - 10)
        method = ((event.get("requestContext") or {}).get("http") or {}).get("method", "POST")
        status, text = _answer_call(method, said.get("authorization", ""), said.get("clot-engine"), workflows, mine)
        return {"statusCode": status, "body": text}
    return handler


def on_request(workflows, **options):
    """The same for platforms that take a WSGI app: `app = clot.on_request({"order": order})`."""
    def app(environ, start_response):
        status, text = _answer_call(environ["REQUEST_METHOD"], environ.get("HTTP_AUTHORIZATION"), environ.get("HTTP_CLOT_ENGINE"), workflows, options)
        start_response(f"{status} {_http.responses[status]}", [("Content-Type", "text/plain; charset=utf-8")])
        return [text.encode()]
    return app
