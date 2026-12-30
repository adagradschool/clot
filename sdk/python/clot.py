"""Workflows that go on where they were after a crash, written as ordinary functions. No packages needed: Python 3.10 or later.

    import clot

    @clot.step
    def charge(item: Item) -> Receipt:
        return pay(item, clot.key())

    @clot.step
    def ship(item: Item):
        post(item)

    @clot.workflow
    def order(item: Item) -> Receipt:
        receipt = charge(item)
        ship(item)
        return receipt

    clot.serve([order])

And from any program:

    h = clot.start(order, "order-1", item)
    print(h.result())

A workflow runs again from the top whenever there's something to do, and every step it already did is answered from its history. So all
it does to the outside, and all it learns from there, has to go through steps.

When a run has to wait, it's dropped where it is. For that, something goes through the workflow that isn't an `Exception`, so only a bare
`except:` sees it, and `finally` runs. The engine and this talk to each other as PROTOCOL.md says.
"""
from __future__ import annotations

import collections.abc as _abc
import concurrent.futures as _futures
import contextvars as _contextvars
import dataclasses as _dataclasses
import datetime as _datetime
import decimal as _decimal
import enum as _enum
import functools as _functools
import hmac as _hmac
import http.client as _http
import inspect as _inspect
import json as _json
import mmap as _mmap
import os as _os
import queue as _queue
import random as _random
import re as _re
import secrets as _secrets
import selectors as _selectors
import signal as _signal
import socket as _socket
import ssl as _ssl
import struct as _struct
import subprocess as _subprocess
import sys as _sys
import threading as _threading
import time as _time
import traceback as _traceback
import types as _types
import typing as _t
import urllib.parse as _urls
import uuid as _uuid

# `id`, `all` and `open` are here too. They aren't in this list, so that `from clot import *` leaves Python's own alone.
__version__ = "0.1.0"
__all__ = ["step", "workflow", "signal", "start", "get", "sleep", "now", "key", "log", "progress", "patched", "lock", "race", "loop", "done", "serve", "lend",
           "on_lambda", "on_request", "Client", "Clot", "Cluster", "Handle", "Workflow", "Signal", "Done", "Failure", "Cancelled", "Interrupted", "NotDone",
           "Stuck", "Refused", "Unsure", "TimedOut"]

_I = _t.TypeVar("_I")
_O = _t.TypeVar("_O")
_A = _t.TypeVar("_A")
_B = _t.TypeVar("_B")
_C = _t.TypeVar("_C")
_D = _t.TypeVar("_D")
_E = _t.TypeVar("_E")
_P = _t.ParamSpec("_P")


# ---- What a workflow is made of


class Failure(Exception):
    """It can't be done, and trying again won't help. In a step, that ends the step, and reaches the workflow. A workflow that raises it ends as
    failed. `data` is for whoever looks into it with code, and has to be JSON."""

    def __init__(self, reason: object = "", data: _t.Any = None):
        super().__init__(reason)
        self.reason, self.data = str(reason), data


class Cancelled(Failure):
    """The workflow was asked to stop. It's a `Failure`, so whatever undoes things after one works for this too."""


class Interrupted(Exception):
    """A step that says `once` was cut off, and nobody knows whether it happened."""


class NotDone(Exception):
    """Raise this in a step that says `once` if it surely didn't happen. Then it can be tried again."""


class Stuck(Exception):
    """The workflow was set aside: its code has a mistake, or kept crashing. Fix it, then `retry`."""


class Refused(Exception):
    """The server said no."""

    def __init__(self, status: int, why: str):
        super().__init__(f"{why} ({status})")
        self.status = status


class Unsure(Exception):
    """The connection broke, and nobody knows whether the engine got it."""


class TimedOut(TimeoutError):
    """`result` didn't come in time."""


class _Stop(BaseException):
    """Ends a run that has to wait. Not an `Exception`, so `except Exception` lets it through."""


class _Gone(BaseException):
    """This thread was in a step for longer than a moment, so another one goes on with the workflow. See `_Hands`."""


class _Misuse(BaseException):
    """A mistake that trying again won't fix. Not an `Exception` either, so nothing can turn it into something else."""


class _Step(_t.Protocol):
    @_t.overload
    def __call__(self, act: _t.Callable[_P, _t.Coroutine[_t.Any, _t.Any, _O]], /) -> _t.Callable[_P, _O]: ...
    @_t.overload
    def __call__(self, act: _t.Callable[_P, _O], /) -> _t.Callable[_P, _O]: ...


@_t.overload
def step(act: _t.Callable[_P, _t.Coroutine[_t.Any, _t.Any, _O]], /) -> _t.Callable[_P, _O]: ...
@_t.overload
def step(act: _t.Callable[_P, _O], /) -> _t.Callable[_P, _O]: ...
@_t.overload
def step(*, once: bool = False, timeout: str = "1m", tries: int | None = None, limit: int | None = None) -> _Step: ...
def step(act=None, /, *, once=False, timeout="1m", tries=None, limit=None):
    """Something that a workflow does to the outside, or learns from there. It's done once and remembered. If it raises, it's tried again after a
    while, unless that's a `Failure`.

        @clot.step
        def charge(item: Item) -> Receipt: ...

        @clot.step(once=True, timeout="5m", tries=5, limit=10)
        def text(number: str): ...

    What goes in and what comes out is kept as JSON, and what comes out becomes what the function says it returns. An `async def` works too, and is
    called without `await`. Outside a workflow, a step just runs.

    `once`: it's never done twice. If something cuts it off, the workflow gets `Interrupted`. Without this, it runs again after a crash.
    `timeout`: how long it may take. Then it's tried again like after any error, or it's `Interrupted` with `once`. A program can't always stop
    what it has begun, so the old try may still end.
    `tries`: how often it's tried before that's a `Failure`. Without this, as often as it takes.
    `limit`: at most so many of this step run at once, in all workflows. The rest wait their turn."""
    if act is None:
        return lambda act: _step_of(act, once, timeout, tries, limit)
    return _step_of(act, False, "1m", None, None)


def _step_of(act, once, timeout, tries, limit):
    if not callable(act):
        raise TypeError(f"{act!r} isn't a function. Options need their names: @clot.step(once=True)")
    kind = _Kind(act, once, timeout, tries, limit)

    @_functools.wraps(act)
    def call(*given, **named):
        at = _place.get()
        if type(at) is _Branch:
            return at.step(kind, given, named)
        if at is not None:
            raise at.misuse(f'"{kind.name}" is a step inside the step "{at.name}"')
        # So that it can be tested like any function.
        alone = _Doing(kind.name, str(_uuid.uuid4()))
        mark = _place.set(alone)
        try:
            stage = _staged.get()
            out = kind.do(given, named, stage and stage.instead.get(kind))
        except _Misuse as e:
            raise RuntimeError(str(e)) from None
        finally:
            _place.reset(mark)
        if alone.wrong:
            raise RuntimeError(str(alone.wrong))
        return _fit(_to_json(out, f'what "{kind.name}" returned'), kind.gives, f'what "{kind.name}" returned')
    call._kind = kind
    return call


class _Kind:
    """What there is to know about a step."""

    def __init__(self, act, once, timeout, tries, limit):
        name = getattr(act, "__name__", "")
        # The engine has steps of its own, and their names have spaces.
        if not name or name in ("now", "loop", "<lambda>") or _re.search(r"\s", name):
            raise ValueError(f"{name or act!r} can't be a step's name. A step is a function made with `def`, and not called `now` or `loop`")

        def count(n, what):
            if n is None:
                return None
            if type(n) is not int or n < 1:
                raise ValueError(f"the {what} of {name} has to be a whole number from 1")
            return n
        self.takes_what, self.gives_what = f'what goes into "{name}"', f'what "{name}" returned'
        self.name, self.act, self.once, self.limit, self.most = name, act, bool(once), _nanos(timeout), count(limit, "limit")
        if self.limit <= 0:
            raise ValueError(f"the timeout of {name} has to be more than 0")
        self.attempts = count(tries, "tries") or 2**64 - 1
        if _inspect.iscoroutinefunction(act):
            # Now, because it takes longer than a step should have to wait.
            _get_loop()
        its = self.its = _inspect.signature(act)
        fixed = [p for p in its.parameters.values() if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
        self.least = sum(p.default is p.empty for p in fixed)
        self.many = float("inf") if any(p.kind is p.VAR_POSITIONAL for p in its.parameters.values()) else len(fixed)
        # It can't be called without naming something.
        if any(p.kind is p.KEYWORD_ONLY and p.default is p.empty for p in its.parameters.values()):
            self.many = -1

    @_functools.cached_property
    def gives(self):
        """What it returns. Only looked up now, because it may be declared further down than the step."""
        return _hints(self.act, self.name).get("return", _t.Any)

    def input(self, given, named):
        """What goes into it, as JSON, or `None` if that's nothing. It doesn't matter whether names were used."""
        if named or not self.least <= len(given) <= self.many:
            try:
                bound = self.its.bind(*given, **named)
            except TypeError as e:
                raise TypeError(f"{self.name}: {e}") from None
            given, named = bound.args, bound.kwargs
        if not given and not named:
            return None
        what = given[0] if len(given) == 1 and not named else [*given, named] if named else given
        return _to_json(what, self.takes_what) or "null"

    def do(self, given, named, instead=None):
        out = (instead or self.act)(*given, **named)
        return _finish(out) if type(out) is _types.CoroutineType else out


def _hints(act, name):
    try:
        return _t.get_type_hints(act)
    except Exception as e:
        raise TypeError(f"the types of {name} can't be read: {e}") from None


_loop, _loop_lock = None, _threading.Lock()


def _get_loop():
    """All `async def` steps of this program are in one event loop, so they can share clients and connections."""
    global _loop
    import asyncio
    with _loop_lock:
        # After a fork, its thread is in the other process.
        if _loop is None or _loop[1] != _os.getpid():
            _loop = asyncio.new_event_loop(), _os.getpid()
            _threading.Thread(target=_loop[0].run_forever, name="clot-async", daemon=True).start()
    return asyncio.run_coroutine_threadsafe, _loop[0]


def _finish(work):
    run, loop = _get_loop()
    return run(work, loop).result()


class Workflow(_t.Generic[_I, _O]):
    """What `workflow` gives. It's for `start`, `get` and `serve`."""

    def __init__(self, act: _t.Callable[..., _O]):
        name = getattr(act, "__name__", "")
        if not callable(act) or not name or name == "<lambda>":
            raise TypeError(f"{act!r} can't be a workflow: that's a function made with `def`")
        if _inspect.iscoroutinefunction(act) or _inspect.isgeneratorfunction(act) or _inspect.isasyncgenfunction(act):
            raise TypeError(f"{name} can't be a workflow: it has to be a plain `def`. Steps can be `async def`")
        params = [*_inspect.signature(act).parameters.values()]
        if len(params) > 1 or params and params[0].kind not in (_inspect.Parameter.POSITIONAL_ONLY, _inspect.Parameter.POSITIONAL_OR_KEYWORD):
            raise TypeError(f"{name} can't be a workflow: it gets one input, for example a dataclass")
        self.name: str = name
        self._act, self._param = act, params[0] if params else None
        self.__doc__ = act.__doc__

    @_functools.cached_property
    def _types(self):
        """What goes in, and what comes out."""
        hints = _hints(self._act, self.name)
        its = (hints.get(self._param.name, _t.Any) if self._param else type(None), hints.get("return", _t.Any))
        for t in its:
            _shape(t)
        return its

    def _given(self, input):
        """The input as JSON. Whoever starts it with the wrong one hears that here."""
        what = f"the input of {self.name}"
        if self._param is None and input is not None:
            raise TypeError(f"{self.name} has no input")
        text = _to_json(input, what)
        if text or self._param is not None and self._param.default is self._param.empty:
            _fit(text, self._types[0], what)
        return text

    def _run(self, text):
        if self._param is None or not text and self._param.default is not self._param.empty:
            return self._act()
        try:
            its = _fit(text, self._types[0], f"the input of {self.name}")
        except TypeError as e:
            raise _Misuse(str(e)) from None
        return self._act(its)

    def __call__(self, *_: object) -> _t.NoReturn:
        raise TypeError(f'{self.name} is a workflow, so it isn\'t called: clot.start({self.name}, "an-id", …)')

    def __repr__(self):
        return f"<workflow {self.name}>"


@_t.overload
def workflow(act: _t.Callable[[], _O], /) -> Workflow[None, _O]: ...
@_t.overload
def workflow(act: _t.Callable[[_I], _O], /) -> Workflow[_I, _O]: ...
def workflow(act, /):
    """A function whose steps are remembered. It gets one input or none, which has to be JSON, and becomes what the function says it gets.

        @clot.workflow
        def order(item: Item) -> Receipt: ...
    """
    return Workflow(act)


# All that this program has, because whoever sends one that nobody has should hear that.
_signals: dict[str, None] = {}


class Signal(_t.Generic[_I]):
    """A message for a workflow that's running, and the workflow gets it where it waits for it. One that comes early is kept, and each is read once,
    in order."""

    def __init__(self, name: str, type: _t.Any = _t.Any):
        if not isinstance(name, str) or not name:
            raise ValueError("a signal needs a name")
        self.name, self._type = name, type
        _shape(type)
        _signals[name] = None

    @_t.overload
    def wait(self) -> _I: ...
    @_t.overload
    def wait(self, timeout: str) -> _I | None: ...
    def wait(self, timeout=None):
        """The next one, or `None` if none came in that time."""
        return _in_workflow("wait()").wait(self, timeout)

    def _given(self, value):
        what = f'what\'s sent as "{self.name}"'
        text = _to_json(value, what)
        _fit(text, self._type, what)
        return text


@_t.overload
def signal(name: str) -> Signal[_t.Any]: ...
@_t.overload
def signal(name: str, type: type[_I]) -> Signal[_I]: ...
def signal(name, type=_t.Any):
    """Declares a signal: `approval = clot.signal("approval", bool)`. Without a type, it carries anything that's JSON."""
    return Signal(name, type)


class Handle(_t.Generic[_O]):
    """Everything to do with one workflow, from a program or from another workflow."""

    def __init__(self, flow: Workflow[_t.Any, _O], id: str, engine: _Engine | None = None):
        if not isinstance(flow, Workflow):
            raise TypeError(f"{getattr(flow, '__name__', flow)!r} isn't a workflow: put @clot.workflow above it")
        if not isinstance(id, str) or not id:
            raise ValueError("a workflow needs an id, and that's a text")
        self.id: str = id
        self._flow, self._engine = flow, engine

    def send(self, signal: Signal[_I], value: _I | None = None) -> bool:
        """`False` if there's no such workflow, or it has ended. One that's stuck reads it once it goes on. From outside, it's never sent twice, so if the connection breaks, this raises `Unsure`."""
        at = self._within()
        if at:
            return at.send(self.id, signal.name, at.sure(lambda: signal._given(value)))
        return self._outside().signal(self.id, signal.name, signal._given(value))

    def result(self, timeout: str | None = None) -> _O:
        """Waits until it ends, and gives what it returned. Raises `Failure` if it failed. From outside, it also raises `Stuck`, or
        `TimedOut` after `timeout`. In a workflow, use `race` for that."""
        at, what = self._within(), f"what {self._flow.name} returned"
        if not at:
            return _fit(self._outside().result(self.id, timeout), self._flow._types[1], what)
        if timeout is not None:
            raise at.refuse("result() has no timeout in a workflow. Use clot.race(lambda: h.result(), lambda: clot.sleep(…))")
        text = at.result(self.id)
        return at.sure(lambda: _fit(text, self._flow._types[1], what))

    def progress(self) -> _t.Any:
        """What it said last with `progress`, or `None`."""
        at = self._within()
        if at:
            raise at.refuse("how far another workflow is changes all the time: ask in a step")
        return self._outside().progress(self.id)

    def cancel(self) -> None:
        """Asks it to stop. The next time it would have to wait, that raises `Cancelled` instead, so it can undo what it did. It's told once, so it can
        still wait while it cleans up. One that hasn't begun never does."""
        at = self._within()
        if at:
            at.cancel(self.id)
        else:
            self._outside().cancel(self.id)

    def _within(self):
        at = _place.get()
        if type(at) is not _Branch:
            return None
        if self._engine:
            raise at.refuse("in a workflow, get handles with clot.get() or clot.start(), without a client")
        return at

    def _outside(self):
        return self._engine or _here()

    def __repr__(self):
        return f"<{self._flow.name} {self.id}>"


@_t.overload
def start(flow: Workflow[None, _O], id: str) -> Handle[_O]: ...
@_t.overload
def start(flow: Workflow[_I, _O], id: str, input: _I) -> Handle[_O]: ...
def start(flow, id, input=None):
    """Starts a workflow. The id says what the work is, so whoever starts it twice gets the same one. In a workflow, that starts another one, with a
    life of its own.

    It goes to the engine at `CLOT_URL`, or on this machine. Use a `Client` for any other."""
    at = _place.get()
    if type(at) is not _Branch:
        return _here().begin(flow, id, input)
    h, text = at.sure(lambda: (Handle(flow, id), flow._given(input)))
    at.start(h.id, flow.name, text)
    return h


def get(flow: Workflow[_t.Any, _O], id: str) -> Handle[_O]:
    """A workflow that was started before."""
    return Handle(flow, id)


def sleep(time: str) -> None:
    """`clot.sleep("3d")`. The units are ms, s, m, h and d."""
    _in_workflow("sleep()").sleep(time)


_EPOCH = _datetime.datetime(1970, 1, 1, tzinfo=_datetime.timezone.utc)


def now() -> _datetime.datetime:
    """The time in UTC, and the same on every run."""
    at = _place.get() or _staged.get()
    return _EPOCH + _datetime.timedelta(milliseconds=at.now() if at is not None else _time.time_ns() // 1000000)


def id() -> str:
    """The workflow's own id."""
    at = _place.get()
    if at is None or at.id is None:
        raise RuntimeError("id() only works in a workflow")
    return at.id


def key() -> str:
    """Give this to the other side, so that it can spot a repeat. It's the same every time that this step runs."""
    at = _place.get()
    if type(at) is _Branch:
        raise at.refuse("key() only works in a step")
    if at is None:
        raise RuntimeError("key() only works in a step")
    return at.key


def log(*what: object) -> None:
    """Prints it, but only the first time that the workflow gets here."""
    at = _place.get()
    if type(at) is not _Branch or at.is_new():
        print(*([f"[{at.id}]"] if at is not None and at.id is not None else []), *what, flush=True)


def progress(value: _t.Any) -> None:
    """Says how far the workflow is, with anything that's JSON. Whoever asks gets the last one."""
    _in_workflow("progress()").progress(value)


def patched(name: str) -> bool:
    """Changes the code of workflows while they run. `True` for those that hadn't come past here, and it stays that way:

        if clot.patched("check first"):
            check(item)
        charge(item)

    Once nobody with a `False` is left, take it out. Don't use the same name twice."""
    return _in_workflow("patched()").patched(name)


class lock:
    """Only one workflow at a time gets past this with the same `name`, also through crashes and while it waits inside. First come, first served.
    There's no lock inside a lock.

        with clot.lock("dune"):
            reserve(item)
            charge(item)
    """

    def __init__(self, name: str):
        self._name = name

    def __enter__(self) -> None:
        self._at = _in_workflow("lock()")
        self._at.lock(self._name)

    def __exit__(self, _kind: object, error: BaseException | None, _where: object) -> None:
        self._at.unlock(self._name, error)


if _t.TYPE_CHECKING:
    @_t.overload
    def all(a: _t.Callable[[], _A], /) -> tuple[_A]: ...
    @_t.overload
    def all(a: _t.Callable[[], _A], b: _t.Callable[[], _B], /) -> tuple[_A, _B]: ...
    @_t.overload
    def all(a: _t.Callable[[], _A], b: _t.Callable[[], _B], c: _t.Callable[[], _C], /) -> tuple[_A, _B, _C]: ...
    @_t.overload
    def all(a: _t.Callable[[], _A], b: _t.Callable[[], _B], c: _t.Callable[[], _C], d: _t.Callable[[], _D], /) -> tuple[_A, _B, _C, _D]: ...
    @_t.overload
    def all(a: _t.Callable[[], _A], b: _t.Callable[[], _B], c: _t.Callable[[], _C], d: _t.Callable[[], _D], e: _t.Callable[[], _E], /) -> tuple[_A, _B, _C, _D, _E]: ...
    @_t.overload
    def all(*branches: _t.Callable[[], _O]) -> tuple[_O, ...]: ...
    def all(*branches: _t.Any) -> _t.Any: ...
else:
    def all(*branches):
        """Does things side by side: `user, stock = clot.all(lambda: get_user(id), lambda: get_stock(id))`. Waits until all of them ended, and then
        gives what they returned, or raises what the first of them raised. With a list, write `clot.all(*[lambda item=item: charge(item) for item in items])`."""
        return _in_workflow("all()").all(branches)


@_t.overload
def race(a: _t.Callable[[], _A], b: _t.Callable[[], _B], /) -> _A | _B: ...
@_t.overload
def race(*branches: _t.Callable[[], _O]) -> _O: ...
def race(*branches):
    """Does things side by side until the first one ends, and gives what it returned or raises what it raised. The others stop where they are. A
    workflow that one of them started goes on."""
    return _in_workflow("race()").race(branches)


class Done(_t.Generic[_O]):
    """What `done` gives."""
    __slots__ = ("result",)

    def __init__(self, result: _O):
        self.result = result


@_t.overload
def done() -> Done[None]: ...
@_t.overload
def done(result: _O) -> Done[_O]: ...
def done(result=None):
    """Ends a `loop`, which then returns `result`."""
    return Done(result)


def loop(first: _A, round: _t.Callable[[_A], _A | Done[_O]]) -> _O:
    """Does `round` again and again, until it gives back `clot.done(…)`. The first one gets `first`, and each of the others what the one before returned:

        def hear(chat: Chat):
            text = message.wait()
            return clot.done(chat) if text == "bye" else Chat(chat.heard + [text])

        chat = clot.loop(Chat([]), hear)

    It can go on for years without getting slow: once in a while clot writes down the state, and from then on nothing before that runs again. So whatever
    a round needs from those before it has to be in there, and it has to be JSON. It comes back as the type that `round` says, or as what `first` is."""
    return _in_workflow("loop()").loop(first, round)


# ---- Where the code is right now


class _Doing:
    """In a step."""
    __slots__ = ("name", "key", "id", "client", "now", "wrong")

    def __init__(self, name, key, id=None, client=None, now=lambda: _time.time_ns() // 1000000):
        # `now` is in milliseconds.
        self.name, self.key, self.id, self.client, self.now = name, key, id, client, now
        # It did something that a step can't, and maybe caught the error.
        self.wrong = None

    def misuse(self, why):
        self.wrong = self.wrong or _Misuse(why)
        return self.wrong


_place: _contextvars.ContextVar[_t.Any] = _contextvars.ContextVar("clot", default=None)


def _in_workflow(what):
    at = _place.get()
    if type(at) is _Branch:
        return at
    if at is not None:
        raise at.misuse(f'{what} only works in a workflow, and "{at.name}" is a step')
    raise RuntimeError(f"{what} only works in a workflow")


# The engines that `open` started here.
_opened: list[_Engine] = []
_usual: _Engine | None = None


def _here():
    """The engine that this program is about, when it doesn't say."""
    global _usual
    at = _place.get()
    if type(at) is _Doing and at.client:
        return at.client
    if stage := _staged.get():
        return stage.engine
    if len(_opened) > 1:
        raise RuntimeError("there's more than one engine open here, so use the client that open() gave")
    if _opened:
        return _opened[0]
    if _usual is None:
        _usual = _Engine(_urls_of(None), _os.environ.get("CLOT_TOKEN"))
    return _usual


def _guard():
    """These are different on every run, so they're for steps. The clock isn't among them, because loggers read it all the time."""
    def refuse(on, name):
        real, called = getattr(on, name, None), f"{on.__name__}.{name}()"
        if real is None:
            return

        @_functools.wraps(real)
        def guarded(*a, **k):
            at = _place.get()
            if type(at) is _Branch and at.is_here():
                raise at.refuse(f"{called} in a workflow: call it in a step")
            return real(*a, **k)
        setattr(on, name, guarded)
    for name in ("random", "uniform", "triangular", "randint", "choice", "randrange", "sample", "shuffle", "choices", "normalvariate", "lognormvariate", "expovariate",
                 "vonmisesvariate", "gammavariate", "gauss", "betavariate", "binomialvariate", "paretovariate", "weibullvariate", "getrandbits", "randbytes"):
        refuse(_random, name)
    for name in ("uuid1", "uuid4", "uuid6", "uuid7"):
        refuse(_uuid, name)
    for name in ("token_bytes", "token_hex", "token_urlsafe", "randbelow", "randbits", "choice"):
        refuse(_secrets, name)
    refuse(_os, "urandom")

    # A thread wouldn't know that it belongs to a workflow, and then steps in it would just run. So it hears, and they're refused.
    launch, submit = _threading.Thread.start, _futures.ThreadPoolExecutor.submit

    @_functools.wraps(launch)
    def start(self):
        if type(_place.get()) is _Branch:
            self.run = _functools.partial(_contextvars.copy_context().run, self.run)
        launch(self)

    @_functools.wraps(submit)
    def submitted(self, fn, /, *args, **named):
        if type(_place.get()) is _Branch:
            return submit(self, _contextvars.copy_context().run, fn, *args, **named)
        return submit(self, fn, *args, **named)
    _threading.Thread.start, _futures.ThreadPoolExecutor.submit = start, submitted


_guard()


# ---- A run

_FOREVER = 2**63 - 1
_NOWHERE = 0xFFFFFFFF
_BEGUN, _DONE, _LOST, _ASKED, _WAITING, _FAILED, _CANCELLED, _PATCHED, _POSTED, _AWAY, _HELD, _FREED, _LOOP = range(13)
_SUSPENDED, _SAVING, _DIVERGED, _ENDED = range(4)


class _Entry:
    __slots__ = ("what", "answer", "state", "fresh", "tries", "input", "branches", "rounds")

    def __init__(self, what, answer, state, tries=0, input=None):
        self.what, self.answer, self.state, self.fresh, self.tries, self.input = what, answer, state, False, tries, input
        # How many it split into. And of a loop: the lane its rounds are in, how many there were at the last checkpoint, how many steps later the
        # next one comes, and the state.
        self.branches, self.rounds = 0, None


class _Lane:
    __slots__ = ("history", "last", "lost")

    def __init__(self, last=0, lost=False):
        # It's lost if it was in a race that someone else won.
        self.history, self.last, self.lost = [], last, lost


# What a loop is called in the history, and the beginning of each round when it's about what came before.
_ROUNDS, _ROUND = "loop", "next round"
# A checkpoint comes after this many steps unless the engine says otherwise, or once they have this many bytes, and more than the state.
_CHECKPOINT, _CHECKPOINT_BYTES = 500, 1 << 20


class _Desk:
    """One workflow: what the engine said about it, and what happened since."""

    def __init__(self):
        # By number, and in that order. Nobody gets a number again that someone had.
        self.lanes, self.next_lane, self.every, self.inbox = {0: _Lane()}, 1, _CHECKPOINT, []
        # Steps that have room, or wait for it: see *Limits* in PROTOCOL.md.
        self.rooms = {}
        self.said = ""
        # How many times each lane printed something.
        self.logs = {}
        self.count = self.saved = 0
        self.pending, self.asks = bytearray(), bytearray()
        # Why it ends here, as (how, until when, why). With a `why`, the code has to be fixed.
        self.asked, self.stop, self.cancelled = 0, None, False
        # The code did something that can't work. That ends the run, whatever the workflow does with the error.
        self.wrong = None
        # What it's part of, if it's traced.
        self.trace, self.clock = "", None
        # Counts runs, so that a thread that was left behind can't change anything later. And which thread it's in.
        self.run, self.thread, self.hands = 0, None, None
        # The asks that hand steps over, and how many. They stay when the run is done over.
        self.handed, self.handed_count = bytearray(), 0

    @property
    def now(self):
        """What time it is at the engine, in nanoseconds."""
        return self.clock.at(_time.monotonic_ns())

    def took(self, lane, step, began):
        """From when to when it was busy with a step, on the engine's clock, if anyone wants to know. Belongs right before the
        step itself."""
        if self.trace and int(self.trace[53:], 16) & 1:
            self.pending += _struct.pack("<BIIQQ", 58, lane, step, self.clock.at(began), self.now)

    def change(self, tag, lane, step, what, *rest):
        """Applies a record, the way the engine will, and sends it along."""
        if tag == 68:
            rounds, every, state = rest
            self.pending += _struct.pack("<BQIIQQQB", 68, 0, lane, step, rounds, every, 0, state is not None) + (b"" if state is None else _text(state))
            return self.apply(tag, lane, step, what, *rest)
        self.pending += _entry(tag, lane, step, what)
        if tag == 3:
            self.pending += _text(rest[0]) + bytes([rest[1]])
        elif tag == 4:
            self.pending += _text(rest[0])
        elif tag == 8:
            self.pending += _struct.pack("<I", rest[0])
        elif tag == 13:
            self.pending += _text(rest[0]) + _struct.pack("<Q", rest[1])
        self.apply(tag, lane, step, what, *rest)

    def note(self, lane, step, gave):
        """What went into it is written down after the first record about it."""
        e = self.lanes[lane].history[step - 1]
        if gave is not None and e.input is None:
            e.input = gave
            self.pending += _struct.pack("<BQII", 62, 0, lane, step) + _text(gave)

    def apply(self, tag, lane, step, what, *rest):
        self.count += 1
        if tag == 3:
            self.write(lane, step, what, rest[0], rest[1])
            if what.startswith("first "):
                self.drop_losers(lane, step, int(rest[0]))
        elif tag == 4:
            at = next(i for i, m in enumerate(self.inbox) if m[0] == rest[0])
            _, payload, bad = self.inbox.pop(at)
            self.write(lane, step, what, ("!" if bad else "+") + payload, _DONE)
        elif tag == 8:
            last, lost = self.lanes[lane].last, self.lanes[lane].lost
            self.write(lane, step, what, str(self.next_lane), _DONE).branches = rest[0]
            for _ in range(rest[0]):
                self.add_lane(last, lost)
        elif tag == 68:
            history, last, lost = self.lanes[lane].history, self.lanes[lane].last, self.lanes[lane].lost
            if step <= len(history):
                # What was before a checkpoint isn't needed any more.
                for old in self.under(history[step - 1].rounds[0]):
                    self.lanes.pop(old, None)
                    for at in [at for at in self.rooms if at[0] == old]:
                        del self.rooms[at]
                last = self.count
            self.write(lane, step, what, "", _LOOP).rounds = self.next_lane, *rest
            self.add_lane(last, lost)
        elif tag == 13:
            self.write(lane, step, what, rest[0], _WAITING).tries = rest[1]

    def add_lane(self, last, lost):
        self.lanes[self.next_lane] = _Lane(last, lost)
        self.next_lane += 1

    def drop_losers(self, lane, step, winner):
        """Whoever didn't win a race never goes on."""
        split = self.lanes[lane].history[step - 2] if step > 1 else None
        for i in range(split.branches if split else 0):
            if i != winner:
                for no in self.under(int(split.answer) + i):
                    if no in self.lanes:
                        self.lanes[no].lost = True

    def under(self, lane):
        """This lane and all that came from it."""
        out = [lane]
        for no in out:
            for e in self.lanes[no].history if no in self.lanes else ():
                if e.rounds:
                    out.append(e.rounds[0])
                elif e.branches:
                    out += range(int(e.answer), int(e.answer) + e.branches)
        return out

    def must_stay(self, lanes):
        """Whether something in these lanes must not be forgotten. If the workflow was told there that it's cancelled, it would be told again. And
        whoever has a lock has to give it back first.

        The engine and every run have to come to the same answer here and in `is_long`, because where a checkpoint was is a part of the keys of steps."""
        for l in (self.lanes[no] for no in lanes if no in self.lanes):
            for i, e in enumerate(l.history):
                if e.state == _CANCELLED:
                    return True
                if not l.lost and e.state in (_HELD, _POSTED) and e.what.startswith("lock ") \
                        and not any(later.state == _FREED and later.what == "un" + e.what for later in l.history[i + 1:]):
                    return True
        return False

    def is_long(self, lanes, every, size):
        """Whether these lanes have enough in them for a checkpoint. `size` is how big the state was at the last one."""
        steps, most, all = 0, max(_CHECKPOINT_BYTES, size), []
        for l in (self.lanes[no] for no in lanes if no in self.lanes):
            if not l.lost:
                steps += len(l.history)
                for e in l.history:
                    all += e.what, e.answer if e.state in (_DONE, _FAILED) else "", e.input or ""
        letters = sum(map(len, all))
        # A letter has at most four bytes, so most of the time there's no need to look at them.
        return steps >= every or letters * 4 >= most and sum(_size(text) for text in all) >= most

    def write(self, lane, step, what, answer, state):
        history = self.lanes[lane].history
        if step <= len(history):
            was = history[step - 1]
            e = history[step - 1] = _Entry(what, answer, state, was.tries, was.input if was.what == what else None)
        else:
            e = _Entry(what, answer, state)
            history.append(e)
        self.lanes[lane].last = self.count
        return e

    def ask(self, tag, lane, step, what, rest):
        self.asked += 1
        self.asks += _entry(tag, lane, step, what) + rest

    def reply(self, status, text):
        how, detail, why = self.stop or (_ENDED, 0, None)
        if why is not None:
            status, text = 2, why
        fresh = [(n, i + 1) for n, l in self.lanes.items() for i, e in enumerate(l.history) if e.fresh and e.state == _BEGUN]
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


class _Branch:
    """The workflow itself, or one of the branches of `all` and `race`."""

    def __init__(self, desk, lane=0, parent=None):
        self.id = desk.id
        self._desk, self._lane, self._step, self._run, self._parent = desk, lane, 0, desk.run, parent
        # What goes into the step it's at.
        self._gave = None
        # A lock whose part raised something that's no `Failure`. If that ends the run, someone fixes the code, and then the part goes on.
        self._owed, self._logs = "", 0
        # It has been told that it's cancelled. That follows from its history.
        self._knows = parent is not None and parent._knows
        # It has a lock, or had one where it split.
        self._locked = parent is not None and parent._locked
        # If these are the rounds of a loop: how many there were before this one.
        self._rounds = None
        # Whoever started this branch has gone on after it ended.
        self._past = parent is not None and (parent._past or len(desk.lanes[parent._lane].history) > parent._step)

    def is_here(self):
        return self._run == self._desk.run and _threading.get_ident() == self._desk.thread

    def refuse(self, why):
        """The code did something that can't work. That ends the run here, even if the workflow catches the error."""
        if self._run != self._desk.run:
            return _Gone()
        self._desk.wrong = self._desk.wrong or _Misuse(why)
        return self._desk.wrong

    def sure(self, act):
        """In a workflow, a wrong value is a mistake in its code."""
        try:
            return act()
        except (TypeError, ValueError) as e:
            raise self.refuse(str(e)) from None

    def _ready(self):
        """Before anything it does."""
        d = self._desk
        if self._run != d.run:
            raise _Gone()
        if d.wrong:
            raise d.wrong
        if d.stop:
            raise _Stop()
        if _threading.get_ident() != d.thread:
            raise self.refuse("a workflow can't use threads: do things side by side with clot.all()")
        if self._owed:
            self._free(self._owed)
            self._owed = ""

    # ---- Steps

    def step(self, kind, given, named):
        self._ready()
        try:
            gave = kind.input(given, named)
        except (TypeError, ValueError) as e:
            raise self.refuse(str(e)) from None
        if kind.most is not None:
            self._room(kind, gave)
        text = self._begin(kind, gave)
        if text is None:
            stage = self._desk.hands.client.stage
            text = self._act(kind, gave, (lambda: stage.play(kind, given, named, self._desk.hands, self.id)) if stage else lambda: kind.do(given, named))
        try:
            return _fit(text, kind.gives, kind.gives_what)
        except (TypeError, ValueError) as e:
            raise self.refuse(str(e)) from None

    def _act(self, kind, gave, do):
        """Does it now, and gives the answer as JSON."""
        d, name = self._desk, kind.name
        hands, s = d.hands, _Under(self._lane, self._step, self._key(), kind, gave)
        doing = _Doing(name, s.key, self.id, hands.client, lambda: d.now // 1000000)
        mark, why = _place.set(doing), None
        hands.enter(s)
        try:
            try:
                with _Within(self._traceparent()):
                    out = do()
                if doing.wrong:
                    raise doing.wrong
                how, text = 0, _to_json(out, f'what "{name}" returned')
            finally:
                _place.reset(mark)
        except Exception as e:
            how, text, why = self._went_wrong(kind, doing, e)
        except BaseException as e:
            if hands.back(s) or hands.dropped:
                raise self.refuse(str(e)) if isinstance(e, _Misuse) else e
            how, text, why = 4, str(e) or type(e).__name__, e
        if not hands.back(s):
            hands.ended(s, how, text, why)
            raise _Gone()
        if how == 4:
            raise self.refuse(text)
        if how == 1:
            self._again(kind, text, why)
        d.took(self._lane, self._step, s.began)
        if how == 2:
            self._give_up(name, text)
        if how == 3:
            self._set(name, "", _LOST)
            _complain(d.hands.client.stage, self._key(), name, why, f": {type(why).__name__}: {why}")
            raise Interrupted(f"interrupted at step {self._step}") from why
        self._set(name, text, _DONE)
        return text

    def _went_wrong(self, kind, doing, e):
        if doing.wrong:
            return 4, str(doing.wrong), e
        if isinstance(e, _NotJson):
            return 4, str(e), e
        if isinstance(e, Failure):
            try:
                return 2, _from_failure(e), e
            except _NotJson as bad:
                return 4, str(bad), bad
        return (3, "", e) if kind.once and not isinstance(e, NotDone) else (1, str(e) or type(e).__name__, e)

    def _room(self, kind, gave):
        """Goes on once fewer than `most` workflows are at this step."""
        d, name = self._desk, kind.name
        step = self._next() + 1
        history = d.lanes[self._lane].history
        # Then it can't be cancelled any more, because it may have happened.
        began = False
        if step <= len(history):
            e = history[step - 1]
            if e.what != name:
                return
            if e.state == _WAITING:
                if d.now < _due(e):
                    return
            elif e.state == _BEGUN:
                if kind.once and not e.fresh:
                    return
                began = True
            else:
                return
        its, inside = d.rooms.get((self._lane, step), ("", False))
        known = its == f"room {name}"
        if known and inside:
            return
        self._step, self._gave = step, gave
        if self._cancelled() and not began:
            self._give_in(name)
        if not known:
            self._ask(11, name, _struct.pack("<Q", kind.most))
        self._halt(_SUSPENDED, _FOREVER)

    def sleep(self, time):
        self._ready()
        ns = self.sure(lambda: _nanos(time))
        due = int(self._record(f"sleep {ns}", lambda: str(self._desk.now + ns)))
        if self._desk.now < due:
            self._rest(due)

    def wait(self, signal, timeout):
        self._ready()
        d, name, carries = self._desk, signal.name, f'what was sent as "{signal.name}"'
        ns = _FOREVER if timeout is None else self.sure(lambda: _nanos(timeout))
        what = f"wait {name} {ns}"
        if not self._advance(what):
            self._set(what, str(_FOREVER if ns >= _FOREVER - d.now else d.now + ns), _BEGUN)
        if self._entry().state != _DONE:
            due = int(self._entry().answer)
            its = next((m for m in d.inbox if m[0] == name), None)
            if its:
                # Before it's taken, because then it can't be put right any more.
                if not its[2]:
                    self.sure(lambda: _fit(its[1], signal._type, carries))
                d.change(4, self._lane, self._step, what, name)
            elif d.now < due:
                self._rest(due)
            else:
                self._set(what, "-", _DONE)
        got = self._entry().answer
        if got.startswith("!"):
            raise Failure(got[1:])
        return self.sure(lambda: _fit(got[1:], signal._type, carries)) if got.startswith("+") else None

    def send(self, to, name, text):
        self._ready()
        if not self._advance(f"send {to} {name} {text}"):
            self._ask(1, to, _text(name) + _text(text))
        self._hear_first()
        return self._entry().answer == "sent"

    def start(self, id, kind, text):
        self._ready()
        if not self._advance(f"call {id} {kind}"):
            self._ask(2, id, _text("") + _text(kind) + _text(text))

    def cancel(self, id):
        self._ready()
        if not self._advance(f"cancel {id}"):
            self._ask(6, id, b"")
        self._hear_first()

    def result(self, id):
        """What it returned, as JSON."""
        self._ready()
        if not self._advance(f"result {id}"):
            self._ask(7 if self._cancelled() else 3, id, b"")
        if self._entry().state == _POSTED:
            self._rest(_FOREVER)
        got = self._entry().answer
        if got.startswith("+"):
            return got[1:]
        raise _to_failure(got[1:]) if got.startswith("-") else Failure(f"there's no workflow {id}")

    def lock(self, name):
        self._ready()
        what = f"lock {name}"
        if not isinstance(name, str) or not name:
            raise self.refuse("a lock needs a name")
        if self._locked:
            raise self.refuse(f'lock "{name}" is inside another lock, and then two workflows could wait for each other')
        if not self._advance(what):
            self._ask(10, name, b"")
        state = self._entry().state
        if state == _POSTED:
            self._rest(_FOREVER)
        # It's one of the workflow's own steps, and happens to have this name.
        if state not in (_HELD, _FREED):
            self._changed()
        self._locked = True

    def unlock(self, name, error):
        if error is None or isinstance(error, (Failure, Interrupted)):
            self._ready()
            self._free(name)
        elif isinstance(error, Exception) and self._run == self._desk.run:
            self._owed = name

    def _free(self, name):
        what = f"unlock {name}"
        if not self._advance(what):
            self._set(what, "", _FREED)
        elif self._entry().state != _FREED:
            self._changed()
        self._locked = False

    # ---- What doesn't have to wait

    def now(self):
        """Milliseconds since 1970."""
        self._ready()
        return int(self._record("now", lambda: str(self._desk.now // 1000000)))

    def patched(self, name):
        self._ready()
        what, history, at = f"patched {name}", self._desk.lanes[self._lane].history, self._step
        while at < len(history) and history[at].state == _PATCHED:
            at += 1
            if history[at - 1].what == what:
                self._step = at
                return True
        # It did something else here, or this branch had ended and what came after it depends on what it said.
        if at < len(history) or self._past:
            return False
        # What was given was for the step before.
        self._step, self._gave = at + 1, None
        self._set(what, "", _PATCHED)
        return True

    def progress(self, value):
        self._ready()
        d, text = self._desk, self.sure(lambda: _to_json(value, "how far it is"))
        if self._was_here() or d.said == text:
            return
        d.said = text
        d.pending += _struct.pack("<BQ", 63, 0) + _text(text)

    def is_new(self):
        """Whether the workflow hasn't printed this yet."""
        d = self._desk
        if self._run != d.run or d.wrong or d.stop:
            return False
        self._logs += 1
        if self._logs <= d.logs.get(self._lane, 0):
            return False
        d.logs[self._lane] = self._logs
        return not self._was_here()

    def _was_here(self):
        """Whether an earlier run already got to what comes next."""
        at = self._next()
        return self._past or at < len(self._desk.lanes[self._lane].history) or (self._lane, at + 1) in self._desk.rooms

    # ---- Side by side

    def all(self, branches):
        self._ready()
        first, worst, any_knows, out = self._split(branches, "all"), None, self._knows, []
        for i, branch in enumerate(branches):
            ended, stop, knows = self._branch(first + i, branch)
            out.append(ended)
            worst, any_knows = _worse(worst, stop), any_knows or knows
        self._join(worst, any_knows, first, len(branches))
        for well, its in out:
            if not well:
                raise its
        return tuple(its for _, its in out)

    def race(self, branches):
        self._ready()
        if not branches:
            raise self.refuse("a race needs someone in it")
        what = f"first of {len(branches)}"
        first, worst, any_knows = self._split(branches, "race"), None, self._knows
        # Once it's decided, only the winner runs again, to get at its answer.
        winner, history = None, self._desk.lanes[self._lane].history
        if self._step < len(history) and history[self._step].what == what:
            winner = int(history[self._step].answer)
        for i, branch in enumerate(branches):
            if winner not in (None, i):
                continue
            ended, stop, knows = self._branch(first + i, branch)
            worst, any_knows = _worse(worst, stop), any_knows or knows
            if not ended:
                continue
            self._record(what, lambda: str(i))
            self._join(None, knows, first + i, 1)
            if not ended[0]:
                raise ended[1]
            return ended[1]
        self._join(worst, any_knows, first, len(branches))

    def loop(self, first, round):
        self._ready()
        if not callable(round):
            raise self.refuse("loop() takes a state and a function: clot.loop(Chat(), hear)")
        d, wants = self._desk, self.sure(lambda: _state_of(first, round))
        if not self._advance(_ROUNDS):
            d.change(68, self._lane, self._step, _ROUNDS, 0, d.every, None)
        if not self._entry().rounds:
            # It's one of the workflow's own steps, and happens to have this name.
            self._changed()
        lane, rounds, _, state = self._entry().rounds
        own = _Branch(d, lane, self)
        own._rounds = rounds

        def run():
            now = first if state is None else own._read_state(state, wants)
            while True:
                out = round(now)
                if isinstance(out, Done):
                    return out.result
                if out is None:
                    raise own.refuse("a round of loop() returned nothing: it has to return the state for the next one, or clot.done(…)")
                if _inspect.isawaitable(out):
                    if _inspect.iscoroutine(out):
                        out.close()
                    raise own.refuse("a round of loop() can't be an `async def`: write it like a workflow, as an ordinary function")
                own._ready()
                now = own._round_over(out, wants)
        ended = own.attempt(run)
        stop, d.stop = d.stop, None
        self._join(stop, own._knows, own._lane, 1)
        if not ended[0]:
            raise ended[1]
        return ended[1]

    def _read_state(self, text, wants):
        return self.sure(lambda: _fit(text, wants, "the state of a loop"))

    def _round_over(self, state, wants):
        """Gives the state for the next round, which begins in a new lane if there's a checkpoint."""
        d, up = self._desk, self._parent
        _, _, every, before = up._entry().rounds
        self._rounds += 1
        if self._was_here():
            return state
        # Every time, so that nobody has to wait for a checkpoint to hear that it can't be kept.
        text = self.sure(lambda: _to_json(state, "the state of a loop"))
        under = d.under(self._lane)
        if not d.is_long(under, every, _size(before or "")) or d.must_stay(under):
            return state
        d.change(68, up._lane, up._step, _ROUNDS, self._rounds, d.every, text)
        self._lane, self._step, self._logs, self._gave = d.next_lane - 1, 0, 0, None
        # As it will be for later runs, in case something gets lost on the way.
        return self._read_state(text, wants)

    def _split(self, branches, called):
        """Gives the number of the first branch's lane."""
        for b in branches:
            if not callable(b):
                raise self.refuse(f"{called}() takes functions: clot.{called}(lambda: a(), lambda: b()), and clot.{called}(*[…]) for a list of them")
        for i, b in enumerate(branches):
            # From a loop. All of them see what its variable is at the end.
            cells = getattr(b, "__closure__", None)
            if cells and any(b is not o and b.__code__ is getattr(o, "__code__", None) and _same(cells, o.__closure__) and _same(b.__defaults__, o.__defaults__)
                             and _same((b.__kwdefaults__ or {}).values(), (o.__kwdefaults__ or {}).values()) for o in branches[:i]):
                names = [n for n, c in zip(b.__code__.co_freevars, cells) if not callable(c.cell_contents)] or b.__code__.co_freevars
                raise self.refuse(f"these are all the same, because each of them uses the last {' and '.join(names)}. Write `lambda {', '.join(f'{n}={n}' for n in names)}: …`")
        what = f"split {len(branches)}"
        if not self._advance(what):
            self._desk.change(8, self._lane, self._step, what, len(branches))
        return int(self._entry().answer)

    def _branch(self, lane, branch):
        own = _Branch(self._desk, lane, self)
        ended = own.attempt(branch)
        stop, self._desk.stop = self._desk.stop, None
        return ended, stop, own._knows

    def _join(self, stop, knows, first, count):
        """What comes next depends on everything that these lanes did."""
        if stop:
            self._halt(*stop)
        self._knows, lanes = knows, self._desk.lanes
        lanes[self._lane].last = max(lanes[no].last for no in (self._lane, *range(first, first + count)))

    def attempt(self, act):
        """Runs it until it ends, and gives (True, what it returned) or (False, what it raised). `None` if it had to stop."""
        d, mark = self._desk, _place.set(self)
        try:
            try:
                out = True, act()
            except (Failure, Interrupted) as e:
                out = False, e
            except Exception:
                # Something came of catching what stops it.
                if self._run == d.run and (d.wrong or d.stop):
                    out = None
                else:
                    raise
            if self._run != d.run:
                raise _Gone()
            if d.wrong:
                raise d.wrong
            if d.stop:
                return None
            if self._owed:
                self._free(self._owed)
            return out
        except _Stop:
            if self._run != d.run:
                raise _Gone() from None
            return None
        finally:
            _place.reset(mark)

    # ---- Inside

    def _entry(self):
        return self._desk.lanes[self._lane].history[self._step - 1]

    def _key(self):
        return f"{self.id}#{self._step}" if self._lane == 0 else f"{self.id}#{self._lane}.{self._step}"

    def _traceparent(self):
        """What this step is part of, as a W3C `traceparent`. `None` if it isn't traced, or nobody here wants to know."""
        t = self._desk.trace
        if not t or not _otel():
            return None
        return f"00-{t[3:35]}-{_hash(f'{t[3:35]} {self.id} {self._lane} {self._step}'.encode(), 0) or 1:016x}-{t[53:]}"

    def _halt(self, how, detail=0, why=None):
        self._desk.stop = (how, detail, why)
        raise _Stop()

    def _changed(self):
        self._halt(_ENDED, 0, f"the code changed at step {self._step}")

    def _cancelled(self):
        return self._desk.cancelled and not self._knows

    def _give_in(self, what):
        """Tells the workflow that it's cancelled, instead of waiting. Only once, so it can wait while it cleans up."""
        self._set(what, "cancelled", _CANCELLED)
        self._knows = True
        raise Cancelled("cancelled")

    def _hear_first(self):
        """Another engine was asked, and hasn't answered yet. Being cancelled changes nothing about that."""
        if self._entry().state == _POSTED:
            self._halt(_SUSPENDED, _FOREVER)

    def _rest(self, until):
        """Has nothing to do before then."""
        if self._cancelled():
            self._give_in(self._entry().what)
        self._halt(_SUSPENDED, until)

    def _next(self):
        """How many steps come before the next one. The code doesn't ask for patches in between any more."""
        history, at = self._desk.lanes[self._lane].history, self._step
        while at < len(history) and history[at].state == _PATCHED:
            at += 1
        return at

    def _advance(self, what, gave=None):
        """Moves to the next step. `True` if it has been here before."""
        self._step, self._gave = self._next() + 1, gave
        history = self._desk.lanes[self._lane].history
        if self._step > len(history):
            return False
        e = history[self._step - 1]
        if e.what != what:
            self._halt(_ENDED, 0, _other_step(self._before(), e.what, what))
        if e.input is not None and gave is not None and not _same_json(e.input, gave):
            self._halt(_ENDED, 0, _other_input(what, e.input, gave))
        if e.state == _CANCELLED:
            self._knows = True
            raise Cancelled("cancelled")
        return True

    def _before(self):
        """The step before this one, or before the split if this is the first in a branch."""
        at, i = self, self._step - 1
        while at:
            for e in reversed(self._desk.lanes[at._lane].history[:i]):
                if e.state != _PATCHED:
                    return e.what
            if at._rounds is not None:
                return _ROUND
            at = at._parent
            i = at._step if at else 0
        return None

    def _set(self, what, answer, state):
        self._desk.change(3, self._lane, self._step, what, answer, state)
        self._desk.note(self._lane, self._step, self._gave)

    def _record(self, what, first):
        if not self._advance(what):
            self._set(what, first(), _DONE)
        return self._entry().answer

    def _ask(self, tag, what, rest):
        self._desk.ask(tag, self._lane, self._step, what, rest)
        self._halt(_SUSPENDED, _FOREVER)

    def _settle(self):
        """Nothing may reach the outside before everything that led to it is on disk."""
        if self._desk.lanes[self._lane].last > self._desk.saved:
            self._halt(_SAVING)

    def _begin(self, kind, gave):
        """The recorded answer, or `None` to do it now."""
        name = kind.name
        # A replay is mostly this, so it's here as well. Everything else goes the long way.
        history, at = self._desk.lanes[self._lane].history, self._step
        if at < len(history):
            e = history[at]
            if e.state == _DONE and e.what == name and (gave is None or e.input is None or e.input == gave):
                self._step, self._gave = at + 1, gave
                return e.answer
        if self._advance(name, gave):
            e = self._entry()
            if e.state == _DONE:
                return e.answer
            if e.state == _LOST:
                raise Interrupted(f"interrupted at step {self._step}")
            if e.state == _FAILED:
                raise _to_failure(e.answer)
            if e.state == _AWAY:
                self._halt(_SUSPENDED, _FOREVER)
            if e.state not in (_BEGUN, _WAITING):
                self._changed()
            if e.state == _BEGUN:
                self._settle()
                if not kind.once or e.fresh:
                    e.fresh = False
                    return None
                self._set(name, "", _LOST)
                raise Interrupted(f"interrupted at step {self._step}")
            if self._desk.now < _due(e):
                self._rest(_due(e))
        if kind.once:
            self._set(name, "", _BEGUN)
            self._entry().fresh = True
        self._settle()
        return None

    def _again(self, kind, why, error):
        d, history = self._desk, self._desk.lanes[self._lane].history
        tries = 1 + (history[self._step - 1].tries if self._step <= len(history) else 0)
        if tries >= kind.attempts:
            self._give_up(kind.name, why)
        if self._cancelled():
            self._give_in(kind.name)
        wait = _wait_after(tries, f"{self.id}#{self._lane}.{self._step}")
        due = _FOREVER if wait > _FOREVER - d.now else d.now + wait
        # Or a mistake in the code would be tried for ever, and nobody would know.
        _complain(d.hands.client.stage, self._key(), kind.name, error, f", attempt {tries}: {type(error).__name__}: {why}. Again in {wait / 1e9:.1f} s")
        d.change(13, self._lane, self._step, kind.name, f"{due} -{why}", tries)
        d.note(self._lane, self._step, self._gave)
        self._halt(_SUSPENDED, due)

    def _give_up(self, what, why):
        self._set(what, why, _FAILED)
        raise _to_failure(why) from None


# ---- Why a workflow no longer fits what it did. Blood says the same, in known.blood.


def _other_step(before, was, now):
    how = (f"the code now begins with {_in_words(now)}, but this workflow began with {_in_words(was)}" if before is None
           else f"after {_in_words(before)}, the code now does {_in_words(now)}, but this workflow did {_in_words(was)}")
    return f'{how}. If you added {_in_words(now)}, put it in: if clot.patched("…"):'


def _other_input(what, was, now):
    at = next((i for i, (a, b) in enumerate(zip(was, now)) if a != b), min(len(was), len(now)))

    def around(s):
        if len(s) <= 200:
            return s
        start = max(at - 60, 0)
        return f"{'…' if start else ''}{s[start:start + 200]}{'…' if start + 200 < len(s) else ''}"
    return f"{_beginning(what)}: input was {around(was)}, now {around(now)}"


def _in_words(what):
    first, *rest = what.split(" ")
    if what == _ROUNDS:
        return "a loop"
    if what == _ROUND:
        return "the beginning of a round"
    if first == "wait" and rest:
        return f'signal "{" ".join(rest[:-1])}"'
    if first == "sleep":
        return "a sleep"
    if first in ("lock", "unlock") and rest:
        return f'{first} "{" ".join(rest)}"'
    if first == "call" and len(rest) == 2:
        return f"the start of {rest[1]} {rest[0]}"
    if first == "result" and rest:
        return f"the result of {' '.join(rest)}"
    if first == "split" and rest:
        return f"{rest[0]} things side by side"
    return f'"{_beginning(what)}"'


def _beginning(s):
    return s if len(s) <= 100 else s[:100] + "…"


def _same(a, b):
    """Whether these are the very same things."""
    a, b = list(a or ()), list(b or ())
    return len(a) == len(b) and not any(x is not y for x, y in zip(a, b))


def _same_json(a, b):
    """The order of what's in an object doesn't matter."""
    if a == b:
        return True
    try:
        return _json.dumps(_json.loads(a), sort_keys=True) == _json.dumps(_json.loads(b), sort_keys=True)
    except ValueError:
        return False


# ---- Values


class _NotJson(TypeError):
    pass


def _plain(o):
    """What `json` doesn't know, as something it does."""
    if _dataclasses.is_dataclass(o) and not isinstance(o, type):
        return {f.name: getattr(o, f.name) for f in _dataclasses.fields(o) if f.init}
    if isinstance(o, (_datetime.datetime, _datetime.date, _datetime.time)):
        return o.isoformat()
    if isinstance(o, (_uuid.UUID, _decimal.Decimal)):
        return str(o)
    if isinstance(o, _enum.Enum):
        return o.value
    # Pydantic, without importing it.
    if hasattr(o, "model_dump"):
        return o.model_dump(mode="json")
    if isinstance(o, _abc.Set):
        raise TypeError("there's a set in it, and JSON only has lists")
    raise TypeError(f"there's {_a(type(o).__name__)} in it, and that isn't JSON")


_dump = _json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False, default=_plain).encode
_quote = _json.encoder.encode_basestring
_scan = _json.JSONDecoder().scan_once
_BIG = 2**63
_HALF = _re.compile("[\ud800-\udfff]")


def _to_json(value, what):
    """Nothing at all is an empty text."""
    if value is None:
        return ""
    # Replaying comes through here for every step there was, and these are most of them.
    if type(value) is int and -_BIG < value < _BIG:
        return repr(value)
    try:
        text = _quote(value) if type(value) is str else _dump(value)
    except (TypeError, ValueError, RecursionError) as e:
        if _inspect.iscoroutine(value):
            value.close()
            e = "it's what an `async def` gives, and nobody waited for it"
        raise _NotJson(f"{what} can't be kept as JSON: {e}") from None
    # Half of a letter that needs two. UTF-8 can't have one alone, but JSON can write it.
    return text if text.isascii() else _HALF.sub(lambda m: f"\\u{ord(m[0]):04x}", text)


def _from_json(text):
    """Something that others sent may be just a text."""
    if not text:
        return None
    try:
        value, end = _scan(text, 0)
        if end == len(text):
            return value
    except (StopIteration, ValueError):
        pass
    # There's space around it, or it isn't JSON.
    try:
        return _json.loads(text)
    except ValueError:
        return text


def _fit(text, type, what):
    """What JSON says, as a `type`. A `TypeError` if it isn't one."""
    value = _from_json(text)
    make = _shape(type)
    if make is _any:
        return value
    try:
        return make(value, "", False)
    except _Unfit as e:
        got = _dump(e.got)
        raise TypeError(f"{what}{': ' + e.at.lstrip('.') if e.at else ''} should be {e.want}, not {got if len(got) <= 100 else got[:100] + '…'}") from None


def _state_of(first, round):
    """What the state of a loop is, as far as anyone says."""
    if _inspect.isfunction(round) or _inspect.ismethod(round):
        takes = next(iter(_inspect.signature(round).parameters), None)
        hints = _hints(round, getattr(round, "__name__", "a round"))
        if takes in hints:
            return hints[takes]
    # `list` says nothing about what's in it, so that stays as JSON has it.
    return _t.Any if type(first) in (dict, list, str, int, float, bool, type(None)) else type(first)


class _Unfit(Exception):
    def __init__(self, at, want, got):
        self.at, self.want, self.got = at, want, got


def _any(v, at, strict):
    return v


_shapes: dict[_t.Any, _t.Any] = {_t.Any: _any, object: _any}


def _shape(t):
    """What turns JSON into a `t`: gets the value, where it is, and whether fields that nobody knows are wrong."""
    try:
        if t in _shapes:
            return _shapes[t]
    except TypeError:
        return _new_shape(t)
    # Some types have themselves in them.
    _shapes[t] = lambda v, at, strict: made(v, at, strict)
    try:
        made = _shapes[t] = _new_shape(t)
    except BaseException:
        del _shapes[t]
        raise
    return made


def _new_shape(t):
    if isinstance(t, _t.TypeVar):
        return _any
    if t is None or t is type(None):
        return _check("null", lambda v: v is None)
    if t is bool:
        return _check("a bool", lambda v: type(v) is bool)
    if t is int:
        return _check("an int", lambda v: type(v) is int)
    if t is str:
        return _check("a str", lambda v: type(v) is str)
    if t is float:
        return _read("a float", lambda v: type(v) in (int, float), float)
    of, args = _t.get_origin(t), _t.get_args(t)
    if of is _t.Annotated:
        return _shape(args[0])
    if hasattr(t, "__supertype__"):
        return _shape(t.__supertype__)
    if hasattr(of or t, "__value__"):
        return _shape((of or t).__value__)
    if of is _t.Literal:
        return _read(" or ".join(map(repr, args)), lambda v: any(type(v) is type(a) and v == a for a in args), lambda v: v)
    if of is _t.Union or of is _types.UnionType:
        return _one_of(t, args)
    of = of or t
    if of in (list, _abc.Sequence, _abc.MutableSequence, _abc.Iterable, _abc.Collection):
        one = _shape(args[0]) if args else _any

        def many(v, at, strict):
            if type(v) is not list:
                raise _Unfit(at, "a list", v)
            return v if one is _any else [one(x, f"{at}[{i}]", strict) for i, x in enumerate(v)]
        return many
    if of is tuple and (not args or args[-1] is Ellipsis):
        some = _shape(list[args[0]] if args else list)
        return lambda v, at, strict: tuple(some(v, at, strict))
    if of is tuple:
        return _fixed([_shape(a) for a in args], f"a list of {len(args)}", tuple)
    if of in (dict, _abc.Mapping, _abc.MutableMapping):
        k, one = (args[0], _shape(args[1])) if args else (str, _any)
        named = None if k in (str, _t.Any) else _shape(k)

        def table(v, at, strict):
            if type(v) is not dict:
                raise _Unfit(at, "an object", v)
            return {_name_in(named, k, x, at): one(y, f"{at}.{x}", strict) for x, y in v.items()}
        return table
    if of in (set, frozenset, _abc.Set, _abc.MutableSet):
        raise TypeError(f"{_called(t)} can't be kept as JSON: use a list")
    if not isinstance(of, type):
        raise TypeError(f"{_called(t)} can't be kept as JSON")
    if issubclass(of, _enum.Enum):
        def pick(v, at, strict):
            try:
                return of(v)
            except ValueError:
                raise _Unfit(at, "one of " + ", ".join(_dump(e.value) for e in of), v) from None
        return pick
    if issubclass(of, _datetime.datetime):
        return _read("a date with a time", lambda v: type(v) is str, lambda v: of.fromisoformat(v[:-1] + "+00:00" if v.endswith("Z") else v))
    if issubclass(of, (_datetime.date, _datetime.time)):
        return _read("a date" if issubclass(of, _datetime.date) else "a time", lambda v: type(v) is str, of.fromisoformat)
    if issubclass(of, (_uuid.UUID, _decimal.Decimal)):
        return _read(_a(of.__name__), lambda v: type(v) is str, of)
    if _dataclasses.is_dataclass(of):
        hints, need = _hints(of, of.__name__), _dataclasses.MISSING
        return _fields(of.__name__, {f.name: _shape(hints[f.name]) for f in _dataclasses.fields(of) if f.init},
                       {f.name for f in _dataclasses.fields(of) if f.init and f.default is need and f.default_factory is need}, of)
    if _t.is_typeddict(of):
        return _fields(of.__name__, {n: _shape(h) for n, h in _hints(of, of.__name__).items()}, of.__required_keys__, dict)
    if issubclass(of, tuple) and hasattr(of, "_fields"):
        hints = _hints(of, of.__name__)
        return _fixed([_shape(hints.get(n, _t.Any)) for n in of._fields], f"a list of {len(of._fields)}", lambda its: of(*its))
    # Pydantic, without importing it.
    if hasattr(of, "model_validate"):
        return _read(_a(of.__name__), lambda v: True, of.model_validate)
    raise TypeError(f"{_called(t)} can't be kept as JSON: use a dataclass")


def _called(t):
    return t.__name__ if type(t) is type else str(t)


def _a(name):
    return f"{'an' if name[:1] in 'AEIOaeio' else 'a'} {name}"


def _check(want, is_one):
    def same(v, at, strict):
        if not is_one(v):
            raise _Unfit(at, want, v)
        return v
    return same


def _read(want, is_one, make):
    def made(v, at, strict):
        try:
            if is_one(v):
                return make(v)
        except (ValueError, TypeError, ArithmeticError):
            pass
        raise _Unfit(at, want, v)
    return made


def _one_of(t, args):
    shapes = [_shape(a) for a in args]

    def made(v, at, strict):
        wrong = []
        # One that has all the fields is the right one, and one that only ignores some may not be.
        for exactly in (True,) if strict else (True, False):
            for s in shapes:
                try:
                    return s(v, at, exactly)
                except _Unfit as e:
                    wrong.append(e)
        # If only one of them could be meant, that says best what's wrong with it.
        last = [(a, e) for a, e in zip(args, wrong[-len(shapes):]) if a is not type(None)]
        deep = [e for _, e in last if e.at != at] or [e for _, e in last if v is not None]
        raise deep[0] if len(deep) == 1 else _Unfit(at, " or ".join("null" if a is type(None) else _called(a) for a in args), v)
    return made


def _fixed(shapes, want, make):
    def made(v, at, strict):
        if type(v) is not list or len(v) != len(shapes):
            raise _Unfit(at, want, v)
        return make([s(x, f"{at}[{i}]", strict) for i, (s, x) in enumerate(zip(shapes, v))])
    return made


def _name_in(shape, k, name, at):
    """The names in an object are always texts in JSON."""
    if shape is None:
        return name
    try:
        return shape(int(name) if k is int else name, f"{at}.{name}", False)
    except ValueError:
        raise _Unfit(f"{at}.{name}", "an int", name) from None


def _fields(name, shapes, needed, make):
    def made(v, at, strict):
        if type(v) is not dict:
            raise _Unfit(at, _a(name), v)
        for n in needed:
            if n not in v:
                raise _Unfit(at, f"{_a(name)} with `{n}`", v)
        if strict and v.keys() - shapes.keys():
            raise _Unfit(at, _a(name), v)
        return make(**{n: shapes[n](x, f"{at}.{n}", strict) for n, x in v.items() if n in shapes})
    return made


def _from_failure(e):
    """As one text. Most have no data, and then it's just the reason."""
    data = _to_json(e.data, "the data of a Failure")
    return f"\1{len(e.reason.encode(errors='replace'))}:{e.reason}{data}" if data or e.reason.startswith("\1") else e.reason


def _to_failure(text):
    size, colon, rest = text[1:].partition(":")
    rest = rest.encode()
    if not text.startswith("\1") or not colon or not (size.isascii() and size.isdigit()) or int(size) > len(rest):
        return Failure(text)
    try:
        return Failure(rest[:int(size)].decode(), _from_json(rest[int(size):].decode()))
    except UnicodeDecodeError:
        return Failure(text)


_UNITS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}


def _millis(time):
    its = _re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(ms|s|m|h|d)", time) if isinstance(time, str) else None
    if not its:
        raise ValueError(f'{time!r} isn\'t a time: write "90s", "5m", "1h" or "3d"')
    ms = float(its[1]) * _UNITS[its[2]]
    if ms > 9e12:
        raise ValueError(f'"{time}" is too long: at most 100,000 days')
    return ms


def _nanos(time):
    return int(_millis(time) * 1000 + 0.5) * 1000


_shown = {}  # The steps that `clot dev` has shown an error of.


def _complain(stage, who, what, error, how):
    """Says that a step failed. `clot dev` says so itself, so there it's only where, and only the first time. A test hears of it once, too."""
    if stage:
        if (who, what) in stage.shown:
            return
        stage.shown.add((who, what))
    if stage or not _os.environ.get("CLOT_DEV"):
        print(f"clot: {who} {what}{how}", file=_sys.stderr)
    elif error is not None and (who, what) not in _shown:
        if len(_shown) >= 1000:
            _shown.clear()
        _shown[who, what] = True
        _show_error(error)


def _show_error(error):
    """With where in the program it was, and without what clot itself was doing."""
    shown = _traceback.TracebackException.from_exception(error)
    its = [f for f in shown.stack if f.filename != __file__]
    if its:
        shown.stack = _traceback.StackSummary.from_list(its)
    print("".join(shown.format()), end="", file=_sys.stderr)


def _wait_after(n, key):
    """How long to wait before a step is tried again: 0.1 s, then twice as long each time, up to a minute. A bit less, so that not all of them come at
    the same moment."""
    ns = 100_000_000
    for _ in range(1, n):
        if ns >= 60_000_000_000:
            break
        ns = 60_000_000_000 if ns > 30_000_000_000 else ns * 2
    return ns - _crc32c(f"{key} {n}".encode(errors="replace")) % (ns // 2 + 1)


def _due(entry):
    """When a step that failed is due again."""
    return int(entry.answer.split(" ")[0])


def _worse(a, b):
    """Which of two stops the whole run ends with."""
    if not a or not b:
        return a or b
    for how in (_ENDED, _SAVING):
        for x in (a, b):
            if x[0] == how:
                return x
    return b if b[1] < a[1] else a


# ---- Bytes


def _text(s):
    b = s.encode(errors="replace")
    return _struct.pack("<I", len(b)) + b


def _size(s):
    """In bytes, once it's written down."""
    return len(s) if s.isascii() else len(s.encode(errors="replace"))


def _entry(tag, lane, step, what):
    return _struct.pack("<BQII", tag, 0, lane, step) + _text(what)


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
    tag = r.take("B")
    if tag == 70:
        d.every, tag = r.take("QB")
    if tag != 1:
        raise ValueError("a job starts with its workflow")
    d.id, _, d.kind, d.input = r.text(), r.text(), r.text(), r.text()
    while r.at < len(r.data):
        tag = r.take("B")
        if tag in (2, 12):
            r.take("Q")
            d.inbox.append((r.text(), r.text(), tag == 12))
        elif tag == 11:
            # Something that its key keeps. Only workflows from Blood use those.
            for _ in range(3):
                r.text()
        elif tag == 16:
            r.take("Q")
            d.cancelled = True
        elif tag == 57:
            r.take("Q")
            d.trace = r.text()
        elif tag == 68:
            _, lane, step, rounds, every, _, has_state = r.take("QIIQQQB")
            d.apply(tag, lane, step, _ROUNDS, rounds, every, r.text() if has_state else None)
        elif tag == 69:
            _, d.next_lane, _ = r.take("QIQ")
        elif tag == 62:
            _, lane, step = r.take("QII")
            d.lanes[lane].history[step - 1].input = r.text()
        else:
            _, lane, step = r.take("QII")
            what = r.text()
            if tag == 3:
                d.apply(tag, lane, step, what, r.text(), r.take("B"))
            elif tag == 8:
                d.apply(tag, lane, step, what, r.take("I"))
            elif tag == 13:
                d.apply(tag, lane, step, what, r.text(), r.take("Q"))
            elif tag == 61:
                r.take("Q")
                d.rooms[lane, step] = what, r.take("B") == 1
            else:
                raise ValueError(f"record {tag} is new to this version")
    for l in d.lanes.values():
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
        self.still = False  # In `simulate`, it stands still while anyone does something.

    def hear(self, sent):
        read = _time.monotonic_ns()
        fresh = sent - read
        # Clocks don't run at exactly the same speed, so what was known only holds for a while. And jobs come in order, so if
        # this was sent earlier than the last one, the engine's clock was set back.
        self.ahead = fresh if self.ahead is None or sent < self.sent else max(fresh, self.ahead - (read - self.read) // 4096)
        self.sent, self.read = sent, read

    def at(self, here):
        """What time it was there when `monotonic_ns` was that here."""
        return self.sent if self.still else here + self.ahead


class _Under:
    """A step that's under way."""
    __slots__ = ("lane", "step", "key", "kind", "gave", "began", "ticket", "away", "told", "end")

    def __init__(self, lane, step, key, kind, gave):
        self.lane, self.step, self.key, self.kind, self.gave = lane, step, key, kind, gave
        self.began, self.ticket, self.away, self.told, self.end = _time.monotonic_ns(), 0, False, False, None


def _has_room():
    """Whether another thread fits below the limit on this process, with something left for what the steps do."""
    try:
        import resource
        if resource.getrlimit(resource.RLIMIT_DATA)[0] == resource.RLIM_INFINITY:
            return True
        stack = _threading.stack_size() or resource.getrlimit(resource.RLIMIT_STACK)[0]
        # It's never touched, so this only asks.
        _mmap.mmap(-1, (8 << 20 if stack == resource.RLIM_INFINITY else stack) + (32 << 20), flags=_mmap.MAP_PRIVATE | _mmap.MAP_ANONYMOUS).close()
    except ImportError:
        return True  # Windows has no such limits.
    except (OSError, MemoryError):
        return False
    return True


class _Hands:
    """Runs what the engine sends, one workflow after the other. A step that takes longer than a moment doesn't hold up the others:
    a second thread, which is always looking, then takes over. It hands the step over to the engine, runs the workflow again to
    see what else there is to do, and goes on with the next one. The first thread only finishes its step. So as long as
    steps are quick, everything stays in one thread, and nothing has to change hands."""

    MOMENT = 0.005

    def __init__(self, workflows, send, client, tally=None):
        # `client` is for steps that start workflows.
        self.workflows, self.send, self.client, self.tally = workflows, send, client, tally
        self.desks, self.clock, self.desk = {}, _Clock(), None
        self.clock.still = client.stage is not None
        # When the workflow that's running began, for `_Line.look`.
        self.since = None
        self.lock, self.step = _threading.Lock(), None
        self.away, self.untold, self.news, self.tickets, self.first = {}, [], [], 0, _FOREVER
        self.awake, self.asleep = _threading.Event(), False
        self.over, self.why, self.dropped = _threading.Event(), None, False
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
            if not self.dropped:
                return
            self.why = ConnectionError("a test crashed here")
        except BaseException as e:
            self.why = e
        self.over.set()

    def run(self, job):
        r = _Reader(job)
        who, place, sent, carry_on = r.take("QIQB")
        self.clock.hear(sent)
        if carry_on:
            d = self.desks[place]
            d.pending, d.asks, d.asked, d.stop, d.wrong = bytearray(), bytearray(), 0, None, None
            # The job before may have said that some lanes weren't saved. That's over, even if nothing was added since.
            for lane in d.lanes.values():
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
        d.thread, status, text = _threading.get_ident(), 3, ""
        try:
            flow = self.workflows.get(d.kind)
            if not flow:
                raise _Misuse(f"this worker has no workflow called {_dump(d.kind)}")
            ended = _Branch(d).attempt(lambda: flow._run(d.input))
            if ended and ended[0]:
                status, text = 0, _to_json(ended[1], f'what "{d.kind}" returned')
            elif ended:
                status, text = 1, _from_failure(ended[1]) if isinstance(ended[1], Failure) else str(ended[1])
        except (Exception, _Misuse) as e:
            # A mistake in the code. Set aside, so that it can be fixed and tried again.
            _show_error(e)
            status, text, d.stop = 2, str(e) if isinstance(e, (_Misuse, _NotJson)) else f"{type(e).__name__}: {e}", None
        # Whatever is still going on belongs to a run that's over.
        d.run += 1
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
            if s and s is seen and (go := self._another()):
                with self.lock:
                    if self.step is not s:
                        go.put(False)
                        continue
                    self.step, s.away, self.tickets = None, True, self.tickets + 1
                    s.ticket = self.tickets
                    self.away[s.ticket] = s
                    self.untold.append(s)
                    self.first = min(self.first, s.began + s.kind.limit)
                if self.tally:
                    self.tally.step(1)
                go.put(True)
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
                self.awake.wait(None if self.first == _FOREVER else max(self.first - now, 0) / 1e9)
            self.asleep, quiet = False, 0

    def _another(self):
        """A thread that looks from now on, once it hears `True`. Or nothing, if there's no room for one. Then the step holds up the others until
        another one has ended, which is slow, but nothing is lost. Each thread reserves its whole stack, usually 8 MB, and that counts as memory."""
        if not _has_room():
            return None
        go = _queue.SimpleQueue()
        try:
            _threading.Thread(target=lambda: go.get() and self._look(), daemon=True).start()
        except (RuntimeError, MemoryError):
            return None
        return go

    def _take_over(self, s):
        d = self.desk
        # Whatever the other thread still does with it counts for nothing.
        d.run += 1
        history, kind = d.lanes[s.lane].history, s.kind
        if s.step > len(history) or history[s.step - 1].state != _BEGUN:
            d.change(3, s.lane, s.step, kind.name, "", _BEGUN)
            d.note(s.lane, s.step, s.gave)
        history[s.step - 1].state = _AWAY
        d.handed += _entry(9, s.lane, s.step, kind.name) + _struct.pack("<QQBQQQQ", s.ticket, kind.limit, 0 if kind.once else 1, 100_000_000, 2, 60_000_000_000, kind.attempts)
        d.handed_count += 1
        # The rest is asked again.
        d.asks, d.asked, d.stop = bytearray(d.handed), d.handed_count, None
        self._run()

    def _too_late(self, now):
        with self.lock:
            late = [s for s in self.away.values() if not s.end and s.began + s.kind.limit <= now]
            self.first = min((s.began + s.kind.limit for s in self.away.values() if not s.end and s not in late), default=_FOREVER)
        for s in late:
            self.ended(s, 3 if s.kind.once else 1, "" if s.kind.once else f"it took longer than {s.kind.limit / 1e9:g} s", None)

    def ended(self, s, how, text, why):
        """Only the first time counts: a step can still end after it took too long."""
        text = _text(text)
        with self.lock:
            if s.end:
                return
            s.end = _struct.pack("<BQB", 4, s.ticket, how) + text + _struct.pack("<QQ", self.clock.at(s.began), self.clock.at(_time.monotonic_ns()))
            if s.told:
                self._close(s)
        if how != 0:
            _complain(self.client.stage, s.key, s.kind.name, why, f": {type(why).__name__ + ': ' + str(why) if why else 'it took too long'}")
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


def _table(workflows):
    """What this program has, by name."""
    if isinstance(workflows, (str, dict, Workflow)) or not isinstance(workflows, _abc.Iterable):
        raise TypeError("give the workflows in a list: clot.serve([order])")
    table = {}
    for w in workflows:
        if not isinstance(w, Workflow):
            raise TypeError(f"{getattr(w, '__name__', w)!r} isn't a workflow: put @clot.workflow above it")
        if w.name in table:
            raise ValueError(f"there are two workflows called {w.name}")
        # Says now if there's something wrong with them.
        w._types
        table[w.name] = w
    return table


def _hello(version, workflows):
    """How a worker says that it's here, which version of the workflows it has, which workflows, and which signals those wait for."""
    version = _os.environ.get("CLOT_VERSION", "") if version is None else version
    name = version.encode()
    if len(name) > 200 or any(b < 33 or b == 127 for b in name):
        raise ValueError(f"{version!r} can't be a version: at most 200 bytes, without spaces")
    if not 0 < len(workflows) <= 10000 or len(_signals) > 10000:
        raise ValueError("a worker needs at least one workflow, and at most 10000 of them and of signals")
    hello = b"ELLO" + _text(version) + b"".join(_struct.pack("<I", len(names)) + b"".join(map(_text, names)) for names in (workflows, _signals))
    if len(hello) > 1 << 20:
        raise ValueError("the names of these workflows and signals are too long")
    return hello


def _urls_of(url):
    if url:
        return url
    return [u.strip() for u in _os.environ.get("CLOT_URL", "").split(",") if u.strip()] or "http://127.0.0.1:7878"


def serve(workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], *, url: str | list[str] | None = None, token: str | None = None, version: str | None = None,
          at_once: int = 1, ahead: int | None = None) -> None:
    """Runs these workflows, until this program is told to stop.

    It connects to the engine, and again whenever the connection breaks. It only raises if the engine says no. On SIGTERM and SIGINT it finishes the
    steps it's on, and then returns. Call it from the main thread.

    `url`: where the engine is. Without it, that's `CLOT_URL`, or this machine. For a cluster, all its machines, in `CLOT_URL` with commas between
    them. If the engine started this program, it already knows.
    `token`: what the engine has as `CLOT_TOKEN`.
    `version`: which version of the code this is, for example its commit. If it isn't given, it's `CLOT_VERSION`. A workflow stays with the version
    that it began on. Without one, there's nothing to keep apart, and `patched` is for changes.
    `at_once`: how many workflows to run at once, each over its own connection and in its own thread. More than one only helps if steps keep this
    program busy without waiting. But if one crashes it, the engine can't tell which one it was.
    `ahead`: how many workflows each connection can have at once, including those whose slow steps go on here. The next ones go to whoever has
    room first. Usually that's 1000, of which 256 can be waiting."""
    table = _table(workflows)
    hello, token = _hello(version, table), _os.environ.get("CLOT_TOKEN", "") if token is None else token
    # The engine that started this program talks to it over stdin and stdout.
    if _os.environ.pop("CLOT_STDIO", "") == "1":
        _obey(table, hello, _Engine(_urls_of(None), token))
    else:
        _connect(table, hello, _urls_of(url), token, at_once, ahead)
    _sys.stderr.flush()


def _obey(workflows, hello, client):
    # Anything else that prints would garble what the engine hears, so that goes to stderr.
    hears, says = _os.dup(0), _os.dup(1)
    _os.dup2(2, 1)
    nothing = _os.open(_os.devnull, _os.O_RDONLY)
    _os.dup2(nothing, 0)
    _os.close(nothing)
    _say(says, hello)
    inbox, hands, ready = _Inbox(), _Hands(workflows, lambda data: _say(says, data), client), _selectors.DefaultSelector()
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


def _connect(workflows, hello, url, token, at_once, ahead):
    leaving, no, client = _threading.Event(), [], _Engine(url, token)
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
                    line = _Line(_Where(url, token), token, workflows, leaving, hello, client, ahead, engine, spread)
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
    if no:
        raise no[0]


class _Line:
    """One connection to an engine, and the thread that works for it."""

    def __init__(self, where, token, workflows, leaving, hello, client, ahead=None, engine=0, spread=None):
        self.client, self.engine, self.spread = client, engine, spread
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
                if not self.client.stage:
                    print(f"clot: {self.at.netloc}: {e}. Connecting again", file=_sys.stderr, flush=True)
                self.where.next(self.url, self.engine)
            # They shouldn't all come back at the same moment.
            # One that worked for a while says nothing about the next.
            pause = first if self.met and _time.monotonic() - self.met > 1 else min(pause * grows, longest)
            # In a test, nobody waits for that.
            self.leaving.wait(0.001 if self.client.stage else pause * (0.5 + _random.random() / 2))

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
        inbox, hands, ready = _Inbox(have), _Hands(self.workflows, s.sendall, self.client, self.tally), _selectors.DefaultSelector()
        ready.register(s, _selectors.EVENT_READ)
        ready.register(hands.hears, _selectors.EVENT_READ)
        self.hands = hands
        self.client.stage and self.client.stage.lines.update({hands: s})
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


# ---- From any program


class Client:
    """Starts workflows and talks to them, from any program, with an engine that you say. Threads can share one.

        c = clot.Client("https://clot.example.com", token=token)
        h = c.start(order, "order-1", item)
        print(h.result())

    For a cluster, give the addresses of all its machines. Without `url` and `token`, it's `CLOT_URL` or this machine, and `CLOT_TOKEN`. If the engine
    can't be reached, it keeps trying for as long as `patience`."""

    def __init__(self, url: str | list[str] | None = None, *, token: str | None = None, patience: str = "30s"):
        self._engine = _Engine(_urls_of(url), _os.environ.get("CLOT_TOKEN") if token is None else token, patience)

    @_t.overload
    def start(self, flow: Workflow[None, _O], id: str) -> Handle[_O]: ...
    @_t.overload
    def start(self, flow: Workflow[_I, _O], id: str, input: _I) -> Handle[_O]: ...
    def start(self, flow, id, input=None):
        """The same as `clot.start` for this engine."""
        return self._engine.begin(flow, id, input)

    def get(self, flow: Workflow[_t.Any, _O], id: str) -> Handle[_O]:
        return Handle(flow, id, self._engine)

    def status(self, id: str) -> dict[str, _t.Any] | None:
        """`{"id": ..., "status": "running"}`, or `done` with a `result`, or `failed` or `stuck` with a `reason`. `None` if there's no such workflow."""
        status, text = self._engine.call("GET", ["workflows", id], {}, "", 404)
        return None if status == 404 else _readable(_json.loads(text))

    def list(self, *, status: str = "", doing: str = "", kind: str = "", version: str = "", prefix: str = "") -> _t.Iterator[dict[str, _t.Any]]:
        """Every workflow that fits, one after the other: `{"id": ..., "status": ..., "kind": ..., "began": ..., "doing": ..., "why": ...}`, with times in
        milliseconds since 1970. `status` is `running`, `stuck`, `done`, `failed`, `paused` or `unfinished`, `doing` is what they're doing now, and
        `prefix` is what the id begins with. They come in no useful order, and one that ends meanwhile can come twice."""
        query = {k: v for k, v in dict(status=status, doing=doing, kind=kind, version=version, prefix=prefix).items() if v}
        while True:
            page = _json.loads(self._engine.call("GET", ["workflows"], query, "")[1])
            yield from map(_readable, page["workflows"])
            if "next" not in page:
                return
            query["from"] = page["next"]

    def history(self, id: str, *, checkpoint: int | None = None) -> dict[str, _t.Any] | None:
        """What a workflow did and what it waits for, or `None` if there's no such workflow. Once it has ended, it only
        has `steps` if it failed, or if the engine was told to keep them.

        With `checkpoint`, it's what the workflow did before that checkpoint of a `loop`, since the one before. They're counted from 1, and
        `checkpoints` says how many there were. `None` if there was none, or if that isn't kept any more."""
        status, text = self._engine.call("GET", ["workflows", id, "history", *([] if checkpoint is None else [str(checkpoint)])], {}, "", 404)
        return None if status == 404 else _readable(_json.loads(text))

    def retry(self, id: str) -> None:
        """Runs a stuck workflow again, once its code is fixed."""
        self._engine.call("POST", ["workflows", id, "retry"], {}, "")

    def kill(self, id: str) -> None:
        """Ends a workflow at once, stuck or not, without telling it. Nothing gets undone."""
        self._engine.call("POST", ["workflows", id, "kill"], {}, "")

    def pause(self, id: str) -> None:
        """Has a workflow do nothing until `resume`. Whatever it's in the middle of gets finished first. Signals and
        results still reach it, but it only looks at them later."""
        self._engine.call("POST", ["workflows", id, "pause"], {}, "")

    def resume(self, id: str) -> None:
        self._engine.call("POST", ["workflows", id, "resume"], {}, "")

    def versions(self) -> _t.List[dict[str, _t.Any]]:
        """Every version that has workers or unfinished workflows: `{"version": ..., "current": ..., "workers": ...,
        "unfinished": ..., "ready": ...}`. Once nothing is unfinished and it isn't current, its workers can go."""
        return _json.loads(self._engine.call("GET", ["versions"], {}, "")[1])["versions"]

    def promote(self, version: str) -> None:
        """New workflows get this version. Those that began stay with theirs."""
        self._engine.call("POST", ["versions", version, "promote"], {}, "")

    def move_version(self, version: str, to: str) -> None:
        """Has the workers with version `to` run what began on `version`. Workflows that did something that `to`
        wouldn't have done get stuck. To undo it, move `version` to itself, and `retry` those."""
        self._engine.call("POST", ["versions", version, "move"], {"to": to}, "")

    def move(self, id: str, to: str) -> None:
        """The same for one workflow. If it was stuck, `retry` it afterwards."""
        self._engine.call("POST", ["workflows", id, "move"], {"to": to}, "")


def _readable(its):
    """Results and data are JSON, or a text from workflows that don't say."""
    for k in ("result", "data", "progress"):
        if isinstance(its.get(k), str):
            its[k] = _from_json(its[k])
    return its


class _Engine:
    """Talks to an engine over HTTP."""
    stage: _Stage | None = None  # Only in `simulate`.

    def __init__(self, url, token=None, patience="30s"):
        self._where, self._patience, self._mine = _Where(url, token), _millis(patience) / 1000, _threading.local()
        self._engines = 1  # As far as it knows.
        self._headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})}

    def begin(self, flow, id, input):
        """It's safe to repeat. If there's a different one with this id, that's `Refused`."""
        h, traceparent = Handle(flow, id, self), _running_trace()
        self.call("PUT", ["workflows", id], {"kind": flow.name}, flow._given(input), headers={"traceparent": traceparent} if traceparent else None)
        return h

    def result(self, id, timeout=None):
        """What it returned, as JSON."""
        # A step that waits is something that goes on, so there the clock can't move.
        if self.stage and _place.get() is None:
            return self.stage.result(id, timeout)
        began = _time.monotonic()
        end = float("inf") if timeout is None else began + _millis(timeout) / 1000
        while True:
            left = max(0, min(30, end - _time.monotonic()))
            s = self.look(id, -int(-left // 1))
            if s["status"] == "done":
                return s["result"]
            now = _time.monotonic()
            if now >= end:
                raise TimedOut(f"{id} is still running")
            if s.get("later_ms"):
                # The server has too few connections to let everyone wait. If it's wrong about when, the result is at most
                # about a quarter late.
                _time.sleep(min(max(s["later_ms"] / 1000, (now - began) / 4) * _random.uniform(0.75, 1.25), 12, end - now))

    def look(self, id, wait):
        """Raises if it can't have a result."""
        s = _json.loads(self.call("GET", ["workflows", id], {"wait": str(wait)}, "")[1])
        if s["status"] == "failed":
            raise Failure(s["reason"], _from_json(s.get("data", "")))
        if s["status"] == "stuck":
            raise Stuck(s["reason"])
        return s

    def signal(self, id, name, text):
        """It's never sent twice, so if the connection breaks, this raises `Unsure`."""
        return self.call("POST", ["workflows", id, "signals", name], {}, text, 404, 409)[0] == 202

    def progress(self, id):
        return _from_json(_json.loads(self.call("GET", ["workflows", id, "history"], {}, "")[1]).get("progress", ""))

    def cancel(self, id):
        self.call("POST", ["workflows", id, "cancel"], {}, "")

    def call(self, method, path, query, body, *fine, headers=None):
        at = _place.get()
        if type(at) is _Branch:
            raise at.refuse("a workflow can't use a client. For other workflows there's clot.start() and clot.get(), and for all else a step")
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
                c.request(method, at.path + asks, body.encode(errors="replace"), {**self._headers, **(headers or {})})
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


_NO_ENGINE = ". The package has no engine for this system. If you have one, say where it is in CLOT_ENGINE"


def _packaged():
    """The engine that came with the package from PyPI, if this is it and it has one for this system."""
    path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "_engine")
    return path if _os.path.isfile(path) else None


class Clot(Client):
    """What `open` gives: a client for an engine that belongs to this program."""

    def __init__(self, path, workflows, engine, at_once, version, args, engines, cluster, token, listen, stage=None):
        self._program = engine or _os.environ.get("CLOT_ENGINE") or _packaged() or "clot"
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
        table = _table(workflows)
        hello = _hello(version, table)
        self._launch(listen or "127.0.0.1:0")
        # Only this once. If it has to start again, it has a file.
        self._first = []
        where = where or f"http://{self._at}"
        super().__init__(where, token=self._token)
        self._engine.stage = stage
        if stage:
            stage.engine = self._engine
        _opened.append(self._engine)
        self._threads, lock = [], _threading.Lock()

        def spread(engines):
            with lock:
                for engine in range(len(self._threads) // at_once, engines):
                    for _ in range(at_once):
                        line = _Line(_Where(where, self._token), self._token, table, self._leaving, hello, self._engine, 4, engine, spread)
                        t = _threading.Thread(target=line.stay, daemon=True)
                        t.start()
                        self._threads.append(t)

        spread(1)
        self._keeper = _threading.Thread(target=self._keep, daemon=True)
        self._keeper.start()

    def _launch(self, at):
        try:
            self._child = _subprocess.Popen([self._program, "--listen", at, *self._args, *self._first], stdin=_subprocess.PIPE, stdout=_subprocess.PIPE,
                                            stderr=_subprocess.PIPE, env={**_os.environ, "CLOT_TOKEN": self._token, **self._env})
        except OSError as e:
            raise RuntimeError(f"can't start {self._program}: {e.strerror}{_NO_ENGINE if self._program == 'clot' else ''}") from None
        said = self._child.stdout.readline().decode().strip()
        if not said:
            why = self._child.communicate()[1].decode(errors="replace").strip()
            raise RuntimeError(why or f"{self._program} ended with {self._child.returncode}")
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

    def close(self) -> None:
        """Finishes the steps that are under way, and stops the engine. Everything else goes on after the next `open`."""
        with self._closing:
            self._leaving.set()
        if self._engine in _opened:
            _opened.remove(self._engine)
        if self._engine.stage:
            # After a test, nothing matters any more.
            self._child.kill()
            self._child.communicate()
            # That ends their connections. A step that still goes on can't be stopped, and doesn't have to be waited for.
            for t in self._threads:
                t.join(0.05)
            for c in self._engine._mine.__dict__.get("connections", {}).values():
                c.close()
            self._keeper.join()
            return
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

    def __enter__(self) -> Clot:
        return self

    def __exit__(self, *_: object) -> None:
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
    members: list[tuple[str, str]]
    secret: str | None = None
    first_time: bool = False
    replace: bool = False


def open(path: str | _os.PathLike[str], workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], *, engine: str | None = None, at_once: int = 8, version: str | None = None,
         args: _t.Sequence[str] = (), engines: int = 1, cluster: Cluster | None = None, token: str | None = None, listen: str | None = None) -> Clot:
    """Runs workflows in this very program, and keeps them in a file. There's no server to set up.

        with clot.open("app.log", [order]):
            h = clot.start(order, "order-1", item)
            print(h.result())

    Whatever was going on when the program last ended, however it did, goes on now. Only one program can have the file open. If
    another one has it, this raises `RuntimeError`.

    The workflows run in `at_once` threads. `engine` is the engine's program. Otherwise it's `CLOT_ENGINE`, or `clot` from the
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


def lend(workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], *, url: str | list[str] | None = None, token: str | None = None, version: str | None = None,
         at_once: int = 8, idle: str = "300ms", most: str = "50s", engine: int = 0) -> int:
    """Is a worker for as long as there's something to do, and then returns how much it did. For functions that run
    somewhere they're paid for by the second. `on_lambda` and `on_request` do this when the engine calls them.

    `url` is where the engine is: `CLOT_URL`, unless you say so. For a cluster, all its machines, in `CLOT_URL` with commas between them.
    After `idle` without work it ends. You pay for that time, but starting anew takes time too. After `most` it starts on
    nothing new, even if there's more to do. Leave enough of what the platform allows for the longest step.

    `engine` is which engine to work for, if there are several. A call says which one made it. The others get one connection each."""
    if not (url or _os.environ.get("CLOT_URL")):
        raise ValueError("set CLOT_URL to where the engine is")
    url, idle_s, most_s, table = _urls_of(url), _millis(idle) / 1000, _millis(most) / 1000, _table(workflows)
    token = _os.environ.get("CLOT_TOKEN", "") if token is None else token
    leaving, tally, hello, why, client = _threading.Event(), _Tally(), _hello(version, table), [], _Engine(url, token)

    def stay(engine):
        line = _Line(_Where(url, token), token, table, leaving, hello, client, 4, engine, spread)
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
        if now - began > most_s or (not tally.busy and now - tally.last > idle_s if tally.met else now - began > 10):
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


def on_lambda(workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], **options: _t.Any) -> _t.Callable[..., dict[str, _t.Any]]:
    """A function for AWS Lambda with a function URL. Set its auth type to NONE, because this checks the token itself.

        handler = clot.on_lambda([order])

    Give its URL to the engine with `--function`. The options are those of `lend`."""
    def handler(event, context=None):
        said = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        mine = dict(options)
        if "most" not in mine and hasattr(context, "get_remaining_time_in_millis"):
            # Half of its time, or all but 10 s of it, so that a step that's under way can end.
            left = context.get_remaining_time_in_millis() / 1000
            mine["most"] = f"{int(max(left / 2, left - 10) * 1000)}ms"
        method = ((event.get("requestContext") or {}).get("http") or {}).get("method", "POST")
        status, text = _answer_call(method, said.get("authorization", ""), said.get("clot-engine"), workflows, mine)
        return {"statusCode": status, "body": text}
    return handler


def on_request(workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], **options: _t.Any) -> _t.Callable[..., _t.Any]:
    """The same for platforms that take a WSGI app: `app = clot.on_request([order])`."""
    def app(environ, start_response):
        status, text = _answer_call(environ["REQUEST_METHOD"], environ.get("HTTP_AUTHORIZATION"), environ.get("HTTP_CLOT_ENGINE"), workflows, options)
        start_response(f"{status} {_http.responses[status]}", [("Content-Type", "text/plain; charset=utf-8")])
        return [text.encode()]
    return app


# ---- Tests


def simulate(workflows: _t.Iterable[Workflow[_t.Any, _t.Any]], *, crashes: bool = False, now: _datetime.datetime | None = None,
             engine: str | None = None) -> _t.Callable[[_t.Callable[..., None]], _t.Callable[..., None]]:
    """For a test, with whatever runs your tests. It gets an engine of its own, and `start`, `get` and `now` belong to it:

        @clot.simulate([order], crashes=True)
        def test_no_answer_is_a_no(t):
            t.replace(charge, lambda item: Receipt(f"txn for {item.id}"))
            h = clot.start(order, "order-1", Item("dune"))
            t.sleep("4d")
            assert h.result() == "cancelled"

    Days pass in no time: the clock only moves while the test waits in `result` or `t.sleep` and no workflow has anything to do. If nothing can
    happen any more, `result` raises and says why.

    With `crashes`, the test runs again for each place where the program could crash: before and after each step that a workflow does. That finds
    steps that do something twice. What the test counts has to begin inside of it.

    `now` is what time it is at first. Without it, it's the real time. `engine` is the engine's program, like in `open`. The test's first argument
    is `t`, and pytest can still fill the others."""
    flows = list(workflows)

    def around(test):
        params = [*_inspect.signature(test).parameters.values()]
        # In a class, `t` comes after `self`.
        at = 1 if params and params[0].name == "self" else 0
        if len(params) <= at:
            raise TypeError(f"{test.__name__} needs an argument for what `simulate` gives it: def {test.__name__}(t)")

        def run(*given, **named):
            places = _perform(flows, lambda t: test(*given[:at], t, *given[at:], **named), now, engine, 0)
            if crashes:
                for crash in range(1, places + 1):
                    _perform(flows, lambda t: test(*given[:at], t, *given[at:], **named), now, engine, crash)
        _functools.update_wrapper(run, test)
        # Whatever runs the tests looks here for what it has to give.
        del run.__wrapped__
        run.__signature__ = _inspect.Signature(params[:at] + params[at + 1:])
        return run
    return around


def _perform(flows, body, now, engine, crash):
    """Once from beginning to end, with a crash at place `crash`. Gives how many places there were."""
    stage = _Stage(crash)
    clot = Clot("test", flows, engine, 4, None, ["--test"], 1, None, None, None, stage)
    mark = _staged.set(stage)
    try:
        stage.turn(_time.time_ns() if now is None else (now - _EPOCH if now.tzinfo else now.astimezone() - _EPOCH) // _datetime.timedelta(microseconds=1) * 1000)
        body(Simulation(stage, clot))
    except Exception as e:
        if stage.crashed:
            where = f"if it crashes {stage.crashed}"
            if hasattr(e, "add_note"):
                e.add_note(f"This happens {where}")
            else:
                print(f"This happens {where}:", file=_sys.stderr)
        raise
    finally:
        _staged.reset(mark)
        clot.close()
    return stage.places


class Simulation:
    """What a test in `simulate` gets."""

    def __init__(self, stage, client):
        self._stage = stage
        self.client: Client = client
        """The engine that the test has, for `history`, `list`, `retry` and the rest."""

    def replace(self, step: _t.Callable[_P, _t.Any], act: _t.Callable[_P, _t.Any]) -> None:
        """From now on in this test, `step` does this instead. It's still remembered, tried again and so on."""
        kind = getattr(step, "_kind", None)
        if not kind:
            raise TypeError(f"{getattr(step, '__name__', step)!r} isn't a step: put @clot.step above it")
        self._stage.instead[kind] = act

    def sleep(self, time: str) -> None:
        """Lets this much time pass, with all that happens until then."""
        self._stage.sleep(_nanos(time))

    def settle(self) -> None:
        """Waits until no workflow has anything to do. The clock stays where it is."""
        self._stage.turn(0)


class _Stage:
    """Everything about one run of a test."""

    def __init__(self, crash):
        self.engine, self.instead, self.crash, self.crashed = None, {}, crash, None
        self.places, self.lock, self.time, self.lines, self.shown = 0, _threading.Lock(), 0, {}, set()

    def now(self):
        return self.time // 1000000

    def turn(self, most):
        """Waits until nothing is going on. Then the clock jumps to whatever comes next, but not past `most`. `False` if nothing does."""
        said = _json.loads(self.engine.call("POST", ["clock"], {"to": str(most), "wait": "3600"}, "")[1])
        self.time = said["now"]
        return said["more"]

    def sleep(self, ns):
        self.turn(0)
        end = self.time + ns
        while self.time < end:
            self.turn(end)
        self.turn(0)

    def result(self, id, timeout):
        more, turns = self.turn(0), 0
        end = None if timeout is None else self.time + _nanos(timeout)
        while True:
            s = self.engine.look(id, 0)
            if s["status"] == "done":
                return s["result"]
            if end is not None and self.time >= end:
                raise TimedOut(f"{id} is still running")
            if not more and end is None:
                raise RuntimeError(f"nothing can happen any more, and {id} hasn't ended:" + "".join(f"\n  {w['id']}  {w['doing']}  {w.get('why', '')}" for w in self.rest()))
            turns += 1
            if turns % 50 == 0:
                # Something that never works would go on for ever, with a clock like this.
                for w in self.rest():
                    if w.get("tries", 0) >= 100:
                        raise RuntimeError(f"{w['id']} fails again and again: {w.get('why')}")
            self.turn(_FOREVER if end is None else end)
            more = self.turn(0)

    def rest(self):
        """Who hasn't ended."""
        at = ""
        while at is not None:
            page = _json.loads(self.engine.call("GET", ["workflows"], {"status": "unfinished", **({"from": at} if at else {})}, "")[1])
            yield from page["workflows"]
            at = page.get("next")

    def play(self, kind, given, named, hands, id):
        """Does a step, and maybe crashes before or after it."""
        with self.lock:
            self.places += 2
            after = self.places
        does = self.instead.get(kind)
        if self.crash not in (after - 1, after):
            return kind.do(given, named, does)
        if self.crash == after:
            try:
                kind.do(given, named, does)
            except Exception:
                pass
        self.crashed = f'right {"after" if self.crash == after else "before"} "{kind.name}" in {id}'
        # Nothing that the workflow still does counts, like in `finally`.
        hands.dropped, hands.desk.run = True, hands.desk.run + 1
        try:
            self.lines[hands].shutdown(_socket.SHUT_RDWR)
        except OSError:
            pass
        raise _Gone()


_staged: _contextvars.ContextVar[_Stage | None] = _contextvars.ContextVar("clot_stage", default=None)
