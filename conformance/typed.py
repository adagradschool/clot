"""Do type checkers see what goes in and out? Only for `MYPYPATH=sdk/python mypy --follow-imports=silent --strict conformance/typed.py`, nobody runs it."""
import dataclasses, typing

import clot


@dataclasses.dataclass
class Item:
    name: str
    n: int


@clot.step
def charge(i: Item, really: bool = True) -> int: return i.n
@clot.step(once=True, timeout="5m")
async def text(to: str) -> str: return to


go = clot.signal("go", bool)


@clot.workflow
def order(i: Item) -> int:
    typing.assert_type(charge(i), int)
    typing.assert_type(text("a"), str)
    typing.assert_type(go.wait(), bool)
    typing.assert_type(go.wait("1h"), bool | None)
    a, b = clot.all(lambda: charge(i), lambda: text("x"))
    typing.assert_type(a, int)
    typing.assert_type(b, str)
    typing.assert_type(clot.start(order, "x", i).result(), int)
    charge("no")  # type: ignore[arg-type]
    return a


@dataclasses.dataclass
class Chat:
    heard: list[str]


said = clot.signal("said", str)


@clot.workflow
def chat() -> int:
    def hear(c: Chat) -> Chat | clot.Done[int]:
        text = said.wait()
        return clot.done(len(c.heard)) if text == "bye" else Chat(c.heard + [text])

    def wrong(c: Chat) -> int:
        return 1
    typing.assert_type(clot.loop(Chat([]), hear), int)
    clot.loop(Chat([]), wrong)  # type: ignore[arg-type]
    clot.loop(1, hear)  # type: ignore[arg-type]
    return clot.loop(0, lambda n: clot.done(n) if n > 3 else n + 1)


c = clot.Client("http://x")
h = c.start(order, "a", Item("a", 1))
typing.assert_type(h.result(timeout="3s"), int)
h.send(go, True)
h.send(go, "no")  # type: ignore[misc]
c.start(order, "a", 4)  # type: ignore[misc]
clot.serve([order])
