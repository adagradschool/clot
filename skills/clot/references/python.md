# clot in Python

Python 3.10 or later. The package is `useclot`, and it's `import clot`.

## A whole program

```python
# orders.py
import json
import os
import urllib.error
import urllib.request
from dataclasses import dataclass

import clot


@dataclass
class Item:
    id: str
    book: str


@dataclass
class Receipt:
    txn: str


def call(method, url, body=None, key=None):
    headers = {"Authorization": f"Bearer {os.environ.get('BANK_KEY')}", **({"Idempotency-Key": key} if key else {})}
    with urllib.request.urlopen(urllib.request.Request(url, json.dumps(body).encode(), headers, method=method)) as r:
        return json.load(r)


@clot.step(timeout="20s")
def charge(item: Item) -> Receipt:
    try:
        # The bank spots a repeat by the key.
        return Receipt(call("POST", "https://bank.example.com/charges", {"for": item.id}, clot.key())["id"])
    except urllib.error.HTTPError as e:
        if e.code == 402:
            raise clot.Failure("card declined")  # final: the workflow hears of it
        raise  # tried again


@clot.step
def refund(receipt: Receipt):
    call("POST", f"https://bank.example.com/charges/{receipt.txn}/refund", None, clot.key())


@clot.step
def ship(item: Item):
    call("PUT", f"https://van.example.com/parcels/{item.id}")  # twice is the same as once


@clot.step(once=True)
def text(item: Item):
    call("POST", "https://sms.example.com/send", item.book)


approval = clot.signal("approval", bool)


@clot.workflow
def order(item: Item) -> Receipt:
    receipt = charge(item)
    clot.progress("paid")
    try:
        if not approval.wait("3d"):
            raise clot.Failure("nobody approved it")
        ship(item)
    except clot.Failure:
        refund(receipt)  # also when it's cancelled
        raise
    try:
        text(item)
    except clot.Interrupted:
        pass  # nobody knows whether it was sent, and that's fine
    return receipt
```

```python
# worker.py
import clot

from orders import order

clot.serve([order])
```

```python
# buy.py
import clot

from orders import Item, approval, order

h = clot.start(order, "order-17", Item("17", "Dune"))
h.send(approval, True)
print(h.result("1m"))
```

`clot dev worker.py`, and `python3 buy.py` in another terminal.

## Its test

```python
# test_orders.py
import clot

from orders import Item, Receipt, approval, charge, order, refund, ship, text

item = Item("17", "Dune")


@clot.simulate([order], crashes=True)
def test_a_paid_order_is_shipped_once(t):
    paid, shipped = set(), set()
    t.replace(charge, lambda item: paid.add(clot.key()) or Receipt("t"))
    t.replace(ship, lambda item: shipped.add(item.id))
    t.replace(text, lambda item: None)

    h = clot.start(order, "order-17", item)
    t.sleep("2d")
    h.send(approval, True)
    assert h.result() == Receipt("t")
    assert (len(paid), len(shipped)) == (1, 1)


@clot.simulate([order], crashes=True)
def test_no_approval_in_three_days_gives_the_money_back(t):
    back = set()
    t.replace(charge, lambda item: Receipt("t"))
    t.replace(refund, lambda receipt: back.add(receipt.txn))

    h = clot.start(order, "order-17", item)
    try:
        h.result()
        assert False, "it should have failed"
    except clot.Failure:
        pass
    assert back == {"t"}
```

pytest finds these. For `unittest`, put `@clot.simulate` on a method of a `TestCase`. The program `clot` has to be there: it's in the package, or `CLOT_ENGINE` says where.

- **`crashes=True` repeats the test for each place where a crash could hurt.** What the test counts has to begin inside of it. Count with `clot.key()`, as a real service would, because a step may well run twice.
- **Time only moves while the test waits**, in `result` or `t.sleep`. Then days pass in no time. `clot.now()` follows, `time.time()` doesn't.
- A step that isn't replaced runs for real.

## Everything there is

| | |
|---|---|
| `@clot.step`, `@clot.step(tries=…, timeout=…, once=…, limit=…)` | `def` or `async def`, called without `await` either way. `timeout` is for one try, `"1m"` if you don't say. `limit` is how many of them may run at once, everywhere |
| `@clot.workflow` | A plain `def` with one input, or none |
| `clot.signal(name, type)`, `s.wait("3d")` | `None` if none came in that time. Without a time it waits for ever |
| `clot.sleep("3d")` | `ms`, `s`, `m`, `h`, `d` |
| `clot.now()`, `clot.id()`, `clot.key()`, `clot.log(…)` | A `datetime` in UTC, the workflow's id, the step's key (in steps only), and printing once |
| `clot.all(lambda: a(), lambda: b())` | Side by side. Takes functions. Waits for all, then raises what the first of them raised |
| `clot.race(lambda: a(), lambda: b())` | The first that ends, however it does. The others just stop |
| `with clot.lock(name):` | One workflow at a time. Not inside another lock |
| `clot.loop(first, hear)` | For what goes on for ever, instead of `while True`. `hear(state)` is one round. It returns the state for the next one, or `clot.done(result)` to end it. Everything that a round needs from earlier ones has to be in the state, because clot drops the rest at a checkpoint. `simulate` does that after every round |
| `clot.progress(value)`, `h.progress()` | How far it is. Only the last one counts |
| `clot.patched(name)` | Whether this workflow takes the new way. Keep the answer in a variable if two places belong together |
| `clot.start(flow, id, input)`, `clot.get(flow, id)` | A handle: `result("10s")`, `send(signal, value)`, `cancel()`, `progress()`. In a workflow, `start` starts another one |
| `clot.Client(url, token=…)` | `start` and `get` for another engine, and `list`, `history`, `retry`, `pause`, `resume`, `kill` |
| `clot.serve([a, b])` | A worker. Connects to `CLOT_URL`, or works for the engine that started it |
| `with clot.open("app.log", [a, b]) as c:` | The engine as part of this program, with a file, like SQLite |
| `clot.Failure`, `Cancelled`, `Interrupted`, `NotDone` | Final, the same for being cancelled, may have happened, surely didn't happen |

- **Everything is JSON.** The annotations say what it turns into: dataclasses, enums, dates, Pydantic models. So annotate steps and workflows.
- **In a loop, give lambdas the item:** `clot.all(*[lambda i=i: charge(i) for i in items])`.
- **In a workflow it's `except clot.Failure`**, never `except Exception`.
