"""An order in a shop that only pretends: it takes the money, waits up to three days for a yes, and then ships it or pays it back.

    export PYTHONPATH=sdk/python        # not with the package installed
    clot dev examples/orders.py
    python3 examples/buy.py             # in another terminal
"""
import random
from dataclasses import dataclass

import clot


@dataclass
class Item:
    id: str
    book: str


@dataclass
class Receipt:
    txn: str


# Steps are the only place where something happens to the outside. A real bank would look at the key, to spot a repeat.
@clot.step
def charge(item: Item) -> Receipt:
    if random.random() < 0.3:
        raise ConnectionError("the bank doesn't answer")  # tried again until it works
    return Receipt(f"txn-{item.id}-{clot.key()}")


@clot.step
def refund(receipt: Receipt):
    pass


@clot.step
def ship(item: Item):
    pass


@clot.step(once=True)  # rather not at all than twice
def text(item: Item):
    pass


approval = clot.signal("approval", bool)


@clot.workflow
def order(item: Item) -> str:
    receipt = charge(item)
    clot.progress("paid")
    if not approval.wait("3d"):
        refund(receipt)
        return "cancelled"
    ship(item)
    try:
        text(item)
    except clot.Interrupted:
        pass  # nobody knows whether it was sent
    return "shipped"


if __name__ == "__main__":
    clot.serve([order])
