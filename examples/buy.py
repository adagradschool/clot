"""Orders a book from whichever of the examples is running, and approves it: `python3 examples/buy.py [ID] [yes|no]`."""
import sys

import clot

from orders import Item, approval, order

id = sys.argv[1] if len(sys.argv) > 1 else "1"
answer = sys.argv[2] if len(sys.argv) > 2 else "yes"

# The id says what the work is. Buy it twice, and it's still one order.
h = clot.start(order, f"order-{id}", Item(id, "Dune"))
h.send(approval, answer == "yes")
print(h.result())
