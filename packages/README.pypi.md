# useclot

Ordinary functions that go on where they were after a crash.

```python
# orders.py
import clot

@clot.step
def charge(item: dict) -> dict: return pay(item, clot.key())

@clot.step
def remind(item: dict): mail(item)

@clot.workflow
def order(item: dict) -> dict:
    receipt = charge(item)     # kept, so nothing that goes wrong later charges again
    clot.sleep("3d")           # three days, on disk
    remind(item)
    return receipt

clot.serve([order])
```

```sh
pip install useclot
clot dev orders.py
```

**It's early.** Nobody uses it for real yet, and the format of the log can still change.

**What's in here:** the SDK, and the engine for SYSTEMS. On other systems there's no engine, but clients and workers can use one that runs elsewhere.
