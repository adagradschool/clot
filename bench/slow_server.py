"""A server that takes its time, and remembers what it was asked. No packages needed.

    slow_server.py PORT        GET /seen answers with how often each path and key came in
"""
import asyncio, collections, json, random, resource, sys

seen, did, keys, now, peak = collections.Counter(), collections.Counter(), collections.defaultdict(set), 0, 0


async def answer(r, w):
    global now, peak
    try:
        while head := await r.readuntil(b"\r\n\r\n"):
            lines = head.decode().split("\r\n")
            path = lines[0].split(" ")[1]
            fields = {k.lower(): v.strip() for k, _, v in (x.partition(":") for x in lines[1:] if x)}
            body = await r.readexactly(int(fields.get("content-length", 0)))
            kind = path.split("/")[1]
            busy = False
            if kind == "seen":
                out = json.dumps({"seen": seen, "did": did, "keys": {k: len(v) for k, v in keys.items()}, "peak": peak}).encode()
            else:
                seen[path] += 1
                keys[path].add(fields.get("idempotency-key"))
                # Busy most of the time. What it did once, it doesn't do again: it knows the key.
                busy = kind.startswith("busy") and not did[path] and random.random() < 0.6
                did[path] |= not busy
                now += 1
                peak = max(peak, now)
                try:
                    if kind in ("slow", "never", "error", "binary"): await asyncio.sleep(1)
                    if kind == "short": await asyncio.sleep(30)
                finally:
                    now -= 1
                if kind == "hangup":  # Hears the request, says nothing.
                    break
                out = {"binary": b"\xff\xfe\x00", "small": b"x" * 5000, "big": b"y" * 300000}.get(kind, b"ok " + body)
            if kind == "half":
                w.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nonly this")
                await w.drain()
                break
            w.write(b"HTTP/1.1 %d X\r\nContent-Length: %d\r\n\r\n" % (500 if kind == "error" else 503 if busy else 200, len(out)) + out)
            await w.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        w.close()


async def main():
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    async with await asyncio.start_server(answer, "127.0.0.1", int(sys.argv[1]), backlog=4096) as s:
        await s.serve_forever()


asyncio.run(main())
