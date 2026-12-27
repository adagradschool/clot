"""Talks to one machine of a cluster as another would, with an independent implementation of the encryption.

    pip install noiseprotocol
    peer_check.py CLOT

Whoever has the secret gets in. Whoever doesn't, or changes something, or plays back what they recorded, doesn't.
"""
import hashlib, os, socket, struct, subprocess, sys, tempfile, time

from noise.connection import NoiseConnection

CLOT, SECRET = os.path.abspath(sys.argv[1]), "a secret for the test"
psk = lambda secret: hashlib.pbkdf2_hmac("sha256", secret.encode(), b"clot cluster", 200000)
free = [socket.socket() for _ in range(6)]
for s in free: s.bind(("127.0.0.1", 0))
ports = [s.getsockname()[1] for s in free]
for s in free: s.close()
members = ",".join(f"127.0.0.1:{ports[i]}=http://127.0.0.1:{ports[i + 3]}" for i in range(3))
text = lambda t: struct.pack("<H", len(t)) + t.encode()


def read(s, n):
    got = b""
    while len(got) < n:
        more = s.recv(n - len(got))
        if not more: raise EOFError
        got += more
    return got


def begin(secret=SECRET, me=2, to=1, count=3, who=0, about=b"CLOTPEER3", change=lambda b: b):
    """A connection, what was said first, and the answer."""
    n = NoiseConnection.from_name(b"Noise_NNpsk0_25519_ChaChaPoly_SHA256")
    n.set_psks(psk(secret))
    n.set_prologue(about)
    n.set_as_initiator()
    n.start_handshake()
    first = change(bytes(n.write_message(bytes([me, to, count, 0]) + struct.pack("<QQQ", who, 0, 0) + text(f"127.0.0.1:{ports[me - 1]}") + text("http://127.0.0.1:1"))))
    s = socket.create_connection(("127.0.0.1", ports[0]), 5)
    s.settimeout(8)
    s.sendall(struct.pack("<H", len(first)) + first)
    try: return s, n, first, bytes(n.read_message(read(s, struct.unpack("<H", read(s, 2))[0])))
    except (EOFError, ConnectionResetError): return s, n, first, None


def record(n, plain):
    b = bytes(n.encrypt(plain))
    return struct.pack("<H", len(b)) + b


def is_open(s, long=0.7):
    until = time.time() + long
    while (left := until - time.time()) > 0:
        s.settimeout(left)
        # A byte now and then only says that it's heard.
        try:
            if not s.recv(100): return False
        except socket.timeout: return True
        except OSError: return False
    return True


with tempfile.TemporaryDirectory() as d:
    out = open(f"{d}/out", "w")
    p = subprocess.Popen([CLOT, "--member", "1", "--members", members, "--first-time", "--log", f"{d}/1.log", "--listen", f"127.0.0.1:{ports[3]}"], env=os.environ | {"CLOT_SECRET": SECRET}, stderr=out)
    try:
        for _ in range(100):
            try: socket.create_connection(("127.0.0.1", ports[0]), 1).close(); break
            except OSError: time.sleep(0.1)
        time.sleep(1)
        ok = lambda what, good: print("ok  " if good else "WRONG", what) or good
        good = True
        s, n, first, said = begin()
        good &= ok("the right secret gets in", said == bytes(9))
        s.sendall(record(n, b""))
        good &= ok("and stays", is_open(s))
        for what, how in [("the wrong secret", dict(secret="another secret!!")), ("another version", dict(about=b"CLOTPEER4")), ("a changed byte", dict(change=lambda b: b[:-1] + bytes([b[-1] ^ 1]))), ("a changed key", dict(change=lambda b: bytes([b[0] ^ 1]) + b[1:])), ("too little", dict(change=lambda b: b[:20]))]:
            good &= ok(f"{what} doesn't", begin(**how)[3] is None)
        for what, how in [("someone who calls itself machine 1", dict(me=1)), ("a call for machine 3", dict(to=3)), ("a cluster of 5", dict(count=5)), ("a machine 0", dict(me=0))]:
            s2, _, _, said = begin(**how)
            good &= ok(f"{what} is turned away", said is not None and said[0] == 1 and not is_open(s2))
        # Played back, the first message gets an answer. But whoever sent it can't read that, or go on.
        r = socket.create_connection(("127.0.0.1", ports[0]), 5)
        r.sendall(struct.pack("<H", len(first)) + first)
        r.settimeout(3)
        answer = read(r, struct.unpack("<H", read(r, 2))[0])
        r.sendall(record(n, b""))
        good &= ok("a recording gets nowhere", len(answer) == 57 and not is_open(r))
        good &= ok("and the real one doesn't notice", is_open(s))
        s.sendall(b"\x20\x00" + bytes(32))
        good &= ok("a record that isn't real ends it", not is_open(s))
        s, n, _, _ = begin()
        a = record(n, b"")
        s.sendall(a)
        time.sleep(0.2)
        s.sendall(a)
        good &= ok("so does the same record twice", not is_open(s))
        s, n, _, _ = begin()
        s.sendall(record(n, b""))
        s2, n2, _, _ = begin()
        s2.sendall(record(n2, b""))
        good &= ok("a machine that calls again takes the place of its last call", not is_open(s) and is_open(s2))
        # Nonsense from someone who has the secret.
        s2.sendall(record(n2, b"\x10\0\0\0" + os.urandom(3000)))
        good &= ok("nonsense in a real record ends it", not is_open(s2))
        idle = socket.create_connection(("127.0.0.1", ports[0]), 5)
        good &= ok("someone who says nothing is still heard after a second", is_open(idle, 1))
        good &= ok("but not for long", not is_open(idle, 7))
        good &= ok("the machine still works", p.poll() is None)
        said = open(f"{d}/out").read()
        good &= ok("and says why it turned someone away, once", said.count("doesn't have the same CLOT_SECRET") == 1)
        if not good: print(said)
    finally: p.kill()
sys.exit(not good)
