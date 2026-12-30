#!/usr/bin/env python3
"""Makes the packages for npm and PyPI, with the engine inside.

    python3 packages/make.py OUT TSC SYSTEM=PATH...

SYSTEM is linux-x64, linux-arm64 or darwin-arm64, and PATH the engine that was built for it, like this:

    BLOOD_CPU=generic blood build program.main --release --target x86_64-unknown-linux-musl -o clot-linux-x64

TSC is TypeScript's compiler, because Node doesn't run TypeScript that's in `node_modules`. What comes out is always the same for the
same engines. `packages/check.py` installs and tries it.
"""
import base64, gzip, hashlib, io, json, os, re, subprocess, sys, tarfile, tempfile, zipfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
# What each is called in the name of a wheel. The ones for Linux are static, so any version of either C library is fine.
SYSTEMS = {
    "linux-x64": "manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_1_x86_64",
    "linux-arm64": "manylinux_2_17_aarch64.manylinux2014_aarch64.musllinux_1_1_aarch64",
    "darwin-arm64": "macosx_15_0_arm64",
}
STARTS = {"linux-x64": (b"\x7fELF", 62), "linux-arm64": (b"\x7fELF", 183), "darwin-arm64": (b"\xcf\xfa\xed\xfe", None)}
HOME = "https://github.com/adagradschool/clot"
WORDS = ["durable execution", "workflow", "workflows", "saga", "retry", "queue"]
SAYS = "Durable workflows: ordinary functions that go on where they were after a crash"
NAMES = {"linux-x64": "Linux on x64", "linux-arm64": "Linux on ARM", "darwin-arm64": "Macs with Apple silicon"}
read = lambda *path: open(os.path.join(ROOT, *path), encoding="utf8").read()

BIN = """#!/bin/sh
# Hands over to the engine for this system.
here=$0
while [ -L "$here" ]; do
  to=$(readlink "$here")
  case $to in /*) here=$to ;; *) here=$(dirname "$here")/$to ;; esac
done
here=$(cd "$(dirname "$here")" && pwd -P)
case $(uname -s)-$(uname -m) in
  Linux-x86_64 | Linux-amd64) its=linux-x64 ;;
  Linux-aarch64 | Linux-arm64) its=linux-arm64 ;;
  Darwin-arm64) its=darwin-arm64 ;;
  *) its=none ;;
esac
[ -x "$here/../engine/$its/clot" ] || { echo "clot: this package has no engine for $(uname -s) on $(uname -m)" >&2; exit 1; }
exec "$here/../engine/$its/clot" "$@"
"""

LAUNCHER = '''"""The command `clot`. It doesn't import `clot`, because that takes longer than starting the engine."""
import os, sys


def main():
    engine = os.path.join(os.path.dirname(os.path.abspath(__file__)), "clot", "_engine")
    if not os.path.isfile(engine):
        sys.exit(f"clot: this package has no engine for {sys.platform} on {os.uname().machine if hasattr(os, 'uname') else 'this machine'}")
    if sys.prefix != sys.base_prefix:
        # So that `python3` is the one that has clot, also if nobody activated the environment.
        os.environ["PATH"] = os.path.dirname(sys.executable) + os.pathsep + os.environ.get("PATH", "")
    os.execv(engine, [engine, *sys.argv[1:]])
'''


def version():
    found = {re.search(r'const VERSION: str = "(.+?)"', read("server", "options.blood"))[1], re.search(r'^__version__ = "(.+?)"', read("sdk", "python", "clot.py"), re.M)[1]}
    if len(found) != 1: sys.exit(f"the engine and the SDK have different versions: {found}")
    return found.pop()


def engines(given):
    out = {}
    for text in given:
        name, path = text.split("=", 1)
        if name not in SYSTEMS: sys.exit(f"{name} isn't one of {', '.join(SYSTEMS)}")
        data = open(path, "rb").read()
        magic, machine = STARTS[name]
        if not data.startswith(magic) or machine and data[18] != machine: sys.exit(f"{path} isn't for {name}")
        # A dynamic one only runs where its libraries are.
        if machine and b"/lib64/ld-linux" in data or b"/lib/ld-linux-aarch64" in data: sys.exit(f"{path} isn't static: build it with --target …-unknown-linux-musl")
        if f"clot {version()}".encode() not in data and version().encode() not in data: sys.exit(f"{path} is another version than {version()}")
        out[name] = data
    if not out: sys.exit(__doc__)
    return out


def licence():
    """Its name and text, once there is one."""
    if not os.path.exists(os.path.join(ROOT, "LICENSE")): return "", {}
    text = read("LICENSE")
    names = {"MIT License": "MIT", "Apache License": "Apache-2.0", "Mozilla Public License": "MPL-2.0"}
    name = next((short for long, short in names.items() if long in text[:200]), None) or sys.exit("make.py doesn't know the name of this LICENSE")
    return name, {"LICENSE": text}


def about_it(name, built):
    names = [NAMES[n] for n in SYSTEMS if n in built]
    return read("packages", name).replace("SYSTEMS", " and ".join([", ".join(names[:-1])] * (len(names) > 1) + names[-1:]))


def npm(out, tsc, built, v):
    with tempfile.TemporaryDirectory() as d:
        subprocess.run([*tsc.split(), os.path.join(ROOT, "sdk", "typescript", "clot.ts"), "--declaration", "--outDir", d, "--target", "es2024", "--lib", "es2024,esnext.collection",
                        "--module", "esnext", "--moduleResolution", "bundler", "--strict", "--types", "node", *os.environ.get("TSC_FLAGS", "").split()], check=True, stdout=sys.stderr)
        built_ts = {n: open(os.path.join(d, n), encoding="utf8").read() for n in ("clot.js", "clot.d.ts")}
    if built_ts["clot.js"].count('const PACKED_AT = "";') != 1: sys.exit("clot.ts has no place for where it is")
    built_ts["clot.js"] = built_ts["clot.js"].replace('const PACKED_AT = "";', "const PACKED_AT = import.meta.url;")
    about = {
        "name": "useclot", "version": v, "description": SAYS, "keywords": WORDS, "homepage": HOME, "repository": {"type": "git", "url": f"git+{HOME}.git"}, **({"license": licence()[0]} if licence()[0] else {}), "type": "module",
        "exports": {".": {"types": "./clot.d.ts", "default": "./clot.js"}, "./package.json": "./package.json"}, "types": "./clot.d.ts",
        "bin": {"clot": "bin/clot"}, "engines": {"node": ">=22"},
        # Yarn would leave it packed otherwise, and nothing can start a program in there.
        "preferUnplugged": True,
    }
    files = {"package.json": json.dumps(about, indent=2) + "\n", "README.md": about_it("README.npm.md", built), "NOTICES": notices(), **licence()[1], **built_ts, "bin/clot": BIN, **{f"engine/{n}/clot": data for n, data in built.items()}}
    path = os.path.join(out, f"useclot-{v}.tgz")
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.USTAR_FORMAT) as t:
        for name, data in files.items():
            data = data if isinstance(data, bytes) else data.encode()
            i = tarfile.TarInfo("package/" + name)
            i.size, i.mode, i.mtime = len(data), 0o755 if name.endswith("/clot") else 0o644, 499162500
            t.addfile(i, io.BytesIO(data))
    with open(path, "wb") as f, gzip.GzipFile("", "wb", 9, f, 0) as z: z.write(raw.getvalue())
    return path


def wheel(out, tag, engine, v, built):
    info = f"useclot-{v}.dist-info"
    files = {
        "clot/__init__.py": read("sdk", "python", "clot.py"), "clot/__main__.py": "from _useclot import main\n\nmain()\n", "clot/py.typed": "", "_useclot.py": LAUNCHER,
        **({"clot/_engine": engine} if engine else {}),
        f"{info}/METADATA": f"Metadata-Version: 2.1\nName: useclot\nVersion: {v}\nSummary: {SAYS}\nRequires-Python: >=3.10\nKeywords: {",".join(WORDS)}\nProject-URL: Source, {HOME}\n" + (f"License: {licence()[0]}\n" if licence()[0] else "") + "Description-Content-Type: text/markdown\n\n" + about_it("README.pypi.md", built),
        f"{info}/WHEEL": "Wheel-Version: 1.0\nGenerator: clot\nRoot-Is-Purelib: " + ("false" if engine else "true") + "\n" + "".join(f"Tag: py3-none-{t}\n" for t in tag.split(".")),
        f"{info}/entry_points.txt": "[console_scripts]\nclot = _useclot:main\n",
        f"{info}/NOTICES": notices(), **{f"{info}/{n}": text for n, text in licence()[1].items()},
    }
    files = {n: d if isinstance(d, bytes) else d.encode() for n, d in files.items()}
    digest = lambda d: base64.urlsafe_b64encode(hashlib.sha256(d).digest()).rstrip(b"=").decode()
    record = "".join(f"{n},sha256={digest(d)},{len(d)}\n" for n, d in files.items()) + f"{info}/RECORD,,\n"
    path = os.path.join(out, f"useclot-{v}-py3-none-{tag}.whl")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for name, data in {**files, f"{info}/RECORD": record.encode()}.items():
            i = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            i.compress_type, i.external_attr = zipfile.ZIP_DEFLATED, (0o100755 if name == "clot/_engine" else 0o100644) << 16
            z.writestr(i, data)
    return path


def notices():
    """The engine has Blood's libraries in it, and on Linux the C library musl. Their licences want to be passed on."""
    return read("packages", "NOTICES")


def main():
    if len(sys.argv) < 4: sys.exit(__doc__)
    out, tsc, v = sys.argv[1], sys.argv[2], version()
    built = engines(sys.argv[3:])
    os.makedirs(out, exist_ok=True)
    made = [npm(out, tsc, built, v), *(wheel(out, SYSTEMS[n], data, v, built) for n, data in built.items())]
    # For clients and workers on any other system. It has everything but the engine.
    made.append(wheel(out, "any", None, v, built))
    for path in made: print(f"{os.path.getsize(path) / 1e6:.1f} MB  {path}")


main()
