"""All measurements of the comparison, one after the other. What fails is written down, and the next one goes on.

    plan.py [STEP...]           tune, w1a, w1b, ..., a1, fault, long; all of them without any
    CLOT=clot:6 plan.py ...     with this setting, instead of looking for a good one
    ONLY=clot plan.py ...       only these systems
"""
import json, os, re, subprocess, sys, time

HERE, OUT = os.path.dirname(os.path.abspath(__file__)), os.environ['OUT']
ORDER = ['tune', 'w1b', 'w1a', 'w3a', 'w3b', 'w4', 'a1', 'fault', 'long', 'w2a', 'w2b']
# Where to begin looking. It goes up or down from there.
FIRST = {'clot': dict(w1a=6000, w1b=4000, w2a=2000, w2b=800, w3a=4000, w3b=2000, w4=1000, a1=6000),
         'restate': dict(w1a=1500, w1b=900, w2a=700, w2b=250, w3a=1000, w3b=450, w4=250, a1=2000),
         'temporal': dict(w1a=60, w1b=25, w2a=50, w2b=20, w3a=30, w3b=12, w4=5, a1=100)}
SETTINGS = {'clot': ['clot:1', 'clot:3', 'clot:6'], 'restate': ['restate:12', 'restate:24', 'restate:48'], 'temporal': ['temporal:128', 'temporal:512']}
best, held = {'clot': 'clot:3', 'restate': 'restate:12', 'temporal': 'temporal:512'}, {}
for k in best: best[k] = os.environ.get(k.upper(), best[k])
if 'ONLY' in os.environ: best = {k: v for k, v in best.items() if k in os.environ['ONLY'].split(',')}


def say(text):
    with open(f'{OUT}/results.txt', 'a') as f: f.write(f'{time.strftime("%H:%M:%S", time.gmtime())} {text}\n')


def do(*a, limit=2400):
    before = os.path.getsize(f'{OUT}/results.txt')
    p = subprocess.Popen([sys.executable, f'{HERE}/compare.py', *map(str, a)], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try: said = p.communicate(timeout=limit)[0]
    except subprocess.TimeoutExpired: p.terminate(); said = p.communicate()[0] + f'\nstopped after {limit} s'; p.returncode = 1
    print(said, flush=True)
    if p.returncode: say(f'BROKE {" ".join(map(str, a))}: {said.strip()[-500:]}')
    os.system(f'chmod -R a+rX {OUT}')
    return open(f'{OUT}/results.txt').read()[before:]


for step in sys.argv[1:] or ORDER:
    if step == 'tune':
        for name, choices in SETTINGS.items():
            if name.upper() in os.environ or name not in best: continue
            said, rates = do('tune', 'w1b', FIRST[name]['w1b'] * 0.6, *choices), {}
            for c in choices:
                if m := re.search(rf'TUNE {c} w1b: (\d+)/s', said): rates[c] = int(m[1])
            # The usual setting stays unless another one is clearly better.
            if rates and max(rates.values()) > 1.05 * rates.get(best[name], 0): best[name] = max(rates, key=rates.get)
        say(f'SETTINGS {json.dumps(best)}')
    elif step == 'fault':
        for name in best: do('fault', best[name], 'w1a', 30)
    elif step == 'long':
        for name in best:
            if name in held: do('at', best[name], 'w1b', round(0.8 * held[name]), 600)
    else:
        for name in best:
            said = do('max', best[name], step, FIRST[name][step])
            if step == 'w1b' and (m := re.search(r'RESULT \S+ w1b: (\d+)', said)): held[name] = int(m[1])
