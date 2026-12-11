# -*- coding: utf-8 -*-
"""make_demo_db.py — synthetic live.db with the real SCHEMA, for the dashboard demo and tests.
Every number in it is made up (seeded RNG). Distributions are roughly what the 24/7 scorer sees:
2% red, 8% yellow, ~30% of closed launches with >= 1 SOL retail, trap rates ~29% / 12% / 2.5%.

    python tools/make_demo_db.py out.db [n_launches] [days] [seed]
"""
import json
import random
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
SYL = ["MO", "ON", "PE", "PE", "DO", "GE", "CAT", "WIF", "BON", "K", "TRU", "MP", "AI", "GO", "BLU", "SOL",
       "MA", "X", "Z", "ZZ", "NUB", "PIN", "SW", "ISH", "MAP", "FR", "OG", "BA", "BY", "LU", "NA", "RE", "KT"]
REASONS = [
    ("other wallets bought {p}% of supply in the first block", (20, 60), (9, 16)),
    ("dev bought {p}% of supply in the first block", (8, 25), (5, 11)),
    ("fresh dev: no launches in the last 30 days", None, (5, 7)),
    ("{n} non-dev buyers in the first block", (4, 14), (6, 12)),
    ("up to {n} wallets in one transaction", (3, 9), (5, 10)),
    ("{p}% net supply bought in 10 s", (25, 55), (7, 14)),
    ("{n} launches with this ticker in 30 min", (2, 9), (4, 8)),
]


def schema():
    from live_scorer import SCHEMA          # the real one, so the demo can't drift from the scorer
    return SCHEMA


def mint(rng):
    return "".join(rng.choice(B58) for _ in range(40)) + "pump"


def ticker(rng):
    return "".join(rng.choice(SYL) for _ in range(rng.choice((1, 2, 2, 3))))[:10]


def reasons(rng):
    out = []
    for tpl, rng_v, rate in rng.sample(REASONS, rng.choice((1, 2, 2, 3))):
        v = rng.randint(*rng_v) if rng_v else 0
        out.append(tpl.format(p=v, n=v) + f" ({rng.randint(*rate)}% traps)")
    return "; ".join(out)


def build(path, n=12000, days=6.0, seed=7, now=None):
    rng = random.Random(seed)
    path = Path(path)
    if path.exists():
        path.unlink()
    c = sqlite3.connect(path)
    c.executescript(schema())
    now = int(now or time.time())
    t0 = now - int(days * 86400)
    P = {"red": dict(trap=0.29, grad=0.004, roi=-0.31, money=0.55),
         "yellow": dict(trap=0.12, grad=0.008, roi=-0.19, money=0.45),
         "green": dict(trap=0.025, grad=0.011, roi=-0.13, money=0.25),
         "gap": dict(trap=0.04, grad=0.01, roi=-0.15, money=0.25)}
    for i in range(n):
        ts = t0 + int((i + rng.random()) * days * 86400 / n)
        u = rng.random()
        lvl = "red" if u < 0.02 else "yellow" if u < 0.10 else "gap" if u < 0.105 else "green"
        score = (rng.uniform(0.25, 0.75) if lvl == "red" else rng.uniform(0.036, 0.25) if lvl == "yellow"
                 else rng.uniform(0.001, 0.036))
        nwal = rng.choice((0, 1, 2, 3, 4, 5, 6, 8, 12, 20)) if lvl == "red" else rng.randint(0, 15)
        m = mint(rng)
        feats = {"n_wal_10s": nwal, "nondev_s0": round(rng.random() * 0.5, 3)}
        lag = max(10.5, rng.gauss(12.6, 0.8)) + (rng.random() < 0.03) * rng.uniform(2, 20)
        c.execute("insert into scores values (?,?,?,?,?,?,?,?,?,?,?,?)",
                  (m, "Creator" + m[:30], ticker(rng), "Demo " + m[:6], ts, 380_000_000 + i * 15, score, lvl,
                   reasons(rng) if lvl in ("red", "yellow") else "", json.dumps(feats), int(ts + lag), lag))
        if ts > now - 5 * 60:
            continue
        c.execute("insert into stage2 values (?,?,?,?,?,?,?)",
                  (m, rng.randint(0, 30), rng.random(), rng.random(), rng.randint(1, 6),
                   "all_direct" if rng.random() < 0.01 else None, ts + 305))
        p = P[lvl]
        funded = lvl == "red" and nwal >= 3 and rng.random() < 0.8
        if funded:
            ne = rng.randint(5, 40)
            ncl = rng.choice((0, 0, 0, 1, 2, 4, 8, ne // 2))
            c.execute("insert into funding values (?,?,?,?,?,?,?,?,?,?,?)",
                      (m, ne, ncl, round(rng.random() * (0.9 if ncl else 0), 3), rng.randint(0, ne // 2),
                       rng.choice((0, 0, 1, 2)), "Funder" + m[:20], "[]", None, None, ts + 300))
        if ts > now - 3600 or rng.random() < 0.12:
            continue                                  # still open, or never closed
        r = rng.random()
        closed = "gap" if lvl == "gap" else ("shutdown" if r < 0.05 else "age" if r < 0.12 else "silent")
        last = ts + int(rng.expovariate(1 / 2400))
        at = (last + 3600) if closed == "silent" else (ts + 86400 if closed == "age" else ts + rng.randint(60, 7200))
        at = min(at, now)
        grad = int(rng.random() < p["grad"] * 1.5)
        if rng.random() < p["money"]:
            sp = round(rng.lognormvariate(1.3, 1.0) + 1, 3)
            if not grad and rng.random() < p["trap"]:
                net = -sp * rng.uniform(0.52, 0.98)
            else:
                net = sp * (p["roi"] + rng.gauss(0.0, 0.25))
                net = max(net, -sp * 0.5)            # not a trap: lost at most half
        else:
            sp = round(rng.uniform(0, 0.99), 3)
            net = -sp * rng.random()
        c.execute("insert into outcomes values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (m, grad, (ts + 900) if grad else None, last, rng.randint(1, 900), rng.randint(1, 300),
                   rng.uniform(4000, 90000), rng.randint(0, 120), sp, round(net, 4), sp * 0.4, net * 0.4,
                   round(rng.gauss(0.5, 2.0), 3), closed, at))
        if funded and sp >= 1:
            share = rng.uniform(0.05, 1.0)
            rnet = net * share * rng.uniform(1.0, 2.0)
            c.execute("update funding set real_spent=?, real_net=? where mint=?",
                      (round(sp * share, 3), round(max(rnet, -sp * share), 3), m))
    c.commit()
    c.close()
    return path


if __name__ == "__main__":
    a = sys.argv[1:]
    out = build(a[0] if a else "demo_live.db", *(t(x) for t, x in zip((int, float, int), a[1:])))
    print(f"demo db -> {out}")
