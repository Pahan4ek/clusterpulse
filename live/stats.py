# -*- coding: utf-8 -*-
"""stats.py — the live-backtest numbers, in one place.

live_report.py (console) and tools/export_dashboard.py (site/data/stats.json) both call these,
so the README table, the console report and the public dashboard can't drift apart.

Definitions (unchanged from the original live_report.py):
- closed outcome: outcomes.closed != 'gap' (stream gap during the 10-s window), and launches cut short
  by a restart ('shutdown') count only if they were followed for at least an hour;
- with money: retail (rest_spent) put in >= 1 SOL;
- trap: with money, never graduated, retail net / spent < -0.5;
- graduated: counted over all closed outcomes of the level, with money or not.
"""
import json
import shutil
import sqlite3
import statistics as st
import tempfile
from collections import defaultdict
from pathlib import Path

LEVELS = ("red", "yellow", "green")
MIN_RETAIL_SOL = 1.0

CLOSED_WHERE = "o.closed != 'gap' and (o.closed != 'shutdown' or o.at - s.c_ts >= 3600)"


def open_copy(src):
    """Copy live.db (+ -wal/-shm) to a temp dir and open the copy, so the running scorer is not disturbed."""
    src = Path(src)
    if not src.exists():
        raise FileNotFoundError(src)
    tmp = Path(tempfile.mkdtemp()) / src.name
    for suf in ("", "-wal", "-shm"):
        p = src.with_name(src.name + suf)
        if p.exists():
            shutil.copy(p, tmp.with_name(tmp.name + suf))
    return sqlite3.connect(tmp)


def is_trap(graduated, spent, net):
    return (not graduated) and spent >= MIN_RETAIL_SOL and net / spent < -0.5


def summary(c, since=0):
    """Totals, launch rate, level counts, decision lag, 5-minute stage. None if nothing scored."""
    q = lambda s, *a: c.execute(s, a).fetchall()
    n, a, b = q("select count(*), min(c_ts), max(c_ts) from scores where c_ts >= ?", since)[0]
    if not n:
        return None
    hrs = max((b - a) / 3600, 1e-9)
    lv = dict(q("select level, count(*) from scores where c_ts >= ? group by 1", since))
    lags = sorted(r[0] for r in q("select lag_s from scores where c_ts >= ?", since))
    s2 = q("select count(*), sum(flag is not null) from stage2 s join scores using(mint) where c_ts >= ?", since)[0]
    return {"n": n, "first_ts": a, "last_ts": b, "hours": hrs, "per_hour": n / hrs,
            "levels": {k: lv.get(k, 0) for k in (*LEVELS, "gap")},
            "lag_median": st.median(lags), "lag_p95": lags[int(len(lags) * .95)],
            "stage2": s2[0], "stage2_all_direct": s2[1] or 0}


def closed_rows(c, since=0):
    """(level, graduated, rest_spent, rest_net, c_ts) for closed outcomes."""
    return c.execute(f"""select s.level, o.graduated, o.rest_spent, o.rest_net, s.c_ts
                         from scores s join outcomes o using(mint)
                         where s.c_ts >= ? and {CLOSED_WHERE}""", (since,)).fetchall()


def aggregate(rows):
    agg = defaultdict(lambda: {"n": 0, "money": 0, "trap": 0, "sp": 0.0, "net": 0.0, "grad": 0})
    for lvl, g, sp, net, *_ in rows:
        x = agg[lvl]; x["n"] += 1; x["grad"] += g
        if sp >= MIN_RETAIL_SOL:
            x["money"] += 1; x["sp"] += sp; x["net"] += net
            x["trap"] += int(is_trap(g, sp, net))
    return agg


def live_levels(c, since=0):
    """Per-level live table: closed, with money, traps, trap rate, retail SOL in/net, ROI, graduated."""
    rows = closed_rows(c, since)
    agg = aggregate(rows)
    out = {}
    for lvl in LEVELS:
        x = agg[lvl]
        out[lvl] = {"closed": x["n"], "launches": x["money"], "traps": x["trap"],
                    "trap_rate": x["trap"] / x["money"] if x["money"] else None,
                    "retail_sol_in": x["sp"], "retail_sol_net": x["net"],
                    "retail_roi": x["net"] / x["sp"] if x["sp"] else None, "graduated": x["grad"]}
    tot = sum(agg[k]["money"] for k in agg)
    traps = sum(agg[k]["trap"] for k in agg)
    base = {"launches": tot, "traps": traps, "trap_rate": traps / tot if tot else None}
    return {"closed": len(rows), "levels": out, "base": base}


def dune_holdout(m):
    """Held-out Dune week per level from model/live_model.json (same arithmetic as tools/backtest_table.py)."""
    roi, h = m["roi_by_level"], m["holdout"]
    n10, n2 = h["n"] // 10, h["n"] // 50
    trap = {"red": h["top2"], "yellow": (h["top10"] * n10 - h["top2"] * n2) / (n10 - n2),
            "green": (h["base"] * h["n"] - h["top10"] * n10) / (h["n"] - n10)}
    return {"n": h["n"], "auc": h["auc"], "base": h["base"], "trained_on": m.get("trained_on"),
            "levels": {k: {"launches": roi[k]["n"], "trap_rate": trap[k], "vs_base": trap[k] / h["base"],
                           "retail_sol_in": roi[k]["retail_sol"], "retail_roi": roi[k]["retail_roi"]}
                       for k in LEVELS}}


def load_model(root):
    return json.loads((Path(root) / "model" / "live_model.json").read_text(encoding="utf-8"))
