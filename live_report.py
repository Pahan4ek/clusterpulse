# -*- coding: utf-8 -*-
"""live_report.py — live backtest from live.db: how many launches were scored, levels, decision lag,
and how levels line up with outcomes (closed launches where retail put in >= 1 SOL).
Next to it: the held-out Dune week from model/live_model.json.
The numbers come from live/stats.py, shared with the dashboard export (tools/export_dashboard.py).

    python live_report.py [since_unix_ts] [--db path/to/live.db]
"""
import sys
from pathlib import Path

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from live import stats

args = sys.argv[1:]
src = ROOT / "live.db"
if "--db" in args:
    i = args.index("--db")
    src = Path(args[i + 1])
    del args[i:i + 2]
if not src.exists():
    sys.exit("no live.db yet — the scorer has not run")
c = stats.open_copy(src)          # read a copy so the running scorer is not disturbed

since = int(args[0]) if args else 0          # unix time: report only launches after it
s = stats.summary(c, since)
if not s:
    sys.exit("no scores yet")
n, lv = s["n"], s["levels"]
print(f"scored launches: {n:,} over {s['hours']:.1f} h ({s['per_hour']:,.0f}/h)")
print("levels: " + " | ".join(f"{k} {lv.get(k,0):,} ({lv.get(k,0)/n:.1%})" for k in ("red", "yellow", "green", "gap")))
print(f"decision lag after creation seen: median {s['lag_median']:.1f} s, p95 {s['lag_p95']:.1f} s")
print(f"5-minute stage: {s['stage2']:,}, flag 'all early buyers called pump directly': {s['stage2_all_direct']}")

live = stats.live_levels(c, since)
print(f"\nclosed outcomes: {live['closed']:,} (quiet for 1 h or older than 24 h; stream gaps and launches cut short "
      f"by a restart excluded)")
print("LIVE      | launches with ≥1 SOL retail | trap rate | retail ROI (SOL in) | graduated")
for lvl in stats.LEVELS:
    x = live["levels"][lvl]
    if not x["launches"]:
        continue
    print(f"  {lvl:7s} | {x['launches']:>27,} | {x['trap_rate']:9.1%} | {x['retail_roi']:+7.1%} "
          f"({x['retail_sol_in']:,.0f}) | {x['graduated']}")

d = stats.dune_holdout(stats.load_model(ROOT))
print("DUNE week | (held out, never seen in training)")
for lvl in stats.LEVELS:
    x = d["levels"][lvl]
    print(f"  {lvl:7s} | {x['launches']:>27,} | {x['trap_rate']:9.1%} | {x['retail_roi']:+7.1%} ({x['retail_sol_in']:,.0f}) |")
if live["base"]["launches"] < 2000:
    print("\nfew outcomes yet — need 1-2 days of continuous running before reading much into the live rows")
