# -*- coding: utf-8 -*-
"""export_dashboard.py — live.db -> site/data/stats.json for the static dashboard (site/index.html).

Reads a copy of live.db (the running scorer is not disturbed) and uses the same queries as
live_report.py (live/stats.py), so the page and the console report always agree.

Only what the public Telegram channel already shows goes out: mint, ticker, score, reasons, outcome,
funding-check counts. No creator wallets, no funder addresses, no cluster wallet lists.

    python tools/export_dashboard.py                      # ./live.db -> site/data/stats.json
    python tools/export_dashboard.py --db x.db --out y.json [--since UNIX_TS] [--demo]
"""
import argparse
import json
import os
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from live import stats

# same env var and default as live_scorer.py: red launches below it never go to Telegram
MIN_WALLETS_ALERT = int(os.environ.get("MIN_WALLETS_ALERT", 3))
N_ALERTS = 30
CTRL = re.compile(r"[\x00-\x1f\x7f]")


def r(x, nd=4):
    return None if x is None else round(x, nd)


def day(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def daily(c, since):
    """Per UTC day of launch: scored, red, alerts sent; closed-with-money and traps for red and for all."""
    d = defaultdict(lambda: {"scored": 0, "red": 0, "alerts": 0, "red_money": 0, "red_traps": 0,
                             "all_money": 0, "all_traps": 0})
    for ts, lvl, feats in c.execute("select c_ts, level, features from scores where c_ts >= ?", (since,)):
        x = d[day(ts)]
        x["scored"] += 1
        if lvl == "red":
            x["red"] += 1
            x["alerts"] += int(_alerted(feats))
    for lvl, g, sp, net, ts in stats.closed_rows(c, since):
        if sp < stats.MIN_RETAIL_SOL:
            continue
        x = d[day(ts)]
        t = int(stats.is_trap(g, sp, net))
        x["all_money"] += 1; x["all_traps"] += t
        if lvl == "red":
            x["red_money"] += 1; x["red_traps"] += t
    out = []
    for k in sorted(d):
        x = d[k]
        out.append({"day": k, **x,
                    "red_trap_rate": r(x["red_traps"] / x["red_money"]) if x["red_money"] else None,
                    "base_trap_rate": r(x["all_traps"] / x["all_money"]) if x["all_money"] else None})
    return out


def _alerted(feats):
    try:
        return (json.loads(feats or "{}").get("n_wal_10s") or 0) >= MIN_WALLETS_ALERT
    except ValueError:
        return False


def verdict(graduated, sp, net, real_sp, real_net):
    """Same verdict as the outcome reply in the channel (live_scorer.outcome_text): judged on real buyers
    outside the dev's cluster when the funding check found them with >= 1 SOL, else on all retail."""
    if real_sp is not None and real_sp >= stats.MIN_RETAIL_SOL:
        sp, net = real_sp, real_net
    if sp < stats.MIN_RETAIL_SOL:
        return "low_money"
    if graduated:
        return "graduated"
    return "trap" if net / sp < -0.5 else "not_trap"


def recent_alerts(c, since, now, n=N_ALERTS):
    rows = c.execute("""select s.mint, s.symbol, s.score, s.c_ts, s.reasons, s.features, s.lag_s,
                               o.graduated, o.rest_spent, o.rest_net, o.dev_net, o.last_ts, o.closed, o.at,
                               f.n_early, f.n_cluster, f.share_sol, f.n_fresh, f.n_groups, f.real_spent, f.real_net
                        from scores s left join outcomes o using(mint) left join funding f using(mint)
                        where s.level = 'red' and s.c_ts >= ? order by s.c_ts desc""", (since,))
    out = []
    for (mint, sym, score, ts, reasons, feats, lag, g, sp, net, dev, last, closed, at,
         ne, ncl, share, fresh, ngr, rsp, rnet) in rows:
        if not _alerted(feats):
            continue
        a = {"mint": mint, "ticker": CTRL.sub("", sym or "")[:24], "score": r(score, 3), "ts": ts,
             "lag_s": r(lag, 1),
             "reasons": [CTRL.sub("", x)[:160] for x in (reasons or "").split("; ") if x][:5]}
        if closed is None:
            a["status"] = "open" if now - ts < 25 * 3600 else "lost"     # lost: scorer restarted mid-follow
        elif closed == "gap":
            a["status"] = "gap"
        elif closed == "shutdown" and at - ts < 3600:
            a["status"] = "cut_short"
        else:
            a["status"] = "closed"
        if closed is not None:
            a["outcome"] = {"graduated": bool(g), "retail_in": r(sp, 2), "retail_net": r(net, 2),
                            "dev_net": r(dev, 2), "hours": r(max((last - ts) / 3600, 0), 1),
                            "trap_all_retail": stats.is_trap(g, sp, net)}
            if a["status"] == "closed":
                a["verdict"] = verdict(g, sp, net, rsp, rnet)
        if ne is not None:
            a["funding"] = {"early_buyers": ne, "dev_cluster": ncl, "dev_cluster_share": r(share, 3),
                            "fresh": fresh, "shared_funder_groups": ngr,
                            "real_in": r(rsp, 2), "real_net": r(rnet, 2)}
        out.append(a)
        if len(out) >= n:
            break
    return out


def _round_dune(d):
    d["auc"], d["base"] = r(d["auc"]), r(d["base"])
    for x in d["levels"].values():
        x.update(trap_rate=r(x["trap_rate"]), vs_base=r(x["vs_base"], 2), retail_sol_in=r(x["retail_sol_in"], 1),
                 retail_roi=r(x["retail_roi"]))
    return d


def build(db, since=0, demo=False, now=None):
    now = int(now or time.time())
    c = stats.open_copy(db)
    s = stats.summary(c, since)
    if not s:
        raise SystemExit("no scores yet")
    live = stats.live_levels(c, since)
    base = live["base"]["trap_rate"]
    for x in live["levels"].values():
        x["vs_base"] = r(x["trap_rate"] / base, 2) if base and x["trap_rate"] is not None else None
        for k in ("trap_rate", "retail_roi"):
            x[k] = r(x[k])
        for k in ("retail_sol_in", "retail_sol_net"):
            x[k] = r(x[k], 1)
    live["base"]["trap_rate"] = r(base)
    alerts_sent = sum(int(_alerted(f)) for (f,) in c.execute(
        "select features from scores where level = 'red' and c_ts >= ?", (since,)))
    return {
        "generated_at": datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "generated_ts": now,
        "demo": bool(demo),
        "since": since,
        "min_retail_sol": stats.MIN_RETAIL_SOL,
        "min_wallets_alert": MIN_WALLETS_ALERT,
        "totals": {"scored": s["n"], "first_ts": s["first_ts"], "last_ts": s["last_ts"],
                   "hours": r(s["hours"], 1), "per_hour": r(s["per_hour"], 1),
                   "levels": s["levels"], "alerts_sent": alerts_sent,
                   "stage2": s["stage2"], "stage2_all_direct": s["stage2_all_direct"]},
        "lag": {"median_s": r(s["lag_median"], 2), "p95_s": r(s["lag_p95"], 2)},
        "live": live,
        "dune": _round_dune(stats.dune_holdout(stats.load_model(ROOT))),
        "daily": daily(c, since),
        "alerts": recent_alerts(c, since, now),
    }


def write(data, out):
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, out)                 # atomic: a half-written file is never committed


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", default=str(ROOT / "live.db"))
    ap.add_argument("--out", default=str(ROOT / "site" / "data" / "stats.json"))
    ap.add_argument("--since", type=int, default=0, help="unix time: only launches after it")
    ap.add_argument("--demo", action="store_true", help="mark the data as synthetic (the page shows a banner)")
    a = ap.parse_args(argv)
    if not Path(a.db).exists():
        sys.exit(f"no {a.db} — the scorer has not run")
    data = build(a.db, a.since, a.demo)
    write(data, a.out)
    t = data["totals"]
    print(f"{a.out}: {t['scored']:,} scored, {t['alerts_sent']} alerts, {data['live']['base']['launches']:,} "
          f"closed with money, {len(data['alerts'])} recent alerts{' [DEMO]' if a.demo else ''}")
    return data


if __name__ == "__main__":
    main()
