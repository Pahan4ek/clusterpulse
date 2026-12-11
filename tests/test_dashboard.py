# -*- coding: utf-8 -*-
"""Dashboard export: hand-built live.db with the real SCHEMA -> exact numbers; export == live_report.py;
nothing private leaks into stats.json.
    python tests/test_dashboard.py      (or pytest)
"""
import json
import re
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from live_scorer import SCHEMA
from tools import export_dashboard as ex
from tools import make_demo_db

NOW = 1_797_000_000
DAY = 86400


def score(c, mint, level, ts, n_wal=5, sym=None, reasons="", lag=12.0, p=None):
    p = p if p is not None else {"red": .5, "yellow": .1, "green": .01, "gap": .02}[level]
    c.execute("insert into scores values (?,?,?,?,?,?,?,?,?,?,?,?)",
              (mint, "CREATORWALLET" + mint, sym or mint.upper(), "n", ts, 1, p, level, reasons,
               json.dumps({"n_wal_10s": n_wal}), ts + 12, lag))


def outcome(c, mint, ts, spent, net, grad=0, closed="silent", at=None, dev=1.0):
    c.execute("insert into outcomes values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
              (mint, grad, None, ts + 600, 10, 5, 0, 3, spent, net, 0, 0, dev, closed,
               at if at is not None else ts + 4200))


def tiny_db(path):
    c = sqlite3.connect(path)
    c.executescript(SCHEMA)
    t = NOW - 2 * DAY                                     # day 1
    # red: r1 trap, r2 not trap, r3 graduated (lost 90% but graduated -> not a trap), r4 <1 SOL,
    #      r5 gap (excluded), r6 shutdown after 10 min (excluded), r7 shutdown after 2 h (counted, trap), r8 open
    score(c, "r1", "red", t + 10, sym="AAA", reasons="dev bought 20% of supply in the first block (9% traps); fresh dev")
    outcome(c, "r1", t + 10, 10.0, -8.0)
    score(c, "r2", "red", t + 20); outcome(c, "r2", t + 20, 4.0, -1.0)
    score(c, "r3", "red", t + 30); outcome(c, "r3", t + 30, 5.0, -4.5, grad=1)
    score(c, "r4", "red", t + 40, n_wal=1); outcome(c, "r4", t + 40, 0.5, -0.5)          # not alerted
    score(c, "r5", "red", t + 50); outcome(c, "r5", t + 50, 9.0, -9.0, closed="gap")
    score(c, "r6", "red", t + 60); outcome(c, "r6", t + 60, 9.0, -9.0, closed="shutdown", at=t + 60 + 600)
    score(c, "r7", "red", DAY + t + 70); outcome(c, "r7", DAY + t + 70, 2.0, -1.5, closed="shutdown", at=DAY + t + 70 + 7200)
    score(c, "r8", "red", NOW - 600, sym="OPEN\x07X")
    # yellow: one trap, one not; green: 3 with money, 1 trap; plus one without money
    score(c, "y1", "yellow", t + 100); outcome(c, "y1", t + 100, 2.0, -1.2)
    score(c, "y2", "yellow", t + 110); outcome(c, "y2", t + 110, 3.0, 0.3, grad=1)
    score(c, "g1", "green", t + 200, lag=20.0); outcome(c, "g1", t + 200, 1.0, -0.6)
    score(c, "g2", "green", t + 210); outcome(c, "g2", t + 210, 2.0, -0.2)
    score(c, "g3", "green", DAY + t + 220); outcome(c, "g3", DAY + t + 220, 3.0, 0.4)
    score(c, "g4", "green", DAY + t + 230); outcome(c, "g4", DAY + t + 230, 0.2, -0.1)
    score(c, "x1", "gap", t + 300)
    c.execute("insert into stage2 values ('r1',5,1.0,1.0,1,'all_direct',0)")
    c.execute("insert into stage2 values ('g1',5,0.5,0.5,2,null,0)")
    # funding on r2: real buyers lost 70% -> channel verdict 'trap' even though all-retail lost 25%
    c.execute("insert into funding values ('r2',20,6,0.55,3,1,'FUNDERWALLET','[\"CLUSTERWALLET1\"]',2.0,-1.4,0)")
    c.commit()
    c.close()
    return path


def _db():
    return tiny_db(Path(tempfile.mkdtemp()) / "live.db")


def test_exact_numbers():
    d = ex.build(_db(), now=NOW)
    L = d["live"]["levels"]
    # closed: r1 r2 r3 r4 r7 | y1 y2 | g1 g2 g3 g4  (r5 gap, r6 short shutdown, r8 open -> out)
    assert d["live"]["closed"] == 11
    assert (L["red"]["closed"], L["red"]["launches"], L["red"]["traps"], L["red"]["graduated"]) == (5, 4, 2, 1)
    assert L["red"]["trap_rate"] == 0.5
    assert abs(L["red"]["retail_sol_in"] - 21.0) < 1e-9 and abs(L["red"]["retail_sol_net"] - -15.0) < 1e-9
    assert (L["yellow"]["launches"], L["yellow"]["traps"], L["yellow"]["graduated"]) == (2, 1, 1)
    assert (L["green"]["launches"], L["green"]["traps"]) == (3, 1)
    assert d["live"]["base"] == {"launches": 9, "traps": 4, "trap_rate": round(4 / 9, 4)}
    assert L["red"]["vs_base"] == round(0.5 / (4 / 9), 2)
    t = d["totals"]
    assert t["scored"] == 15 and t["levels"] == {"red": 8, "yellow": 2, "green": 4, "gap": 1}
    assert t["alerts_sent"] == 7                       # r4 had 1 wallet in 10 s: never posted
    assert (t["stage2"], t["stage2_all_direct"]) == (2, 1)
    assert d["lag"]["p95_s"] == 20.0 and d["lag"]["median_s"] == 12.0
    assert d["demo"] is False and d["generated_at"].endswith("Z")


def test_alert_feed():
    d = ex.build(_db(), now=NOW)
    al = {a["mint"]: a for a in d["alerts"]}
    assert "r4" not in al and set(al) == {"r1", "r2", "r3", "r5", "r6", "r7", "r8"}
    assert [a["mint"] for a in d["alerts"]][:2] == ["r8", "r7"]           # newest first
    assert al["r8"]["status"] == "open" and al["r8"]["ticker"] == "OPENX"  # control chars stripped
    assert al["r5"]["status"] == "gap" and "verdict" not in al["r5"]
    assert al["r6"]["status"] == "cut_short"
    assert al["r1"]["verdict"] == "trap" and al["r1"]["reasons"][0].startswith("dev bought 20%")
    assert al["r3"]["verdict"] == "graduated"
    assert al["r2"]["verdict"] == "trap" and al["r2"]["outcome"]["trap_all_retail"] is False
    assert al["r2"]["funding"]["dev_cluster"] == 6 and al["r2"]["funding"]["real_in"] == 2.0


def test_daily():
    d = ex.build(_db(), now=NOW)
    days = {x["day"]: x for x in d["daily"]}
    d1, d2 = ex.day(NOW - 2 * DAY), ex.day(NOW - DAY)
    assert days[d1]["red"] == 6 and days[d1]["alerts"] == 5
    assert (days[d1]["red_money"], days[d1]["red_traps"]) == (3, 1)        # r1 r2 r3; r4 < 1 SOL
    assert (days[d1]["all_money"], days[d1]["all_traps"]) == (7, 3)
    assert (days[d2]["red_money"], days[d2]["red_traps"]) == (1, 1)        # r7
    assert sum(x["scored"] for x in d["daily"]) == 15


def test_matches_live_report():
    """Whatever live_report.py prints, the dashboard must say the same."""
    for db in (_db(), make_demo_db.build(Path(tempfile.mkdtemp()) / "demo.db", 3000, 3, 11, now=NOW)):
        out = subprocess.run([sys.executable, str(ROOT / "live_report.py"), "--db", str(db)],
                             capture_output=True, text=True, encoding="utf-8", check=True).stdout
        d = ex.build(db, now=NOW)
        live = out.split("LIVE")[1].split("DUNE")[0]
        rows = re.findall(r"^\s+(red|yellow|green)\s+\|\s+([\d,]+) \|\s+([\d.]+)% \|\s+([+-][\d.]+)% \(([\d,]+)\) \| (\d+)",
                          live, re.M)
        assert rows, out
        for lvl, n, tr, roi, sp, grad in rows:
            x = d["live"]["levels"][lvl]
            assert int(n.replace(",", "")) == x["launches"]
            assert f"{x['trap_rate']:.1%}" == tr + "%"
            assert f"{x['retail_roi']:+.1%}" == roi + "%"
            assert f"{x['retail_sol_in']:,.0f}" == sp
            assert int(grad) == x["graduated"]
        assert f"scored launches: {d['totals']['scored']:,}" in out
        assert f"closed outcomes: {d['live']['closed']:,}" in out
        assert f"median {d['lag']['median_s']:.1f} s, p95 {d['lag']['p95_s']:.1f} s" in out
        dune = out.split("DUNE")[1]
        for lvl in ("red", "yellow", "green"):
            assert f"{d['dune']['levels'][lvl]['trap_rate']:.1%}" in dune


def test_no_private_data_and_cli():
    db = _db()
    out = Path(tempfile.mkdtemp()) / "site" / "data" / "stats.json"
    ex.main(["--db", str(db), "--out", str(out), "--demo"])
    raw = out.read_text(encoding="utf-8")
    for secret in ("CREATORWALLET", "FUNDERWALLET", "CLUSTERWALLET"):
        assert secret not in raw, secret
    d = json.loads(raw)
    assert d["demo"] is True and len(d["alerts"]) <= ex.N_ALERTS
    assert not list(out.parent.glob("*.tmp"))


def test_since_filter():
    d = ex.build(_db(), since=NOW - DAY, now=NOW)
    assert d["totals"]["scored"] == 4 and d["live"]["levels"]["red"]["launches"] == 1   # r7, r8, g3, g4


def test_publish_to_bare_remote():
    """publish_dashboard: one parentless commit with only stats.json on dashboard-data; working tree untouched."""
    import shutil
    if not shutil.which("git"):
        return
    from tools import publish_dashboard as pub
    tmp = Path(tempfile.mkdtemp())
    run = lambda *a, cwd=tmp: subprocess.run(["git", *a], cwd=cwd, capture_output=True, text=True, check=True).stdout
    run("init", "-q", "--bare", "remote.git")
    work = tmp / "work"; work.mkdir()
    run("init", "-q", cwd=work)
    run("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init", cwd=work)
    run("remote", "add", "origin", str(tmp / "remote.git"), cwd=work)
    (work / "dirty.txt").write_text("uncommitted work")
    db = _db()
    for _ in range(2):
        pub.main(["--db", str(db), "--repo", str(work), "--no-trigger"])
    remote = ["--git-dir", str(tmp / "remote.git")]
    assert len(run(*remote, "rev-list", "dashboard-data").split()) == 1          # replaced, not appended
    assert run(*remote, "ls-tree", "--name-only", "dashboard-data").split() == ["stats.json"]
    d = json.loads(run(*remote, "show", "dashboard-data:stats.json"))
    assert d["totals"]["scored"] == 15 and d["demo"] is False
    assert run("status", "--porcelain", cwd=work).strip() == "?? dirty.txt"
    assert len(run("rev-list", "HEAD", cwd=work).split()) == 1                  # local branch untouched


if __name__ == "__main__":
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f()
            print(f"{k}: ок")
    print("ВСЁ ОК")
