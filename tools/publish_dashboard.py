# -*- coding: utf-8 -*-
"""publish_dashboard.py — export live.db and push the numbers to the `dashboard-data` branch.

The page code lives on main (site/). The numbers live on their own branch, which holds a single file
(stats.json) and a single commit that is replaced on every publish. So:
- main's history doesn't get a commit every half hour, and the tests workflow doesn't fire on them;
- your working tree, index and current branch are never touched (git plumbing only), so this is safe
  to run from the same checkout the 24/7 scorer runs from, even with uncommitted work in it.
.github/workflows/pages.yml takes site/ from main, drops dashboard-data:stats.json into site/data/
and deploys. It runs on a schedule, and right away if the GitHub CLI (gh) is installed and logged in.

    python tools/publish_dashboard.py                 # export + push
    python tools/publish_dashboard.py --dry-run       # export + build the commit, don't push
    python tools/publish_dashboard.py --loop 30       # every 30 minutes, forever (Ctrl+C to stop)
"""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from tools import export_dashboard as ex

DATA_BRANCH = "dashboard-data"


def git(*args, cwd=ROOT, env=None):
    r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, encoding="utf-8",
                       env={**os.environ, **(env or {})})
    if r.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {(r.stderr or r.stdout).strip()}")
    return r.stdout.strip()


def data_commit(stats_file, message, cwd=ROOT):
    """A parentless commit whose tree is just stats.json. Touches no ref, no index, no working tree."""
    blob = git("hash-object", "-w", str(stats_file), cwd=cwd)
    r = subprocess.run(["git", "mktree"], cwd=cwd, input=f"100644 blob {blob}\tstats.json\n",
                       capture_output=True, text=True, check=True)
    tree = r.stdout.strip()
    env = {}
    try:
        git("config", "user.email", cwd=cwd)
    except RuntimeError:                       # no identity configured: don't fail a cron job over it
        env = {"GIT_AUTHOR_NAME": "clusterpulse-bot", "GIT_AUTHOR_EMAIL": "bot@clusterpulse.invalid",
               "GIT_COMMITTER_NAME": "clusterpulse-bot", "GIT_COMMITTER_EMAIL": "bot@clusterpulse.invalid"}
    return git("commit-tree", tree, "-m", message, cwd=cwd, env=env)


def publish_once(a):
    tmp = Path(tempfile.mkdtemp()) / "stats.json"
    data = ex.main(["--db", a.db, "--out", str(tmp)] + (["--since", str(a.since)] if a.since else []))
    if data.get("demo"):
        sys.exit("refusing to publish demo data")
    sha = data_commit(tmp, f"stats {data['generated_at']}", cwd=a.repo)
    shutil.rmtree(tmp.parent, ignore_errors=True)
    if a.dry_run:
        print(f"[dry-run] commit {sha[:10]} ready, would push to {a.remote} {DATA_BRANCH}")
        return sha
    git("push", "--force", "--quiet", a.remote, f"{sha}:refs/heads/{DATA_BRANCH}", cwd=a.repo)
    print(f"pushed {sha[:10]} -> {a.remote}/{DATA_BRANCH}")
    if a.trigger and shutil.which("gh"):
        r = subprocess.run(["gh", "workflow", "run", "pages.yml", "--ref", a.pages_ref], cwd=a.repo,
                           capture_output=True, text=True)
        print("pages deploy triggered" if r.returncode == 0
              else f"gh workflow run failed ({r.stderr.strip()[:200]}); the scheduled run will pick it up")
    return sha


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", default=str(ROOT / "live.db"))
    ap.add_argument("--repo", default=str(ROOT), help="git checkout to push from")
    ap.add_argument("--remote", default="origin")
    ap.add_argument("--pages-ref", default="main", help="branch the pages workflow runs on")
    ap.add_argument("--since", type=int, default=0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-trigger", dest="trigger", action="store_false",
                    help="don't call `gh workflow run` after pushing")
    ap.add_argument("--loop", type=float, default=0, help="repeat every N minutes")
    a = ap.parse_args(argv)
    if not Path(a.db).exists():
        sys.exit(f"no {a.db} — the scorer has not run")
    while True:
        try:
            publish_once(a)
        except (RuntimeError, subprocess.CalledProcessError) as e:
            print(f"[{time.strftime('%H:%M:%S')}] publish failed: {e}")
            if not a.loop:
                sys.exit(1)
        if not a.loop:
            return
        time.sleep(a.loop * 60)


if __name__ == "__main__":
    main()
