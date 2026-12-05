"""Generate synthetic data in the exact GH Archive file format.

Use it to try the whole pipeline offline, in CI, or on a machine that cannot reach
data.gharchive.org. Output looks like real hourly dumps (``YYYY-MM-DD-H.json.gz``,
one JSON event per line, same nested shape) and deliberately includes the mess real
data has: duplicate events, bot accounts, malformed lines and nulls.

It also writes the two reference tables the enrichment step would normally fetch
from the GitHub API (actor locations and repo languages), so the India / language
models have something to join to.
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import random
from concurrent.futures import ProcessPoolExecutor
from itertools import accumulate
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .config import settings
from .download import iter_hours, parse_hours

EVENT_MIX = [
    ("PushEvent", 0.48), ("CreateEvent", 0.12), ("PullRequestEvent", 0.08), ("WatchEvent", 0.08),
    ("IssueCommentEvent", 0.06), ("DeleteEvent", 0.03), ("PullRequestReviewEvent", 0.03),
    ("IssuesEvent", 0.03), ("ForkEvent", 0.025), ("PullRequestReviewCommentEvent", 0.02),
    ("ReleaseEvent", 0.006), ("GollumEvent", 0.003), ("MemberEvent", 0.003),
    ("PublicEvent", 0.002), ("CommitCommentEvent", 0.002),
]
LANGUAGES = [
    ("Python", 16), ("JavaScript", 14), ("TypeScript", 14), ("Java", 8), ("Go", 6), ("C++", 5),
    ("Rust", 5), ("C#", 5), ("PHP", 4), ("Shell", 3), ("Kotlin", 3), ("Ruby", 2), ("C", 3),
    ("Swift", 2), ("Dart", 2), ("Jupyter Notebook", 4), ("HTML", 3), ("Vue", 1), ("Scala", 1),
]
LOCATIONS = [
    ("Bengaluru, India", 3), ("Bangalore", 2), ("Mumbai, Maharashtra", 2), ("New Delhi, India", 2),
    ("Hyderabad", 2), ("Pune, India", 2), ("Chennai, Tamil Nadu", 1), ("Kolkata", 1), ("Noida", 1),
    ("Gurugram, Haryana", 1), ("Ahmedabad", 1), ("India", 2),
    ("San Francisco, CA", 4), ("New York", 3), ("Seattle, WA", 2), ("London, UK", 3), ("Berlin, Germany", 3),
    ("Paris, France", 2), ("Beijing, China", 4), ("Shanghai", 3), ("Tokyo, Japan", 3), ("Seoul, Korea", 2),
    ("São Paulo, Brazil", 3), ("Toronto, Canada", 2), ("Lagos, Nigeria", 1), ("Moscow", 2),
    ("Sydney, Australia", 1), ("Singapore", 1), ("Earth", 2), (None, 25),
]
ADJ = ["awesome", "fast", "tiny", "smart", "open", "hyper", "neo", "micro", "cloud", "deep", "quick", "zen"]
NOUN = ["api", "db", "lab", "kit", "flow", "engine", "ui", "bot", "lake", "router", "cache", "ml", "cli"]


def _weighted(rng: random.Random, pairs):
    items, weights = zip(*pairs)
    return rng.choices(items, weights=weights, k=1)[0]


class World:
    """A fixed population of users and repos with a heavy-tailed activity distribution."""

    def __init__(self, n_users: int, n_repos: int, seed: int):
        rng = random.Random(seed)
        self.rng = rng
        self.users = []
        for i in range(n_users):
            login = f"{rng.choice(ADJ)}-{rng.choice(NOUN)}-{i}"
            if rng.random() < 0.02:
                login = f"{rng.choice(NOUN)}-bot-{i}[bot]"
            self.users.append({"id": 10_000 + i, "login": login,
                               "location": _weighted(rng, LOCATIONS)})
        self.repos = []
        for i in range(n_repos):
            owner = rng.choice(self.users)
            self.repos.append({"id": 500_000 + i,
                               "name": f"{owner['login'].replace('[bot]', '')}/{rng.choice(ADJ)}-{rng.choice(NOUN)}-{i}",
                               "language": _weighted(rng, LANGUAGES) if rng.random() < 0.9 else None})
        # Zipf-ish weights: a few repos / users produce most events.
        # Cumulative weights make each weighted pick O(log n) instead of O(n).
        self.repo_cw = list(accumulate(1.0 / (r + 1) ** 0.9 for r in range(n_repos)))
        self.user_cw = list(accumulate(1.0 / (u + 1) ** 0.8 for u in range(n_users)))
        # ~40 "breakout" repos whose stars accelerate over time -> fastest-growing model.
        self.trending = rng.sample(range(50, min(n_repos, 5000)), k=min(40, max(1, n_repos // 100)))

    def pick_repo(self, progress: float, trending: bool = True):
        if trending and self.rng.random() < 0.04 + 0.12 * progress:  # breakout repos grab more attention later
            return self.repos[self.rng.choice(self.trending)]
        return self.rng.choices(self.repos, cum_weights=self.repo_cw, k=1)[0]

    def pick_user(self):
        return self.rng.choices(self.users, cum_weights=self.user_cw, k=1)[0]


def _payload(rng: random.Random, etype: str, repo: dict, ts: str) -> dict:
    n = rng.randint(1, 20000)
    if etype == "PushEvent":
        size = max(1, int(rng.expovariate(0.5)))
        return {"repository_id": repo["id"], "push_id": rng.randint(1, 10**10), "size": size,
                "distinct_size": size if rng.random() < 0.9 else max(0, size - 1),
                "ref": rng.choice(["refs/heads/main", "refs/heads/master", "refs/heads/dev", "refs/heads/feature-x"]),
                "head": f"{rng.getrandbits(160):040x}", "before": f"{rng.getrandbits(160):040x}"}
    if etype == "PullRequestEvent":
        action = rng.choices(["opened", "closed", "reopened", "synchronize"], [45, 45, 2, 8])[0]
        return {"action": action, "number": n,
                "pull_request": {"id": rng.randint(1, 10**9), "number": n, "state": "closed" if action == "closed" else "open",
                                 "merged": action == "closed" and rng.random() < 0.7,
                                 "additions": int(rng.expovariate(1 / 120)), "deletions": int(rng.expovariate(1 / 60)),
                                 "changed_files": rng.randint(1, 30), "created_at": ts,
                                 "base": {"ref": "main", "repo": {"id": repo["id"], "full_name": repo["name"],
                                                                  "language": repo["language"]}}}}
    if etype == "IssuesEvent":
        return {"action": rng.choice(["opened", "closed", "reopened", "labeled"]),
                "issue": {"id": rng.randint(1, 10**9), "number": n, "state": "open", "comments": rng.randint(0, 30)}}
    if etype in ("IssueCommentEvent", "PullRequestReviewCommentEvent", "CommitCommentEvent"):
        return {"action": "created", "issue": {"number": n}, "comment": {"id": rng.randint(1, 10**9), "body": "LGTM"}}
    if etype == "PullRequestReviewEvent":
        return {"action": "created", "review": {"state": rng.choice(["approved", "commented", "changes_requested"])},
                "pull_request": {"number": n}}
    if etype == "WatchEvent":
        return {"action": "started"}
    if etype == "ForkEvent":
        return {"forkee": {"id": rng.randint(1, 10**9), "full_name": f"fork-{n}/{repo['name'].split('/')[1]}"}}
    if etype in ("CreateEvent", "DeleteEvent"):
        ref_type = rng.choices(["branch", "tag", "repository"], [70, 15, 15])[0]
        return {"ref": None if ref_type == "repository" else f"feature-{n}", "ref_type": ref_type,
                "master_branch": "main", "pusher_type": "user"}
    if etype == "ReleaseEvent":
        return {"action": "published", "release": {"tag_name": f"v{rng.randint(0, 5)}.{rng.randint(0, 20)}.{rng.randint(0, 9)}"}}
    if etype == "MemberEvent":
        return {"action": "added", "member": {"login": f"user{n}"}}
    if etype == "GollumEvent":
        return {"pages": [{"page_name": "Home", "action": "edited"}]}
    return {}


def _generate_day(day_index: int, day: date, hours: list[int], events_per_hour: int, n_days: int,
                  out_dir: Path, n_users: int, n_repos: int, seed: int) -> int:
    """Write the hourly files of one day. Runs in a worker process."""
    world = World(n_users, n_repos, seed)          # same seed -> identical world in every worker
    rng = random.Random(seed * 1_000 + day_index)
    world.rng = random.Random(seed * 7_919 + day_index)
    types, type_w = zip(*EVENT_MIX)
    type_cw = list(accumulate(type_w))
    event_id = 30_000_000_000 + day_index * 100_000_000   # unique ids across days
    total = 0
    for hour in hours:
        progress = (day_index + hour / 24) / max(1, n_days)
        base = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc)
        # Weekends are quieter, and every hour has some noise, like real GitHub traffic.
        volume = int(events_per_hour * (0.75 if day.weekday() >= 5 else 1.0) * (0.85 + 0.3 * rng.random()))
        path = out_dir / f"{day:%Y-%m-%d}-{hour}.json.gz"
        tmp = path.with_suffix(".gz.part")
        with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=1) as fh:
            last_line = None
            for _ in range(volume):
                event_id += 1
                etype = rng.choices(types, cum_weights=type_cw, k=1)[0]
                repo = world.pick_repo(progress) if etype in ("WatchEvent", "ForkEvent") else \
                    world.pick_repo(0.0, trending=False)
                user = world.pick_user()
                ts = (base + timedelta(seconds=rng.randint(0, 3599))).strftime("%Y-%m-%dT%H:%M:%SZ")
                ev = {"id": str(event_id), "type": etype,
                      "actor": {"id": user["id"], "login": user["login"], "display_login": user["login"],
                                "gravatar_id": "", "url": f"https://api.github.com/users/{user['login']}",
                                "avatar_url": f"https://avatars.githubusercontent.com/u/{user['id']}?"},
                      "repo": {"id": repo["id"], "name": repo["name"], "url": f"https://api.github.com/repos/{repo['name']}"},
                      "payload": _payload(rng, etype, repo, ts), "public": True, "created_at": ts}
                if rng.random() < 0.3:
                    ev["org"] = {"id": 900_000 + repo["id"] % 997, "login": f"org-{repo['id'] % 997}"}
                line = json.dumps(ev, separators=(",", ":"))
                fh.write(line + "\n")
                total += 1
                if last_line and rng.random() < 0.002:   # duplicate delivery
                    fh.write(last_line + "\n")
                if rng.random() < 0.0005:                # truncated / corrupt record
                    fh.write(line[: len(line) // 2] + "\n")
                last_line = line
        tmp.replace(path)
    return total


def generate(start: date, end: date, hours: list[int], events_per_hour: int, out_dir: Path,
             reference_dir: Path, n_users: int = 60_000, n_repos: int = 40_000, seed: int = 42,
             workers: int | None = None) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    workers = workers or max(1, min(len(days), (os.cpu_count() or 2)))
    total = 0
    args = [(i, d, hours, events_per_hour, len(days), out_dir, n_users, n_repos, seed) for i, d in enumerate(days)]
    if workers == 1:
        results = (_generate_day(*a) for a in args)
        for i, n in enumerate(results, 1):
            total += n
            print(f"  generated day {i}/{len(days)} ({total:,} events)")
    else:
        with ProcessPoolExecutor(workers) as pool:
            for i, n in enumerate(pool.map(_generate_day, *zip(*args)), 1):
                total += n
                print(f"  generated day {i}/{len(days)} ({total:,} events)")
    _write_reference(World(n_users, n_repos, seed), reference_dir)
    return total


def _write_reference(world: World, reference_dir: Path) -> None:
    now = datetime.now(timezone.utc).isoformat()
    actors = reference_dir / "actor_profiles"
    repos = reference_dir / "repo_metadata"
    actors.mkdir(parents=True, exist_ok=True)
    repos.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({
        "login": [u["login"] for u in world.users],
        "actor_id": [u["id"] for u in world.users],
        "location": [u["location"] for u in world.users],
        "company": [None] * len(world.users),
        "followers": [world.rng.randint(0, 5000) for _ in world.users],
        "source": ["synthetic"] * len(world.users),
        "fetched_at": [now] * len(world.users),
    }), actors / "part-synthetic.parquet")
    pq.write_table(pa.table({
        "repo_name": [r["name"] for r in world.repos],
        "repo_id": [r["id"] for r in world.repos],
        "language": [r["language"] for r in world.repos],
        "stargazers_count": [world.rng.randint(0, 50_000) for _ in world.repos],
        "source": ["synthetic"] * len(world.repos),
        "fetched_at": [now] * len(world.repos),
    }), repos / "part-synthetic.parquet")
    print(f"  wrote reference tables to {reference_dir}")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", default="2025-01-01")
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--hours", default="all")
    p.add_argument("--events-per-hour", type=int, default=20_000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--workers", type=int, default=None, help="processes (default: CPU count)")
    p.add_argument("--out", type=Path, default=settings.raw_dir)
    a = p.parse_args(argv)
    start = date.fromisoformat(a.start)
    end = start + timedelta(days=a.days - 1)
    n = generate(start, end, parse_hours(a.hours), a.events_per_hour, a.out, settings.reference_dir, seed=a.seed,
                 workers=a.workers)
    print(f"Generated {n:,} synthetic GH Archive events in {a.out}")


if __name__ == "__main__":
    main()
