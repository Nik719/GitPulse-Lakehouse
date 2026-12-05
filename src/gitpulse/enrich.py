"""Reference data from the GitHub REST API: user locations and repository languages.

GH Archive events don't say where a developer lives or what language a repo is written
in, and both are needed for questions like "most active languages in India". This step:

1. finds the most active (non-bot) actors and repos in silver, using DuckDB,
2. skips anything already cached in ``lake/reference``,
3. fetches profiles / repo metadata from api.github.com with a token (5,000 req/hour),
4. appends the results as Parquet to ``lake/reference/actor_profiles`` and ``repo_metadata``.

Repo languages are also harvested for free from PullRequestEvent payloads in dbt, so the
API is only a top-up. Set ``GITHUB_TOKEN`` before running (a classic token with no scopes
is enough for public data).
"""
from __future__ import annotations

import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from .config import settings
from .metrics import track

API = "https://api.github.com"


class GitHubClient:
    def __init__(self, token: str | None):
        self.s = requests.Session()
        self.s.headers.update({"Accept": "application/vnd.github+json",
                               "X-GitHub-Api-Version": "2022-11-28",
                               "User-Agent": "gitpulse-lakehouse"})
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"

    def get(self, path: str) -> dict | None:
        for attempt in range(4):
            r = self.s.get(f"{API}{path}", timeout=30)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (404, 410, 451):
                return None  # deleted / renamed / blocked
            if r.status_code in (403, 429) and r.headers.get("X-RateLimit-Remaining") == "0":
                wait = max(0, int(r.headers.get("X-RateLimit-Reset", time.time() + 60)) - time.time()) + 2
                print(f"  rate limit hit, sleeping {wait:.0f}s")
                time.sleep(wait)
                continue
            time.sleep(2 ** attempt)
        return None


def _cached(dir_: Path, key: str) -> set[str]:
    if not any(dir_.glob("*.parquet")):
        return set()
    return {r[0] for r in duckdb.connect().execute(f"select distinct {key} from read_parquet('{dir_.as_posix()}/*.parquet')").fetchall()}


def top_entities(silver_dir: Path, top_actors: int, top_repos: int) -> tuple[list[str], list[str]]:
    src = f"read_parquet('{silver_dir.as_posix()}/*/*/*.parquet', hive_partitioning=true)"
    actors = [r[0] for r in duckdb.connect().execute(
        f"select actor_login from {src} where not is_bot group by 1 order by count(*) desc limit {top_actors}").fetchall()]
    repos = [r[0] for r in duckdb.connect().execute(
        f"select repo_name from {src} group by 1 order by count(*) desc limit {top_repos}").fetchall()]
    return actors, repos


def run(top_actors: int, top_repos: int, workers: int = 4) -> None:
    if not settings.github_token:
        print("GITHUB_TOKEN is not set: unauthenticated calls are limited to 60/hour. "
              "Set it, or skip enrichment (dbt still derives languages from PR payloads).")
    gh = GitHubClient(settings.github_token)
    actor_dir = settings.reference_dir / "actor_profiles"
    repo_dir = settings.reference_dir / "repo_metadata"
    actor_dir.mkdir(parents=True, exist_ok=True)
    repo_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc)

    with track("enrich") as m:
        actors, repos = top_entities(settings.silver_dir, top_actors, top_repos)
        actors = [a for a in actors if a not in _cached(actor_dir, "login")]
        repos = [r for r in repos if r not in _cached(repo_dir, "repo_name")]
        print(f"Enrich: fetching {len(actors):,} users and {len(repos):,} repos")

        with ThreadPoolExecutor(workers) as pool:
            users = list(pool.map(lambda login: (login, gh.get(f"/users/{login}")), actors))
            repo_meta = list(pool.map(lambda name: (name, gh.get(f"/repos/{name}")), repos))

        if users:
            pq.write_table(pa.table({
                "login": [u[0] for u in users],
                "actor_id": [(u[1] or {}).get("id") for u in users],
                "location": [(u[1] or {}).get("location") for u in users],
                "company": [(u[1] or {}).get("company") for u in users],
                "followers": [(u[1] or {}).get("followers") for u in users],
                "source": ["github_api"] * len(users),
                "fetched_at": [stamp.isoformat()] * len(users),
            }), actor_dir / f"part-{stamp:%Y%m%dT%H%M%S}.parquet")
        if repo_meta:
            pq.write_table(pa.table({
                "repo_name": [r[0] for r in repo_meta],
                "repo_id": [(r[1] or {}).get("id") for r in repo_meta],
                "language": [(r[1] or {}).get("language") for r in repo_meta],
                "stargazers_count": [(r[1] or {}).get("stargazers_count") for r in repo_meta],
                "source": ["github_api"] * len(repo_meta),
                "fetched_at": [stamp.isoformat()] * len(repo_meta),
            }), repo_dir / f"part-{stamp:%Y%m%dT%H%M%S}.parquet")
        m.rows_in = len(actors) + len(repos)
        m.rows_out = sum(1 for u in users if u[1]) + sum(1 for r in repo_meta if r[1])


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--top-actors", type=int, default=3000)
    p.add_argument("--top-repos", type=int, default=1500)
    p.add_argument("--workers", type=int, default=4)
    a = p.parse_args(argv)
    run(a.top_actors, a.top_repos, a.workers)


if __name__ == "__main__":
    main()
