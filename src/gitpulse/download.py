"""Parallel, resumable downloader for GH Archive hourly files.

GH Archive publishes one gzipped JSON-lines file per hour:
    https://data.gharchive.org/2025-01-15-13.json.gz   (hour has no leading zero)

A full month is 720-744 files and roughly 60-100 GB uncompressed, so the downloader:
  * runs N downloads in parallel,
  * writes to ``*.part`` and renames on success (safe to Ctrl+C and re-run),
  * skips files that already exist,
  * retries transient failures with exponential backoff,
  * optionally samples hours (e.g. ``--hours 0,6,12,18``) for a laptop-sized run.
"""
from __future__ import annotations

import argparse
import calendar
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

from .config import settings
from .metrics import dir_stats, track

BASE_URL = "https://data.gharchive.org"
USER_AGENT = "gitpulse-lakehouse/1.0 (+https://www.gharchive.org)"


def hour_file_name(day: date, hour: int) -> str:
    return f"{day:%Y-%m-%d}-{hour}.json.gz"


def iter_hours(start: date, end: date, hours: list[int]) -> list[tuple[date, int]]:
    out = []
    day = start
    while day <= end:
        out.extend((day, h) for h in hours)
        day += timedelta(days=1)
    return out


def parse_hours(spec: str) -> list[int]:
    """'all' | '0-23' | '0,6,12,18' | '9-17'."""
    if spec == "all":
        return list(range(24))
    hours: set[int] = set()
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-")
            hours.update(range(int(a), int(b) + 1))
        else:
            hours.add(int(part))
    bad = [h for h in hours if not 0 <= h <= 23]
    if bad:
        raise ValueError(f"hours out of range: {bad}")
    return sorted(hours)


def download_one(session: requests.Session, url: str, dest: Path, retries: int = 4) -> tuple[str, int]:
    if dest.exists() and dest.stat().st_size > 0:
        return "skipped", dest.stat().st_size
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            with session.get(url, stream=True, timeout=(10, 120)) as resp:
                if resp.status_code == 404:
                    return "missing", 0  # GH Archive has a handful of gaps
                resp.raise_for_status()
                with open(tmp, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        fh.write(chunk)
            tmp.replace(dest)
            return "downloaded", dest.stat().st_size
        except requests.RequestException as exc:
            if attempt == retries:
                print(f"  ! giving up on {url}: {exc}")
                return "failed", 0
            time.sleep(2 ** attempt)
    return "failed", 0


def download(start: date, end: date, hours: list[int], out_dir: Path, workers: int = 8) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    jobs = iter_hours(start, end, hours)
    print(f"Downloading {len(jobs)} hourly files {start} -> {end} into {out_dir} ({workers} workers)")
    counts = {"downloaded": 0, "skipped": 0, "missing": 0, "failed": 0}

    with track("download") as m:
        session = requests.Session()
        session.headers["User-Agent"] = USER_AGENT
        adapter = requests.adapters.HTTPAdapter(pool_connections=workers, pool_maxsize=workers)
        session.mount("https://", adapter)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(download_one, session, f"{BASE_URL}/{hour_file_name(d, h)}",
                            out_dir / hour_file_name(d, h)): (d, h)
                for d, h in jobs
            }
            for i, fut in enumerate(as_completed(futures), 1):
                status, _ = fut.result()
                counts[status] += 1
                if i % 24 == 0 or i == len(jobs):
                    print(f"  {i}/{len(jobs)} done  {counts}")
        files, size = dir_stats(out_dir, ".json.gz")
        m.files_out, m.bytes_out = files, size
        m.extra.update(counts, start=str(start), end=str(end), hours=hours)
    return counts


def month_bounds(month: str) -> tuple[date, date]:
    first = datetime.strptime(month, "%Y-%m").date()
    last = first.replace(day=calendar.monthrange(first.year, first.month)[1])
    return first, last


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--month", help="YYYY-MM, e.g. 2025-01 (downloads the whole month)")
    g.add_argument("--start", help="YYYY-MM-DD (use with --end)")
    p.add_argument("--end", help="YYYY-MM-DD inclusive")
    p.add_argument("--hours", default="all", help="'all', '0-23', or '0,6,12,18' to sample")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--out", type=Path, default=settings.raw_dir)
    a = p.parse_args(argv)

    if a.month:
        start, end = month_bounds(a.month)
    else:
        start = date.fromisoformat(a.start)
        end = date.fromisoformat(a.end or a.start)
    download(start, end, parse_hours(a.hours), a.out, a.workers)


if __name__ == "__main__":
    main()
