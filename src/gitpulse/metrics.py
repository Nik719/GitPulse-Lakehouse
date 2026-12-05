"""Run metrics: wall-clock time, row counts and bytes written for every pipeline stage.

Each stage appends one JSON line to ``lake/_metrics/pipeline_runs.jsonl`` so runs can be
compared over time (and loaded into DuckDB / dbt as a source).
"""
from __future__ import annotations

import json
import os
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from .config import settings

RUN_ID = os.environ.get("GITPULSE_RUN_ID") or uuid.uuid4().hex[:12]


@dataclass
class StageMetrics:
    stage: str
    run_id: str = RUN_ID
    started_at: str = ""
    finished_at: str = ""
    duration_s: float = 0.0
    rows_in: int | None = None
    rows_out: int | None = None
    files_out: int | None = None
    bytes_out: int | None = None
    status: str = "running"
    extra: dict = field(default_factory=dict)

    @property
    def rows_per_s(self) -> float | None:
        if self.rows_out and self.duration_s:
            return round(self.rows_out / self.duration_s, 1)
        return None


def dir_stats(path: Path, suffix: str = ".parquet") -> tuple[int, int]:
    """Return (file_count, total_bytes) for files under ``path`` ending in ``suffix``."""
    files = [p for p in Path(path).rglob(f"*{suffix}") if p.is_file()]
    return len(files), sum(p.stat().st_size for p in files)


def human_bytes(n: int | None) -> str:
    if n is None:
        return "-"
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:,.1f} {unit}"
        size /= 1024
    return f"{size:,.1f} TB"


@contextmanager
def track(stage: str, metrics_file: Path | None = None) -> Iterator[StageMetrics]:
    """Time a stage and persist its metrics, even if it fails."""
    m = StageMetrics(stage=stage, started_at=datetime.now(timezone.utc).isoformat())
    t0 = time.perf_counter()
    try:
        yield m
        m.status = "success"
    except Exception as exc:  # noqa: BLE001 - we re-raise after recording
        m.status = "failed"
        m.extra["error"] = repr(exc)[:500]
        raise
    finally:
        m.duration_s = round(time.perf_counter() - t0, 3)
        m.finished_at = datetime.now(timezone.utc).isoformat()
        _write(m, metrics_file or settings.metrics_file)
        rate = f", {m.rows_per_s:,.0f} rows/s" if m.rows_per_s else ""
        rows = f"{m.rows_out:,} rows" if m.rows_out is not None else "n/a rows"
        print(f"[metrics] {stage}: {m.status} in {m.duration_s:.1f}s, {rows}{rate}, "
              f"{human_bytes(m.bytes_out)} written")


def _write(m: StageMetrics, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    record = asdict(m)
    record["rows_per_s"] = m.rows_per_s
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def load_runs(path: Path | None = None) -> list[dict]:
    path = path or settings.metrics_file
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def print_report(path: Path | None = None, run_id: str | None = None) -> None:
    runs = load_runs(path)
    if not runs:
        print("No metrics recorded yet. Run the pipeline first.")
        return
    if run_id:
        rows = [r for r in runs if r["run_id"] == run_id]
        print(f"\nPipeline run {run_id}")
    else:
        # Stages are often run one command at a time: show the latest record of each stage.
        latest: dict[str, dict] = {}
        for r in runs:
            latest[r["stage"]] = r
        rows = list(latest.values())
        print("\nLatest run of each pipeline stage")
    print(f"{'stage':<22}{'status':<9}{'seconds':>9}{'rows_in':>14}{'rows_out':>14}{'rows/s':>12}{'written':>12}")
    for r in rows:
        print(f"{r['stage']:<22}{r['status']:<9}{r['duration_s']:>9.1f}"
              f"{(r['rows_in'] or 0):>14,}{(r['rows_out'] or 0):>14,}"
              f"{(r['rows_per_s'] or 0):>12,.0f}{human_bytes(r['bytes_out']):>12}")
