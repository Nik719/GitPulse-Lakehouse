"""Central configuration. Every path and knob can be overridden with an env var."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _env_path(name: str, default: Path) -> Path:
    return Path(os.environ.get(name, str(default))).resolve()


@dataclass(frozen=True)
class Settings:
    # Where raw GH Archive files (*.json.gz) are downloaded to.
    raw_dir: Path = field(default_factory=lambda: _env_path("GITPULSE_RAW_DIR", PROJECT_ROOT / "data" / "raw"))
    # Root of the lakehouse (bronze / silver / reference / gold / _metrics).
    lake_dir: Path = field(default_factory=lambda: _env_path("GITPULSE_LAKE_PATH", PROJECT_ROOT / "lake"))

    spark_master: str = os.environ.get("GITPULSE_SPARK_MASTER", "local[*]")
    spark_driver_memory: str = os.environ.get("GITPULSE_SPARK_DRIVER_MEMORY", "4g")
    shuffle_partitions: int = int(os.environ.get("GITPULSE_SHUFFLE_PARTITIONS", "64"))
    github_token: str | None = os.environ.get("GITHUB_TOKEN") or None

    @property
    def bronze_dir(self) -> Path:
        return self.lake_dir / "bronze" / "events"

    @property
    def silver_dir(self) -> Path:
        return self.lake_dir / "silver" / "events"

    @property
    def silver_unpartitioned_dir(self) -> Path:
        return self.lake_dir / "benchmark" / "events_unpartitioned"

    @property
    def reference_dir(self) -> Path:
        return self.lake_dir / "reference"

    @property
    def gold_db(self) -> Path:
        return self.lake_dir / "gold" / "gitpulse.duckdb"

    @property
    def metrics_file(self) -> Path:
        return self.lake_dir / "_metrics" / "pipeline_runs.jsonl"


settings = Settings()
