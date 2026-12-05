import gzip
import json
from datetime import date

from gitpulse.generate_sample import generate


def test_generator_writes_gharchive_format(tmp_path):
    n = generate(date(2025, 1, 1), date(2025, 1, 1), [0, 1], 300, tmp_path / "raw", tmp_path / "ref",
                 n_users=500, n_repos=300, seed=7)
    files = sorted((tmp_path / "raw").glob("*.json.gz"))
    assert [f.name for f in files] == ["2025-01-01-0.json.gz", "2025-01-01-1.json.gz"]
    first = json.loads(gzip.open(files[0], "rt").readline())
    assert {"id", "type", "actor", "repo", "payload", "created_at"} <= first.keys()
    assert first["created_at"].startswith("2025-01-01T00:")
    assert n > 400
    assert (tmp_path / "ref" / "actor_profiles").is_dir()
