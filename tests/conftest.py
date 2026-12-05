import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("GITPULSE_SHUFFLE_PARTITIONS", "2")
    from gitpulse.spark import get_spark
    s = get_spark("gitpulse-tests", **{"spark.sql.shuffle.partitions": "2", "spark.driver.memory": "1g"})
    yield s
    s.stop()
