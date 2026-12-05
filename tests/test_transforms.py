"""Unit tests for the bronze parser and silver transformation, on hand-written GH Archive lines."""
import json

from pyspark.sql import Row

from gitpulse.bronze import parse_raw
from gitpulse.silver import SILVER_COLUMNS, transform

FILE = "file:///data/raw/2025-01-15-13.json.gz"


def event(id_, type_, login="alice", repo="Alice/Proj", payload=None, ts="2025-01-15T13:05:00Z"):
    return json.dumps({
        "id": str(id_), "type": type_,
        "actor": {"id": 1, "login": login, "display_login": login, "url": ""},
        "repo": {"id": 99, "name": repo, "url": ""},
        "payload": payload or {}, "public": True, "created_at": ts,
    })


def bronze_df(spark, lines):
    raw = spark.createDataFrame([Row(value=l, _source_file=FILE) for l in lines])
    return parse_raw(raw)


def test_bronze_flags_corrupt_lines(spark):
    lines = [event(1, "WatchEvent", payload={"action": "started"}), '{"id": "2", "type": "Push', "not json"]
    df = bronze_df(spark, lines)
    rows = {r["_is_valid"]: r for r in df.collect()}
    assert df.where("_is_valid").count() == 1
    assert df.where("not _is_valid").count() == 2
    good = rows[True]
    assert str(good["event_date"]) == "2025-01-15"
    assert good["archive_hour"] == 13
    assert json.loads(good["payload"]) == {"action": "started"}  # payload kept as raw JSON


def test_silver_flattens_and_cleans(spark):
    pr = {"action": "closed", "number": 7, "pull_request": {
        "number": 7, "merged": True, "additions": 10, "deletions": 2, "changed_files": 3,
        "base": {"ref": "main", "repo": {"id": 99, "full_name": "alice/proj", "language": "Rust"}}}}
    push = {"size": 3, "distinct_size": 2, "ref": "refs/heads/main"}
    lines = [
        event(10, "PullRequestEvent", payload=pr),
        event(11, "PushEvent", login="dependabot[bot]", payload=push),
        event(11, "PushEvent", login="dependabot[bot]", payload=push),  # duplicate delivery
        event(12, "WatchEvent", payload={"action": "started"}),
    ]
    bronze = bronze_df(spark, lines).where("_is_valid").drop("_is_valid", "value")
    out = transform(bronze)
    assert out.columns == SILVER_COLUMNS
    rows = {r["event_id"]: r for r in out.collect()}
    assert len(rows) == 3, "duplicate event id must be removed"

    p = rows[10]
    assert p["repo_name"] == "alice/proj" and p["repo_owner"] == "alice" and p["repo_short_name"] == "proj"
    assert p["pr_merged"] is True and p["pr_number"] == 7 and p["pr_base_language"] == "Rust"
    assert p["event_hour"] == 13 and not p["is_bot"]

    push_row = rows[11]
    assert push_row["is_bot"] is True
    assert push_row["ref"] == "main"            # refs/heads/ prefix stripped
    assert push_row["push_size"] == 3 and push_row["pr_number"] is None

    assert rows[12]["action"] == "started"


def test_silver_tolerates_trimmed_payloads(spark):
    # Since late 2025 GitHub sends slimmer payloads; missing fields must become nulls, not errors.
    lines = [event(20, "PullRequestEvent", payload={"action": "opened", "number": 5}),
             event(21, "PushEvent", payload={"ref": "refs/heads/dev", "head": "abc"})]
    bronze = bronze_df(spark, lines).where("_is_valid").drop("_is_valid", "value")
    rows = {r["event_id"]: r for r in transform(bronze).collect()}
    assert rows[20]["pr_number"] == 5 and rows[20]["pr_merged"] is None
    assert rows[21]["push_size"] is None and rows[21]["ref"] == "dev"
