"""Explicit schemas for GH Archive events.

Schema inference over tens of GB of JSON is slow (Spark reads the data twice) and
unstable (a field that is null for a whole day changes type). We declare the schema
once and parse with ``from_json``. ``payload`` stays a raw JSON string in bronze
because its shape differs per event type; silver parses only the fields we use.
Fields that GitHub stops sending simply come back as null instead of breaking the job.
"""
from pyspark.sql.types import (
    BooleanType, IntegerType, LongType, StringType, StructField, StructType,
)

ACTOR = StructType([
    StructField("id", LongType()),
    StructField("login", StringType()),
    StructField("display_login", StringType()),
    StructField("url", StringType()),
])

REPO = StructType([
    StructField("id", LongType()),
    StructField("name", StringType()),
    StructField("url", StringType()),
])

ORG = StructType([
    StructField("id", LongType()),
    StructField("login", StringType()),
])

# Top-level envelope. ``payload`` is captured as raw JSON text.
RAW_EVENT = StructType([
    StructField("id", StringType()),
    StructField("type", StringType()),
    StructField("actor", ACTOR),
    StructField("repo", REPO),
    StructField("org", ORG),
    StructField("payload", StringType()),
    StructField("public", BooleanType()),
    StructField("created_at", StringType()),
])

_BASE_REPO = StructType([
    StructField("id", LongType()),
    StructField("full_name", StringType()),
    StructField("language", StringType()),
])

# Union of the payload fields used downstream, across all event types.
PAYLOAD = StructType([
    StructField("action", StringType()),
    StructField("ref", StringType()),
    StructField("ref_type", StringType()),
    # PushEvent
    StructField("push_id", LongType()),
    StructField("size", IntegerType()),
    StructField("distinct_size", IntegerType()),
    StructField("head", StringType()),
    # PullRequestEvent / IssuesEvent / comments
    StructField("number", IntegerType()),
    StructField("pull_request", StructType([
        StructField("id", LongType()),
        StructField("number", IntegerType()),
        StructField("state", StringType()),
        StructField("merged", BooleanType()),
        StructField("additions", IntegerType()),
        StructField("deletions", IntegerType()),
        StructField("changed_files", IntegerType()),
        StructField("base", StructType([
            StructField("ref", StringType()),
            StructField("repo", _BASE_REPO),
        ])),
    ])),
    StructField("issue", StructType([
        StructField("id", LongType()),
        StructField("number", IntegerType()),
        StructField("state", StringType()),
    ])),
    StructField("review", StructType([StructField("state", StringType())])),
    # ForkEvent
    StructField("forkee", StructType([
        StructField("id", LongType()),
        StructField("full_name", StringType()),
    ])),
    # ReleaseEvent
    StructField("release", StructType([StructField("tag_name", StringType())])),
])
