"""
The metrics proxy's tables, for tests that read them. Only the proxy writes them, so `keep` stands in for it here.
"""

import json
import math
import uuid
from collections import Counter
from datetime import datetime, timezone

from db.base import db

NAMES = ("ops.metrics", "ops.metric_points", "ops.metric_days", "ops.alerts")


def empty() -> None:
    db.execute_sql(f"TRUNCATE {', '.join(NAMES)} RESTART IDENTITY")
    # The proxy makes a table for each day of points, and only for days near today: a test's days may be any
    db.execute_sql("CREATE TABLE IF NOT EXISTS ops.metric_points_of_tests PARTITION OF ops.metric_points DEFAULT")


def keep(points: list[dict], service: str = "data-platform") -> None:
    """Saves points as the proxy does: each once, on the day it happened in UTC, and adds them to that day's totals."""
    def as_json(value):
        return None if value is None else json.dumps(value)

    for point in points:
        new = db.execute_sql(
            "INSERT INTO ops.metric_points (day, id, at, service, metric, subject, outcome, value, labels, why, detail) "
            "VALUES ((%s::timestamptz AT TIME ZONE 'UTC')::date, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING "
            "RETURNING day",
            (datetime.fromisoformat(point["at"]), point["id"], point["at"], service, point["metric"], point.get("subject", ""),
             point["outcome"], point.get("value"), as_json(point.get("labels")), point.get("why"), as_json(point.get("detail")))).fetchone()
        if new:
            _add_to_day((new[0], service, point["metric"], point.get("subject", "")), point["outcome"], point.get("value"))


def _add_to_day(key: tuple, outcome: str, value) -> None:
    where = "WHERE (day, service, metric, subject) = (%s, %s, %s, %s)"
    before = db.execute_sql(f"SELECT buckets FROM ops.metric_days {where}", key).fetchone()
    buckets = Counter(before[0] if before else {})
    if value is not None:
        buckets["0" if value <= 0 else f"b{math.floor(math.log2(value) * 8)}"] += 1
    if not before:
        db.execute_sql("INSERT INTO ops.metric_days VALUES (%s, %s, %s, %s, 0, 0, 0, 0, 0, 0, NULL, '{}')", key)
    db.execute_sql(
        f"UPDATE ops.metric_days SET points = points + 1, {outcome} = {outcome} + 1, \"values\" = \"values\" + %s, total = total + %s, "
        f"longest = greatest(longest, %s), buckets = %s {where}",
        (int(value is not None), value or 0, value, json.dumps(buckets), *key))


def ran(pipeline: str, at: datetime, outcome: str = "ok", *, seconds: float = 9, why: str | None = None, **detail) -> str:
    """The point of a pipeline's run that ended at this moment (naive: in UTC). Answers its id."""
    id_ = str(uuid.uuid4())
    keep([{"id": id_, "at": (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).isoformat(), "metric": "pipeline.run",
           "subject": pipeline, "outcome": outcome, "value": seconds * 1000, "why": why, "detail": detail or None}])
    return id_
