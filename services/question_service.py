"""
The Latency page's questions to the features service, read from our own metrics (ops.metric_points).

Whatever the backend has worked out in Rust it asks the features service (backend/services/optimizer_client.py), and each
question is a point of the metric `features.answer`: ok with how long the answer took, the trip included, and in `detail`
the service's own time where it says it; failed with why there was none; refused for one that wasn't asked, because the
service had just been too slow. Here each question gets its counts and percentiles, and the newest failures are listed.
Blocking: call these through `run_in_db_thread`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from db.base import db
from schemas.latency import FailedQuestion, LatencyWindow, Question, QuestionsOverview, QuestionTimes
from services.latency_service import available, window_bounds
from services.metric_reads import snapshot

FAILURES = 20

_POINTS = """
FROM ops.metric_points
WHERE metric = 'features.answer' AND service = 'backend'
    AND day >= (%(since)s AT TIME ZONE 'UTC')::date AND at >= %(since)s AND at < %(until)s
"""
_OWN = "(detail->>'service_ms')::double precision"


def _times(of: str) -> str:
    return ", ".join(f"percentile_cont({share}) WITHIN GROUP (ORDER BY {of}) FILTER (WHERE outcome = 'ok')" for share in (0.5, 0.95))


_QUESTIONS_SQL = f"""
SELECT subject, count(*) FILTER (WHERE outcome = 'ok'), count(*) FILTER (WHERE outcome = 'refused'),
    count(*) FILTER (WHERE outcome = 'failed'), {_times("value")}, {_times(_OWN)}, max(at)
{_POINTS}
GROUP BY subject
ORDER BY count(*) DESC, subject
"""

_FAILURES_SQL = f"""
SELECT at, subject, coalesce(why, ''), value, detail
{_POINTS} AND outcome = 'failed'
ORDER BY at DESC, id
LIMIT %(failures)s
"""


def _ms(value: Optional[float]) -> Optional[float]:
    return None if value is None else round(value, 1)


def build_questions(window: LatencyWindow, now: Optional[datetime] = None) -> QuestionsOverview:
    since, until = window_bounds(window, now)
    if not available():
        return QuestionsOverview(window=window, since=since, until=until, available=False, questions=[], failures=[])
    params = {"since": since, "until": until, "failures": FAILURES}
    with snapshot():
        questions = [
            Question(question=question, answered=ok, not_asked=refused, failed=failed, last_at=last_at,
                     trip=QuestionTimes(p50_ms=_ms(p50), p95_ms=_ms(p95)),
                     service=QuestionTimes(p50_ms=_ms(own50), p95_ms=_ms(own95)))
            for question, ok, refused, failed, p50, p95, own50, own95, last_at in db.execute_sql(_QUESTIONS_SQL, params)
        ]
        failures = [FailedQuestion(at=at, question=question, why=why, ms=_ms(ms), detail=detail or {})
                    for at, question, why, ms, detail in db.execute_sql(_FAILURES_SQL, params)]
    return QuestionsOverview(window=window, since=since, until=until, available=True, questions=questions, failures=failures)
