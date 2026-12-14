"""
Pipeline Run Model

Tracks pipeline execution history for auditing and idempotency.
Each pipeline execution creates a record with status, timing, and error info.
"""

import uuid
from datetime import date, datetime, time, timedelta, timezone

from peewee import (
    UUIDField,
    CharField,
    DateTimeField,
    IntegerField,
    TextField,
)

from db.base import BaseModel

# How long a `running` row counts as a live run. Past this the run is taken
# for hung: is_running stops gating on it and the dashboard calls it stuck.
RUNNING_MAX_AGE_MINUTES = 120


class PipelineRun(BaseModel):
    """
    Tracks individual pipeline execution runs.

    Attributes:
        id: Unique identifier for the run
        pipeline_name: Name of the pipeline (e.g., "daily_player_stats")
        started_at: When the pipeline started
        completed_at: When the pipeline finished (null if still running)
        status: Current status (running, success, failed)
        records_processed: Number of records processed
        error_message: Error details if failed
    """

    id = UUIDField(primary_key=True, default=uuid.uuid4)
    pipeline_name = CharField(max_length=50, index=True)
    started_at = DateTimeField()
    completed_at = DateTimeField(null=True)
    status = CharField(max_length=20, index=True)  # running, success, failed
    records_processed = IntegerField(default=0)
    error_message = TextField(null=True)

    class Meta:
        table_name = "pipeline_runs"
        schema = "nba"

    def __repr__(self) -> str:
        return (
            f"<PipelineRun("
            f"id={self.id}, "
            f"pipeline={self.pipeline_name}, "
            f"status={self.status})>"
        )

    @classmethod
    def start_run(cls, pipeline_name: str) -> "PipelineRun":
        """
        Create a new pipeline run record with status 'running'.

        Args:
            pipeline_name: Name of the pipeline being run

        Returns:
            The created PipelineRun instance
        """
        return cls.create(
            id=uuid.uuid4(),
            pipeline_name=pipeline_name,
            started_at=datetime.utcnow(),
            status="running",
        )

    def mark_success(self, records_processed: int = 0) -> None:
        """
        Mark the pipeline run as successful.

        Args:
            records_processed: Number of records processed
        """
        self.status = "success"
        self.completed_at = datetime.utcnow()
        self.records_processed = records_processed
        self.save()

    def mark_failed(self, error_message: str) -> None:
        """
        Mark the pipeline run as failed.

        Args:
            error_message: Description of the error
        """
        self.status = "failed"
        self.completed_at = datetime.utcnow()
        self.error_message = error_message
        self.save()

    @property
    def duration_seconds(self) -> float | None:
        """Calculate the duration of the pipeline run in seconds."""
        if self.completed_at and self.started_at:
            return (self.completed_at - self.started_at).total_seconds()
        return None

    @classmethod
    def get_latest_successful(cls, pipeline_name: str) -> "PipelineRun | None":
        """
        Get the most recent successful run for a pipeline.

        Args:
            pipeline_name: Name of the pipeline

        Returns:
            The latest successful run, or None if none found
        """
        return (
            cls.select()
            .where(
                (cls.pipeline_name == pipeline_name) & (cls.status == "success")
            )
            .order_by(cls.completed_at.desc())
            .first()
        )

    @classmethod
    def is_running(cls, pipeline_name: str, max_age_minutes: int = RUNNING_MAX_AGE_MINUTES) -> bool:
        """
        Check if a pipeline is currently running.

        A running record older than max_age_minutes is treated as stale (service
        restart mid-run) and is not considered actively running.

        Args:
            pipeline_name: Name of the pipeline
            max_age_minutes: Records older than this are considered stale (default 2h)

        Returns:
            True if the pipeline has a recent 'running' status record
        """
        staleness_cutoff = datetime.utcnow() - timedelta(minutes=max_age_minutes)
        return (
            cls.select()
            .where(
                (cls.pipeline_name == pipeline_name)
                & (cls.status == "running")
                & (cls.started_at >= staleness_cutoff)
            )
            .exists()
        )

    @classmethod
    def was_successful_on_date(
        cls,
        pipeline_name: str,
        nba_date: date,
        after: datetime | None = None,
        before: datetime | None = None,
    ) -> bool:
        """
        Check if a pipeline completed successfully on a given NBA date.

        Used by category endpoints (pre-game, post-game) to deduplicate per-pipeline
        per-date runs.

        Args:
            pipeline_name: Name of the pipeline to check
            nba_date: The NBA game date to check against
            after: Optional explicit cutoff (UTC naive). Only runs with
                   started_at >= this value count. When omitted, defaults to
                   midnight of nba_date.
            before: Optional end (UTC naive). Only runs with started_at <
                    this value count: a night's survey taken late (its look
                    delayed past the next night) counts that night's runs only.

        Returns:
            True if the pipeline has a successful run recorded on or after the cutoff
        """
        cutoff = after if after is not None else datetime.combine(nba_date, time.min)
        query = cls.select().where(
            (cls.pipeline_name == pipeline_name)
            & (cls.status == "success")
            & (cls.started_at >= cutoff)
        )
        if before is not None:
            query = query.where(cls.started_at < before)
        return query.exists()

    @classmethod
    def last_run_since(cls, pipeline_name: str, cutoff: datetime) -> tuple[datetime, str] | None:
        """The newest run since `cutoff` (UTC naive): when it started (UTC naive) and its status.

        The post-game night holds a pipeline's next run until 15 minutes after
        its last one started (gates.look_at_night): a failed run is retried
        then, and a re-run of an ESPN-gated one keeps the old poll's pace.
        """
        newest = (
            cls.select(cls.status, cls.started_at)
            .where((cls.pipeline_name == pipeline_name) & (cls.started_at >= cutoff))
            .order_by(cls.started_at.desc())
            .first()
        )
        if newest is None:
            return None
        started = newest.started_at
        if started.tzinfo is not None:   # the column is timestamptz: Postgres answers aware
            started = started.astimezone(timezone.utc).replace(tzinfo=None)
        return started, newest.status

    @classmethod
    def count_since(cls, pipeline_name: str, cutoff: datetime) -> int:
        """How many runs of a pipeline started at or after `cutoff` (UTC naive).

        Counts every run, successful or not — this is the retry budget for the
        night, and a pipeline failing repeatedly is exactly what it bounds.
        """
        return (
            cls.select()
            .where((cls.pipeline_name == pipeline_name) & (cls.started_at >= cutoff))
            .count()
        )

    @classmethod
    def reset_stale_runs(cls) -> int:
        """
        Mark all lingering 'running' records as failed.

        Called at service startup to clean up records left in 'running' state
        by a previous crash or restart mid-execution.

        Returns:
            Number of records reset
        """
        stale = list(cls.select().where(cls.status == "running"))
        if not stale:
            return 0
        now = datetime.utcnow()
        for run in stale:
            run.status = "failed"
            run.completed_at = now
            run.error_message = "Interrupted by service restart"
            run.save()
        return len(stale)
