"""
The metrics' schemas: what every service measures about itself, how it went by day and in the last 24 hours, and the alerts
it opened.

The rows come from the four ops.* tables that the metrics proxy writes (the repo moxie; the tables are the backend's
migration 0089). A metric describes and never decides: this page and an alert are the only things that read one.

Each point ends one of three ways. `ok`: it went as it should. `refused`: a normal no, which no rule counts (ESPN
won't move a locked player). `failed`: it went wrong, and enough of those open an alert.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal, Optional

from pydantic import Field

from schemas.common import ApiModel

MetricsWindow = Literal["7d", "30d", "90d"]
HardwareWindow = Literal["24h", "7d", "30d", "90d"]
Outcome = Literal["ok", "refused", "failed"]
UpState = Literal["up", "down", "unknown"]


class MetricCounts(ApiModel):
    """How a set of points went. The value is in the metric's own unit; None where no point had one."""

    ok: int = 0
    refused: int = 0
    failed: int = 0
    p50: Optional[float] = Field(default=None, description="Read from the daily histograms, so within 5%")
    p95: Optional[float] = None
    longest: Optional[float] = None


class MetricDay(ApiModel):
    """One UTC day. A day that nothing was measured on is there too, with zeros."""

    day: date
    ok: int = 0
    refused: int = 0
    failed: int = 0


class MetricRule(ApiModel):
    """When a metric is a problem, as the service that measures it declared it."""

    kind: str = Field(description="in_a_row, often, over or silent. moxie's README has what each is")
    count: int = Field(description="How many failed or were slow. 1 for silent, which counts none")
    of: Optional[int] = Field(default=None, description="often and over: of how many, the last ones")
    limit: Optional[float] = Field(default=None, description="over: what the value may not be over, in the metric's unit")
    hours: Optional[int] = Field(default=None, description="silent: how long nothing may come")
    across: Optional[str] = Field(default=None, description="The label whose values the failures have to differ in")
    subjects: list[str] = Field(default=[], description="Which subjects it is for. Empty: every one no other rule names")
    level: str
    title: str
    do: str


class MetricSummary(MetricCounts):
    """One metric over the window."""

    service: str
    name: str
    about: str
    subject: str = Field(default="", description="What its subjects are: a job, a route, a source")
    unit: str = ""
    rules: list[MetricRule] = Field(default_factory=list)
    gone_at: Optional[datetime] = Field(default=None, description="When its service stopped measuring it")
    last_day: Optional[date] = Field(default=None, description="The last day it had a point, of any window")
    days: list[MetricDay] = Field(default_factory=list, description="Oldest first")


class MetricAlert(ApiModel):
    """One problem, from when a rule found it until it was over."""

    id: int
    kind: str = Field(description="The kind of the rule that found it, as a rule has it")
    service: str
    metric: str
    subject: str = Field(default="", description="Empty when the rule looks across subjects")
    level: str
    title: str
    what_to_do: str
    why: Optional[str] = None
    opened_at: datetime
    last_at: datetime = Field(description="The latest that it counted")
    failures: int = Field(description="How many failed, or were over the limit. None for silent")
    closed_at: Optional[datetime] = None
    closed_by: Optional[str] = None
    quiet: bool = Field(default=False, description="A warning that came back within a day, so nobody was told")
    told_open_at: Optional[datetime] = None


class MetricsOverview(ApiModel):
    window: MetricsWindow
    since: date
    until: date
    available: bool = Field(description="False until the backend has made the tables")
    alerts: list[MetricAlert] = Field(default_factory=list, description="The open ones first, then those closed in the window")
    closed_alerts: int = Field(default=0, description="How many closed in the window. `alerts` has the latest 100 of them")
    metrics: list[MetricSummary] = Field(default_factory=list)


class MetricsResponse(ApiModel):
    status: str
    message: str
    data: MetricsOverview


class MetricNow(MetricCounts):
    """One metric over the last 24 hours, read from its points."""

    service: str
    name: str
    unit: str = ""
    last_at: datetime = Field(description="Its latest point")
    hours: list[int] = Field(description="How many points in each of the 24 hours, oldest first")
    failed_hours: list[int] = Field(description="How many of those failed")


class ServiceUp(ApiModel):
    """The last answer of one service to whoever asks it whether it is up: gofer's watcher, and for Postgres we ourselves."""

    service: str = Field(description="As the watcher names it")
    state: UpState = Field(description="unknown: nobody has said for a while, so it is the asking that stopped")
    at: datetime
    ms: Optional[float] = Field(default=None, description="How long the answer took")
    why: Optional[str] = Field(default=None, description="Why it isn't up")


class MetricsNow(ApiModel):
    since: datetime
    until: datetime
    available: bool = Field(description="False until the backend has made the tables")
    services: list[str] = Field(default_factory=list, description="Every service that says what it measures")
    up: list[ServiceUp] = Field(default_factory=list)
    metrics: list[MetricNow] = Field(default_factory=list, description="Those with a point in the last 24 hours")
    alerts: list[MetricAlert] = Field(default_factory=list, description="The open ones, the newest first")


class MetricsNowResponse(ApiModel):
    status: str
    message: str
    data: MetricsNow


class HardwareSlice(ApiModel):
    """What every service took together in one stretch of time. Each counts with the mean of what it said in it."""

    at: datetime = Field(description="When it starts")
    memory: Optional[float] = Field(default=None, description="In MB. None when nobody said")
    cpu: Optional[float] = Field(default=None, description="In percent of one core, so two busy cores are 200")
    services: int = Field(default=0, description="How many it adds up: one that sleeps or is new isn't in all of them")


class Hardware(ApiModel):
    """The whole project's memory and processor over the window."""

    window: HardwareWindow
    available: bool = Field(description="False until the backend has made the tables")
    slice_seconds: int = Field(description="How long a slice is. A day is a UTC day")
    slices: list[HardwareSlice] = Field(default_factory=list, description="Oldest first, the empty ones too")


class HardwareResponse(ApiModel):
    status: str
    message: str
    data: Hardware


class MetricSubject(MetricCounts):
    """One subject of a metric over the window: this job, that source."""

    subject: str
    last_day: date


class MetricReason(ApiModel):
    """Why points were refused or failed, and how many times each."""

    outcome: Outcome
    why: str
    points: int
    last_at: datetime


class MetricPoint(ApiModel):
    """One thing that happened."""

    id: str
    at: datetime
    subject: str = ""
    outcome: Outcome
    value: Optional[float] = None
    stands_for: int = Field(default=1, description="How many it counts for, where only a share is sent")
    labels: dict[str, str] = Field(default_factory=dict)
    why: Optional[str] = None
    detail: Optional[Any] = None


class MetricDetail(ApiModel):
    window: MetricsWindow
    since: date
    until: date
    available: bool
    metric: Optional[MetricSummary] = Field(default=None, description="None when no service measures it")
    alerts: list[MetricAlert] = Field(default_factory=list)
    closed_alerts: int = Field(default=0, description="How many closed in the window. `alerts` has the latest 100 of them")
    subjects: list[MetricSubject] = Field(default_factory=list, description="Those with the most failures first")
    reasons: list[MetricReason] = Field(default_factory=list, description="The most common first")
    reasons_since: Optional[date] = Field(
        default=None, description="The first day they are of: later than `since` when there were too many points to read"
    )
    points: list[MetricPoint] = Field(default_factory=list, description="The newest first")
    points_since: Optional[date] = Field(
        default=None, description="The first day they were looked for on: later than `since` when there may be more before it"
    )


class MetricResponse(ApiModel):
    status: str
    message: str
    data: MetricDetail
