"""
Website page schemas: how many people open courtvision.dev each day, where they come from, how fast it is for them, what
they open, and how far they get.

The backend counts all of it (its services/page_metrics.py, signup_steps.py and request_metrics.py) and nothing here says
who anybody is. Somebody who comes on two days counts on both, so a window's people are its days added up.
"""

from __future__ import annotations

from datetime import date
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel
from schemas.metrics import MetricsWindow

Vital = Literal["ttfb", "fcp", "lcp", "inp", "cls"]


class WebsiteDay(ApiModel):
    """One UTC day. A day that nobody came on is there too, with zeros."""

    day: date
    visitors: int = Field(default=0, description="Everybody who opened a page, signed in or not")
    views: int = 0
    users: int = Field(default=0, description="Who used the app signed in, the terminal included")
    guests: int = Field(default=0, description="Who looked at their league without an account")


class WebsiteCount(ApiModel):
    name: str
    count: int


class WebsiteSource(WebsiteCount):
    """A site that led people here, or the word for many of them: another site, another search."""

    sites: list[WebsiteCount] = Field(default_factory=list, description=(
        "Behind such a word: the sites by their own names, over the days since `points_since`. The 20 that led the most people "
        "here, the most first. Fewer people than the word has when a site had no name to keep"))


class WebsitePage(ApiModel):
    page: str = Field(description="Its address, with ?demo on sample data; a draft room's has no number")
    views: int = 0
    lcp: Optional[float] = Field(default=None, description="p75 in ms, over the days since `points_since`")
    cls: Optional[float] = Field(default=None, description="p75, over the same days")


class WebsiteVital(ApiModel):
    """One of the web vitals: what three in four visits since `points_since` were at or under, which is how they are judged."""

    vital: Vital
    measured: int = 0
    p75: Optional[float] = Field(default=None, description="In ms, but for cls")
    phone: Optional[float] = None
    tablet: Optional[float] = None
    computer: Optional[float] = None


class WebsiteDesk(ApiModel):
    desk: str = Field(description="cv is the command line")
    users: int = 0
    guests: int = 0


class WebsiteOverview(ApiModel):
    window: MetricsWindow
    since: date
    until: date
    available: bool = Field(description="False until the backend has made the metrics' tables")
    points_since: date = Field(description="Countries, speeds and the names of sites reach back to here: only the daily totals are kept for good")
    days: list[WebsiteDay] = Field(default_factory=list, description="Oldest first")
    pages: list[WebsitePage] = Field(default_factory=list, description="The most opened first")
    sources: list[WebsiteSource] = Field(default_factory=list, description="Visitors by what led them here, the most first")
    devices: list[WebsiteCount] = Field(default_factory=list, description="Visitors by device")
    countries: list[WebsiteCount] = Field(default_factory=list, description="Visitors by two-letter country; empty where it isn't known")
    vitals: list[WebsiteVital] = Field(default_factory=list)
    steps: list[WebsiteCount] = Field(default_factory=list, description="How many took each step for the first time, in the order they come")
    desks: list[WebsiteDesk] = Field(default_factory=list, description="The most used first")


class WebsiteResponse(ApiModel):
    status: str
    message: str
    data: WebsiteOverview
