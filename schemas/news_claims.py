"""
News claims scorecard schemas: the news reader's answers, graded.

For each stored reading (one news item about one player, against his team's
next game): what the decision model read, what our own text reader made of the
same words, whether he played, and when the NBA's injury report first gave him
the same word. Built by services/pages/news_claims_scorecard.py, which says how each
is judged; shown on the dashboard's Availability page.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel

NewsClaimGrade = Literal["right", "wrong", "open", "pending"]
NewsClaimAgreement = Literal["same", "differ", "jev_only", "resolver_only", "neither"]


class NewsClaimCall(ApiModel):
    """One stored reading, as the scorecard judges it."""

    news_item_id: int
    player_id: int
    name: str
    team: Optional[str] = None
    game_date: date
    game_id: str
    tip: Optional[datetime] = None
    source: str = Field(description="The news item's source: espn_injuries, rotowire_rss, ...")
    headline: str
    url: Optional[str] = None
    written_at: datetime = Field(description="When the item said it: its published time, else when we fetched it")
    read_at: datetime = Field(description="When the model's answer was stored")
    states_status: Optional[float] = Field(
        default=None, description="The model's probability that the text gives the game a status; None = refused",
    )
    status: Optional[str] = Field(default=None, description="The status the model picked, however sure it was")
    chance: Optional[float] = Field(default=None, description="The model's probability for that status")
    claim: Optional[str] = Field(
        default=None, description="The status, when both of the reader's floors are met: what a verdict would take",
    )
    resolver: Optional[str] = Field(
        default=None, description="What our own text reader (the resolver's regular expressions) read from the same words",
    )
    agreement: NewsClaimAgreement
    played: Optional[bool] = Field(
        default=None,
        description="Whether he played the game (a line in nba.player_game_stats); None until its stats are in",
    )
    grade: Optional[NewsClaimGrade] = Field(default=None, description="The claim against the result; None with no claim")
    resolver_grade: Optional[NewsClaimGrade] = Field(
        default=None, description="Our reader's status against the result; None when it read none",
    )
    report_at: Optional[datetime] = Field(
        default=None,
        description=(
            "When we first read the NBA's injury report giving him the claim's word for this game, before its tip. "
            "None when we stored the item after the tip, or the game has no start time yet"
        ),
    )
    lead_minutes: Optional[float] = Field(
        default=None,
        description=(
            "report_at minus when we stored the news item (not read_at: a backlog can store the answer later), "
            "in minutes, unrounded; positive when the news said it before the report. None without a report_at"
        ),
    )


class NewsClaimTally(ApiModel):
    """One reader's statuses over a set of readings, against who played."""

    read: int = Field(default=0, description="Readings it gave a status for")
    right: int = 0
    wrong: int = 0
    open: int = Field(default=0, description="Questionable, graded neither way")
    pending: int = Field(default=0, description="The game's stats are not in")
    accuracy: Optional[float] = Field(default=None, description="right / (right + wrong); None with neither")


class NewsClaimAgreementRow(ApiModel):
    """The readings where the two readers stood one way to each other."""

    agreement: NewsClaimAgreement
    readings: int = 0
    jev: NewsClaimTally
    resolver: NewsClaimTally


class NewsClaimWord(ApiModel):
    """One of the five words, as the model claimed it."""

    status: str
    claims: int = 0
    graded: int = Field(default=0, description="Claims whose game has been played")
    played: int = Field(default=0, description="Graded claims whose player played")
    play_share: Optional[float] = Field(default=None, description="played / graded; None with nothing graded")


class NewsClaimSource(ApiModel):
    """One news source's readings."""

    source: str
    readings: int = 0
    jev: NewsClaimTally
    resolver: NewsClaimTally


class NewsClaimFloor(ApiModel):
    """What the model's claims would have been at another floor for states_status."""

    states_min: float
    current: bool = Field(description="The floor the reader uses today")
    claims: int = 0
    right: int = 0
    wrong: int = 0
    accuracy: Optional[float] = None


class NewsClaimsSummary(ApiModel):
    readings: int = 0
    claims: int = Field(default=0, description="Readings the model gave a status, both floors met")
    no_claim: int = Field(default=0, description="Answered, and below a floor")
    refused: int = Field(default=0, description="The model refused the questions")
    jev: NewsClaimTally
    resolver: NewsClaimTally
    agreements: list[NewsClaimAgreementRow] = Field(description="One row per way the two readers can stand")
    words: list[NewsClaimWord] = Field(description="The five words, in the report's order")
    sources: list[NewsClaimSource] = Field(description="Most readings first")
    floors: list[NewsClaimFloor] = Field(description="Ascending by states_min")
    report_covered: int = Field(default=0, description="Claims about a game date the NBA report was read for")
    report_matched: int = Field(default=0, description="Of those, claims the report gave the same word at some point")
    news_first: int = Field(default=0, description="Matched claims stored before the report said so")
    report_first: int = Field(default=0, description="Matched claims stored after it did")
    median_lead_minutes: Optional[float] = Field(
        default=None, description="Over the matched claims; positive when the news came first",
    )
    input_tokens: int = 0
    cost_usd: float = Field(default=0, description="What the window's requests cost")
    month_spent_usd: float = Field(default=0, description="This calendar month's requests (UTC)")
    month_cap_usd: float = 0
    states_min: float = Field(description="The reader's floor for states_status")
    status_min: float = Field(description="The reader's floor for the status's own probability")
    live: bool = Field(
        default=False,
        description="Whether a claim is written to the report log, where it moves the player's verdict "
                    "(NEWS_CLAIMS_LIVE). False: the reader is in shadow",
    )


class NewsClaimsScorecard(ApiModel):
    days: int
    since: date
    until: date
    generated_at: datetime
    available: bool = Field(description="False until the reader has stored an answer in the window")
    summary: NewsClaimsSummary
    calls: list[NewsClaimCall] = Field(description="Newest reading first; at most `calls_limit`")
    calls_limit: int


class NewsClaimsResponse(ApiModel):
    """Response for GET /v1/dashboard/availability/news-claims."""

    status: str
    message: str
    data: NewsClaimsScorecard
