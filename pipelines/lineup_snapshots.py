"""
Lineup Snapshots Pipeline — every ESPN team's lineup for each finished scoring period.

ESPN keeps a per-day history of every roster: `?scoringPeriodId=N` with the
`mRoster` view answers with each team's membership and lineup slots AS OF day
N, for the whole league in one read. This pipeline materializes that into
league.lineup_snapshots once the day is over, so a past day of a matchup can show
the rosters that actually counted (bench told apart from starters) instead of
today's — for the user's own team and for the opponent, who has no usr.teams
row of his own.

One capture per league, not per team: ESPN teams in usr.teams are grouped by
(league_id, year) and read with the first member's cookies that work (public
leagues need none); a 401/403 on any read, the status read or a day's, moves
on to the next member's. The day to capture is decided by ESPN itself —
`status.latestScoringPeriod` (L) is today, so days ≤ L-1 are finished — and
every finished day not yet stored within the last `GAP_FILL_PERIODS` is
captured in ascending order, so a missed night (an early Sunday slate closing
the post-game window before 02:00 CT, an outage, the All-Star break) heals
itself on the next run. A league ESPN has not rolled past the game date yet
makes the run raise `DataNotReady` once the other leagues are stored, and the
post-game batch retries at its next poll (a success would be deduped for the
rest of the night). That wait is only for a night that has begun: a run with
no date takes the 6 AM ET rule's date, which is the coming night all day, and
ESPN being on a day nobody has played yet is no reason to wait, so such a run
catches up every finished day instead (2026-11-17: a dashboard Run at 6:15 AM
ET aimed at the coming night, waited, and stored nothing).

Timing: POST_GAME with `depends_on=("daily_matchup_scores",)` — that
pipeline's ESPN gate is what waits for ESPN's nightly flip, and an unmet
dependency is a silent per-poll skip. Not `espn_gated` itself: the gate's
watermarks are daily_matchup_scores' rows, so a second gated pipeline would
re-run on every poll of a WITHHOLD night and only retry at the 02:30 CT
fallback otherwise.

`?date=` re-captures exactly that NBA date's ESPN day for every league and
replaces what is stored; any difference is logged as `lineup_snapshot_drift`
— the running evidence that ESPN never rewrites a finished day's lineups.

A day's points are another matter: ESPN takes a stat correction into a finished
day, so the team's points for it can move days later (2026-12-08: a
week read 1,348 from the stored days against ESPN's 1,340 after an 8-point
correction). Each run therefore brings every stored day of the league in line
with the schedule in its discovery read, which carries ESPN's own points for
every team and day (`pointsByScoringPeriod`): a day stored with other points
takes ESPN's, and a day before the league's first scored day loses its matchup
tags (a league can start scoring after opening night; the matchups ESPN lists
before that are 0 to 0 and were never played). Logged as
`lineup_snapshots_days_refreshed` when anything moved. A day is also written
with ESPN's points from the start when the schedule has them; the active slots'
sum stands in when it does not.

Counters: a team-day stored is a processed record; business outcomes (a league
whose cookies all fail its status read, a Yahoo team, a day outside the regular
season) are skipped records with a reason; a league whose read or write raised
(a day read refused with every remaining member's cookies included) is a failed
record. Each day's write is one transaction, so a redeploy mid-run never leaves
half a day behind.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Optional

from peewee import fn

from cv_core.crypto import CredentialDecryptionError
from cv_core.nba_calendar import EASTERN
from core.settings import settings
from db.base import db
from cv_core.db.models.lineup_snapshots import LineupSnapshot, LineupSnapshotPlayer
from cv_core.db.models.nba.games import Game
from cv_core.db.models.teams import Team
from cv_core.db.saved_teams import of_an_account, plays
from cv_core.sports import NBA
from pipelines.base import BasePipeline, DataNotReady
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.extractors.espn import ESPNExtractor, ProviderAuthError
from pipelines.transformers.lineup_snapshots import (
    LeagueDay,
    LeagueDiscovery,
    TeamLineup,
    parse_league_day,
    parse_league_discovery,
)
from cv_core.db import credentials
from cv_core import schedule_service
from cv_core.espn_vocab import ACTIVE_SLOT_IDS

# How far back a nightly run looks for finished days it has not stored. The
# All-Star break is ~7 game-less nights (no post-game batch), an early Sunday
# slate can close the window before 02:00 CT; 14 covers both with room.
GAP_FILL_PERIODS = 14
DISCOVERY_VIEWS = ("mTeam", "mSettings", "mMatchup")
ROSTER_VIEWS = ("mTeam", "mRoster")


@dataclass(frozen=True)
class LeagueKey:
    provider_league_id: str
    season: int

    @property
    def league_id(self) -> int:
        return int(self.provider_league_id)


@dataclass
class LeagueGroup:
    key: LeagueKey
    teams: list[tuple[Team, dict]]   # (row, unhydrated league_info) for every CV team in the league


@dataclass(frozen=True)
class TeamDayRecord:
    lineup: TeamLineup
    matchup_period_id: Optional[int]
    opponent_provider_team_id: Optional[int]
    day_points: Optional[float] = None   # ESPN's own points for the team's day; None = the lineup's sum stands in

    @property
    def applied_stat_total(self) -> Optional[float]:
        return self.day_points if self.day_points is not None else self.lineup.applied_stat_total


@dataclass
class WriteResult:
    stored: int = 0
    drift: list[dict] | None = None

    def __post_init__(self):
        self.drift = self.drift or []


@dataclass
class RefreshResult:
    points: int = 0          # stored days whose points became ESPN's
    untagged: int = 0        # stored days before the league's first scored day that lost their matchup tags
    changes: list[dict] | None = None   # the first few points changes, for the log

    def __post_init__(self):
        self.changes = self.changes or []


REFRESH_CHANGES_LOGGED = 20


# ------------------------------- storage ------------------------------- #


class SnapshotStore:
    """The table writes, behind one object so the pipeline's tests can fake them."""

    @staticmethod
    def _league_rows(key: LeagueKey):
        return (
            (LineupSnapshot.provider == "espn")
            & (LineupSnapshot.provider_league_id == key.provider_league_id)
            & (LineupSnapshot.season == key.season)
        )

    def stored_periods(self, key: LeagueKey, low: int, high: int) -> set[int]:
        """The league's days in [low, high] that have rows."""
        query = (
            LineupSnapshot.select(LineupSnapshot.scoring_period_id)
            .where(self._league_rows(key) & LineupSnapshot.scoring_period_id.between(low, high))
            .distinct()
        )
        return {period for (period,) in query.tuples()}

    def write_day(
        self,
        key: LeagueKey,
        scoring_period_id: int,
        nba_date: date,
        records: list[TeamDayRecord],
        *,
        replace: bool,
        source: str,
        pipeline_run_id,
    ) -> WriteResult:
        """Store every team's lineup for one day in one transaction.

        A team-day that already exists is left alone unless `replace`, in which
        case the old rows are compared (player, slot) against the new ones and
        reported in `drift` before being replaced.
        """
        result = WriteResult()
        with db.atomic():
            for record in records:
                lineup = record.lineup
                existing = (
                    LineupSnapshot.select()
                    .where(
                        self._league_rows(key)
                        & (LineupSnapshot.provider_team_id == lineup.provider_team_id)
                        & (LineupSnapshot.scoring_period_id == scoring_period_id)
                    )
                    .first()
                )
                if existing is not None:
                    if not replace:
                        continue
                    old = {(p.player_id, p.lineup_slot_id) for p in existing.players}
                    new = {(p.player_id, p.lineup_slot_id) for p in lineup.players}
                    result.drift.append({
                        "provider_team_id": lineup.provider_team_id,
                        "scoring_period_id": scoring_period_id,
                        "players_before": len(old),
                        "players_after": len(new),
                        "changed": len(old ^ new),
                    })
                    existing.delete_instance()  # children go with it (ON DELETE CASCADE)

                header = LineupSnapshot.create(
                    provider="espn",
                    provider_league_id=key.provider_league_id,
                    season=key.season,
                    provider_team_id=lineup.provider_team_id,
                    team_name=lineup.team_name[:120],
                    scoring_period_id=scoring_period_id,
                    nba_date=nba_date,
                    matchup_period_id=record.matchup_period_id,
                    opponent_provider_team_id=record.opponent_provider_team_id,
                    applied_stat_total=record.applied_stat_total,
                    player_count=len(lineup.players),
                    source=source,
                    pipeline_run_id=pipeline_run_id,
                )
                rows = [
                    {
                        "snapshot": header.id,
                        "player_id": p.player_id,
                        "player_name": p.name[:120],
                        "pro_team": p.pro_team,
                        "default_position_id": p.default_position_id,
                        "lineup_slot_id": p.lineup_slot_id,
                        "eligible_slot_ids": list(p.eligible_slot_ids),
                        "injured": p.injured,
                        "injury_status": p.injury_status,
                        "applied_total": p.applied_total,
                    }
                    for p in lineup.players
                ]
                if rows:
                    LineupSnapshotPlayer.insert_many(rows).execute()
                result.stored += 1
        return result

    def refresh_days(self, key: LeagueKey, discovery: LeagueDiscovery, below: int) -> RefreshResult:
        """Bring the league's stored days before day `below` in line with ESPN's schedule, in
        one transaction: a day's points become ESPN's own for it, and a day the league did not
        score loses its matchup tags. Lineups are left alone."""
        result = RefreshResult()
        rows = list(
            LineupSnapshot.select(
                LineupSnapshot.id, LineupSnapshot.provider_team_id, LineupSnapshot.scoring_period_id,
                LineupSnapshot.applied_stat_total, LineupSnapshot.matchup_period_id,
                LineupSnapshot.opponent_provider_team_id,
            )
            .where(self._league_rows(key) & (LineupSnapshot.scoring_period_id < below))
            .order_by(LineupSnapshot.scoring_period_id, LineupSnapshot.provider_team_id)
        )
        with db.atomic():
            for row in rows:
                changes = {}
                points = discovery.day_points.get((row.provider_team_id, row.scoring_period_id))
                stored = float(row.applied_stat_total) if row.applied_stat_total is not None else None
                if points is not None and (stored is None or abs(stored - points) >= 0.005):
                    changes[LineupSnapshot.applied_stat_total] = round(points, 2)
                    result.points += 1
                    if len(result.changes) < REFRESH_CHANGES_LOGGED:
                        result.changes.append({
                            "provider_team_id": row.provider_team_id,
                            "scoring_period_id": row.scoring_period_id,
                            "before": stored,
                            "after": round(points, 2),
                        })
                if not discovery.scored(row.scoring_period_id) and (
                    row.matchup_period_id is not None or row.opponent_provider_team_id is not None
                ):
                    changes[LineupSnapshot.matchup_period_id] = None
                    changes[LineupSnapshot.opponent_provider_team_id] = None
                    result.untagged += 1
                if changes:
                    LineupSnapshot.update(changes).where(LineupSnapshot.id == row.id).execute()
        return result

    @staticmethod
    def fantasy_points_logged(nba_date: date, espn_player_ids: list[int]) -> Optional[float]:
        """Sum of our game log's fpts for these ESPN players on that date; None when unknown."""
        from cv_core.db.models.nba.player_game_stats import PlayerGameStats
        from cv_core.db.models.nba.players import Player

        if not espn_player_ids:
            return None
        value = (
            PlayerGameStats.select(fn.SUM(PlayerGameStats.fpts))
            .join(Player, on=(PlayerGameStats.player == Player.id))
            .where((Player.espn_id.in_(espn_player_ids)) & (PlayerGameStats.game_date == nba_date))
            .scalar()
        )
        return float(value) if value is not None else None


# ------------------------------- the pipeline ------------------------------- #


def _load_teams() -> list[Team]:
    return list(Team.select().where(of_an_account() & plays(NBA)))


class LeagueUnreadable(Exception):
    """No member team's cookies are left for a read of the league: ESPN refused
    them (401/403) or they could not be decrypted."""


class MemberCookies:
    """A league's member teams' cookies in turn, shared by every read of the league.

    The pair ESPN accepted last serves the next read too; a 401/403 moves on to
    the next member's (hydrated when first reached, undecryptable ones passed
    over) — for the status read and each day's read alike.
    """

    def __init__(self, ctx: PipelineContext, league: LeagueGroup):
        self._ctx = ctx
        self._untried = iter(league.teams)
        self.current: Optional[tuple[Team, dict]] = None

    def advance(self) -> Optional[tuple[Team, dict]]:
        """The next member's (team, credentials); None once every member has been tried."""
        self.current = None
        for team, league_info in self._untried:
            try:
                self.current = (team, credentials.hydrate(team, dict(league_info)))
                break
            except CredentialDecryptionError:
                self._ctx.log.warning("lineup_snapshots_credentials_unreadable", team_id=team.team_id)
        return self.current


class LineupSnapshotsPipeline(BasePipeline):
    """
    1. Group the saved ESPN teams by league (current season only)
    2. Per league, read ESPN's status with the first cookies that work
    3. Capture every finished day not yet stored (or exactly the ?date= day)
    4. Write each day's lineups for every team in the league in one transaction
    5. Bring the league's stored days in line with ESPN's schedule (points, scored days)
    """

    config = PipelineConfig(
        name="lineup_snapshots",
        display_name="Lineup Snapshots",
        description="Every ESPN team's lineup for each finished scoring period",
        target_table="league.lineup_snapshots",
        category=PipelineCategory.POST_GAME,
        trigger_slug="lineup-snapshots",
        # daily_matchup_scores' ESPN gate is what waits for ESPN's nightly flip;
        # an unmet dependency is a silent per-poll skip.
        depends_on=("daily_matchup_scores",),
        # ESPN rolls the day ~2 AM CT. Cheap insurance for a forced run.
        earliest_run_time_cst=time(2, 0),
    )

    def __init__(self):
        super().__init__()
        self.espn_extractor = ESPNExtractor()
        self.store = SnapshotStore()

    # ---- execute ----

    def execute(self, ctx: PipelineContext) -> None:
        leagues, skipped = self._leagues()
        for reason, count in skipped.items():
            ctx.increment_skipped(count, reason)
        ctx.log.info("lineup_snapshots_leagues", leagues=len(leagues), skipped=skipped)
        if not leagues:
            return

        backfill = ctx.date_override is not None
        target = schedule_service.season_day(ctx.game_date())
        if target is None:
            ctx.log.info("lineup_snapshots_outside_regular_season", game_date=str(ctx.game_date()))
            ctx.increment_skipped(len(leagues), "outside_regular_season")
            return

        # ESPN still on the target day means "not rolled yet" only once that
        # day's games have begun; before the first tip it is just today.
        wait_for_target = not backfill and self._tipped_off(ctx.game_date())

        waiting = 0
        processed_leagues = 0
        observed_totals = False
        for league in leagues:
            try:
                cookies = MemberCookies(ctx, league)
                discovery = self._discover(ctx, league, cookies)
                if discovery is None:
                    ctx.increment_skipped(1, "league_unreadable")
                    continue
                latest = discovery.latest_scoring_period
                if not latest:
                    ctx.log.info("lineup_snapshots_no_scoring_period", league_id=league.key.league_id)
                    ctx.increment_skipped(1, "no_scoring_period")
                    continue

                if backfill:
                    if target >= latest:
                        ctx.log.info("lineup_snapshots_day_not_finished", league_id=league.key.league_id,
                                     target=target, latest=latest)
                        ctx.increment_skipped(1, "day_not_finished")
                        continue
                    periods = [target]
                elif latest <= target and wait_for_target:
                    ctx.log.info("lineup_snapshots_waiting_for_espn", league_id=league.key.league_id,
                                 target=target, latest=latest)
                    waiting += 1
                    continue
                else:
                    periods = self._missing_periods(league.key, latest, discovery.final_scoring_period)

                before = ctx.records_processed
                for period in periods:
                    payload = self._read(ctx, league, cookies, ROSTER_VIEWS, scoring_period_id=period)
                    day = parse_league_day(payload)
                    stored = self._store_day(ctx, league.key, period, day, discovery, replace=backfill)
                    if stored and not observed_totals:
                        observed_totals = self._observe_applied_totals(ctx, league.key, period, day)
                self._refresh_days(ctx, league.key, discovery, latest)
                ctx.log.info(
                    "lineup_snapshots_league_done",
                    league_id=league.key.league_id,
                    periods=periods,
                    team_days=ctx.records_processed - before,
                )
                processed_leagues += 1
            except Exception as exc:
                ctx.log.warning(
                    "lineup_snapshots_league_error",
                    league_id=league.key.league_id,
                    error=str(exc),
                    error_type=type(exc).__name__,
                )
                ctx.increment_failed(1, type(exc).__name__)

        # A league ESPN has not rolled yet keeps the run waiting even when the
        # others were stored: a success is deduped for the rest of the night,
        # which would leave that league's day to the next game night's gap
        # fill. The stored leagues find nothing missing on the retry.
        if waiting:
            raise DataNotReady(
                f"ESPN has not advanced past day {target} for {waiting} of {len(leagues)} league(s); "
                f"the next poll retries ({ctx.records_processed} team-day(s) stored this run)"
            )
        if processed_leagues == 0 and ctx.records_failed > 0 and ctx.records_failed >= len(leagues):
            raise RuntimeError(f"0 of {len(leagues)} leagues processed — ESPN may be unavailable")

    # ---- leagues and credentials ----

    @staticmethod
    def _leagues() -> tuple[list[LeagueGroup], dict[str, int]]:
        """Saved ESPN teams grouped by league for the configured season; skip counts by reason."""
        groups: dict[LeagueKey, LeagueGroup] = {}
        skipped: dict[str, int] = {}
        for team in _load_teams():
            try:
                league_info = json.loads(team.league_info or "{}")
            except (TypeError, ValueError):
                skipped["league_info_unreadable"] = skipped.get("league_info_unreadable", 0) + 1
                continue
            provider = league_info.get("provider") or "espn"
            if provider != "espn":
                skipped["provider_unsupported"] = skipped.get("provider_unsupported", 0) + 1
                continue
            league_id = league_info.get("league_id")
            if not league_id:
                skipped["league_id_missing"] = skipped.get("league_id_missing", 0) + 1
                continue
            year = int(league_info.get("year") or settings.espn_year)
            if year != settings.espn_year:
                skipped["season_mismatch"] = skipped.get("season_mismatch", 0) + 1
                continue
            key = LeagueKey(provider_league_id=str(league_id), season=year)
            groups.setdefault(key, LeagueGroup(key=key, teams=[])).teams.append((team, league_info))
        return list(groups.values()), skipped

    def _read(
        self,
        ctx: PipelineContext,
        league: LeagueGroup,
        cookies: MemberCookies,
        views: tuple[str, ...],
        scoring_period_id: Optional[int] = None,
    ) -> dict:
        """One read of the league with the cookies ESPN accepted last, moving on
        to the next member's while it refuses them; `LeagueUnreadable` when none is left."""
        member = cookies.current or cookies.advance()
        while member is not None:
            team, credentials = member
            try:
                return self.espn_extractor.get_league(
                    league_id=league.key.league_id,
                    espn_s2=credentials.get("espn_s2", ""),
                    swid=credentials.get("swid", ""),
                    year=league.key.season,
                    views=views,
                    scoring_period_id=scoring_period_id,
                )
            except ProviderAuthError as exc:
                ctx.log.warning("lineup_snapshots_credentials_refused", team_id=team.team_id,
                                league_id=league.key.league_id, status_code=exc.status_code,
                                scoring_period_id=scoring_period_id)
                member = cookies.advance()
        raise LeagueUnreadable(f"no member team's cookies were accepted for league {league.key.league_id}")

    def _discover(self, ctx: PipelineContext, league: LeagueGroup, cookies: MemberCookies) -> Optional[LeagueDiscovery]:
        """The league's status, read with the first member team's cookies ESPN accepts."""
        try:
            payload = self._read(ctx, league, cookies, DISCOVERY_VIEWS)
        except LeagueUnreadable:
            ctx.log.warning("lineup_snapshots_league_unreadable", league_id=league.key.league_id,
                            teams=len(league.teams))
            return None
        return parse_league_discovery(payload)

    # ---- which days ----

    def _tipped_off(self, game_date: date) -> bool:
        """Whether the night's first game has started, by the schedule (nba.games, Eastern).

        Games with no tip-off time fall back on their status: one under way or
        over says the night began. A day with no games has no night to wait for.
        """
        first_tip = Game.get_earliest_game_time_on_date(game_date)
        if first_tip is not None:
            return datetime.now(EASTERN) >= EASTERN.localize(datetime.combine(game_date, first_tip))
        return any(game.status != "scheduled" for game in Game.get_games_on_date(game_date))

    def _missing_periods(self, key: LeagueKey, latest: int, final: Optional[int]) -> list[int]:
        """Finished days not yet stored, ascending: every day in
        [max(1, L-14) .. min(L-1, final)] with no rows.

        Every day of the window is checked, not just those after the newest
        stored one: the stored days need not be contiguous (a `?date=` capture
        can land past a gap), and a gap must still heal within the lookback.
        """
        high = latest - 1
        if final is None:
            try:
                final = schedule_service.season_day(schedule_service.get_season_bounds().regular_season_end)
            except Exception:
                final = None
        if final is not None:
            high = min(high, final)
        low = max(1, latest - GAP_FILL_PERIODS)
        if low > high:
            return []
        stored = self.store.stored_periods(key, low, high)
        return [period for period in range(low, high + 1) if period not in stored]

    # ---- write ----

    def _store_day(
        self,
        ctx: PipelineContext,
        key: LeagueKey,
        period: int,
        day: LeagueDay,
        discovery: LeagueDiscovery,
        *,
        replace: bool,
    ) -> int:
        nba_date = schedule_service.date_for_espn_scoring_period(period)
        week = schedule_service.get_current_matchup(nba_date)
        week_number = week["matchup_number"] if week else None
        records = []
        for lineup in day.teams:
            matchup_period, opponent = (
                discovery.matchup_for(week_number, lineup.provider_team_id) if discovery.scored(period) else (None, None)
            )
            records.append(TeamDayRecord(lineup=lineup, matchup_period_id=matchup_period,
                                         opponent_provider_team_id=opponent,
                                         day_points=discovery.day_points.get((lineup.provider_team_id, period))))
        result = self.store.write_day(
            key, period, nba_date, records,
            replace=replace, source="backfill" if replace else "pipeline", pipeline_run_id=ctx.run_id,
        )
        for drift in result.drift:
            if drift["changed"]:
                ctx.log.warning("lineup_snapshot_drift", league_id=key.league_id, **drift)
            else:
                ctx.log.info("lineup_snapshot_recaptured_identical", league_id=key.league_id, **drift)
        ctx.increment_records(result.stored)
        ctx.log.info("lineup_snapshots_day_stored", league_id=key.league_id, scoring_period_id=period,
                     nba_date=str(nba_date), teams=result.stored, replaced=replace)
        return result.stored

    def _refresh_days(self, ctx: PipelineContext, key: LeagueKey, discovery: LeagueDiscovery, latest: int) -> None:
        """Every stored finished day of the league in line with ESPN's schedule (see the module doc)."""
        result = self.store.refresh_days(key, discovery, below=latest)
        if result.points or result.untagged:
            ctx.log.info(
                "lineup_snapshots_days_refreshed",
                league_id=key.league_id,
                points_changed=result.points,
                untagged=result.untagged,
                changes=result.changes,
            )

    def _observe_applied_totals(self, ctx: PipelineContext, key: LeagueKey, period: int, day: LeagueDay) -> bool:
        """Log ESPN's team total for the day beside our game log's sum for the
        same active players — an observation, never a judgement (the league's
        scoring may not be the default formula)."""
        team = next((t for t in day.teams if t.applied_stat_total is not None), None)
        if team is None:
            return False
        try:
            nba_date = schedule_service.date_for_espn_scoring_period(period)
            active = [p.player_id for p in team.players if p.lineup_slot_id in ACTIVE_SLOT_IDS]
            logged = self.store.fantasy_points_logged(nba_date, active)
            ctx.log.info(
                "lineup_snapshot_applied_total_check",
                league_id=key.league_id, provider_team_id=team.provider_team_id, scoring_period_id=period,
                espn_applied_total=team.applied_stat_total, game_log_fpts=logged, active_players=len(active),
            )
        except Exception as exc:  # the observation must never fail the run
            ctx.log.debug("lineup_snapshot_applied_total_check_failed", error=str(exc))
        return True
