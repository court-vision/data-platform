"""
Games Table

NBA game schedule and results.
"""

from datetime import datetime, date, UTC

from peewee import (
    CharField,
    DateField,
    DateTimeField,
    IntegerField,
    ForeignKeyField,
    TimeField,
)

from db.base import BaseModel
from cv_core.db.models.nba.teams import NBATeam


# A game id opens with its season type and season: 0022500123 is game 123 of
# the 2025-26 regular season. Every writer gets both from the id alone, so a
# row can never disagree with the game it stores.
SEASON_TYPES = {
    "001": "preseason",
    "002": "regular",
    "003": "all_star",
    "004": "playoffs",
    "005": "play_in",
    "006": "cup_final",
}

# What fantasy readers count: the regular season and the NBA Cup final, which is
# exactly what the box-score table held before history and the playoffs joined
# it (migration 0031). Not the play-in, playoffs, preseason or All-Star game.
FANTASY_SEASON_TYPES = ("regular", "cup_final")

# A game only moves forward through these. The schedule feed can be older than
# what the game log already recorded (a stale static copy reset 411 finished
# 2025-26 games to "scheduled" on 2026-09-28), so a write never moves it back.
STATUS_ORDER = {"scheduled": 0, "in_progress": 1, "final": 2}


def season_type_for(game_id: str | None) -> str | None:
    """The season type a game id belongs to, or None for an id outside the NBA's scheme."""
    if not game_id:
        return None
    return SEASON_TYPES.get(str(game_id)[:3])


def season_for(game_id: str | None) -> str | None:
    """The season a game id belongs to ("0022500123" -> "2025-26"), or None if unreadable."""
    yy = str(game_id or "")[3:5]
    if len(yy) != 2 or not yy.isdigit() or season_type_for(game_id) is None:
        return None
    start = (1900 if int(yy) >= 46 else 2000) + int(yy)
    return f"{start}-{(start + 1) % 100:02d}"


class Game(BaseModel):
    """
    NBA game schedule and results.

    Stores both upcoming scheduled games and completed game results.
    Used for schedule analysis, back-to-back detection, and matchup context.

    Attributes:
        game_id: NBA game ID (primary key)
        game_date: Date of the game
        season: Season identifier (e.g., '2024-25')
        home_team: Home team
        away_team: Away team
        home_score: Home team final score (null if not yet played)
        away_score: Away team final score (null if not yet played)
        status: Game status (scheduled, in_progress, final)
        season_type: From the game id: regular, playoffs, play_in, cup_final, preseason, all_star
        arena: Arena name
        attendance: Attendance count
        updated_at: When this record was last modified
    """

    game_id = CharField(max_length=20, primary_key=True)
    game_date = DateField(index=True)
    season = CharField(max_length=7, index=True)
    home_team = ForeignKeyField(
        NBATeam,
        backref="home_games",
        on_delete="CASCADE",
        column_name="home_team_id",
    )
    away_team = ForeignKeyField(
        NBATeam,
        backref="away_games",
        on_delete="CASCADE",
        column_name="away_team_id",
    )
    home_score = IntegerField(null=True)
    away_score = IntegerField(null=True)
    status = CharField(max_length=20, default="scheduled")  # scheduled, in_progress, final
    start_time_et = TimeField(null=True)  # e.g., 19:30 for 7:30 PM ET
    arena = CharField(max_length=100, null=True)
    attendance = IntegerField(null=True)
    # Derived from game_id on every save; see SEASON_TYPES.
    season_type = CharField(max_length=12, null=True)
    updated_at = DateTimeField(default=lambda: datetime.now(UTC).replace(tzinfo=None))

    class Meta:
        table_name = "games"
        schema = "nba"
        indexes = (
            (("game_date", "home_team"), False),
            (("game_date", "away_team"), False),
            (("season", "game_date"), False),
        )

    def __repr__(self) -> str:
        return (
            f"<Game("
            f"id={self.game_id}, "
            f"date={self.game_date}, "
            f"{self.away_team_id}@{self.home_team_id})>"
        )

    def save(self, *args, **kwargs):
        """Override save to auto-update updated_at and derive season_type from the id."""
        self.season_type = season_type_for(self.game_id)
        self.updated_at = datetime.now(UTC).replace(tzinfo=None)
        return super().save(*args, **kwargs)

    @classmethod
    def upsert_game(cls, game_id: str, game_data: dict) -> "Game":
        """
        Insert or update a game record.

        A status never moves backwards (see STATUS_ORDER): a finished game stays
        final whatever an older schedule copy says.

        Args:
            game_id: NBA game ID
            game_data: Dict with game fields

        Returns:
            The created or updated Game instance
        """
        game, created = cls.get_or_create(
            game_id=game_id,
            defaults=game_data,
        )

        if not created:
            for key, value in game_data.items():
                if value is None:
                    continue
                if key == "status" and STATUS_ORDER.get(value, 0) < STATUS_ORDER.get(game.status, 0):
                    continue
                setattr(game, key, value)
            game.save()

        return game

    @classmethod
    def get_games_on_date(cls, game_date: date) -> list["Game"]:
        """Get all games on a specific date."""
        return list(
            cls.select()
            .where(cls.game_date == game_date)
            .order_by(cls.game_id)
        )

    @classmethod
    def get_earliest_game_time_on_date(cls, game_date: date):
        """
        Get the earliest game start time (ET) on a given date.

        Args:
            game_date: Date to check

        Returns:
            datetime.time or None if no games with start times
        """
        from peewee import fn

        result = (
            cls.select(fn.MIN(cls.start_time_et))
            .where(
                (cls.game_date == game_date)
                & (cls.start_time_et.is_null(False))
            )
            .scalar()
        )
        return result

    @classmethod
    def get_latest_game_time_on_date(cls, game_date: date):
        """
        Get the latest game start time (ET) on a given date.

        Args:
            game_date: Date to check

        Returns:
            datetime.time or None if no games with start times
        """
        from peewee import fn

        result = (
            cls.select(fn.MAX(cls.start_time_et))
            .where(
                (cls.game_date == game_date)
                & (cls.start_time_et.is_null(False))
            )
            .scalar()
        )
        return result

    @classmethod
    def next_game_date_after(cls, game_date: date) -> date | None:
        """The first date after `game_date` with a game that has a start time, or None."""
        from peewee import fn

        return (
            cls.select(fn.MIN(cls.game_date))
            .where((cls.game_date > game_date) & (cls.start_time_et.is_null(False)))
            .scalar()
        )

    @classmethod
    def get_teams_playing_on_date(cls, game_date: date) -> set[str]:
        """
        Get set of team abbreviations with games on a given date.

        Args:
            game_date: Date to check

        Returns:
            Set of team abbreviation strings (both home and away)
        """
        games = cls.select(cls.home_team_id, cls.away_team_id).where(
            cls.game_date == game_date
        )
        teams = set()
        for game in games:
            teams.add(game.home_team_id)
            teams.add(game.away_team_id)
        return teams
