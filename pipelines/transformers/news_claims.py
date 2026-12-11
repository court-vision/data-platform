"""
What a stored news item says about a player's next game, as asked of a decision
model: the questions, the content they are asked about, and how the answers are
read. Pure: no I/O, no ORM, no clock (pipelines/news_claims.py does the rest).

The model is Jev, TypeSafe's "System One" decision model, reached through
OpenRouter's Decisions API (services/jev_client.py). It writes no text. A
request carries a `state` (the content) and named questions of a fixed type,
and each answer is a typed value with probabilities:

    states_status   a noul (yes or no): does the text say whether he plays his
                    team's next game? The answer is the probability of yes.
    status          a choice among the NBA report's five words for that game,
                    with a probability for each.

The two are asked together and cannot see each other, as TypeSafe's guidance
has it: a choice always picks one of its options, so "none of them" is a
question of its own rather than a sixth option.

Both answers are stored as given (nba.news_claims), and `claim_of` is the
reading a verdict takes: the status, when the model is sure enough the text
gives one and sure enough which. Its two thresholds were first guesses, kept
after the first graded days (2026-12-10: 157 of 158 graded claims right at
them, the first misread just under the first, and nothing gained above either);
the stored numbers let them be drawn again without asking again. A claim that
passes is written to the report log as a `news_claim` (pipelines/news_claims.py)
at `claim_confidence`. `grade` is how a status is judged once the game has been
played (services/news_claims_scorecard.py).

`resolver_reading` is the availability resolver's own reader (`blurb_status`,
regular expressions over Rotowire's wording) on the same text, kept beside the
model's answer so the two can be graded against who played.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Mapping, Optional, Sequence

from pipelines.transformers.availability import ET, TEAM_WORDS, GameContext, blurb_status, team_day_words

# The NBA report's five words: what a claim is written in.
STATUSES: tuple[str, ...] = ("out", "doubtful", "questionable", "probable", "available")

# The item kinds that can say whether a player plays (transformers/news.py `classify`).
CLAIM_KINDS: frozenset[str] = frozenset({"injury", "availability", "lineup"})

# A reading is a claim from these up: see the module's note.
STATES_MIN = 0.7
STATUS_MIN = 0.5

HEADLINE_CHARS = 400
BODY_CHARS = 2000

QUESTIONS: Mapping[str, Mapping[str, Any]] = {
    "states_status": {
        "type": "noul",
        "instructions": "Does `text` say whether `player` will play in `next_game`?",
        "criteria": {
            "true": (
                "It gives his status for that game, or for a stretch of time that covers it: ruled out, out, "
                "will miss it, out indefinitely or for a number of games or weeks that reaches it, doubtful, "
                "questionable, a game-time decision, probable, available, cleared, will play, will start or "
                "will return in it."
            ),
            "false": (
                "It only recaps a game already played, reports a stat line, a trade, a signing or a contract, "
                "describes an injury or a recovery without saying whether he plays that game, or speaks only "
                "about a different game."
            ),
        },
    },
    "status": {
        "type": "choice",
        "instructions": "What is `player`'s status for `next_game`, according to `text`?",
        "criteria": {
            "out": (
                "He will not play it: ruled out, out, won't play, will miss it, sidelined or suspended for a "
                "stretch that covers it, not with the team."
            ),
            "doubtful": "Listed as doubtful, or said to be unlikely to play.",
            "questionable": "Listed as questionable, a game-time decision, or it is uncertain whether he plays.",
            "probable": "Listed as probable, or said to be likely or expected to play.",
            "available": (
                "He will play: available, cleared, active, off the injury report, will start, will return, "
                "will make his debut."
            ),
        },
    },
}


@dataclass(frozen=True)
class TeamGame:
    """One game of a team's schedule, as the reader needs it."""

    game_id: str
    game_date: date
    opponent: str                       # NBA tricode
    home: bool
    tip: Optional[datetime] = None      # aware; None while nba.games has no start time


def next_game(games: Sequence[TeamGame], at: datetime) -> Optional[TeamGame]:
    """The team's first game still ahead at `at`: the one a note written then is about.

    A game is ahead until its tip. One with no start time yet is ahead through its
    whole Eastern date, so a note written that night is read against it; the model
    is asked whether the text speaks for the game, and a recap does not.
    """
    ahead = [g for g in games if still_ahead(g, at)]
    return min(ahead, key=lambda g: (g.game_date, g.game_id)) if ahead else None


def still_ahead(game: TeamGame, at: datetime) -> bool:
    """Whether `game` is still to be played at `at`: until its tip, or, with no start
    time yet, through its whole Eastern date."""
    return game.tip > at if game.tip is not None else game.game_date >= at.astimezone(ET).date()


def team_name(tricode: Optional[str]) -> str:
    """"Dallas Mavericks" for DAL; the tricode itself for one we have no words for."""
    words = TEAM_WORDS.get(tricode or "")
    return f"{words[0]} {words[1]}" if words else (tricode or "")


def _clock(at: datetime) -> str:
    local = at.astimezone(ET)
    return f"{local.strftime('%A, %B')} {local.day}, {local.year} at {local.strftime('%I:%M %p').lstrip('0')} ET"


def _day(day: date) -> str:
    return f"{day.strftime('%A, %B')} {day.day}, {day.year}"


def _clip(text: Optional[str], limit: int) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def item_text(headline: Optional[str], body: Optional[str]) -> str:
    """The item's words as the model is shown them: the headline, then the blurb under it."""
    headline, body = _clip(headline, HEADLINE_CHARS), _clip(body, BODY_CHARS)
    if not body or body == headline:
        return headline
    return f"{headline}\n{body}" if headline else body


def state_for(*, player: str, team: Optional[str], game: TeamGame, written_at: datetime,
              headline: Optional[str], body: Optional[str]) -> dict[str, str]:
    """The content one request is about: who, his team's next game, when the item
    was written and what it says. Dates carry their weekday, since a blurb names a
    game by it ("questionable for Friday's game")."""
    when = _clock(game.tip) if game.tip is not None else _day(game.game_date)
    where = "at home against" if game.home else "away at"
    return {
        "player": player,
        "team": team_name(team),
        "next_game": f"{when}, {where} the {team_name(game.opponent)}",
        "written": _clock(written_at),
        "text": item_text(headline, body),
    }


@dataclass(frozen=True)
class Reading:
    """The model's two answers about one item and player, as given. A question it
    refused, or answered in a shape this does not know, leaves its fields None."""

    states_status: Optional[float] = None
    status: Optional[str] = None
    confidence: Optional[float] = None
    probabilities: Optional[dict[str, float]] = None

    @property
    def answered(self) -> bool:
        return self.states_status is not None and self.status is not None


def _probability(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if 0.0 <= value <= 1.0 else None


def read_answers(answers: Optional[Mapping[str, Any]]) -> Reading:
    """The response's `answers` as a Reading. Never raises: the API is in alpha,
    and an answer in a shape it did not have when this was written reads as none."""
    answers = answers if isinstance(answers, Mapping) else {}
    noul = answers.get("states_status")
    states = _probability(noul.get("noul")) if isinstance(noul, Mapping) and noul.get("type") == "noul" else None

    choice = answers.get("status")
    if not (isinstance(choice, Mapping) and choice.get("type") == "choice" and choice.get("choice") in STATUSES):
        return Reading(states_status=states)
    given = choice.get("probabilities")
    probabilities = {
        status: p for status in STATUSES
        if isinstance(given, Mapping) and (p := _probability(given.get(status))) is not None
    }
    return Reading(
        states_status=states,
        status=choice["choice"],
        confidence=_probability(choice.get("confidence")),
        probabilities=probabilities or None,
    )


def claim_of(reading: Reading, *, states_min: float = STATES_MIN, status_min: float = STATUS_MIN) -> Optional[str]:
    """The status a verdict would take from this reading, or None: the model must
    be sure enough the text gives the game a status, and sure enough which. The
    two floors can be passed, to see what another pair would have claimed."""
    if not reading.answered or reading.states_status < states_min:
        return None
    chance = (reading.probabilities or {}).get(reading.status)
    if chance is None or chance < status_min:
        return None
    return reading.status


# What a claim counts for in the report log (nba.availability_reports.confidence): under
# every feed that states a status outright (the box score 100, the report 90, ESPN 80
# and 70), since a claim is one reader's reading of somebody's sentence.
CLAIM_CONFIDENCE_MIN = 40
CLAIM_CONFIDENCE_MAX = 60


def claim_confidence(reading: Reading) -> int:
    """A claim's confidence in the report log, from the less sure of the model's two
    answers: 40 for one it could not be less sure of, 60 for one it is certain of. The
    resolver weighs sources by when they spoke, not by this; it is kept for the reader
    of a verdict."""
    chance = (reading.probabilities or {}).get(reading.status or "")
    sure = min(reading.states_status or 0.0, chance or 0.0)
    return round(CLAIM_CONFIDENCE_MIN + (CLAIM_CONFIDENCE_MAX - CLAIM_CONFIDENCE_MIN) * max(0.0, min(1.0, sure)))


# Which way each word leans: True, he plays; False, he sits. Questionable leans
# neither way, so a questionable claim is never right or wrong by itself: what it
# is worth shows in how often such players played.
LEANS: Mapping[str, bool] = {"out": False, "doubtful": False, "probable": True, "available": True}


def grade(status: Optional[str], played: Optional[bool]) -> Optional[str]:
    """A status against the result: "right" or "wrong" when the word leans one way
    and he did or did not play, "open" for a word that leans neither way,
    "pending" until the game's stats say who played. None for no status."""
    if status is None:
        return None
    if played is None:
        return "pending"
    lean = LEANS.get(status)
    if lean is None:
        return "open"
    return "right" if lean == played else "wrong"


def resolver_reading(source: str, headline: Optional[str], body: Optional[str],
                     written_at: datetime, game: TeamGame) -> Optional[str]:
    """What the resolver's own reader makes of the item for this game.

    Of a note on ESPN's injury list it reads what the resolver reads there: the
    short note alone (the item's headline; the long comment under it is analysis).
    Of any other item, the headline and the blurb.
    """
    text = headline if source == "espn_injuries" else ". ".join(part for part in (headline, body) if part)
    context = GameContext(game.game_date, has_game=True, game_id=game.game_id,
                          day_words=team_day_words(game.opponent))
    return blurb_status(text, written_at, context)
