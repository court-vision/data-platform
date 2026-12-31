"""
The pure parts of what a read is shown (services.facts.analyst_inputs): the bounds a
note is held to, when the analyst's own note comes due, the fingerprint that
decides whether a player is read again, and what the screen and a read's
packet take from the pricing engine's reading of the season. No database: a
note is an unsaved row and the reading is written out by hand. The loaders,
and the screen's subjects and the packet on stored rows, are exercised against
Postgres in tests/integration/test_analyst_pipeline.py.
"""

from datetime import date, datetime, timedelta, timezone
from typing import Optional

import pytest
from typestry import features

from cv_core.db.models.nba import ProjectionAdjustment
from services.facts import analyst_inputs as inputs
from services.clients import engine_client
from services.facts.analyst_inputs import IN_FORCE, REVIEW_DUE, Item, bounds, fingerprint, note_due, note_packet, own_state
from services.facts.analyst_screen import Candidate, Reason, TeammateChange
from services.clients.engine_client import Reading

pytestmark = pytest.mark.unit

TODAY = date(2026, 11, 16)
STAR, BACKUP = 201, 202


def read(player_id, team, games_played, usual_minutes, last_minutes, missed_in_a_row, not_yet_played):
    """A player as the engine's reading of the season has him."""
    return features.PlayerRead(player_id=player_id, team=team, games_played=games_played, usual_minutes=usual_minutes,
                               last_minutes=last_minutes, missed_in_a_row=missed_in_a_row,
                               not_yet_played=not_yet_played)


def regular(player_id, usual_minutes, missed_in_a_row, not_yet_played):
    return features.TeamRegular(player_id=player_id, usual_minutes=usual_minutes, missed_in_a_row=missed_in_a_row,
                                not_yet_played=not_yet_played)


def note(**over) -> ProjectionAdjustment:
    fields = {
        "id": 5, "player": BACKUP, "season": "2026-27", "scope": "analyst", "kind": "injury_current",
        "return_date": date(2026, 12, 8), "review_date": date(2026, 11, 30), "confidence": "likely",
        "note": "Re-evaluated in two weeks.", "author": "analyst", "created_at": datetime(2026, 11, 15, 15, 0),
        "evidence": [{"type": "news", "id": 80, "headline": "Calf strain"}, {"type": "report", "id": 7}],
    }
    return ProjectionAdjustment(**{**fields, **over})


def stands(state: str = IN_FORCE, games: bool = True, role: bool = False, *reasons: str) -> features.NoteStanding:
    """How the engine says a note stands."""
    return {"state": state, "games": games, "role": role, "reasons": list(reasons)}


def told(out_next: bool = False, return_date: Optional[str] = None, out_for_season: bool = False,
         note: Optional[int] = None) -> features.KnownPart:
    """What a row says its projection was told of an absence."""
    known: features.KnownPart = {"out_next": out_next, "return_date": return_date, "out_for_season": out_for_season}
    return known if note is None else {**known, "note": note}


def projected(known: Optional[features.KnownPart] = None) -> inputs.Projected:
    return inputs.Projected(minutes=30.0, games=60.0, runs=(), known=known)


def body(**over) -> dict:
    base = {
        "player_id": BACKUP,
        "projection": {"out_now": False, "return_date": None, "out_for_season": False, "minutes": 24.0},
        "availability": {"verdict": "questionable", "expected_return": None},
        "teammates": [{"player_id": STAR, "out": True}, {"player_id": 203, "out": False}],
        "items": [{"ref": "report:7"}, {"ref": "news:91"}, {"ref": "news:80"}],
        "recent_games": [{"date": "2026-11-15", "min": 22.0}],
        "bounds": {"minutes_max": 38.0},
    }
    return {**base, **over}


class TestWhatAReadIsShown:
    @pytest.mark.parametrize("verdict, expected", [
        ("out", "out"), ("doubtful", "out"), ("questionable", "questionable"),
        ("day_to_day", "questionable"), ("probable", "in"), ("available", "in"), (None, "in"),
    ])
    def test_a_verdict_is_out_a_question_or_in(self, verdict, expected):
        assert inputs.status_class(verdict) == expected

    def test_the_projection_has_him_out_on_any_of_the_three_things_it_can_be_told(self):
        assert not inputs.model_out(None) and not inputs.model_out(projected()) and not inputs.model_out(projected(told()))
        assert inputs.model_out(projected(told(out_next=True)))
        assert inputs.model_out(projected(told(return_date="2026-11-24", note=5)))
        assert inputs.model_out(projected(told(out_for_season=True)))
        # a day he is expected back, from a preseason adjustment, rules him out of nothing
        assert not inputs.model_out(projected(told(return_date="2026-11-24")))

    def test_a_teammate_is_out_on_a_missed_game_or_on_what_the_projection_was_told(self):
        healthy, missing = regular(STAR, 34.0, 0, False), regular(STAR, 34.0, 2, False)
        assert inputs.member_out(healthy, {}) is False and inputs.member_out(missing, {}) is True
        assert inputs.member_out(healthy, {STAR: projected(told(out_next=True))}) is True

    def test_recent_minutes_are_his_last_five_played(self):
        assert inputs.recent_minutes([10, 20, 30, 30, 30, 30, 30]) == (30.0, 5)
        assert inputs.recent_minutes([12.0, 25.5]) == (18.8, 2)
        assert inputs.recent_minutes([]) == (None, 0)

    def test_an_item_reads_in_eastern_time_and_long_text_is_cut(self):
        seen = datetime(2026, 11, 16, 3, 30)                # stored without a zone: UTC
        item = Item(ref="news:9", kind="injury", citable=True, source="espn_player_news", at=None, seen=seen,
                    text=inputs._clip("word " * 400))
        shown = item.as_packet()
        assert shown["at"] == "2026-11-15 22:30" and set(shown) == {"ref", "kind", "citable", "source", "at", "text"}
        assert len(shown["text"]) == inputs.TEXT_CHARS and shown["text"].endswith("…")
        assert inputs._clip("  two   spaces\nand a line ") == "two spaces and a line"
        assert inputs.aware(seen).tzinfo is timezone.utc and inputs.eastern_label(None) is None

    def test_a_note_as_a_read_sees_it(self):
        record = note(minutes=30, usage=1.1, depends_on_player=STAR, until_date=date(2026, 11, 28))
        shown = note_packet(record, stands(role=True), {STAR: "Star"})

        assert shown == {
            "written": "2026-11-15", "kind": "injury_current", "return_date": "2026-12-08",
            "out_for_season": False, "minutes": 30.0, "usage": 1.1, "until_date": "2026-11-28",
            "until_player_id": STAR, "until_player": "Star", "confidence": "likely", "review_date": "2026-11-30",
            "reason": "Re-evaluated in two weeks.", "cites": ["news:80", "report:7"],
            "standing": {"state": "in_force", "games_part_applies": True, "role_part_applies": True, "why": []},
        }
        off = note_packet(note(games=0, return_date=None), stands(), {})
        assert off["out_for_season"] is True and "return_date" not in off and "minutes" not in off


class TestBounds:
    def test_a_backup_gets_what_he_plays_plus_what_the_absent_left_behind(self):
        found = bounds(TODAY, usual=14.0, recent=18.0, vacated=10.0, season_end=date(2027, 4, 11))
        assert found == {"minutes_max": 32.0, "usage_min": 0.6, "usage_max": 1.4, "review_by": "2026-12-07",
                         "season_end": "2027-04-11"}

    def test_nobody_is_given_more_than_a_starters_night(self):
        assert bounds(TODAY, 30.0, 33.0, 34.0, None)["minutes_max"] == 38.0

    def test_with_nobody_out_there_is_only_a_little_room(self):
        found = bounds(TODAY, usual=20.0, recent=None, vacated=0.0, season_end=None)
        assert found["minutes_max"] == 24.0 and "season_end" not in found


class TestWhenItsOwnNoteComesDue:
    @staticmethod
    def of(record: ProjectionAdjustment, found: features.NoteStanding):
        gathered = inputs.Gathered(season="2026-27", as_of=TODAY, now=datetime(2026, 11, 16, 14, 0, tzinfo=timezone.utc),
                                   analyst_notes={BACKUP: record}, standings={record.id: found})
        return note_due(record, found, TODAY), own_state(gathered, BACKUP)

    def test_a_note_in_force_and_not_yet_due_is_left_alone(self):
        assert self.of(note(), stands()) == (None, ["in_force", True, False, False])

    def test_on_its_review_date_it_is_read_again_while_it_still_applies(self):
        assert self.of(note(review_date=TODAY), stands()) == (
            "His note is due to be read again today", ["in_force", True, False, True])

    def test_past_its_review_date_it_is_no_longer_applied(self):
        assert self.of(note(review_date=TODAY - timedelta(days=1)), stands(REVIEW_DUE, False, False, "due")) == (
            "His note passed its review date, 2026-11-15, and is no longer applied", ["review_due", False, False, True])

    def test_a_note_he_played_through_has_ended(self):
        assert self.of(note(), stands("ended", False, False, "he played on 2026-11-15")) == (
            "His note has ended: he played on 2026-11-15", ["ended", False, False, True])

    def test_a_note_ended_in_part_says_so(self):
        record = note(minutes=30, depends_on_player=STAR)
        assert self.of(record, stands(IN_FORCE, True, False, "the teammate it depended on played on 2026-11-15")) == (
            "His note has ended in part: the teammate it depended on played on 2026-11-15",
            ["in_force", True, False, True])

    def test_no_note_is_no_state(self):
        assert own_state(inputs.Gathered(season="2026-27", as_of=TODAY, now=datetime.now(timezone.utc)), BACKUP) is None

    def test_one_just_written_stands_as_the_engine_would_say(self):
        # so a player is not read again tomorrow for the note today's read left him
        assert inputs.just_written(note()) == own_state_of(note(), stands())
        role = note(return_date=None, minutes=30, depends_on_player=STAR)
        assert inputs.just_written(role) == own_state_of(role, stands(IN_FORCE, False, True))
        assert inputs.just_written(note(return_date=None, games=0, usage=1.1)) == ["in_force", True, True, False]


def own_state_of(record: ProjectionAdjustment, found: features.NoteStanding):
    return TestWhenItsOwnNoteComesDue.of(record, found)[1]


class TestHowTheNotesAreAsked:
    def test_every_live_note_and_the_analysts_again_as_if_due_no_sooner_than_today(self):
        late = note(id=6, player=STAR, review_date=date(2026, 11, 10))
        gathered = inputs.Gathered(
            season="2026-27", as_of=TODAY, now=datetime.now(timezone.utc),
            owner_notes={STAR: note(id=4, player=STAR, scope="season")}, analyst_notes={BACKUP: note(), STAR: late},
        )
        asked = inputs.to_stand(gathered)
        assert [(a["player_id"], a["note"]["review_date"]) for a in asked] == [
            (STAR, "2026-11-30"), (BACKUP, "2026-11-30"), (STAR, "2026-11-10"), (BACKUP, "2026-11-30"),
            (STAR, "2026-11-16")]

        inputs.stand(gathered, [stands(state=str(i)) for i in range(5)])
        assert {k: v["state"] for k, v in gathered.standings.items()} == {4: "0", 5: "1", 6: "2"}
        assert {k: v["state"] for k, v in gathered.kept.items()} == {5: "3", 6: "4"}


class TestTheFingerprint:
    def test_it_is_the_same_for_the_same_facts(self):
        first = fingerprint(body(), ["in_force", True, False, False], None)
        assert first == fingerprint(body(), ["in_force", True, False, False], None) and len(first) == 64

    @pytest.mark.parametrize("moved", [
        {"recent_games": [{"date": "2026-11-16", "min": 31.0}]},              # a new box score
        {"bounds": {"minutes_max": 30.0}},
        {"projection": {"out_now": False, "return_date": None, "out_for_season": False, "minutes": 27.5}},
        {"items": [{"ref": "report:7"}, {"ref": "news:91"}]},                # an old item aged out of the window
        {"reasons": ["Ranked 12 here and 60 by ESPN"]},
        {"as_of": "2026-11-17"},
    ])
    def test_what_moves_every_day_does_not_move_it(self, moved):
        assert fingerprint(body(**moved), None, None) == fingerprint(body(), None, None)

    @pytest.mark.parametrize("moved", [
        {"items": [{"ref": "report:7"}, {"ref": "news:95"}, {"ref": "news:91"}]},        # a newer news item
        {"items": [{"ref": "report:8"}, {"ref": "report:7"}, {"ref": "news:91"}]},       # a newer report
        # Stored since his last read with an older date on it, so it sorts below what he has seen
        {"items": [{"ref": "report:7"}, {"ref": "news:91"}, {"ref": "news:95"}, {"ref": "news:80"}]},
        {"items": [{"ref": "report:7"}, {"ref": "report:9"}, {"ref": "news:91"}, {"ref": "news:80"}]},
        {"availability": {"verdict": "out", "expected_return": None}},
        {"availability": {"verdict": "questionable", "expected_return": "2026-11-20"}},
        {"projection": {"out_now": True, "return_date": None, "out_for_season": False}},
        {"projection": {"out_now": False, "return_date": "2026-11-20", "out_for_season": False}},
        {"teammates": [{"player_id": STAR, "out": False}, {"player_id": 203, "out": False}]},
        {"teammates": [{"player_id": STAR, "out": True}, {"player_id": 203, "out": True}]},
    ])
    def test_a_fact_a_read_turns_on_does(self, moved):
        assert fingerprint(body(**moved), None, None) != fingerprint(body(), None, None)

    def test_the_order_the_items_are_shown_in_does_not_move_it(self):
        shuffled = {"items": [{"ref": "news:80"}, {"ref": "news:91"}, {"ref": "report:7"}]}
        assert fingerprint(body(**shuffled), None, None) == fingerprint(body(), None, None)

    def test_its_own_note_and_the_owners_are_facts_too(self):
        plain = fingerprint(body(), None, None)
        noted = fingerprint(body(), ["in_force", True, False, False], None)
        assert len({plain, noted, fingerprint(body(), ["in_force", True, False, True], None),
                    fingerprint(body(), ["ended", False, False, True], None),
                    fingerprint(body(), None, 12), fingerprint(body(), None, 13)}) == 6

    def test_a_player_with_no_report_and_no_items_still_has_one(self):
        bare = {"player_id": BACKUP, "projection": {"out_now": False}, "teammates": [], "items": []}
        assert len(fingerprint(bare, None, None)) == 64


class TestTheMorningTheEngineBuilt:
    """The screen and a read's packet read each player's row of the morning the pricing engine
    built on the notes written by hand (step 6a of "Facts in Python, processing in Rust"): to
    the rounding it is stored at, as they would read it back off the table."""

    def test_a_built_morning_is_read_by_player_as_his_minutes_games_and_runs(self):
        runs = [["2026-11-16", "2026-11-20", 3, 0.0, 31.52, 1.0], ["2026-11-22", "2027-04-11", 68, 0.94, 31.52, 1.0]]
        rows = (
            {"player": STAR, "min": 31.52, "pts": 24.1, "projected_gp": 64, "raw": {"games": 63.92, "timeline": runs, "parts": {}}},
            {"player": BACKUP, "min": 18.0, "pts": 7.0, "projected_gp": 0,
             "raw": {"games": 0.0, "timeline": [], "parts": {"known": told(out_for_season=True)}}},
        )

        live = inputs.projected(rows)

        assert set(live) == {STAR, BACKUP}
        assert (live[STAR].minutes, live[STAR].games, live[STAR].timeline()) == (31.52, 63.92, runs)
        # Someone written off for the season is still a row: no games, no runs
        assert (live[BACKUP].minutes, live[BACKUP].games, live[BACKUP].timeline()) == (18.0, 0.0, [])
        assert inputs.model_out(live[BACKUP]) and live[STAR].known is None
        # The list handed out is the caller's own: changing it leaves the morning as it was read
        live[STAR].timeline().append("x")
        assert live[STAR].timeline() == runs

    def test_a_morning_that_projects_nobody_reads_as_nobody(self):
        assert inputs.projected(()) == {}


class TestTheSeasonAsTheEngineReadsIt:
    """Since step 6c of "Facts in Python, processing in Rust" no model runs in this service:
    what each player usually plays, how long he has been missing and who his team's regulars
    are come with the morning the engine built (`services.clients.engine_client.Reading`). The screen's
    subjects and a read's packet are that reading beside the stored facts, nothing worked out
    here but the rounding."""

    WEMBY, FOX, CASTLE, ROOKIE, AWAY = 1641705, 1628368, 1642264, 1650001, 1630170
    NOW = datetime(2026, 11, 16, 14, 0, tzinfo=timezone.utc)

    def reading(self) -> Reading:
        return Reading(
            players={
                # six games on a 32-minute projection: (193 + 5 x 32) / 11
                self.WEMBY: read(self.WEMBY, "SAS", 6, 353 / 11, [34.0, 32.0, 36.0, 28.0, 33.0], 0, False),
                # a starter who has missed his team's last two games
                self.FOX: read(self.FOX, "SAS", 4, 31.04, [33.0, 30.0, 35.0, 31.0], 2, False),
                self.CASTLE: read(self.CASTLE, "SAS", 6, 21.46, [18.0, 19.0, 20.0, 27.0, 29.0], 0, False),
                # projected and yet to play: the engine holds him, with no games to read
                self.ROOKIE: read(self.ROOKIE, "SAS", 0, 22.0, [], 6, True),
                # a player the engine holds and the morning does not project
                self.AWAY: read(self.AWAY, None, 3, 9.0, [8.0, 9.0, 10.0], 0, False),
            },
            regulars={
                "SAS": [regular(self.WEMBY, 353 / 11, 0, False), regular(self.CASTLE, 21.46, 0, False),
                        regular(self.FOX, 31.04, 2, False), regular(self.ROOKIE, 22.0, 6, True)],
                "DAL": [],
            },
            games_left={"SAS": 71, "DAL": 70},
        )

    def live(self, known: Optional[dict] = None) -> dict:
        runs = [["2026-11-16", "2027-04-11", 71, 0.93, 32.4, 1.0]]
        return inputs.projected(
            {"player": pid, "min": minutes, "raw": {"games": games, "timeline": runs, "parts": (
                {"known": known[pid]} if known and pid in known else {})}}
            for pid, minutes, games in ((self.WEMBY, 32.44, 66.03), (self.FOX, 31.0, 58.2),
                                        (self.CASTLE, 27.96, 64.0), (self.ROOKIE, 21.0, 40.0))
        )

    def gathered(self, **over) -> inputs.Gathered:
        names = {self.WEMBY: "Victor Wembanyama", self.FOX: "De'Aaron Fox", self.CASTLE: "Stephon Castle"}
        return inputs.Gathered(season="2026-27", as_of=TODAY, now=self.NOW, names=names, **over)

    def test_every_projected_player_is_a_subject_in_the_readings_order_with_its_figures(self):
        found = inputs.subjects(self.gathered(), self.reading(), self.live())

        # the engine's order; the one it holds and the morning does not project is passed over
        assert [s.player_id for s in found] == [self.WEMBY, self.FOX, self.CASTLE, self.ROOKIE]
        wemby, fox, castle, rookie = found
        assert (wemby.name, wemby.minutes_usual, wemby.recent_minutes, wemby.recent_games) == (
            "Victor Wembanyama", 32.1, 32.6, 5)
        assert (wemby.projected_minutes, wemby.out_now) == (32.4, False)
        # missing games in a row is out, whatever the feed says
        assert (fox.minutes_usual, fox.recent_minutes, fox.recent_games, fox.out_now) == (31.0, 32.2, 4, True)
        assert (castle.minutes_usual, castle.recent_minutes, castle.projected_minutes) == (21.5, 22.6, 28.0)
        # yet to play: nothing recent, and every game of his team's so far counts as missed
        assert (rookie.name, rookie.recent_minutes, rookie.recent_games, rookie.out_now) == (
            f"player {self.ROOKIE}", None, 0, True)

    def test_a_player_is_out_on_what_the_projection_was_told_as_well(self):
        ruled_out = self.live(known={self.WEMBY: told(out_next=True)})
        wemby = inputs.subjects(self.gathered(), self.reading(), ruled_out)[0]
        assert wemby.player_id == self.WEMBY and wemby.out_now is True

    def test_a_prominent_regular_whose_status_moved_is_news_for_his_teammates_alone(self):
        moved = inputs.Feed(verdict="out", before="available", changed_at=self.NOW - timedelta(hours=3))
        feed = {
            self.FOX: moved,
            # established under 24 minutes a game: his teammates' screens do not hear of it
            self.ROOKIE: moved,
        }
        found = inputs.subjects(self.gathered(feed=feed), self.reading(), self.live())
        by_id = {s.player_id: s for s in found}

        change = TeammateChange(name="De'Aaron Fox", minutes=31.0, out=True)
        assert by_id[self.WEMBY].teammate_changes == (change,)
        assert by_id[self.CASTLE].teammate_changes == (change,)
        assert by_id[self.FOX].teammate_changes == ()                  # not his own teammate
        assert by_id[self.FOX].status_change == inputs.StatusChange(was="available", now="out")

    def test_a_packet_quotes_the_reading_and_bounds_a_note_by_who_is_out(self):
        games = [{"date": "2026-11-15", "team": "SAS", "min": 29.2, "pts": 17, "reb": 4, "ast": 6}]
        live = self.live(known={self.FOX: told(out_next=True, return_date="2026-11-24")})
        candidate = Candidate(self.CASTLE, (Reason("minutes_jump", "Playing 22.6 minutes against a usual 21.5"),))

        sent = inputs.packet(candidate, self.gathered(season_end=date(2027, 4, 11)), self.reading(), live, games)

        assert (sent["player_id"], sent["name"], sent["team"]) == (self.CASTLE, "Stephon Castle", "SAS")
        assert sent["reasons"] == ["Playing 22.6 minutes against a usual 21.5"]
        assert sent["projection"] == {
            "out_now": False, "return_date": None, "out_for_season": False,
            "missed_in_a_row": 0, "games_played": 6, "minutes_usual": 21.5, "minutes_last_five": 22.6,
            "minutes": 28.0, "games_expected": 64.0, "team_games_left": 71,
            "timeline": [["2026-11-16", "2027-04-11", 71, 0.93, 32.4, 1.0]],
        }
        # his team's other regulars, the most established first; out on a missed game or on what
        # the projection was told
        assert sent["teammates"] == [
            {"player_id": self.WEMBY, "name": "Victor Wembanyama", "minutes": 32.1, "out": False},
            {"player_id": self.FOX, "name": "De'Aaron Fox", "minutes": 31.0, "out": True,
             "expected_return": "2026-11-24"},
            {"player_id": self.ROOKIE, "name": f"player {self.ROOKIE}", "minutes": 22.0, "out": True},
        ]
        # what he plays (the more of usual and recent), what the absent left behind, and the slack:
        # 22.6 + 31.04 + 22.0 + 4 is past a starter's night
        assert sent["bounds"] == {"minutes_max": 38.0, "usage_min": 0.6, "usage_max": 1.4,
                                  "review_by": "2026-12-07", "season_end": "2027-04-11"}
        assert sent["recent_games"] == games

    def test_a_backup_is_bounded_by_what_the_absent_left_behind(self):
        """With Fox back and only a ten-minute regular out, Castle's ceiling is his recent
        minutes, those ten and the slack: a note cannot hand him a starter's night on that."""
        back = Reading(
            players={**self.reading().players,
                     self.FOX: read(self.FOX, "SAS", 6, 31.04, [33.0, 30.0, 35.0, 31.0, 30.0], 0, False)},
            regulars={"SAS": [regular(self.WEMBY, 353 / 11, 0, False), regular(self.FOX, 31.04, 0, False),
                              regular(self.ROOKIE, 10.0, 6, True)]},
            games_left={"SAS": 71},
        )
        sent = inputs.packet(Candidate(self.CASTLE, ()), self.gathered(), back, self.live())
        assert sent["bounds"]["minutes_max"] == 36.6            # 22.6 + 10 + 4, under the cap of 38
        assert [mate["out"] for mate in sent["teammates"]] == [False, False, True]

    def test_a_player_on_no_team_has_no_teammates_and_no_games_left(self):
        live = inputs.projected([{"player": self.AWAY, "min": 9.0, "raw": {"games": 0.0, "timeline": [], "parts": {}}}])
        sent = inputs.packet(Candidate(self.AWAY, ()), self.gathered(), self.reading(), live)
        assert (sent["team"], sent["teammates"], sent["projection"]["team_games_left"]) == (None, [], 0)
        assert sent["projection"]["minutes_last_five"] == 9.0 and sent["bounds"]["minutes_max"] == 13.0

    def test_his_recent_minutes_are_read_over_the_games_the_reading_carries(self):
        assert inputs.RECENT_MINUTES_GAMES == engine_client.RECENT_GAMES == 5
