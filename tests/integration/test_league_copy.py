"""Our copy of a fantasy league (services/facts/league_copy.py and what looks at it), against Postgres and a made-up ESPN."""

import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from freezegun import freeze_time
from metrics_client import recording

from core.settings import settings
from cv_core.db import league_copy as copies
from cv_core.db.models.league_copies import LeagueCopy, LeagueCopyDay, LeagueReader
from cv_core.db.models.leagues import League
from cv_core.db.models.teams import Team
from cv_core.db.models.users import User
from cv_core.resilience import ClientError, NetworkError
from db.base import db
from schemas.flows import LeagueAt, Look
from services.facts import league_copy
from services.checks import league_copy_check
from services.steps import league_flow
from sources.espn import LeagueAnswer
from tests.espn_league import EspnLeague

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 24, 17, 0, tzinfo=timezone.utc)       # ESPN's period 66 of 2026-27
FREE_STOOD = (league_copy.FREE_AGENT_VIEWS, 0, False)           # the free agents, asked about and as they were


@pytest.fixture
def espn(integration_db, teams, monkeypatch):
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")
    monkeypatch.setattr(settings, "espn_year", 2027)
    league = EspnLeague()
    monkeypatch.setattr(league_flow, "_espn", league)
    yield league
    db.execute_sql("TRUNCATE usr.leagues RESTART IDENTITY CASCADE")


@pytest.fixture
def league(espn) -> int:
    return a_league(member(1))


@pytest.fixture
def said(monkeypatch) -> list[tuple[str, dict]]:
    """What the check logs."""
    lines: list[tuple[str, dict]] = []

    class Log:
        def __getattr__(self, level):
            return lambda event, **more: lines.append((event, more))

    monkeypatch.setattr(league_copy_check, "log", Log())
    return lines


def outcomes(points) -> list[str]:
    """What the metric of our copies was told."""
    return [point["outcome"] for point in points if point["metric"] == "league.copy"]


def member(user: int, espn_s2: str = "") -> int:
    User.insert(user_id=user, email=f"{user}@example.com").execute()
    return Team.insert(team_id=user, user_id=user, team_identifier=str(user),
                       league_info=json.dumps({"provider": "espn", "espn_s2": espn_s2, "swid": "{1}"})).execute()


def a_league(*members: int, number: str = "555", **own) -> int:
    row = League.create(**{"provider": "espn", "provider_league_id": number, "season": 2027, **own})
    Team.update(league=row.id).where(Team.team_id.in_(members)).execute()
    return row.id


def look(league_id: int, at: datetime = NOW, **ask):
    with freeze_time(at):
        return asyncio.run(league_flow.look(league_id, Look(**{"mark": at.isoformat(), **ask})))


def look_twice(league_id: int, at: datetime):
    """What a move takes: the look that finds it, and the one a moment later that reads the days ahead."""
    found = look(league_id, at)
    assert found.due_at == at + league_flow.OWED
    return look(league_id, found.due_at)


def kept(league_id: int) -> LeagueCopy:
    return LeagueCopy.get(LeagueCopy.league == league_id)


def versions(league_id: int) -> dict[int, int]:
    return dict(LeagueCopyDay.select(LeagueCopyDay.scoring_period_id, LeagueCopyDay.version)
                .where(LeagueCopyDay.league == league_id).tuples())


def lineup(league_id: int, period: int | None = None, team: int = 1) -> dict[int, tuple[int, str]]:
    """{player: (slot, injury word)}, as whoever reads the copy sees it."""
    [found] = [t for t in copies.read(league_id, period).answer["teams"] if t["id"] == team]
    return {e["playerId"]: (e["lineupSlotId"], e["playerPoolEntry"]["player"]["injuryStatus"])
            for e in found["roster"]["entries"]}


# ---- the copy -------------------------------------------------------------------------------


def test_the_first_look_keeps_the_league_and_the_two_weeks_ahead(league, espn):
    answer = look(league)
    copy = kept(league)
    assert (copy.version, copy.scoring_period_id, copy.read_as_team_id) == (1, 66, 1)
    assert versions(league) == dict.fromkeys(range(66, 81), 1)
    assert LeagueCopyDay.get(LeagueCopyDay.scoring_period_id == 66).starts_on == date(2026, 12, 24)
    assert "roster" not in copy.answer["teams"][0] and answer.due_at == NOW + timedelta(minutes=15)


def test_it_reads_back_as_espn_answers_it(league, espn):
    espn.locked = {1}
    look(league)
    for period in (66, 70):
        read, live = copies.read(league, period).answer, espn.answer(league_copy.VIEWS, period)
        for team in live["teams"]:
            del team["watchList"]       # one manager's own
            del team["roster"]["appliedStatTotal"]      # the day isn't over
            for entry in team["roster"]["entries"]:
                del entry["playerPoolEntry"]["player"]["lastNewsDate"]      # nobody's
                del entry["playerPoolEntry"]["appliedStatTotal"]
        assert read["teams"] == live["teams"] and read["scoringPeriodId"] == live["scoringPeriodId"]
        assert (read["status"], read["settings"]) == (live["status"], live["settings"])
    assert copies.read(league, 90) is None and copies.read(league, 0) is None and copies.read(league + 1) is None


def test_a_league_that_stands_is_one_empty_answer(league, espn):
    look(league)
    espn.asked.clear()
    espn.live += 1      # a live stat line isn't the copy's business
    look(league, NOW + timedelta(seconds=10))
    assert sorted(espn.asked) == [FREE_STOOD, (league_copy.VIEWS, None, False)]
    assert (kept(league).version, kept(league).checked_at) == (1, NOW + timedelta(seconds=10))


def test_a_lineup_set_for_a_later_day_changes_it_and_the_days_after(league, espn):
    look(league)
    espn.set_lineup(1, {1: 12, 3: 4}, 69)
    look_twice(league, NOW + timedelta(seconds=10))
    changed = {period for period, version in versions(league).items() if version == 3}
    assert changed == set(range(69, 81)) and kept(league).version == 3      # 2 is the move itself
    assert lineup(league, 68)[1] == (4, "ACTIVE") and lineup(league, 69)[1] == (12, "ACTIVE")


def test_the_days_ahead_are_asked_about_a_moment_after_a_move(league, espn):
    """ESPN's answer about a day can trail the move that changed it, so nobody gets one from before then."""
    look(league)
    espn.set_lineup(1, {3: 11}, 69)
    espn.asked.clear()
    at = NOW + timedelta(minutes=5)
    assert look(league, at).due_at == at + timedelta(seconds=6)
    assert sorted(espn.asked) == sorted([(league_copy.VIEWS, None, True), (league_copy.AHEAD_VIEWS, 67, False), FREE_STOOD])
    assert copies.ahead(league, range(66, 90), 1).keys() == {67}
    # Somebody opened the league: too soon
    assert look(league, at + timedelta(seconds=2)).due_at == at + timedelta(seconds=8)
    assert copies.ahead(league, range(66, 90), 1).keys() == {67}

    at += timedelta(seconds=8)
    assert look(league, at).due_at == at + timedelta(minutes=15)
    assert lineup(league, 69)[3][0] == 11 and copies.ahead(league, range(66, 90), 1).keys() == {*range(67, 81)}


def test_a_move_for_tomorrow_that_only_the_league_told_of_is_there_with_the_next_look(league, espn, monkeypatch):
    """The look can fall into the moment in which ESPN has the move and its answer about tomorrow doesn't yet."""
    look(league)
    espn.set_lineup(1, {3: 11}, 67)
    ask = espn.ask_league

    def trailing(*args, **how):
        answer = ask(*args, **how)
        return LeagueAnswer(payload=None, etag=how["etag"]) if args[5:] == (67,) else answer

    monkeypatch.setattr(espn, "ask_league", trailing)
    look(league, NOW + timedelta(seconds=10))
    assert lineup(league, 67)[3][0] == 12

    monkeypatch.setattr(espn, "ask_league", ask)
    espn.asked.clear()
    look(league, NOW + timedelta(seconds=12))       # nothing new of the league itself, and too soon for the other days
    assert sorted(espn.asked) == sorted([(league_copy.VIEWS, None, False), (league_copy.AHEAD_VIEWS, 67, True), FREE_STOOD])
    assert lineup(league, 67)[3][0] == 11 and kept(league).days_checked_at is None


def test_a_score_with_every_look_and_a_timer_that_is_early_leave_no_day_owed(league, espn):
    look(league)
    espn.set_lineup(1, {3: 11}, 69)
    espn.points += 2
    due = look(league, NOW + timedelta(minutes=5)).due_at
    espn.points += 2
    look(league, due - timedelta(milliseconds=50))
    assert lineup(league, 69)[3][0] == 11 and copies.ahead(league, range(66, 90), 1).keys() == {*range(67, 81)}


def test_the_moment_counts_from_when_espn_told_of_the_move(league, espn, monkeypatch):
    look(league)
    espn.set_lineup(1, {3: 11}, 69)
    ask, at = espn.ask_league, NOW + timedelta(minutes=5)
    with freeze_time(at) as clock:
        def slowly(*args, **how):
            if args[5:] in ((), (None,)):       # the league itself, not a day of it
                clock.tick(12)
            return ask(*args, **how)

        monkeypatch.setattr(espn, "ask_league", slowly)
        answer = asyncio.run(league_flow.look(league, Look(mark=at.isoformat())))
    assert answer.due_at == at + timedelta(seconds=18)
    assert (kept(league).checked_at, kept(league).changed_at) == (at, at + timedelta(seconds=12))
    monkeypatch.setattr(espn, "ask_league", ask)
    look(league, at + timedelta(seconds=13))        # somebody opened it: too soon still
    assert kept(league).days_checked_at is None


def test_what_no_manager_did_leaves_the_days_ahead_as_they_are(league, espn):
    """Locks, scores and injury words move all through a night of games."""
    look(league)
    espn.locked, espn.points, espn.words[1] = {1, 2}, 120.0, "OUT"
    espn.asked.clear()
    at = NOW + timedelta(minutes=5)
    assert look(league, at).due_at == at + timedelta(minutes=15)
    assert kept(league).version == 2 and copies.ahead(league, [70]).keys() == {70}
    assert len(espn.asked) == 3         # the league, its free agents and tomorrow


def test_the_first_claim_of_the_day_is_no_move_yet(league, espn):
    """ESPN's answer has a list of moves from then on, and as everyone sees it that list is empty."""
    look(league)
    espn.moves.append({"id": "claim", "type": "WAIVER", "status": "PENDING", "isPending": True, "teamId": 1,
                       "scoringPeriodId": 66})
    at = NOW + timedelta(minutes=5)
    assert look(league, at).due_at == at + timedelta(minutes=15) and copies.ahead(league, [70]).keys() == {70}


def test_the_days_ahead_are_read_together_and_for_one_team(league, espn):
    look(league)
    espn.set_lineup(1, {3: 11}, 69)
    look_twice(league, NOW + timedelta(seconds=10))
    league_now = copies.read(league).answer
    for team, period in ((1, 68), (1, 69), (2, 69)):
        [found] = copies.ahead(league, [67, period], team)[period]
        [whole] = [t for t in copies.read(league, period).answer["teams"] if t["id"] == team]
        assert copies.as_answered({**league_now, "teams": [{"id": team, "name": f"Team {team}"}]}, period, [found],
                                  as_now=league_now["teams"])["teams"][0]["roster"] == whole["roster"]
    assert [t["id"] for t in copies.ahead(league, [69])[69]] == [1, 2]
    assert copies.ahead(league, [65, 66, 90]) == copies.ahead(league, [69], 3) == copies.ahead(league + 1, [69]) == {}


def test_an_injury_word_is_on_every_day_ahead_at_once(league, espn, monkeypatch):
    look(league)
    answer = espn.answer

    def a_moment_late(views, period=None, headers=None):
        """The days ahead still say what they did."""
        espn.words[1] = "OUT" if period is None else "ACTIVE"
        return answer(views, period, headers)

    monkeypatch.setattr(espn, "answer", a_moment_late)
    look(league, NOW + timedelta(seconds=10))
    assert (versions(league)[66], versions(league)[70]) == (2, 1)
    assert [lineup(league, period)[1] for period in (66, 67, 80)] == [(4, "OUT")] * 3


def test_a_player_picked_up_for_tomorrow_is_there_from_tomorrow(league, espn):
    look(league)
    espn.set_lineup(1, {3: None, 7: 12}, 67, kind="FREEAGENT")
    look(league, NOW + timedelta(seconds=10))
    assert set(lineup(league, 66)) == {1, 2, 3} and set(lineup(league, 67)) == {1, 2, 7}
    look(league, NOW + timedelta(seconds=20))
    # Nobody has him today, so his word comes with the days that do, which are asked about every hour
    espn.words[7] = "DAY_TO_DAY"
    look(league, NOW + timedelta(minutes=30))
    assert lineup(league, 67)[7] == (12, "ACTIVE")
    look(league, NOW + timedelta(minutes=61))
    assert lineup(league, 67)[7] == (12, "DAY_TO_DAY")


def test_the_day_turns_and_the_one_that_ended_is_kept_as_it_ended(league, espn):
    look(league)
    espn.locked = {1, 2}
    espn.set_lineup(1, {3: 11})     # after the last look at the day
    espn.turn()
    espn.asked.clear()
    look(league, NOW + timedelta(hours=16))
    assert (league_copy.AHEAD_VIEWS, 66, True) in espn.asked
    copy = kept(league)
    assert (copy.scoring_period_id, copy.answer["schedule"][0]["home"]["totalPoints"]) == (67, 140)
    assert lineup(league, 66)[3] == (11, "ACTIVE") and set(versions(league)) == set(range(66, 82))
    ended = versions(league)[66]
    espn.words[3] = "OUT"
    look(league, NOW + timedelta(hours=17))
    assert lineup(league, 66)[3] == (11, "ACTIVE") and lineup(league, 67)[3] == (11, "OUT")
    assert versions(league)[66] == ended


def test_days_that_ended_while_nobody_looked_are_read_as_they_ended(league, espn):
    look(league)
    espn.set_lineup(1, {3: 11}, 67)
    for _ in range(3):
        espn.turn()
    look(league, NOW + timedelta(days=3))
    assert [lineup(league, period)[3][0] for period in (66, 67, 68, 69)] == [12, 11, 11, 11]


def test_what_is_nobodys_or_one_managers_own_is_no_change(league, espn):
    look(league)
    espn.shuffled = True
    look(league, NOW + timedelta(seconds=10))
    espn.moves.append({"id": "claim", "type": "WAIVER", "status": "PENDING", "isPending": True, "teamId": 1,
                       "scoringPeriodId": 66})
    espn.asked.clear()
    look(league, NOW + timedelta(seconds=20))
    assert (league_copy.VIEWS, None, True) in espn.asked        # ESPN said it had changed
    # The first move of the day adds the (empty) list of moves; the claim itself is not in it
    assert kept(league).answer["transactions"] == []
    assert set(versions(league).values()) == {1}
    assert "rosterForMatchupPeriod" not in kept(league).answer["schedule"][0]["home"]


def test_a_note_on_a_player_is_no_change(league, espn):
    look(league)
    espn.noted += 1
    look(league, NOW + timedelta(seconds=10))
    assert kept(league).version == 1 and set(versions(league).values()) == {1}


def test_the_points_of_a_game_under_way_are_no_change(league, espn):
    """Every version is pushed to the pages that show the league, and these move with nearly every look."""
    look(league)
    for at in range(1, 4):
        espn.scored[66] = 20.0 * at
        look(league, NOW + timedelta(seconds=10 * at))
    assert kept(league).version == 1 and set(versions(league).values()) == {1}
    assert kept(league).answer["schedule"][0]["home"]["pointsByScoringPeriod"] == {"65": 180.0}


def test_the_points_of_a_day_that_is_over_are_kept(league, espn):
    look(league)
    espn.scored[66] = 45.0
    espn.turn()
    look(league, NOW + timedelta(hours=16))
    assert kept(league).answer["schedule"][0]["home"]["pointsByScoringPeriod"] == {"65": 180.0, "66": 135.0}
    ended, today = (copies.read(league, period).answer["teams"][0]["roster"] for period in (66, 67))
    assert (ended["appliedStatTotal"], ended["entries"][0]["playerPoolEntry"]["appliedStatTotal"]) == (135.0, 45.0)
    assert "appliedStatTotal" not in today and "appliedStatTotal" not in today["entries"][0]["playerPoolEntry"]


def test_every_look_says_which_version_the_league_is_at(league, espn):
    assert look(league).league == LeagueAt(league_id=league, version=1)
    assert look(league, NOW + timedelta(seconds=10)).league.version == 1        # as it was, and said again
    espn.words[1] = "OUT"
    assert look(league, NOW + timedelta(seconds=20)).league.version == 2


def test_a_look_that_learned_nothing_names_no_version(league, espn):
    espn.down = NetworkError("ESPN is down")
    assert look(league).league is None
    League.update(season=2026).where(League.id == league).execute()
    assert look(league, NOW + timedelta(minutes=1)).league is None


def test_the_free_agents_are_kept_with_what_is_said_of_them_now(league, espn):
    look(league)
    assert copies.read(league).free_agents == [
        {"id": 7, "onTeamId": 0, "status": "FREEAGENT",
         "player": {"id": 7, "fullName": "Free Agent", "defaultPositionId": 5, "eligibleSlots": [4, 11, 12, 13],
                    "injured": False, "injuryStatus": "ACTIVE", "proTeamId": 24}}]
    espn.set_lineup(1, {3: None, 7: 12}, kind="FREEAGENT")
    espn.waivers[3] = 1798300800000
    look(league, NOW + timedelta(seconds=10))
    [dropped] = copies.read(league).free_agents
    assert (dropped["id"], dropped["status"], dropped["waiverProcessDate"]) == (3, "WAIVERS", 1798300800000)


def test_free_agents_in_another_order_are_stored_and_are_no_new_version(league, espn):
    espn.lineups = {1: {1: {1: 4}, 2: {4: 4, 5: 0}}}
    look(league)
    assert [p["id"] for p in copies.read(league).free_agents] == [2, 3, 6, 7]
    espn.most_owned.reverse()
    answer = look(league, NOW + timedelta(seconds=10))
    assert [p["id"] for p in copies.read(league).free_agents] == [7, 6, 3, 2]
    assert (kept(league).version, kept(league).changed_at) == (1, NOW) and "nothing has changed" in answer.did
    espn.most_owned.reverse()
    espn.words[7] = "OUT"           # one of them is hurt, too
    look(league, NOW + timedelta(seconds=20))
    assert [p["id"] for p in copies.read(league).free_agents] == [2, 3, 6, 7] and kept(league).version == 2


def test_the_log_names_the_fields_that_moved_and_not_what_they_say(league, espn, monkeypatch):
    lines = []
    monkeypatch.setattr(league_copy.log, "info", lambda event, **more: lines.append((event, more)), raising=False)
    look(league)
    espn.words[1], espn.words[7] = "OUT", "DAY_TO_DAY"
    espn.points += 5
    look(league, NOW + timedelta(seconds=10))
    first, second = [more for event, more in lines if event == "league_copy_changed"]
    assert (first["copy_version"], first["moved"]) == (1, ()) and second["copy_version"] == 2
    assert second["moved"] == (
        "free_agents.#.player.injuryStatus", "schedule.home.totalPoints",
        "teams.roster.entries.playerPoolEntry.player.injured", "teams.roster.entries.playerPoolEntry.player.injuryStatus")


def test_the_season_s_last_days_are_the_last_kept(league, espn):
    espn.period, espn.last = 172, 174
    look(league)
    assert set(versions(league)) == {172, 173, 174}


# ---- who reads it ---------------------------------------------------------------------------


def test_a_private_league_is_read_with_the_first_sign_in_espn_takes(espn):
    espn.members = {"second"}
    league = a_league(member(1, "expired"), member(2, "second"))
    look(league)
    assert kept(league).read_as_team_id == 2
    # Whoever reads it, it isn't theirs alone
    entries = LeagueCopyDay.get(LeagueCopyDay.scoring_period_id == 66).teams[0]["roster"]["entries"]
    assert {entry["pendingTransactionIds"] for entry in entries} == {None}
    answer = kept(league).answer
    assert "members" not in answer and answer["teams"] == [
        {"id": 1, "name": "Team 1", "owners": ["{1}"]}, {"id": 2, "name": "Team 2", "owners": ["{2}"]}]
    espn.asked.clear()
    look(league, NOW + timedelta(seconds=10))       # and with that one first from then on
    assert sorted(espn.asked) == [FREE_STOOD, (league_copy.VIEWS, None, False)]
    assert kept(league).read_as_team_id == 2


def test_a_league_no_member_can_read_waits(espn):
    espn.members = set()
    league = a_league(member(1, "expired"))
    with recording() as points:
        answer = look(league, open_until=NOW + timedelta(minutes=2))
    assert "refused all 1 sign-ins" in answer.did and answer.due_at == NOW + timedelta(minutes=15)
    assert LeagueCopy.select().count() == 0
    # An ordinary no, which alerts nobody, and a word all the same: the leagues are still looked at
    assert outcomes(points) == ["refused"]


@pytest.mark.parametrize("down", [NetworkError("ESPN request timed out"), ClientError("ESPN answered 404", status_code=404)])
def test_espn_down_leaves_the_copy_as_it_was(league, espn, down):
    look(league)
    espn.down = down
    with recording() as points:
        answer = look(league, NOW + timedelta(minutes=1), open_until=NOW + timedelta(minutes=5))
    assert outcomes(points) == ["refused"]
    assert "didn't answer" in answer.did and answer.due_at == NOW + timedelta(minutes=2)
    assert look(league, NOW + timedelta(minutes=1)).due_at == NOW + timedelta(minutes=16)
    assert (kept(league).version, kept(league).checked_at) == (1, NOW)


def test_a_look_that_was_overtaken_reads_again(league, espn):
    look(league)
    known = league_copy._load(league)
    stale = league_copy._ask(known, NOW, espn)
    espn.set_lineup(1, {3: 11})
    look(league, NOW + timedelta(seconds=10))
    assert league_copy.store(known, stale, NOW) is None
    assert lineup(league)[3] == (11, "ACTIVE") and kept(league).version == 2


def test_the_last_check_says_when_and_who_may_see_it(league, espn):
    assert copies.last_check(league) is None
    look(league)
    assert copies.last_check(league) == copies.Check(NOW, frozenset({1}))
    assert copies.read(league).readers == {1}           # and the copy says so itself
    assert LeagueReader.select().count() == 0           # with one account in it there is nobody else to ask about


def readers(league_id: int, at: datetime) -> frozenset[int]:
    with freeze_time(at):
        return copies.last_check(league_id).readers


def test_every_account_whose_own_sign_in_reads_the_league_may_see_the_copy(espn):
    espn.members = {"one", "two"}
    league = a_league(member(1, "one"), member(2, "two"), member(3, "expired"))
    look(league)
    assert readers(league, NOW) == {1, 2}
    assert espn.asked.count((league_copy.READER_VIEWS, None, True)) == 1        # ESPN turned the third one down

    espn.asked.clear()
    look(league, NOW + timedelta(minutes=9))        # an answer holds for a while
    assert not [views for views, *_ in espn.asked if views == league_copy.READER_VIEWS]

    espn.members = {"one", "renewed"}               # one signed in again, and the other's sign-in has ended
    Team.update(league_info=json.dumps({"provider": "espn", "espn_s2": "renewed", "swid": "{1}"})).where(Team.team_id == 3).execute()
    look(league, NOW + timedelta(minutes=15))
    assert readers(league, NOW + timedelta(minutes=15)) == {1, 3} and kept(league).version == 1


def test_a_sign_in_that_a_look_was_refused_with_may_not_see_it_from_then_on(espn):
    espn.members = {"two"}
    league = a_league(member(1, "one"), member(2, "two"))
    look(league)
    assert readers(league, NOW) == {2}              # ESPN refused the first in the very look
    espn.members = {"one", "two"}
    look(league, NOW + timedelta(minutes=10))
    assert readers(league, NOW + timedelta(minutes=10)) == {1, 2} and kept(league).read_as_team_id == 2
    look(league, NOW + timedelta(minutes=20))
    espn.members = {"one"}                          # the one it is read with ends, minutes after a yes
    LeagueReader.insert(team=2, league=league, reads=True, asked_at=NOW + timedelta(minutes=20)).execute()
    look(league, NOW + timedelta(minutes=21))
    assert kept(league).read_as_team_id == 1 and readers(league, NOW + timedelta(minutes=21)) == {1}


def test_an_answer_about_a_sign_in_holds_for_an_hour(espn):
    league = a_league(member(1), member(2))
    look(league)
    assert readers(league, NOW + timedelta(minutes=59)) == {1, 2}
    assert readers(league, NOW + timedelta(minutes=61)) == {1}      # nobody has asked since


def test_an_account_that_took_its_team_elsewhere_may_not_see_it(espn):
    league = a_league(member(1), member(2))
    look(league)
    a_league(2, number="777")
    assert readers(league, NOW) == {1}


def test_espn_not_answering_about_another_sign_in_holds_nothing_up(espn, monkeypatch):
    league = a_league(member(1, "one"), member(2, "two"))
    answers = espn.ask_league

    def slow_about_the_second(league_id, espn_s2, *rest, **how):
        if espn_s2 == "two":
            raise NetworkError("ESPN request timed out")
        return answers(league_id, espn_s2, *rest, **how)

    monkeypatch.setattr(espn, "ask_league", slow_about_the_second)
    once = Mock(wraps=espn.ask_league_once)
    monkeypatch.setattr(espn, "ask_league_once", once)
    look(league)
    assert kept(league).version == 1 and readers(league, NOW) == {1}
    assert once.call_count == 1                     # and not a second time while the look waits
    monkeypatch.setattr(espn, "ask_league", answers)
    look(league, NOW + timedelta(seconds=10))       # it is asked again with the next look
    assert readers(league, NOW + timedelta(seconds=10)) == {1, 2}


# ---- when it is looked at -------------------------------------------------------------------


def test_the_beat_is_quick_while_somebody_has_it_open(league, espn):
    open_until = NOW + timedelta(seconds=15)
    assert look(league, open_until=open_until).due_at == NOW + timedelta(seconds=10)
    later = NOW + timedelta(seconds=20)
    assert look(league, later, open_until=open_until).due_at == later + timedelta(minutes=15)


def test_a_season_that_is_over_is_not_asked_about_again(league, espn):
    espn.period, espn.last = 174, 174
    assert look(league).due_at == NOW + timedelta(minutes=15) and league_flow.timers(NOW)
    espn.turn()
    assert look(league).due_at == NOW + timedelta(seconds=6) and league_flow.timers(NOW) == []
    assert look(league, NOW + timedelta(seconds=10)).due_at is None
    assert look(league, open_until=NOW + timedelta(minutes=1)).due_at == NOW + timedelta(seconds=10)


def test_the_timers_are_this_season_s_espn_leagues_with_a_team(league, espn):
    never = a_league(member(2), number="556")
    a_league(number="557")
    a_league(member(3), number="466.l.1", provider="yahoo")
    a_league(member(4), number="558", season=2026)
    look(league)
    with freeze_time(NOW + timedelta(minutes=5)):
        timers = league_flow.timers(datetime.now(timezone.utc))
    assert [(t.object, t.key, t.due_at) for t in timers] == [
        ("League", str(league), NOW + timedelta(minutes=15)), ("League", str(never), NOW + timedelta(minutes=5))]
    assert look(99).due_at is None and "no league" in look(99).did


# ---- the check ------------------------------------------------------------------------------


def test_the_copy_is_held_against_a_live_read_every_half_hour(league, espn, said):
    first = look(league, mark=None)
    assert [event for event, _ in said] == ["league_copy_compared"] and first.mark == NOW.isoformat()
    assert look(league, NOW + timedelta(minutes=29), mark=first.mark).mark is None and len(said) == 1
    look(league, NOW + timedelta(minutes=31), mark=first.mark)
    periods = [more["period"] for _, more in said]
    assert len(said) == 2 and {*periods} < {*range(66, 73)} and periods[0] != periods[1]      # another day in turn


def test_a_move_made_during_the_check_is_no_difference(league, espn, said, monkeypatch):
    look(league)
    live = espn.get_league

    def with_a_move(*args, **how):
        if not espn.moves:
            espn.set_lineup(1, {3: 11}, 69)
        return live(*args, **how)

    monkeypatch.setattr(espn, "get_league", with_a_move)
    at = datetime(2026, 12, 24, 17, 30, tzinfo=timezone.utc)
    at += league_copy_check.EVERY * ((3 - int(at.timestamp() // 1800)) % league_copy_check.PERIODS)     # its turn: 69
    espn.moves.clear()
    look(league, at)
    monkeypatch.setattr(league_copy, "AHEAD_EVERY", timedelta(days=1))
    with recording() as points:
        answer = look(league, at + timedelta(seconds=1), mark=None)
    assert said == [] and answer.mark is not None and outcomes(points) == ["refused"]
    assert answer.due_at == at + timedelta(seconds=7)       # and the days ahead are read as after any move


def test_a_copy_that_is_off_says_so(league, espn, said):
    look(league)
    LeagueCopyDay.update(teams=[]).where(LeagueCopyDay.league == league).execute()
    look(league, NOW + timedelta(minutes=5), mark=None)
    [(event, more)] = said
    assert event == "league_copy_off" and more["count"] == 6
    assert more["first"][0]["copy"] is None


def test_a_free_agent_who_is_gone_is_a_difference(league, espn, said):
    look(league)
    LeagueCopy.update(free_agents=[]).where(LeagueCopy.league == league).execute()
    look(league, NOW + timedelta(minutes=5), mark=None)
    [(event, more)] = said
    assert event == "league_copy_off" and more["first"][0]["what"] == "free agent 7"


def test_a_check_that_fails_costs_the_look_nothing(league, espn, said, monkeypatch):
    def refuse(*args):
        raise NetworkError("no")
    monkeypatch.setattr(espn, "get_league", refuse)
    with recording() as points:
        answer = look(league, mark=None)
    assert answer.due_at == NOW + timedelta(minutes=15) and [event for event, _ in said] == ["league_copy_not_compared"]
    assert outcomes(points) == ["refused"]      # a word all the same, or the check would alert that nobody looks


def test_a_day_the_copy_does_not_keep_is_no_silence(league, said, monkeypatch):
    look(league)
    monkeypatch.setattr(league_copy_check.copies, "read", lambda *args: None)
    with recording() as points:
        look(league, NOW + timedelta(minutes=5), mark=None)
    assert [event for event, _ in said] == ["league_copy_not_kept"] and outcomes(points) == ["refused"]
