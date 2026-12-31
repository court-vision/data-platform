"""
Seed a LOCAL database with a made-up season and store one morning's live projection in it, for the
pricing engine's tests on Postgres.

The engine (features repo, `engine/`) reads its inputs from the tables this service writes, and its
tests on Postgres need a morning stored there. This script gives them one without production data: it
wipes the tables the build reads, fills them from a season the engine's own tests keep
(`engine/tests/corpus/`, made up, on the real 2026-27 schedule) as of one of its mornings, then does what
the live-projection run does: asks a running engine for the morning (`services.clients.engine_client`) and stores
what it answers (`publish`). So the whole way round is exercised, from this service's tables through the
engine and back.

The features repo's `engine/tests/on_the_real_tables.sh` runs it, between making the tables and the tests:

    DATABASE_URL=<url> FEATURES_TOKEN=local FEATURES_SERVER_ENDPOINT=http://localhost:8080 \\
        python scripts/engine_db_check.py ../features/engine/tests/corpus

What it writes exercises the reads: verdicts older than two days and newer ones that are not
"out", other statuses read through an adopted status table (a newer one not adopted, verdicts a box
score settled, verdicts for tomorrow), each team's last game as the box score settled it and the
injury reports of half the teams for their next one, preseason adjustments, notes by hand and the
analyst's in every state, profiles from an older run, games with no start time, an ESPN snapshot under
the Court Vision one, and the day half played (its first games final, their lines in, so they count as
played, with tomorrow's verdicts written ahead for some of their players).

It refuses any database that is not on this machine: it deletes rows.
"""

from __future__ import annotations

import gzip
import json
import os
import random
import sys
import uuid
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

URL = os.environ.get("DATABASE_URL", "")
_host = urlparse(URL).hostname or ""
if not URL or _host not in ("localhost", "127.0.0.1", "::1") and not _host.startswith("/"):
    sys.exit("DATABASE_URL must name a database on this machine (localhost): this script deletes rows")
os.environ.setdefault("PIPELINE_API_TOKEN", "engine-db-check")
os.environ.setdefault("NBA_SEASON", "2026-27")

import pytz  # noqa: E402

from db.base import db  # noqa: E402
from pipelines.live_projection import publish  # noqa: E402
from services.clients.engine_client import ANALYST, engine_client_from_settings  # noqa: E402
from services.facts.projection_shapes import LINE_KEYS  # noqa: E402

SEASON_FILE = "season_a.json.gz"
MORNING = "a/2026-11-14/live/after-2-games"
SEASON = "2026-27"
SEED = 11
TABLES = (
    "nba.status_chances", "nba.player_projections", "nba.projection_adjustments", "nba.player_availability",
    "nba.availability_reports", "nba.player_history",
    "nba.player_profiles", "nba.player_game_stats", "nba.games", "nba.players", "nba.teams",
    "nba.model_versions", "nba.morning_inputs",
)
KINDS = ("injury_current", "role", "other", "injury_return")
EASTERN = pytz.timezone("US/Eastern")


def utc(eastern_naive: datetime) -> datetime:
    """An Eastern wall-clock time as the UTC timestamp a note's `created_at` stores."""
    return EASTERN.localize(eastern_naive).astimezone(pytz.utc).replace(tzinfo=None)


def run(sql: str, rows: list[tuple]) -> None:
    if rows:
        cur = db.cursor()
        cur.executemany(sql, rows)


def day_of(text: str | None) -> date | None:
    return date.fromisoformat(text) if text else None


class BoxScore(NamedTuple):
    player_id: int
    team: str
    game_id: str
    game_date: date
    minutes: float
    stats: list[float]


def main(folder: Path) -> int:
    season = json.loads(gzip.decompress((folder / SEASON_FILE).read_bytes()))
    with gzip.open(folder / "mornings.jsonl.gz", "rt") as mornings:
        morning = next(case for case in map(json.loads, mornings) if case["name"] == MORNING)
    as_of = date.fromisoformat(morning["as_of"])
    r = random.Random(SEED)
    # each game with a tip in the evening, Eastern
    games = [(gid, date.fromisoformat(day), home, away, time(r.choice((19, 20, 22)), r.choice((0, 30))))
             for gid, day, home, away in season["games"]]
    # the day's first games are already final, their lines in the game log as the live run writes them
    finished = frozenset(morning["finished"])
    lines = [BoxScore(pid, team, gid, date.fromisoformat(day), minutes, stats)
             for pid, team, gid, day, minutes, *stats in season["lines"]]
    lines = [l for l in lines if l.game_date < as_of or l.game_id in finished]
    ages = dict(season["ages"])
    on = dict(morning["teams"])
    known = dict(morning["known"])
    notes = morning["notes"] + morning["analyst_notes"]
    # everyone the season or a note names; 7 is one a note depends on who never plays
    pids = sorted({l.player_id for l in lines} | {pid for pid, *_ in season["priors"]} | set(ages) | set(on)
                  | set(known) | {n[who] for n in notes for who in ("player_id", "depends_on") if n[who]})
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    db.execute_sql("SET ROLE NONE")         # the service itself may not empty a table
    with db.atomic():
        db.execute_sql("TRUNCATE " + ", ".join(TABLES) + " CASCADE")
        teams = sorted({team for _gid, _day, home, away, _tip in games for team in (home, away)})
        run("INSERT INTO nba.teams (id, name, conference, division, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s)",
            [(t, f"Team {t}", "East" if i % 2 else "West", "Div", now, now) for i, t in enumerate(teams)])
        where = dict(season["positions"])
        run("INSERT INTO nba.players (id, name, name_normalized, position, created_at, updated_at) "
            "VALUES (%s,%s,%s,%s,%s,%s)",
            [(pid, f"Player {pid}", f"player {pid}", where.get(pid), now, now) for pid in pids])

        # the schedule, a few games with no start time
        run("INSERT INTO nba.games (game_id, game_date, season, home_team_id, away_team_id, status, start_time_et, "
            "season_type, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            [(gid, day, SEASON, home, away, "final" if day < as_of or gid in finished else "scheduled",
              None if r.random() < 0.05 else tip, "regular", now) for gid, day, home, away, tip in games])

        # box scores before the day, and the day's finished games (they count as played)
        cols = ", ".join(LINE_KEYS)
        run(f"INSERT INTO nba.player_game_stats (player_id, team_id, game_id, game_date, season, season_type, fpts, min, "
            f"{cols}, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,0,%s,{', '.join(['%s'] * len(LINE_KEYS))},%s,%s)",
            [(l.player_id, l.team, l.game_id, l.game_date, SEASON, "regular", int(l.minutes),
              *[int(v) for v in l.stats], now, now)
             for l in lines])

        # the preseason projections: ESPN's older, Court Vision's newer (the one read), a few minutes of 0
        rows = []
        for source, day in (("espn", date(2026, 10, 1)), ("cv", date(2026, 10, 10)), ("cv", date(2026, 10, 15))):
            for pid, minutes, gp, *line in season["priors"]:
                minutes = 0 if r.random() < 0.02 else minutes
                rows.append((pid, SEASON, source, day, minutes, None if gp is None else int(round(gp)), *line, now))
        run(f"INSERT INTO nba.player_projections (player_id, season, source, as_of_date, min, projected_gp, {cols}, "
            f"created_at) VALUES (%s,%s,%s,%s,%s,%s,{', '.join(['%s'] * len(LINE_KEYS))},%s)", rows)

        # where each player is now: the latest profiles run, in its own order, and a few from an older run
        profiles = [(pid, team, now - timedelta(minutes=r.randrange(0, 90))) for pid, team in on.items()]
        for pid in pids:
            if pid not in on:
                stale = r.choice(teams) if r.random() < 0.5 else None
                profiles.append((pid, stale, now - timedelta(hours=r.choice((7, 30)))))
        # his age from last season's row, or from his birthdate where he has none
        born, history = {}, []
        for pid, age in ages.items():
            if r.random() < 0.7:
                history.append((pid, "2025-26", f"Player {pid}", round(age - 1.0, 1), 50))
            else:
                born[pid] = date(2026, 10, 20) - timedelta(days=int(age * 365.25))
        run("INSERT INTO nba.player_profiles (player_id, team_id, updated_at, birthdate) VALUES (%s,%s,%s,%s)",
            [(pid, team, updated, born.get(pid)) for pid, team, updated in profiles])
        run("INSERT INTO nba.player_history (player_id, season, player_name, age, gp) VALUES (%s,%s,%s,%s,%s)", history)

        # the availability feed: an "out" for each player known out next, older and newer rows around it;
        # on a team whose game of the day is over, the report may already clear him for tomorrow's
        done = {team for gid, _day, home, away, _tip in games if gid in finished for team in (home, away)}
        rows, listed = [], []
        for pid, absent in known.items():
            back = day_of(absent["return_date"])
            if pid not in on or not (absent["out_next"] or back):
                continue
            day = as_of - timedelta(days=r.choice((0, 0, 1)))
            rows.append((pid, day, "out", back))
            if back:
                listed.append((pid, day, "espn_injuries", "out", back, datetime.combine(as_of, time(11), pytz.utc), 80))
            if r.random() < 0.3:
                rows.append((pid, day - timedelta(days=1), "questionable", None))
            if on[pid] in done and r.random() < 0.5:
                rows.append((pid, as_of + timedelta(days=1), "available", None))
        # a player with no current profile whose last line's team has finished for the day, out
        # tomorrow: only his line's team says he reads tomorrow's verdict
        latest: dict[int, tuple[tuple[date, str], str]] = {}
        for l in lines:
            at = (l.game_date, l.game_id)
            if l.player_id not in latest or at > latest[l.player_id][0]:
                latest[l.player_id] = (at, l.team)
        loose = sorted(pid for pid, (_at, team) in latest.items() if pid not in on and team in done)
        for pid in r.sample(loose, min(3, len(loose))):
            rows.append((pid, as_of + timedelta(days=1), "out", None))
        for pid in r.sample(sorted(on), 12):
            if any(row[0] == pid for row in rows):
                continue
            pick = r.random()
            if pick < 0.4:
                rows.append((pid, as_of - timedelta(days=3), "out", as_of + timedelta(days=4)))   # too old to count
            elif pick < 0.7:
                rows.append((pid, as_of - timedelta(days=1), "out", as_of - timedelta(days=1)))  # its return passed
                rows.append((pid, as_of, "available", None))                                     # and he is cleared
            else:
                rows.append((pid, as_of + timedelta(days=1), "out", None))                      # a later game's
        run("INSERT INTO nba.player_availability (player_id, game_date, verdict, expected_return) VALUES (%s,%s,%s,%s)",
            rows)
        # the day he is expected back is ESPN's list's to say
        run("INSERT INTO nba.availability_reports (player_id, game_date, source, status, expected_return, observed_at, "
            "confidence) VALUES (%s,%s,%s,%s,%s,%s,%s)", listed)

        # the other statuses: an adopted table and a newer one not adopted, and standing
        # verdicts around the day, some settled by a box score, some on a team whose game is over
        table = {"regular": {"questionable": 0.5722, "probable": 0.8605},
                 "other": {"questionable": 0.0773, "day_to_day": 0.04}}
        run("INSERT INTO nba.status_chances (fitted_on, since, until, dates, read, chances, samples, test_players, "
            "brier_fixed, brier_fitted, adopted) VALUES (%s,%s,%s,%s,'morning',%s::jsonb,'{}'::jsonb,%s,%s,%s,%s)",
            [(as_of - timedelta(days=1), as_of - timedelta(days=61), as_of - timedelta(days=2), 33,
              json.dumps(table), 133, 0.2868, 0.1742, True),
             (as_of, as_of - timedelta(days=60), as_of - timedelta(days=1), 34,
              json.dumps({"regular": {"questionable": 0.9}, "other": {"questionable": 0.9}}), 120, 0.2, 0.3, False)])
        taken = {row[0] for row in rows}
        free = [pid for pid in sorted(on) if pid not in taken]
        statuses = ("questionable", "questionable", "probable", "doubtful", "day_to_day", "available", "out")
        rows = []
        for pid in r.sample(free, min(60, len(free))):
            for back in sorted(r.sample((-3, -2, -1, 0, 1, 2), r.choice((1, 1, 2)))):
                day = as_of + timedelta(days=back)
                rows.append((pid, day, r.choice(statuses), back < 0 and r.random() < 0.3))
        run("INSERT INTO nba.player_availability (player_id, game_date, verdict, final) VALUES (%s,%s,%s,%s)", rows)

        # what each team's last game left behind: the box score's word on who sat it out, some of it still
        # the report's, ESPN fantasy's OUT carried into the next game, and that game's own report from half
        # the teams, a few of the players on it named available
        played: dict[str, date] = {}
        for gid, day, home, away, _tip in games:
            if day < as_of or gid in finished:
                for team in (home, away):
                    played[team] = max(day, played.get(team, day))
        coming: dict[str, date] = {}
        for _gid, day, home, away, _tip in games:
            for team in (home, away):
                if day >= as_of and day > played.get(team, date.min):
                    coming[team] = min(day, coming.get(team, day))
        there = {(l.player_id, l.game_date) for l in lines}
        reasons = ("INACTIVE_INJURY", "DNP_INJURY", "INACTIVE_COACH", "INACTIVE_GLEAGUE_TWOWAY", None)
        rows, reports = [], []
        filing = {team for team in sorted(coming) if r.random() < 0.5}
        for pid, team in sorted(on.items()):
            if team not in played or team not in coming:
                continue
            last, following = played[team], coming[team]
            if (pid, last) in there:
                if r.random() < 0.1:
                    rows.append((pid, last, r.choice(("available", "questionable")), "nba_boxscore", None, True))
            elif r.random() < 0.8:
                settled = r.random() < 0.8
                rows.append((pid, last, "out", "nba_boxscore" if settled else "nba_report",
                             r.choice(reasons) if settled else "Ankle", settled))
                if r.random() < 0.3:
                    rows.append((pid, following, "out", r.choice(("espn_fantasy", "espn_fantasy", "espn_injuries")), None, False))
            if team in filing and r.random() < 0.2:
                status = r.choice(("out", "questionable", "available"))
                reports.append((pid, following, "nba_report", status, 90))
                rows.append((pid, following, status, "nba_report", None, False))
            elif r.random() < 0.05:
                reports.append((pid, following, "espn_injuries", "out", 80))     # not the team's own report
        run("INSERT INTO nba.player_availability (player_id, game_date, verdict, decided_by, reason, final) "
            "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (player_id, game_date) DO NOTHING", rows)
        run("INSERT INTO nba.availability_reports (player_id, game_date, source, status, confidence) VALUES (%s,%s,%s,%s,%s)",
            reports)

        # preseason adjustments, season notes by hand and the analyst's
        rows = []
        for pid, absent in known.items():
            back = day_of(absent["return_date"])
            if absent["out_for_season"] and pid in on:
                rows.append((pid, "preseason", "injury_current", None, 0, None, None, None, None, None, now))
            elif back and r.random() < 0.3:
                rows.append((pid, "preseason", "injury_return", None, None, back + timedelta(days=2), None,
                             None, None, None, now))

        def note_row(n: dict, scope: str) -> tuple:
            minutes = None if n["minutes"] is None else min(max(n["minutes"], 0.0), 48.0)
            usage = None if n["usage"] is None else min(max(n["usage"], 0.01), 2.0)
            back = day_of(n["return_date"])
            if minutes is None and usage is None and n["games"] is None and back is None:
                minutes = 20.0
            depends = None if n["depends_on"] == n["player_id"] else n["depends_on"]
            return (n["player_id"], scope, KINDS[n["id"] % len(KINDS)], minutes, n["games"], back, usage,
                    day_of(n["until_date"]), depends, day_of(n["review_date"]),
                    utc(datetime.fromisoformat(n["written"])))

        rows += [note_row(n, "season") for n in morning["notes"]]
        rows += [note_row(n, "analyst") for n in {n["player_id"]: n for n in morning["analyst_notes"]}.values()]
        run("INSERT INTO nba.projection_adjustments (player_id, season, scope, kind, minutes, games, return_date, usage, "
            "until_date, depends_on_player_id, review_date, created_at, note, author) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'synthetic','engine_db_check')",
            [(pid, SEASON, scope, *rest) for pid, scope, *rest in rows])

    # the morning, asked of the engine and stored as the live-projection run does
    built = engine_client_from_settings().morning(SEASON, as_of, [ANALYST], inputs=True)
    if not built.available or built.read is None:
        sys.exit(f"the database is seeded, but the engine could not build the morning ({built.reason})")
    build = built.builds[ANALYST]
    stored = publish(built, ANALYST, SEASON, as_of, uuid.uuid4())
    print(f"{as_of}: {len(stored)} players stored, {built.read['lines']} box scores, {build['known_absences']} known "
          f"absences, {build['notes']} notes ({build['analyst_notes']} the analyst's), "
          f"{built.read['statuses']} with a status, on {built.coefficients}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: engine_db_check.py <the engine's tests/corpus folder, in the features repo>")
    sys.exit(main(Path(sys.argv[1])))
