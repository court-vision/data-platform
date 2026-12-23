"""
Seed a LOCAL database with a synthetic season and store one morning's live projection, for the
pricing engine's database check (the "Pricing engine service" plan, step 2).

    DATABASE_URL=postgresql://postgres@localhost:55432/cv python scripts/engine_db_check.py 45

The engine (features repo, `engine/`) reads its inputs from the same tables the morning build
reads and compares its rows with the stored ones. This script gives it something to read without
production data: it wipes the tables the build reads, fills them from the corpus script's seeded
season (`scripts/dump_engine_corpus.py`, on the real 2026-27 schedule) as of the morning of the
season's N-th game day, then builds that morning with the Python copy of the live model
(`load_inputs`, and from `fits/`: `with_analyst_notes`, `build_rows`) and stores it as the
`cv_live` snapshot (`store`). Since step
6a of "Facts in Python, processing in Rust" the pipeline stores the engine's own rows; this
script still stores the Python's, so the engine's reads and build are checked against a build
that is not its own. Then, in the features repo:

    ENGINE_TEST_DATABASE_URL=<the same url> cargo test --release --test postgres -- --ignored

What it writes exercises the reads: verdicts older than two days and newer ones that are not
"out", other statuses read through an adopted status table (a newer one not adopted, verdicts a box
score settled, verdicts for tomorrow), each team's last game as the box score settled it and the
injury reports of half the teams for their next one, preseason adjustments, notes by hand and the analyst's in every state, profiles from an
older run, games with no start time, an ESPN snapshot under the Court Vision one, and the day
half played (its first games final, their lines in, so they count as played, with tomorrow's
verdicts written ahead for some of their players).

It refuses any database that is not on this machine: it deletes rows.
"""

from __future__ import annotations

import json
import os
import random
import sys
import uuid
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

URL = os.environ.get("DATABASE_URL", "")
_host = urlparse(URL).hostname or ""
if not URL or _host not in ("localhost", "127.0.0.1", "::1") and not _host.startswith("/"):
    sys.exit("DATABASE_URL must name a database on this machine (localhost): this script deletes rows")
os.environ.setdefault("PIPELINE_API_TOKEN", "engine-db-check")
os.environ.setdefault("NBA_SEASON", "2026-27")

import pytz  # noqa: E402

import dump_engine_corpus as corpus  # noqa: E402
from db.base import db  # noqa: E402
from fits.live_projection_rows import build_rows, load_coefficients, morning_of, with_analyst_notes  # noqa: E402
from pipelines.live_projection import store  # noqa: E402
from services.live_projection_inputs import load_inputs  # noqa: E402
from services.live_projection_shapes import LINE_KEYS  # noqa: E402

SEASON = "2026-27"
SCHEDULE = "schedule_raw2026-2027.json"
SEED = 11
TABLES = (
    "nba.status_chances", "nba.player_projections", "nba.projection_adjustments", "nba.player_availability",
    "nba.availability_reports", "nba.player_history",
    "nba.player_profiles", "nba.player_game_stats", "nba.games", "nba.players", "nba.teams",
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


def main(day_index: int) -> int:
    games = corpus.regular_games(ROOT / "static" / SCHEDULE)
    season = corpus.simulate(games, SEED)
    r = random.Random(SEED * 7 + day_index)
    days = sorted({g[1] for g in games})
    as_of = days[day_index]
    # the day's first games are already final, their lines in the game log as the live run writes them
    today = [gid for gid, day, _h, _a, _tip in games if day == as_of]
    finished = frozenset(today[:len(today) // 2])
    extra = corpus.morning_inputs(season, games, as_of, SEED * 1000 + day_index, finished)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    pids = [p.pid for p in season["players"]]

    with db.atomic():
        db.execute_sql("TRUNCATE " + ", ".join(TABLES) + " CASCADE")
        teams = sorted(season["teams"])
        run("INSERT INTO nba.teams (id, name, conference, division, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s)",
            [(t, f"Team {t}", "East" if i % 2 else "West", "Div", now, now) for i, t in enumerate(teams)])
        # 7 and 9 stand for players a note depends on who never play; positions drawn on their own (one or
        # two letters, some none), so every other draw stays as it was
        where = random.Random(SEED * 7 + 1)
        run("INSERT INTO nba.players (id, name, name_normalized, position, created_at, updated_at) "
            "VALUES (%s,%s,%s,%s,%s,%s)",
            [(pid, f"Player {pid}", f"player {pid}", where.choice(corpus.POSITIONS), now, now)
             for pid in pids + [7, 9]])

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
              *[int(l.stats[k]) for k in LINE_KEYS], now, now)
             for l in season["lines"] if l.game_date < as_of or l.game_id in finished])

        # the preseason projections: ESPN's older, Court Vision's newer (the one read), a few minutes of 0
        priors = {p.pid: prior for p in season["players"] if (prior := p.prior(r)) is not None}
        rows = []
        for source, day in (("espn", date(2026, 10, 1)), ("cv", date(2026, 10, 10)), ("cv", date(2026, 10, 15))):
            for pid, p in priors.items():
                minutes = 0 if r.random() < 0.02 else p.minutes
                rows.append((pid, SEASON, source, day, minutes, None if p.games is None else int(round(p.games)),
                             *[p.per_game[k] for k in LINE_KEYS], now))
        run(f"INSERT INTO nba.player_projections (player_id, season, source, as_of_date, min, projected_gp, {cols}, "
            f"created_at) VALUES (%s,%s,%s,%s,%s,%s,{', '.join(['%s'] * len(LINE_KEYS))},%s)", rows)

        # where each player is now: the latest profiles run, in its own order, and a few from an older run
        on = dict(extra["teams"])
        rows = []
        for pid, team in extra["teams"]:
            rows.append((pid, team, now - timedelta(minutes=r.randrange(0, 90)), None))
        for pid in pids:
            if pid not in on:
                stale = r.choice(teams) if r.random() < 0.5 else None
                rows.append((pid, stale, now - timedelta(hours=r.choice((7, 30))), None))
        ages = {p.pid: p.age for p in season["players"] if p.age is not None}
        born = {}
        rows = [(pid, team, updated, None) for pid, team, updated, _ in rows]
        history = []
        for p in season["players"]:
            if p.age is None:
                continue
            if r.random() < 0.7:
                history.append((p.pid, "2025-26", f"Player {p.pid}", round(p.age - 1.0, 1), 50))
            else:
                born[p.pid] = date(2026, 10, 20) - timedelta(days=int(p.age * 365.25))
        rows = [(pid, team, updated, born.get(pid)) for pid, team, updated, _ in rows]
        run("INSERT INTO nba.player_profiles (player_id, team_id, updated_at, birthdate) VALUES (%s,%s,%s,%s)", rows)
        run("INSERT INTO nba.player_history (player_id, season, player_name, age, gp) VALUES (%s,%s,%s,%s,%s)", history)

        # the availability feed: an "out" for each player known out next, older and newer rows around it;
        # on a team whose game of the day is over, the report may already clear him for tomorrow's
        done = {team for gid, _day, home, away, _tip in games if gid in finished for team in (home, away)}
        rows = []
        for pid, a in extra["known"].items():
            if pid not in on or not (a.out_next or a.return_date):
                continue
            day = as_of - timedelta(days=r.choice((0, 0, 1)))
            rows.append((pid, day, "out", a.return_date))
            if r.random() < 0.3:
                rows.append((pid, day - timedelta(days=1), "questionable", None))
            if on[pid] in done and r.random() < 0.5:
                rows.append((pid, as_of + timedelta(days=1), "available", None))
        # a player with no current profile whose last line's team has finished for the day, out
        # tomorrow: only his line's team says he reads tomorrow's verdict (`teams_now`, both sides).
        # Its own random stream, so the rest of the seed stays as it was.
        latest: dict[int, tuple[tuple[date, str], str]] = {}
        for l in season["lines"]:
            if l.game_date >= as_of and l.game_id not in finished:
                continue
            at = (l.game_date, l.game_id)
            if l.player_id not in latest or at > latest[l.player_id][0]:
                latest[l.player_id] = (at, l.team)
        loose = sorted(pid for pid, (_at, team) in latest.items() if pid not in on and team in done)
        for pid in random.Random(SEED * 7 + 3).sample(loose, min(3, len(loose))):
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

        # the other statuses (step 8b): an adopted table and a newer one not adopted, and standing
        # verdicts around the day, some settled by a box score, some on a team whose game is over.
        # Their own random stream, so the rest of the seed stays as it was.
        st = random.Random(SEED * 7 + 5)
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
        for pid in st.sample(free, min(60, len(free))):
            for back in sorted(st.sample((-3, -2, -1, 0, 1, 2), st.choice((1, 1, 2)))):
                day = as_of + timedelta(days=back)
                rows.append((pid, day, st.choice(statuses), back < 0 and st.random() < 0.3))
        run("INSERT INTO nba.player_availability (player_id, game_date, verdict, final) VALUES (%s,%s,%s,%s)", rows)

        # what each team's last game left behind: the box score's word on who sat it out, some of it still
        # the report's, ESPN fantasy's OUT carried into the next game, and that game's own report from half
        # the teams, a few of the players on it named available. Its own random stream too.
        fd = random.Random(SEED * 7 + 9)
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
        there = {(l.player_id, l.game_date) for l in season["lines"]}
        reasons = ("INACTIVE_INJURY", "DNP_INJURY", "INACTIVE_COACH", "INACTIVE_GLEAGUE_TWOWAY", None)
        rows, reports = [], []
        filing = {team for team in sorted(coming) if fd.random() < 0.5}
        for pid, team in sorted(on.items()):
            if team not in played or team not in coming:
                continue
            last, following = played[team], coming[team]
            if (pid, last) in there:
                if fd.random() < 0.1:
                    rows.append((pid, last, fd.choice(("available", "questionable")), "nba_boxscore", None, True))
            elif fd.random() < 0.8:
                settled = fd.random() < 0.8
                rows.append((pid, last, "out", "nba_boxscore" if settled else "nba_report",
                             fd.choice(reasons) if settled else "Ankle", settled))
                if fd.random() < 0.3:
                    rows.append((pid, following, "out", fd.choice(("espn_fantasy", "espn_fantasy", "espn_injuries")), None, False))
            if team in filing and fd.random() < 0.2:
                status = fd.choice(("out", "questionable", "available"))
                reports.append((pid, following, "nba_report", status, 90))
                rows.append((pid, following, status, "nba_report", None, False))
            elif fd.random() < 0.05:
                reports.append((pid, following, "espn_injuries", "out", 80))     # not the team's own report
        run("INSERT INTO nba.player_availability (player_id, game_date, verdict, decided_by, reason, final) "
            "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (player_id, game_date) DO NOTHING", rows)
        run("INSERT INTO nba.availability_reports (player_id, game_date, source, status, confidence) VALUES (%s,%s,%s,%s,%s)",
            reports)

        # preseason adjustments, season notes by hand and the analyst's
        rows = []
        for pid, a in extra["known"].items():
            if a.out_for_season and pid in on:
                rows.append((pid, "preseason", "injury_current", None, 0, None, None, None, None, None, now))
            elif a.return_date and r.random() < 0.3:
                rows.append((pid, "preseason", "injury_return", None, None, a.return_date + timedelta(days=2), None,
                             None, None, None, now))

        def note_row(n, scope):
            minutes = None if n.minutes is None else min(max(n.minutes, 0.0), 48.0)
            usage = None if n.usage is None else min(max(n.usage, 0.01), 2.0)
            games_ = n.games
            if minutes is None and usage is None and games_ is None and n.return_date is None:
                minutes = 20.0
            depends = None if n.depends_on == n.player_id else n.depends_on
            return (n.player_id, scope, KINDS[n.id % len(KINDS)], minutes, games_, n.return_date, usage,
                    n.until_date, depends, n.review_date, utc(n.written))

        rows += [note_row(n, "season") for n in extra["notes"].values()]
        seen = set()
        for n in extra["analyst"]:
            if n.player_id not in seen:
                seen.add(n.player_id)
                rows.append(note_row(n, "analyst"))
        run("INSERT INTO nba.projection_adjustments (player_id, season, scope, kind, minutes, games, return_date, usage, "
            "until_date, depends_on_player_id, review_date, created_at, note, author) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'synthetic','engine_db_check')",
            [(pid, SEASON, scope, *rest) for pid, scope, *rest in rows])

    # the morning as the Python live model builds it
    inputs = load_inputs(SEASON, as_of)
    inputs, analyst = with_analyst_notes(inputs)
    coeffs = load_coefficients()
    morning = morning_of(inputs, coeffs, as_of)
    stored = build_rows(inputs, morning, coeffs, uuid.uuid4())
    store(stored, SEASON, as_of)
    print(f"{as_of}: {len(stored)} players stored, {len(inputs.lines)} box scores, {len(inputs.known)} known "
          f"absences, {len(inputs.notes)} notes ({analyst} the analyst's), {len(inputs.teams)} placed, {len(inputs.words)} with a "
          f"word on their next game ({sum(w.was_out for w in inputs.words.values())} out of the last, "
          f"{sum(w.filed for w in inputs.words.values())} on a team that has filed), {len(inputs.statuses)} with a status",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: engine_db_check.py <the season's game-day index, e.g. 45>")
    sys.exit(main(int(sys.argv[1])))
