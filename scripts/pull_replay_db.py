"""
Fill a LOCAL database with what the pricing engine's replay reads (features `engine/src/replay/`),
through the public query route: past seasons' box scores, games and player history, the NBA's old
injury reports, and this season's stored mornings.

    createdb cv_replay
    (cd ../backend && yoyo apply --batch --database postgresql://localhost/cv_replay ./migrations)
    DATABASE_URL=postgresql://localhost/cv_replay python scripts/pull_replay_db.py 2019 2026

The production database answers nobody outside Railway, and the replay is run away from the service
that prices players, so an idea for the model is tested on a copy. The two years are the first and
last seasons to replay, by the year they start in. Players' totals come for every season stored: a
preseason projection is built from the three before it, and its own numbers are fitted on them all
(`replay preseason`).

The route answers 30 calls a minute and 10,000 rows a call: eight seasons take about ten minutes.
A season that is over is read once (what was read is noted in the copy's own `public.replay_pulled`);
this one's is read again, so run it as often as wanted. It ends by naming what it had to leave out.

It refuses any database that is not on this machine: it deletes rows.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Callable, Iterator, Mapping, Optional, Sequence

import psycopg2
from psycopg2.extras import Json, execute_values

ROUTE = "https://api.courtvision.dev/v1/sqlmate/query"
LIMIT = 10_000
CALL_EVERY = 2.1            # seconds: the route's 30 a minute
HISTORY_FROM = 2012         # the first season of players' totals there is
WINDOW_DAYS = 28            # of box scores in one call: some 6,000 rows

LOCAL_HOSTS = ("", "localhost", "127.0.0.1", "::1")

Constraint = tuple[str, str, object]


def on_this_machine(dsn: Mapping[str, str]) -> bool:
    """Whether a connection's server is this machine, by what the driver made of it: an address can
    name another host behind its first part (`?host=`, `?hostaddr=`), and so can the PG* variables.
    Either can be a list, tried in turn, so every one of them must be here."""
    hosts, addresses = ((dsn.get(key) or "").split(",") for key in ("host", "hostaddr"))
    return all(h in LOCAL_HOSTS or h.startswith("/") for h in hosts) and all(a in LOCAL_HOSTS for a in addresses)


class Route:
    """The public query route, no faster than it allows."""

    def __init__(self) -> None:
        self._last = 0.0

    def rows(self, table: str, columns: Sequence[str], where: Sequence[Constraint] = (), *,
             optional: bool = False, newest: str = "", oldest: str = "") -> Optional[list[list[Any]]]:
        """The rows `where` leaves; with `newest` or `oldest`, the one row highest or lowest on that
        column. None: the route does not know an `optional` table."""
        options: dict[str, Any] = {"limit": LIMIT}
        if newest or oldest:
            options = {"limit": 1, "order_by": [
                {"table_name": table, "attribute": newest or oldest, "sort": "DESC" if newest else "ASC"}]}
        body = json.dumps({
            "query_params": [{
                "table": table,
                "attributes": [{"attribute": c, "alias": ""} for c in columns],
                "constraints": [{"attribute": a, "operator": op, "value": str(v)} for a, op, v in where],
            }],
            "options": options,
        }).encode()
        for attempt in range(6):
            time.sleep(max(0.0, self._last + CALL_EVERY - time.monotonic()))
            self._last = time.monotonic()
            request = urllib.request.Request(ROUTE, data=body, headers={
                "Content-Type": "application/json", "User-Agent": "replay-pull"})
            try:
                with urllib.request.urlopen(request, timeout=120) as answer:
                    said = json.load(answer)
            except urllib.error.HTTPError as e:
                if e.code == 429 or e.code >= 500:
                    time.sleep(5 * (attempt + 1))
                    continue
                if optional:
                    return None
                raise SystemExit(f"{table}: HTTP {e.code} {e.read()[:300]!r}")
            if said["status"]["status"] != "success":
                if optional:
                    return None
                raise SystemExit(f"{table}: {said['status']}")
            rows = said["table"]["rows"]
            if len(rows) >= LIMIT:
                raise SystemExit(f"{table} {list(where)}: more than {LIMIT} rows in one call, ask for less")
            return rows
        raise SystemExit(f"{table}: the route did not answer")


@dataclass(frozen=True)
class Part:
    """Rows to put in place of what a filter names in a table."""

    table: str
    where: Sequence[Constraint]
    columns: Mapping[str, str]      # name -> type
    rows: list[list[Any]]


class Copy:
    """The local copy: a table's columns, rows put in place of what a filter names, and what is whole."""

    def __init__(self, url: str) -> None:
        self._db = psycopg2.connect(url)
        if not on_this_machine(self._db.info.dsn_parameters):
            sys.exit("DATABASE_URL must name a database on this machine: this script deletes rows")
        with self._db, self._db.cursor() as cur:
            # rows come table by table: no foreign key is checked and no trigger fires
            cur.execute("SET session_replication_role = replica")
            cur.execute("CREATE TABLE IF NOT EXISTS public.replay_pulled (what text PRIMARY KEY)")

    def columns(self, table: str) -> dict[str, str]:
        with self._db, self._db.cursor() as cur:
            cur.execute(
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s "
                "AND table_name = %s AND is_generated = 'NEVER' ORDER BY ordinal_position", table.split("."))
            return dict(cur.fetchall())

    def whole(self, table: str, where: Sequence[Constraint]) -> bool:
        """Whether an earlier run read all of this, once nothing could be added to it. Rows alone do
        not say so: a season still being played leaves some too."""
        with self._db, self._db.cursor() as cur:
            cur.execute("SELECT 1 FROM public.replay_pulled WHERE what = %s", [self._name(table, where)])
            return cur.fetchone() is not None

    def replace(self, parts: Sequence[Part], *, whole: bool) -> None:
        """All of them or none; `whole`: nothing will be added to them later."""
        with self._db, self._db.cursor() as cur:
            for part in parts:
                as_json = {i for i, kind in enumerate(part.columns.values()) if kind in ("json", "jsonb")}
                values = [[Json(v) if i in as_json and v is not None else v for i, v in enumerate(row)]
                          for row in part.rows]
                cur.execute(f"DELETE FROM {part.table}{self._sql(part.where)}", [v for *_, v in part.where])
                if values:
                    execute_values(cur, f"INSERT INTO {part.table} ({', '.join(part.columns)}) "
                                        "OVERRIDING SYSTEM VALUE VALUES %s", values, page_size=1000)
                if whole:
                    cur.execute("INSERT INTO public.replay_pulled VALUES (%s) ON CONFLICT DO NOTHING",
                                [self._name(part.table, part.where)])

    @staticmethod
    def _name(table: str, where: Sequence[Constraint]) -> str:
        return " ".join([table, *(f"{a} {op} {v}" for a, op, v in where)])

    @staticmethod
    def _sql(where: Sequence[Constraint]) -> str:
        return " WHERE " + " AND ".join(f"{a} {op} %s" for a, op, _ in where) if where else ""


def label(start: int) -> str:
    return f"{start}-{(start + 1) % 100:02d}"


def season_ends(start: int) -> date:
    """The last day a season's rows can be of: the bubble's ran into October."""
    return date(start + 1, 10, 11)


def windows(start: int, today: date) -> Iterator[tuple[date, date]]:
    """A season in calls of `WINDOW_DAYS`, from October to the October after."""
    day, last = date(start, 10, 12), min(season_ends(start), today)
    while day <= last:
        until = min(day + timedelta(days=WINDOW_DAYS - 1), last)
        yield day, until
        day = until + timedelta(days=1)


def plan(first: int, last: int, today: date) -> Iterator[tuple[str, list[Constraint], bool]]:
    """Every call to make: (table, filter, whether nothing will be added to it: read once)."""
    current = label(last)
    yield "nba.players", [], False
    yield "nba.teams", [], True
    yield "nba.player_profiles", [], False
    for start in range(HISTORY_FROM, last):
        yield "nba.player_history", [("season", "=", label(start))], season_ends(start) < today
    for start in range(first, last + 1):
        done = season_ends(start) < today
        yield "nba.games", [("season", "=", label(start))], done
        for since, until in windows(start, today):
            yield "nba.player_game_stats", [("game_date", ">=", since), ("game_date", "<=", until)], done
            yield "nba.injury_reports", [("report_day", ">=", since), ("report_day", "<=", until)], done
            yield "nba.injury_report_lines", [("report_day", ">=", since), ("report_day", "<=", until)], done
    yield "nba.status_chances", [], False
    yield "nba.projection_adjustments", [("season", "=", current)], False
    for since, until in windows(last, today):
        yield "nba.player_availability", [("game_date", ">=", since), ("game_date", "<=", until)], False


INPUTS = "nba.morning_inputs"

# Not in every database yet: what a route that does not know the table can't give is left alone
NEW = {"nba.injury_reports", "nba.injury_report_lines", INPUTS}


def main() -> None:
    url = os.environ.get("DATABASE_URL", "")
    if not url:
        sys.exit("DATABASE_URL must name a database on this machine: this script deletes rows")
    first, last = int(sys.argv[1]), int(sys.argv[2])
    today = date.today()
    route, copy = Route(), Copy(url)
    left_out: dict[str, str] = {}

    def read(table: str, where: list[Constraint]) -> Optional[Part]:
        columns = copy.columns(table)
        if not columns:
            left_out[table] = "not in this copy: apply the backend's migrations to it"
            return None
        rows = route.rows(table, list(columns), where, optional=table in NEW)
        if rows is None:
            left_out[table] = "the route does not know it yet"
            return None
        return Part(table, where, columns, rows)

    def pull(table: str, where: list[Constraint], whole: bool) -> Optional[int]:
        if whole and copy.whole(table, where):
            return None
        part = read(table, where)
        if part is None:
            return None
        copy.replace([part], whole=whole)
        return len(part.rows)

    total: dict[str, int] = {}
    for table, where, whole in plan(first, last, today):
        got = pull(table, where, whole)
        if got is not None:
            total[table] = total.get(table, 0) + got
            print(table, *[f"{a} {op} {v}" for a, op, v in where], got, flush=True)

    # This season: the preseason projection the mornings are built on, and each morning as it was
    # stored. A day's is final once the day is over (a note saved replaces it)
    season = ("season", "=", label(last))
    newest = route.rows("nba.player_projections", ["as_of_date"], [season, ("source", "=", "cv")], newest="as_of_date")
    if newest:
        pull("nba.player_projections", [season, ("source", "=", "cv"), ("as_of_date", "=", newest[0][0])], False)
    first_stored = route.rows("nba.player_projections", ["as_of_date"], [season, ("source", "=", "cv_live")],
                              oldest="as_of_date")
    day = date.fromisoformat(first_stored[0][0]) if first_stored else today + timedelta(days=1)
    while day <= today:
        whole = day < today - timedelta(days=1)
        stored = [season, ("source", "=", "cv_live"), ("as_of_date", "=", day)]
        if not (whole and copy.whole("nba.player_projections", stored)):
            built_from = [season, ("as_of_date", "=", day)]
            rows, inputs = morning(read, stored, built_from)
            if rows is not None:
                parts = [rows]
                if copy.columns(INPUTS):        # what is there of another run goes, even with nothing to put in its place
                    parts.append(inputs or Part(INPUTS, built_from, {}, []))
                copy.replace(parts, whole=whole and inputs is not None)
                print("stored morning", day, len(rows.rows), "with" if inputs and inputs.rows else "without",
                      "what it was built from", flush=True)
        day += timedelta(days=1)
    pull("nba.model_scores", [season], False)
    print(total)
    for table, why in left_out.items():
        print(f"LEFT OUT: {table} ({why})")


def morning(read: Callable[[str, list[Constraint]], Optional[Part]], stored: list[Constraint],
            built_from: list[Constraint]) -> tuple[Optional[Part], Optional[Part]]:
    """A stored morning's rows, and what they were built from: none for a morning from before the
    inputs were kept. They are two calls, and the morning may be built again between them, so both
    must be of one run. None for the inputs: they could not be had this time, so ask again another."""
    rows = None
    for _ in range(3):
        inputs, rows = read(INPUTS, built_from), read("nba.player_projections", stored)
        if rows is None or inputs is None or not inputs.rows or runs(rows) == runs(inputs):
            return rows, inputs
    return rows, None


def runs(part: Part) -> set[Any]:
    """The runs that stored these rows."""
    at = list(part.columns).index("pipeline_run_id")
    return {row[at] for row in part.rows}


if __name__ == "__main__":
    main()
