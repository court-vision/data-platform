"""
Write the pricing engine's parity corpus: mornings the Rust `engine` crate in the features repo
must price exactly as this repo's live projection does (the "Pricing engine service" plan, step 1).

Each morning goes through the Python live model as the `live_projection` pipeline ran it, once
its inputs were loaded, until the engine's own rows became the ones stored (step 6a of "Facts in
Python, processing in Rust"): `noted_inputs` (services.live_projection_inputs) and
`with_analyst_notes`, then `build_morning`, `project` and `build_rows` (the Python copy of the
model, which since step 6c lives outside the service in `fits/`). The copy is what the offline
coefficient fits measure, so this corpus is what keeps the engine and the fits on one model:
remake it whenever the copy or the engine changes, and it is never frozen. What it
records is every input at that boundary and every row that build stores, so the database reads
themselves are not part of this check: the engine's own reads are checked against this repo's on
a seeded database (`scripts/engine_db_check.py`).

The seasons are seeded and synthetic, on the NBA's real regular-season schedules
(`static/schedule_raw*.json`), so nothing here reads a database. Each one has injuries short and
long, players out from opening night, rest nights, zero-minute lines, trades (some since a
player's last game), late signings who have not played, players with no projection or no
projected games, verdicts and return dates, and season notes by hand and from the analyst with
every part and every way of ending. Mornings run from the second day of the season to the day
after its last game, under the fitted coefficients and under a variant with the fitted switches
off (`flat`).

Files, all in the output directory:

- `coefficients.json`: the coefficient documents the mornings name (`live` is
  `static/live_projection_coefficients.json` as committed);
- `season_<name>.json.gz`: one season's box scores (every regular-season game), projections,
  ages, positions and schedule;
- `mornings.jsonl.gz`: one morning a line: its season and date, the inputs that are not the
  season's (who is on which team, verdicts and return dates, standing statuses with their fitted
  chances and the table they came from, notes, last tips), and `expected`,
  each row as `build_rows` makes it (less `pipeline_run_id`) with his unrounded expected games, minutes and line beside it.

    python scripts/dump_engine_corpus.py ../features/engine/tests/corpus/

Run it under Python 3.12, the version the pipeline runs on: its `sum` of floats is compensated
(Neumaier), and the engine does the same. Re-run it when the live projection changes, and commit
the new files with the Rust change that matches it (`features/engine/tests/corpus.rs`).
"""

from __future__ import annotations

import gzip
import io
import json
import os
import random
import sys
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Settings load on import; nothing here touches a database or a service.
os.environ.setdefault("DATABASE_URL", "postgresql://cv:cv@localhost:5432/cv_test")
os.environ.setdefault("PIPELINE_API_TOKEN", "corpus")

import fits.live_projection_rows as live_rows  # noqa: E402
from fits.live_projection_model import Coefficients, project  # noqa: E402
from fits.live_projection_rows import build_rows, morning_of, with_analyst_notes  # noqa: E402
from services.live_notes import Note  # noqa: E402
from services.live_projection_inputs import DEFAULT_TIP, LiveInputs, noted_inputs  # noqa: E402
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior, Word  # noqa: E402

if sys.version_info[:2] != (3, 12):
    sys.exit("run this under Python 3.12, the pipeline's version (its float sum is the one the engine matches)")

# name, schedule file, NBA season label, seed
SEASONS = (
    ("a", "schedule_raw2026-2027.json", "2026-27", 11),
    ("b", "schedule_raw2025-2026.json", "2025-26", 23),
)
# days after opening night; -1 is the season's last game day, -2 the day after it
MORNINGS = (1, 6, 13, 24, 45, 71, 104, 141, -1, -2)
# nba.players.position as it reads: most players one or two letters, some none
POSITIONS = ("G", "G", "G", "F", "F", "F", "C", "C", "G-F", "F-G", "F-C", "C-F", None)
# (season, offset) mornings also run under the flat coefficients, and ones run without the analyst
FLAT = {("a", 24), ("b", 104)}
NO_ANALYST = {("a", 6), ("b", 45)}
# (season, offset) days also priced mid-day, with this many of the day's games already final (their
# lines in the game log): the day's first half, all but its last game, and a last game day all done
MIDDAY = {("a", 24): 0.5, ("b", 71): -1, ("a", -1): 1.0}
# The adopted status table the mornings name (`+status-<id>` in each row's version), and the mornings
# priced with none adopted (`+status-fixed`); the chances standing verdicts draw from (None: a status
# with none)
STATUS_TABLE = 7
NO_STATUS_TABLE = {("a", 1), ("b", 141)}
STATUS_CHANCES = (0.04, 0.0773, 0.5722, 0.8605, None)


# ---- the schedule -------------------------------------------------------------------------------


def regular_games(path: Path) -> list[tuple[str, date, str, str, time]]:
    """(game id, day, home, away, tip ET) for every regular-season game, in order."""
    doc = json.loads(path.read_text())
    out = []
    for day in doc["leagueSchedule"]["gameDates"]:
        for g in day["games"]:
            if not g["gameId"].startswith("002"):
                continue
            home, away = g["homeTeam"]["teamTricode"], g["awayTeam"]["teamTricode"]
            if not home or not away:
                continue
            when = datetime.fromisoformat(g["gameDateTimeEst"].replace("Z", ""))
            out.append((g["gameId"], date.fromisoformat(g["gameDateEst"][:10]), home, away, when.time()))
    return sorted(out, key=lambda g: (g[1], g[0]))


# ---- a synthetic season ---------------------------------------------------------------------------

# minutes a night, by roster slot
SLOTS = (34, 33, 31, 30, 29, 26, 23, 21, 19, 15, 12, 10, 7, 5, 3)


class Player:
    def __init__(self, pid: int, team: str, slot: int, r: random.Random):
        self.pid = pid
        self.team = team
        self.mu = max(SLOTS[slot] + r.gauss(0, 2.5), 2.0)
        big = r.random() < 0.35
        self.rate = {
            "reb": r.uniform(0.25, 0.42) if big else r.uniform(0.1, 0.22),
            "ast": r.uniform(0.03, 0.12) if big else r.uniform(0.06, 0.3),
            "stl": r.uniform(0.015, 0.05),
            "blk": r.uniform(0.03, 0.09) if big else r.uniform(0.004, 0.03),
            "tov": r.uniform(0.04, 0.1),
            "fga": r.uniform(0.25, 0.65),
            "fta": r.uniform(0.04, 0.25),
        }
        self.three_share = r.uniform(0.0, 0.15) if big else r.uniform(0.25, 0.6)
        self.pct = {"fg2": r.uniform(0.44, 0.64), "fg3": r.uniform(0.28, 0.42), "ft": r.uniform(0.55, 0.92)}
        self.age: Optional[float] = None if r.random() < 0.06 else round(r.uniform(19.2, 37.5), 3)
        self.out_until: Optional[int] = None      # game index of his team's he is back for (None: healthy)
        self.season_over = False
        self.debut_after: Optional[int] = None    # team games he misses from opening night

    def line(self, minutes: int, r: random.Random) -> dict[str, float]:
        def count(lam: float) -> int:
            return max(0, int(round(r.gauss(lam, max(lam, 0.01) ** 0.5))))

        fga = count(self.rate["fga"] * minutes)
        fg3a = min(fga, count(fga * self.three_share))
        fg2a = fga - fg3a
        fg2m = sum(1 for _ in range(fg2a) if r.random() < self.pct["fg2"])
        fg3m = sum(1 for _ in range(fg3a) if r.random() < self.pct["fg3"])
        fta = count(self.rate["fta"] * minutes)
        ftm = sum(1 for _ in range(fta) if r.random() < self.pct["ft"])
        out = {k: float(count(self.rate[k] * minutes)) for k in ("reb", "ast", "stl", "blk", "tov")}
        out.update(fgm=float(fg2m + fg3m), fga=float(fga), fg3m=float(fg3m), fg3a=float(fg3a),
                   ftm=float(ftm), fta=float(fta), pts=float(2 * fg2m + 3 * fg3m + ftm))
        return out

    def prior(self, r: random.Random) -> Optional[Prior]:
        """His preseason projection: most players have one, some without projected games."""
        if r.random() < 0.08:
            return None
        minutes = round(max(self.mu * r.uniform(0.8, 1.2), 0.5), 2)
        games = None if r.random() < 0.1 else round(82 * r.uniform(0.45, 1.0), 1)
        line = self.line(int(round(minutes)), r)
        per_game = {k: round(v * r.uniform(0.85, 1.15), 2) for k, v in line.items()}
        per_game["pts"] = round(2 * (per_game["fgm"] - per_game["fg3m"]) + 3 * per_game["fg3m"] + per_game["ftm"], 2)
        return Prior(minutes=minutes, games=games, per_game=per_game)


def simulate(games: list, seed: int) -> dict[str, Any]:
    """A season of box scores on `games`, with what happened to whom along the way."""
    r = random.Random(seed)
    teams = sorted({g[2] for g in games} | {g[3] for g in games})
    pid = 1_000 + seed * 10_000
    players: list[Player] = []
    roster: dict[str, list[Player]] = {}
    for team in teams:
        roster[team] = []
        for slot in range(len(SLOTS)):
            pid += 1
            p = Player(pid, team, slot, r)
            roll = r.random()
            if roll < 0.03:
                p.debut_after = r.choice((3, 8, 15, 30, 60))
            elif roll < 0.045:
                p.debut_after = 10_000      # never plays
            players.append(p)
            roster[team].append(p)

    # late signings: on a roster from a day of the season on, some never playing
    days = sorted({g[1] for g in games})
    signings: dict[date, list[tuple[Player, str]]] = {}
    for _ in range(14):
        pid += 1
        team = r.choice(teams)
        p = Player(pid, team, r.randrange(9, len(SLOTS)), r)
        players.append(p)
        signings.setdefault(days[r.randrange(5, len(days) - 5)], []).append((p, team))

    # trades: on a day, two players swap teams
    trades: dict[date, list[tuple[Player, Player]]] = {}
    for _ in range(10):
        day = days[r.randrange(10, len(days) - 10)]
        a, b = r.sample(teams, 2)
        trades.setdefault(day, []).append((r.choice(roster[a][:12]), r.choice(roster[b][:12])))

    played: dict[str, int] = {t: 0 for t in teams}      # team games so far
    lines: list[BoxLine] = []
    moves: list[tuple[date, int, Optional[str]]] = []   # (from day, player, team): where he is
    for p in players[: len(teams) * len(SLOTS)]:
        moves.append((date.min, p.pid, p.team))
    injuries: list[tuple[date, int, Optional[int]]] = []  # (day hurt, player, his team's game he is back for)
    by_day: dict[date, list] = {}
    for g in games:
        by_day.setdefault(g[1], []).append(g)
    for day in days:
        for p, team in signings.get(day, []):
            roster[team].append(p)
            p.team = team
            p.debut_after = played[team] + (r.choice((0, 0, 2, 10_000)))
            moves.append((day, p.pid, team))
        for a, b in trades.get(day, []):
            if a.team == b.team or a not in roster[a.team] or b not in roster[b.team]:
                continue
            roster[a.team].remove(a)
            roster[b.team].remove(b)
            a.team, b.team = b.team, a.team
            roster[a.team].append(a)
            roster[b.team].append(b)
            moves.append((day, a.pid, a.team))
            moves.append((day, b.pid, b.team))
        for game_id, _day, home, away, _tip in by_day[day]:
            for team in (home, away):
                n = played[team]
                available = []
                for p in roster[team]:
                    if p.season_over or (p.debut_after is not None and n < p.debut_after):
                        continue
                    if p.out_until is not None and n < p.out_until:
                        continue
                    p.out_until = None
                    if r.random() < 0.015:          # rest, or a late scratch
                        continue
                    available.append(p)
                missing = sum(p.mu for p in roster[team] if p not in available)
                for p in available:
                    minutes = p.mu + min(missing, 60.0) * r.uniform(0.0, 0.12) + r.gauss(0, 4.0)
                    minutes = int(round(min(max(minutes, 0.0), 46.0)))
                    if p.mu < 8 and r.random() < 0.25:
                        minutes = 0                 # in the box score, no minutes
                    elif p.mu < 12 and r.random() < 0.3:
                        continue                    # did not play
                    lines.append(BoxLine(player_id=p.pid, team=team, game_id=game_id, game_date=day,
                                         minutes=float(minutes), stats=p.line(minutes, r)))
                    if r.random() < 0.022:
                        roll = r.random()
                        if roll < 0.08:
                            p.season_over = True
                            injuries.append((day, p.pid, None))
                        else:
                            back = n + 1 + r.choice((1, 1, 2, 3, 4, 6, 9, 14, 22))
                            p.out_until = back
                            injuries.append((day, p.pid, back))
                played[team] = n + 1
    return {"teams": teams, "players": players, "lines": lines, "moves": moves, "injuries": injuries, "r": r}


# ---- one morning's inputs ---------------------------------------------------------------------------


def team_on(moves: list, pid: int, as_of: date) -> Optional[str]:
    team = None
    for day, who, where in moves:
        if who == pid and day < as_of:
            team = where
    return team


def morning_inputs(season: dict, games: list, as_of: date, seed: int,
                   finished: frozenset[str] = frozenset()) -> dict[str, Any]:
    """Who is where, verdicts, return dates, notes and last tips on the morning of `as_of`, or later
    that day once the games in `finished` are final."""
    r = random.Random(seed)
    lines = [l for l in season["lines"] if l.game_date < as_of or l.game_id in finished]
    played = {l.player_id for l in lines}
    pids = [p.pid for p in season["players"]]

    # where each player is now (the latest profiles run): a few missing, in no particular order
    teams = [(pid, team_on(season["moves"], pid, as_of)) for pid in pids]
    teams = [(pid, team) for pid, team in teams if team and r.random() > 0.04]
    r.shuffle(teams)

    # each team's games from the morning on, and its game days
    team_days: dict[str, list[date]] = {}
    for _gid, day, home, away, _tip in games:
        for team in (home, away):
            team_days.setdefault(team, []).append(day)

    def nth_game_day(team: str, k: int) -> Optional[date]:
        days = team_days.get(team, [])
        return days[k] if 0 <= k < len(days) else None

    # verdicts: the availability feed's "out" rows, and curated return dates and seasons written off
    known: dict[int, Availability] = {}
    for day, pid, back in season["injuries"]:
        if day >= as_of or r.random() < 0.25:
            continue
        team = team_on(season["moves"], pid, as_of)
        if team is None:
            continue
        if back is None:
            if r.random() < 0.5:
                known[pid] = Availability(out_next=r.random() < 0.7, out_for_season=pid not in played)
            continue
        back_day = nth_game_day(team, back)
        if back_day is None or back_day < as_of:
            continue
        roll = r.random()
        known[pid] = Availability(
            out_next=roll < 0.8,
            return_date=back_day if roll < 0.55 else (back_day + timedelta(days=r.choice((-3, 2, 6))) if roll < 0.65 else None),
        )
    # a season written off before his first game (a preseason adjustment of no games)
    for p in season["players"]:
        if p.debut_after is not None and p.pid not in played and r.random() < 0.5:
            known.setdefault(p.pid, Availability(out_for_season=True))
    # late scratches of healthy players, a passed return date, and players the morning will not have
    for pid in r.sample(sorted(played), min(6, len(played))):
        known.setdefault(pid, Availability(out_next=True))
    for pid in r.sample(sorted(played), min(2, len(played))):
        known.setdefault(pid, Availability(out_next=False, return_date=as_of - timedelta(days=2), out_now=True))
    known.setdefault(9, Availability(out_next=True))

    # each player's last tip before the morning, Eastern
    tips = {gid: tip for gid, _day, _h, _a, tip in games}
    latest: dict[int, tuple[date, str]] = {}
    for l in lines:
        have = latest.get(l.player_id)
        if have is None or l.game_date > have[0]:
            latest[l.player_id] = (l.game_date, l.game_id)
    last_played = {
        pid: datetime.combine(day, tips.get(gid) or DEFAULT_TIP) if r.random() > 0.05 else datetime.combine(day, DEFAULT_TIP)
        for pid, (day, gid) in latest.items()
    }

    notes = {}
    analyst = []
    next_id = [seed % 1000 * 100]

    def note(pid: int) -> Note:
        next_id[0] += 1
        back = last_played.get(pid)
        if back is not None and r.random() < 0.35:
            written = back - timedelta(hours=r.choice((1, 20)))      # before his last game: spent
        else:
            written = datetime.combine(as_of - timedelta(days=r.choice((0, 1, 3))), time(r.randrange(8, 23), r.choice((0, 17, 45))))
        kind = r.choice(("injury", "role", "rotation", "rest"))
        games_part = r.random()
        return_date = None
        games = None
        if games_part < 0.3:
            return_date = as_of + timedelta(days=r.choice((-4, 1, 3, 9, 20)))
        elif games_part < 0.4:
            games = 0
        elif games_part < 0.45:
            games = r.choice((5, 40))
        minutes = usage = until = depends = None
        role_part = r.random()
        if role_part < 0.6:
            if r.random() < 0.75:
                minutes = round(r.uniform(8.0, 38.0), 1)
            if minutes is None or r.random() < 0.5:
                usage = round(r.uniform(0.8, 1.3), 2)
            if r.random() < 0.4:
                until = as_of + timedelta(days=r.choice((-2, 0, 5, 15, 40)))
            team = team_on(season["moves"], pid, as_of)
            mates = [q for q, t in teams if t == team and q != pid]
            dep = r.random()
            if dep < 0.35 and mates:
                depends = r.choice(mates)
            elif dep < 0.45:
                depends = r.choice(pids)
            elif dep < 0.5:
                depends = 7
        review = as_of + timedelta(days=r.choice((-1, 0, 4, 14)))
        return Note(id=next_id[0], player_id=pid, kind=kind, written=written, review_date=review, minutes=minutes,
                    usage=usage, games=games, return_date=return_date, until_date=until, depends_on=depends)

    hurt = [pid for _d, pid, _b in season["injuries"] if pid in played]
    candidates = sorted(set(r.sample(sorted(played), min(14, len(played))) + hurt[-6:]))
    for pid in candidates:
        notes[pid] = note(pid)
    for pid in r.sample(pids, 3):         # notes on players who may not be in the morning at all
        notes.setdefault(pid, note(pid))
    # the analyst's: some on players with a note by hand, in force or not, some on their own
    for pid in r.sample(sorted(notes), min(6, len(notes))) + r.sample(sorted(played), min(8, len(played))):
        analyst.append(note(pid))

    # standing verdicts with the fitted chance behind each (step 8b): one or two of the days around
    # the morning, some with no chance. Drawn on their own, so every draw above stays as it was.
    st = random.Random(seed * 13 + 5)
    statuses: dict[int, tuple[tuple[date, Optional[float]], ...]] = {}
    for pid in st.sample(sorted(pid for pid, _team in teams), min(40, len(teams))):
        found = tuple((as_of + timedelta(days=back), st.choice(STATUS_CHANCES))
                      for back in sorted(st.sample((-2, -1, 0, 1, 2, 3), st.choice((1, 1, 2)))))
        if any(chance is not None for _day, chance in found):
            statuses[pid] = found

    # what the injury reports say of each player's next game (step 9 of the fit), whatever else is known of
    # him: most teams followed, half of them filed. Drawn on their own too.
    wr = random.Random(seed * 13 + 7)
    filed = {team: wr.random() < 0.5 for team in sorted(set(season["teams"])) if wr.random() < 0.9}
    words = {
        pid: Word(was_out=wr.random() < (0.7 if pid in known else 0.2), filed=filed[team], available=wr.random() < 0.1)
        for pid, team in teams if team in filed
    }
    return {"teams": teams, "known": known, "notes": notes, "analyst": analyst, "last_played": last_played,
            "statuses": statuses, "words": words}


# ---- the pipeline's own steps --------------------------------------------------------------------------


def priced(inputs: LiveInputs, analyst: list[Note], analyst_live: bool, coeffs: Coefficients) -> tuple[list[dict], dict]:
    """The Python build from its inputs on: the rows it stores, and its projections."""
    if analyst_live:
        real = live_rows.ProjectionAdjustment, live_rows.note_of
        live_rows.ProjectionAdjustment = type("Rows", (), {"active_for": staticmethod(lambda *_a, **_k: analyst)})
        live_rows.note_of = lambda record: record
        try:
            inputs, _count = with_analyst_notes(inputs)
        finally:
            live_rows.ProjectionAdjustment, live_rows.note_of = real
    morning = morning_of(inputs, coeffs)
    rows = build_rows(inputs, morning, coeffs, None)
    projections = project(morning, coeffs, inputs.known, inputs.role_notes, inputs.statuses, inputs.words)
    return rows, projections


# ---- writing ----------------------------------------------------------------------------------------------


def iso(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(type(value))


def availability(a: Availability) -> dict:
    return {"out_next": a.out_next, "return_date": a.return_date, "out_for_season": a.out_for_season, "out_now": a.out_now}


def note_json(n: Note) -> dict:
    return {"id": n.id, "player_id": n.player_id, "kind": n.kind, "written": n.written, "review_date": n.review_date,
            "minutes": n.minutes, "usage": n.usage, "games": n.games, "return_date": n.return_date,
            "until_date": n.until_date, "depends_on": n.depends_on}


def flat_coefficients(doc: dict) -> dict:
    """The fitted document with every switch the model tests for off."""
    out = json.loads(json.dumps(doc))
    out["version"] = "flat"
    out["minutes"].update(half_life=0.0, situation_slope=0.0, own_slope_ridge=0.0, position_lift=0.0)
    out["minutes"].pop("near_slope", None)
    out["minutes"].pop("near_half_life", None)
    out["minutes"].pop("near_prior_games", None)
    out["minutes"].pop("near_prior_half_life", None)
    out["minutes"].pop("return", None)
    out["usage_slope"] = 0.0
    out["development"] = {}
    out.pop("near_rates", None)
    out["games"].pop("role", None)
    out["games"].pop("words", None)
    out["games"].pop("second_nights", None)
    return out


def gz(path: Path) -> io.TextIOWrapper:
    """A gzipped text file with no timestamp in it, so the same corpus is the same bytes."""
    return io.TextIOWrapper(gzip.GzipFile(path, "wb", compresslevel=9, mtime=0), encoding="utf-8")


def main(out_dir: str) -> int:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    fitted = json.loads((ROOT / "static" / "live_projection_coefficients.json").read_text())
    docs = {"live": fitted, "flat": flat_coefficients(fitted)}
    coeffs = {name: Coefficients.from_json(doc) for name, doc in docs.items()}
    (out / "coefficients.json").write_text(json.dumps(docs, indent=1) + "\n")

    count = rows_total = 0
    with gz(out / "mornings.jsonl.gz") as mornings:
        for name, schedule, label, seed in SEASONS:
            games = regular_games(ROOT / "static" / schedule)
            season = simulate(games, seed)
            r = season["r"]
            priors = {p.pid: prior for p in season["players"] if (prior := p.prior(r)) is not None}
            ages = {p.pid: p.age for p in season["players"] if p.age is not None}
            # drawn apart from the season, so adding them left its box scores as they were
            where = random.Random(seed * 7 + 1)
            positions = {p.pid: pos for p in season["players"] if (pos := where.choice(POSITIONS)) is not None}
            with gz(out / f"season_{name}.json.gz") as f:
                json.dump({
                    "season": label,
                    "lines": [[l.player_id, l.team, l.game_id, l.game_date, l.minutes, *[l.stats[k] for k in LINE_KEYS]]
                              for l in season["lines"]],
                    "priors": [[pid, p.minutes, p.games, *[p.per_game[k] for k in LINE_KEYS]] for pid, p in priors.items()],
                    "ages": [[pid, age] for pid, age in ages.items()],
                    "positions": [[pid, pos] for pid, pos in positions.items()],
                    "games": [[gid, day, home, away] for gid, day, home, away, _tip in games],
                }, f, default=iso, separators=(",", ":"))

            days = sorted({g[1] for g in games})
            runs = [(offset, None) for offset in MORNINGS] + [(offset, share) for (which, offset), share in MIDDAY.items() if which == name]
            for offset, share in runs:
                as_of = days[offset] if offset >= 0 else (days[-1] if offset == -1 else days[-1] + timedelta(days=1))
                finished: frozenset[str] = frozenset()
                if share is not None:
                    today = [gid for gid, day, _h, _a, _tip in games if day == as_of]
                    finished = frozenset(today[:len(today) - 1] if share < 0 else today[:round(len(today) * share)])
                extra = morning_inputs(season, games, as_of, seed * 1000 + (offset % 1000), finished)
                table = None if (name, offset) in NO_STATUS_TABLE else STATUS_TABLE
                ahead: dict[str, list[date]] = {}
                for _gid, day, home, away, _tip in games:
                    if day >= as_of:
                        for team in (home, away):
                            ahead.setdefault(team, []).append(day)
                inputs = LiveInputs(
                    season=label, as_of=as_of,
                    lines=[l for l in season["lines"] if l.game_date < as_of or l.game_id in finished],
                    ahead={t: sorted(d) for t, d in ahead.items()}, priors=priors, prior_source="cv",
                    prior_as_of=date(as_of.year if as_of.month > 9 else as_of.year - 1, 10, 15),
                    teams=dict(extra["teams"]), ages=ages, positions=positions, known_before_notes=extra["known"],
                    last_played=extra["last_played"], finished=finished,
                    statuses=extra["statuses"], status_table=table, words=extra["words"],
                    **noted_inputs(extra["known"], extra["notes"], as_of, extra["last_played"]),
                )
                midday = "" if share is None else f"/after-{len(finished)}-games"
                for coeff_name in ("live", "flat") if (name, offset) in FLAT and share is None else ("live",):
                    analyst_live = (name, offset) not in NO_ANALYST
                    rows, projections = priced(replace(inputs), extra["analyst"], analyst_live, coeffs[coeff_name])
                    expected = []
                    for row in rows:
                        row.pop("pipeline_run_id")
                        p = projections[row["player"]]
                        expected.append({"row": row, "exact": {
                            "games": p.games, "minutes": p.minutes,
                            "per_game": [p.per_game[k] for k in LINE_KEYS],
                        }})
                    case = {
                        "name": f"{name}/{as_of.isoformat()}/{coeff_name}{'' if analyst_live else '/no-analyst'}{midday}",
                        "season": name, "as_of": as_of, "coefficients": coeff_name, "analyst_live": analyst_live,
                        "prior_source": "cv", "finished": sorted(finished),
                        "teams": extra["teams"],
                        "known": [[pid, availability(a)] for pid, a in extra["known"].items()],
                        "statuses": [[pid, [list(v) for v in found]] for pid, found in extra["statuses"].items()],
                        "status_table": table,
                        "words": [[pid, w.was_out, w.filed, w.available] for pid, w in extra["words"].items()],
                        "notes": [note_json(n) for n in extra["notes"].values()],
                        "analyst_notes": [note_json(n) for n in extra["analyst"]],
                        "last_played": [[pid, t] for pid, t in extra["last_played"].items()],
                        "expected": expected,
                    }
                    mornings.write(json.dumps(case, default=iso, separators=(",", ":")) + "\n")
                    count += 1
                    rows_total += len(expected)
                    print(f"{case['name']}: {len(expected)} players", file=sys.stderr)
    print(f"{count} mornings, {rows_total} player snapshots -> {out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
