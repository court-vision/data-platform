"""A made-up ESPN league that answers as ESPN does: by view and scoring period, with a fingerprint on every answer.

It keeps what the copy has to get right. A lineup set for a period carries on into the ones after it. A player's
injury word is on every period at once. Only the period the league is in has locks. `mMatchup` has the rosters
without stat lines and `mRoster` has them with, but what a player has scored on the day is in both. The moves made come with no period asked for, later ones included.
The player pool (`kona_player_info`) lists whoever is on no team now, the most owned first.
"""

from __future__ import annotations

import copy
import hashlib
import json

from pipelines.extractors.espn import LeagueAnswer, ProviderAuthError

NAMES = {1: "Wembanyama", 2: "Castle", 3: "Vassell", 4: "Jokic", 5: "Murray", 6: "Gordon", 7: "Free Agent"}


class EspnLeague:
    def __init__(self, *, period: int = 66, last: int = 174):
        self.period, self.last = period, last
        self.words = dict.fromkeys(NAMES, "ACTIVE")
        # {period: {team: {player: slot}}}, from the period on until the next one listed
        self.lineups = {1: {1: {1: 4, 2: 0, 3: 12}, 2: {4: 4, 5: 0, 6: 12}}}
        self.locked: set[int] = set()
        self.live = 0                       # stat lines, which only mRoster carries
        self.noted = 0                      # when each player was last in the news
        self.waivers: dict[int, int] = {}   # {player: when his waivers clear}, of who was dropped lately
        self.most_owned = list(NAMES)       # the order ESPN lists the free agents in, worked out anew every hour
        self.moves: list[dict] = []
        self.points = 100.0                 # of the matchup, settled overnight
        self.scored = {period - 1: 60.0}    # {period: what each player scored on it}: today's moves all through games
        self.shuffled = False
        self.members: set[str] | None = None    # the sign-ins it takes; None: a public league
        self.down: Exception | None = None
        self.asked: list[tuple[tuple[str, ...], int | None, bool]] = []     # (views, period, whether it had changed)

    # ---- what happens in it ----

    def set_lineup(self, team: int, slots: dict[int, int], period: int | None = None, *, kind: str = "ROSTER") -> None:
        """A manager's move for a period: these players in these slots (None: off the team)."""
        period = period or self.period
        for p in {period, *(p for p in self.lineups if p > period)}:
            lineup = self.lineups.setdefault(p, copy.deepcopy(self._lineup(p)))
            lineup[team] = {k: v for k, v in {**lineup[team], **slots}.items() if v is not None}
        self.moves.append({"id": f"move-{len(self.moves)}", "type": kind if period == self.period else "FUTURE_ROSTER",
                           "status": "EXECUTED", "isPending": False, "teamId": team, "scoringPeriodId": period, "items": []})

    def turn(self) -> None:
        """ESPN's day turns: the next period, nobody locked, last night's points in."""
        self.period, self.locked, self.points = self.period + 1, set(), self.points + 40
        self.moves = [m for m in self.moves if m["scoringPeriodId"] >= self.period]

    # ---- what it answers ----

    def _lineup(self, period: int) -> dict[int, dict[int, int]]:
        return self.lineups[max(p for p in self.lineups if p <= period)]

    def _entry(self, player: int, slot: int, period: int, stats: bool) -> dict:
        word = self.words[player]
        facts = {"id": player, "fullName": NAMES[player], "defaultPositionId": 5, "eligibleSlots": [4, 11, 12, 13],
                 "injured": word == "OUT", "injuryStatus": word, "proTeamId": 24,
                 "lastNewsDate": self.noted}
        if stats:
            facts["stats"] = [{"id": "live", "appliedTotal": self.live}]
        return {"playerId": player, "lineupSlotId": slot, "injuryStatus": "NORMAL",
                "pendingTransactionIds": ["mine"] if self.members else None,
                "playerPoolEntry": {"id": player, "lineupLocked": period == self.period and player in self.locked,
                                    "appliedStatTotal": self.scored.get(period, 0.0), "player": facts}}

    def answer(self, views, period: int | None = None, headers=None) -> dict:
        if "kona_player_info" in views:
            return {"players": self._pool()}
        views, at = set(views), period or self.period
        said: dict = {"id": 555, "seasonId": 2027, "scoringPeriodId": at,
                      "status": {"latestScoringPeriod": self.period, "finalScoringPeriod": self.last}}
        teams = [{"id": team} for team in (1, 2)]
        if views & {"mTeam"}:
            teams = [{**t, "name": f"Team {t['id']}", "owners": [f"{{{t['id']}}}"], "watchList": [7]} for t in teams]
            said["members"] = [{"id": f"{{{t['id']}}}", "firstName": "Pat", "notificationSettings": []} for t in teams]
        if views & {"mRoster", "mMatchup"}:
            teams = [{**t, "roster": {"appliedStatTotal": 3 * self.scored.get(at, 0.0), "entries": [self._entry(player, slot, at, "mRoster" in views) for player, slot
                                                  in self._lineup(at)[t["id"]].items()]}} for t in teams]
        said["teams"] = teams
        if "mMatchup" in views:
            asked = json.loads((headers or {}).get("x-fantasy-filter", "{}"))
            order = [2, 1] if self.shuffled else [1, 2]
            said["schedule"] = [] if asked else [
                {"id": 1, "matchupPeriodId": 10, "away": None,
                 "home": {"teamId": 1, "totalPoints": self.points, "rosterForMatchupPeriod": {"entries": order},
                          "pointsByScoringPeriod": {str(p): 3 * scored for p, scored in self.scored.items()}}}]
        if "mSettings" in views:
            said["settings"] = {"name": "Made up"}
        if "mTransactions2" in views and self.moves:
            said["transactions"] = [m for m in self.moves if period is None or m["scoringPeriodId"] == period]
        return said

    def _pool(self) -> list[dict]:
        taken = {player for lineup in self._lineup(self.period).values() for player in lineup}
        return [{"id": player, "onTeamId": 0, "status": "WAIVERS" if player in self.waivers else "FREEAGENT",
                 **({"waiverProcessDate": self.waivers[player]} if player in self.waivers else {}),
                 "lineupLocked": True, "ratings": {},
                 "player": {**self._entry(player, 0, 0, False)["playerPoolEntry"]["player"],
                            "ownership": {"percentOwned": 10.0 - n}, "seasonOutlook": "He may play."}}
                for n, player in enumerate(self.most_owned) if player not in taken]

    # ---- the extractor's two calls ----

    def ask_league(self, league_id, espn_s2, swid, year, views, scoring_period_id=None, *, etag=None, headers=None):
        if self.down is not None:
            raise self.down
        if self.members is not None and espn_s2 not in self.members:
            raise ProviderAuthError("ESPN refused the credentials", status_code=401)
        said = self.answer(views, scoring_period_id, headers)
        fingerprint = 'W/"' + hashlib.md5(json.dumps(said, sort_keys=True).encode()).hexdigest() + '"'
        changed = fingerprint != etag
        self.asked.append((tuple(views), scoring_period_id, changed))
        return LeagueAnswer(payload=json.loads(json.dumps(said)) if changed else None, etag=fingerprint)

    def ask_league_once(self, *who, **how):
        return self.ask_league(*who, **how)

    def get_league(self, league_id, espn_s2, swid, year, views, scoring_period_id=None):
        return self.ask_league(league_id, espn_s2, swid, year, views, scoring_period_id).payload
