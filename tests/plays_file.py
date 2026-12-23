"""Actions as the NBA's play-by-play file has them, for the tests that read one (SAS at home to DAL)."""

WEMBY, CASTLE, FLAGG = 1641705, 1642264, 1642843
_NAMES = {WEMBY: ("SAS", "V. Wembanyama"), CASTLE: ("SAS", "S. Castle"), FLAGG: ("DAL", "C. Flagg")}


def action(number, kind, sub="", player=None, *, order=None, clock="PT07M12.00S", period=1, home=0, away=0,
           description=None, **more):
    """One action, its place in the game taken from its number unless `order` says otherwise."""
    row = {
        "actionNumber": number, "orderNumber": order or number * 10_000, "clock": clock, "period": period,
        "timeActual": "2026-12-20T20:11:29.641Z", "actionType": kind, "subType": sub, "qualifiers": [],
        "scoreHome": str(home), "scoreAway": str(away), "description": description or "",
    }
    if player:
        team, name = _NAMES[player]
        row |= {"personId": player, "playerNameI": name, "teamTricode": team, "personIdsFilter": [player]}
    return {**row, **more}


TIP = action(2, "period", "start", clock="PT12M00.00S", description="Period Start")
DUNK = action(7, "2pt", "DUNK", WEMBY, clock="PT11M42.00S", home=2, descriptor="alley-oop", shotResult="Made",
              pointsTotal=2, assistPlayerNameInitial="S. Castle", assistTotal=1, personIdsFilter=[WEMBY, CASTLE],
              description="V. Wembanyama alley-oop DUNK (2 PTS) (S. Castle 1 AST)")
MISS = action(9, "3pt", "Jump Shot", FLAGG, clock="PT11M20.00S", home=2, descriptor="pullup", shotResult="Missed",
              description="MISS C. Flagg 26' pullup 3PT")
BOARD = action(10, "rebound", "defensive", WEMBY, clock="PT11M18.00S", home=2, reboundTotal=1,
               description="V. Wembanyama REBOUND (Off:0 Def:1)")
END = action(747, "game", "end", clock="PT00M00.00S", period=4, home=105, away=102, description="Game End")
