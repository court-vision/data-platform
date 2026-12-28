import type { LineNight, LinePlayer, LineSeason } from "@/lib/lines"

/** A made-up season in two figures: fantasy points and minutes. No player's numbers here are real. */

export const FIGURE_KEYS = ["points", "min"]

export const STEPS: LineSeason["steps"] = [
  { key: "usual", name: "His usual line", what: "His season so far", ideas: [] },
  {
    key: "recent",
    name: "Last few games",
    what: "His newest games count for more",
    ideas: [{ id: "a", name: "Tonight leans on his last few games", short: "Last two or three games", since: "2026-12-24" }],
  },
  { key: "opponent", name: "The opponent", what: "What that team gives up", ideas: [] },
]

/** The names of the steps, as a night's players are sent with them. */
export const STEP_KEYS = STEPS.map((step) => step.key)

/** A night of `lines` players projected 22 points and 24 minutes each, who had 20 and 25. */
export function night(day: string, over: Partial<LineNight> = {}): LineNight {
  const lines = over.lines ?? 300
  const sums = (...each: number[]) => each.map((value) => value * lines)
  return {
    game_date: day,
    lines,
    projected: sums(22, 24),
    actual: sums(20, 25),
    squared: sums(81, 16),
    steps: { after: [sums(20, 23), sums(21, 24), sums(21.5, 24)], squared: [sums(100, 25), sums(81, 16), sums(81, 16)] },
    changes: [],
    ...over,
  }
}

export const WEMBY: LinePlayer = {
  player_id: 1641705,
  name: "Victor Wembanyama",
  team: "SAS",
  chance: 0.9,
  projected: [60, 34],
  actual: [50, 30],
  steps: [
    [58, 33],
    [60.5, 34],
    [59.5, 34],
  ],
}
export const JOKIC: LinePlayer = { ...WEMBY, player_id: 203999, name: "Nikola Jokić", team: "DEN", projected: [55, 35], actual: [61, 36] }
export const CASTLE: LinePlayer = { ...WEMBY, player_id: 1642264, name: "Stephon Castle", chance: 0.2, projected: [30, 28], actual: null }

export function season(nights: LineNight[], over: Partial<LineSeason> = {}): LineSeason {
  return {
    season: "2026-27",
    figures: FIGURE_KEYS,
    steps: STEPS,
    nights,
    players: [WEMBY, JOKIC, CASTLE].map(({ player_id, name, team }) => ({ player_id, name, team })),
    findings: [],
    finding_days: 28,
    ...over,
  }
}
