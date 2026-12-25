import type { Schemas } from "@/lib/api"

/**
 * Projected against actual: what the Model page's view reads and how it adds up. Every line is what a player
 * does if he plays; the chance that he does is the Chance to play page's.
 */

export type LineSeason = Schemas["LineSeason"]
export type LineNight = Schemas["LineNight"]
export type LineStep = Schemas["LineStep"]
export type LinePlayer = Schemas["LinePlayer"]
export type LineNightDetail = Schemas["LineNightDetail"]
export type LinePlayerDetail = Schemas["LinePlayerDetail"]

/* ---------------------------------------------------------------- figures */

export interface Figure {
  key: string
  label: string
  /** In a sentence: "his rebounds". */
  words: string
}

/** What a line can be read in, in the order the picker shows them. The key is the engine's. */
export const FIGURES: readonly Figure[] = [
  { key: "points", label: "Fantasy", words: "fantasy points" },
  { key: "min", label: "Minutes", words: "minutes" },
  { key: "pts", label: "PTS", words: "points" },
  { key: "reb", label: "REB", words: "rebounds" },
  { key: "ast", label: "AST", words: "assists" },
  { key: "stl", label: "STL", words: "steals" },
  { key: "blk", label: "BLK", words: "blocks" },
  { key: "tov", label: "TO", words: "turnovers" },
  { key: "fg3m", label: "3PM", words: "threes made" },
  { key: "fg3a", label: "3PA", words: "threes tried" },
  { key: "fgm", label: "FGM", words: "shots made" },
  { key: "fga", label: "FGA", words: "shots tried" },
  { key: "ftm", label: "FTM", words: "free throws made" },
  { key: "fta", label: "FTA", words: "free throws tried" },
]

export function parseFigure(raw: string | null): Figure {
  return FIGURES.find((figure) => figure.key === raw) ?? FIGURES[0]
}

export type Span = "14" | "28" | "season"

export const SPANS: readonly { key: Span; label: string }[] = [
  { key: "14", label: "2 weeks" },
  { key: "28", label: "4 weeks" },
  { key: "season", label: "Season" },
]

export function parseSpan(raw: string | null): Span {
  return SPANS.find((span) => span.key === raw)?.key ?? "season"
}

/** The nights of the last days through the newest one. */
export function nightsOver<T extends { game_date: string }>(nights: readonly T[], span: Span): T[] {
  const last = nights.at(-1)
  if (span === "season" || !last) return [...nights]
  const since = new Date(`${last.game_date}T00:00:00Z`)
  since.setUTCDate(since.getUTCDate() - Number(span) + 1)
  const from = since.toISOString().slice(0, 10)
  return nights.filter((night) => night.game_date >= from)
}

/* ---------------------------------------------------------------- sums */

export interface Average {
  lines: number
  projected: number
  actual: number
}

/** A figure over nights: what a line said and what happened, on average. `at` is the figure's place in every list. */
export function averageOf(nights: readonly LineNight[], at: number): Average | null {
  let [lines, projected, actual] = [0, 0, 0]
  for (const night of nights) {
    lines += night.lines
    projected += night.projected[at]
    actual += night.actual[at]
  }
  return lines === 0 ? null : { lines, projected: projected / lines, actual: actual / lines }
}

/** How far over (above 0) or under the projections were, as a share of what happened. */
export function overshoot(average: Average | null): number | null {
  return average && average.actual > 0 ? average.projected / average.actual - 1 : null
}

/** What a projection was after each step, and the size of its misses then. */
export interface Rung {
  step: LineStep
  after: number
  /** The step's own part: `after` less the one before. */
  moved: number
  /** How much closer the step brings a line, as a share of the typical miss before it. Null: too few lines to say. */
  closer: number | null
}

export interface Ladder {
  rungs: Rung[]
  projected: number
  actual: number | null
  /** What the projection had beyond today's steps: an older model, or news of that day. */
  rest: number
}

const TOO_FEW = 500

/** The ladder of a night, or of every night given, for a figure. Null: none of them has its steps. */
export function ladderOf(nights: readonly LineNight[], steps: readonly LineStep[], at: number): Ladder | null {
  const known = nights.filter((night) => night.steps)
  const lines = known.reduce((sum, night) => sum + night.lines, 0)
  if (lines === 0) return null
  const total = (read: (night: LineNight) => number) => known.reduce((sum, night) => sum + read(night), 0)
  const after = steps.map((_, step) => total((night) => night.steps!.after[step][at]) / lines)
  const typical = steps.map((_, step) => Math.sqrt(total((night) => night.steps!.squared[step][at]) / lines))
  const rungs = steps.map((step, i) => ({
    step,
    after: after[i],
    moved: i === 0 ? after[0] : after[i] - after[i - 1],
    closer: i === 0 || lines < TOO_FEW || typical[i - 1] === 0 ? null : 1 - typical[i] / typical[i - 1],
  }))
  const projected = total((night) => night.projected[at]) / lines
  return { rungs, projected, actual: total((night) => night.actual[at]) / lines, rest: projected - after[after.length - 1] }
}

/**
 * One player's ladder on one night, whose lines are told in the steps `told`. Null: his were not kept, or in the steps
 * of another model than the page's, as when a night was scored again since the season was read.
 */
export function ladderFor(
  line: Pick<LinePlayer, "projected" | "actual" | "steps">,
  told: readonly string[],
  steps: readonly LineStep[],
  at: number,
): Ladder | null {
  if (!line.steps || told.length !== steps.length || steps.some((step, i) => step.key !== told[i])) return null
  const after = line.steps.map((step) => step[at])
  return {
    rungs: steps.map((step, i) => ({ step, after: after[i], moved: i === 0 ? after[0] : after[i] - after[i - 1], closer: null })),
    projected: line.projected[at],
    actual: line.actual?.[at] ?? null,
    rest: line.projected[at] - after[after.length - 1],
  }
}

export const TREND_DAYS = 28

export interface Trend {
  game_date: string
  /** How much closer the projections were than his usual line alone, over the four weeks to the night. */
  closer: number | null
}

/**
 * Whether the model earns its keep, night by night: its typical miss beside the first step's, four weeks at a time.
 * One for each of the `drawn` nights, in their order, over the season's `nights` up to it.
 */
export function trendOf(nights: readonly LineNight[], drawn: readonly LineNight[], at: number): Trend[] {
  return drawn.map((night) => {
    const window = nightsOver(nights.slice(0, nights.indexOf(night) + 1), String(TREND_DAYS) as Span).filter((one) => one.steps)
    const lines = window.reduce((sum, one) => sum + one.lines, 0)
    const [model, usual] = [
      window.reduce((sum, one) => sum + one.squared[at], 0),
      window.reduce((sum, one) => sum + one.steps!.squared[0][at], 0),
    ]
    return { game_date: night.game_date, closer: lines < TOO_FEW || usual === 0 ? null : 1 - Math.sqrt(model / usual) }
  })
}

/* ---------------------------------------------------------------- scales */

/** Values closer together than this are one value to a reader, so no axis is stretched over them. */
const FLAT = 0.01

/** Round values that cover `values` with a little air, about `count` of them. */
export function ticksOver(values: readonly number[], count = 4): number[] {
  if (values.length === 0) return [0, 1]
  let [low, high] = [Math.min(...values), Math.max(...values)]
  if (high - low < FLAT) [low, high] = [low - 0.5, high + 0.5]
  const raw = (high - low) / count
  const power = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 2.5, 5, 10].map((unit) => unit * power).find((unit) => unit >= raw)!
  const from = Math.floor(low / step) * step
  const out: number[] = []
  for (let tick = from; tick < high + step * 0.999; tick += step) out.push(Number(tick.toPrecision(12)))
  return out
}

/** As many decimals as it takes to tell every tick from the next. */
export function decimalsOf(ticks: readonly number[]): number {
  return Math.max(0, ...ticks.map((tick) => (String(tick).split(".")[1] ?? "").length))
}

export function scale(domain: readonly [number, number], range: readonly [number, number]) {
  const [d0, d1] = domain
  const [r0, r1] = range
  return (value: number) => r0 + ((value - d0) / (d1 - d0 || 1)) * (r1 - r0)
}

/* ---------------------------------------------------------------- players */

export type PlayerSort = "miss" | "over" | "under" | "projected" | "actual"

export const PLAYER_SORTS: readonly { key: PlayerSort; label: string }[] = [
  { key: "miss", label: "Biggest miss" },
  { key: "over", label: "Too high" },
  { key: "under", label: "Too low" },
  { key: "projected", label: "Projected" },
  { key: "actual", label: "Actual" },
]

export function parsePlayerSort(raw: string | null): PlayerSort {
  return PLAYER_SORTS.find((sort) => sort.key === raw)?.key ?? "miss"
}

/** The players who played, in the order asked. */
export function sortPlayers(players: readonly LinePlayer[], at: number, sort: PlayerSort): LinePlayer[] {
  const read = (player: LinePlayer) => {
    const [projected, actual] = [player.projected[at], player.actual![at]]
    if (sort === "projected") return projected
    if (sort === "actual") return actual
    const over = projected - actual
    return sort === "over" ? over : sort === "under" ? -over : Math.abs(over)
  }
  return players.filter((player) => player.actual).sort((a, b) => read(b) - read(a) || a.name.localeCompare(b.name))
}

const plain = (text: string) =>
  text
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "")
    .toLowerCase()

/** Those whose name has every word asked for. */
export function findPlayers<T extends { name: string; team?: string | null }>(players: readonly T[], query: string): T[] {
  const words = plain(query).split(/\s+/).filter(Boolean)
  return players.filter((player) => words.every((word) => plain(`${player.name} ${player.team ?? ""}`).includes(word)))
}

/** "+1.2", "−0.4", "0.0": a change always shows its way. */
export function signed(value: number, digits = 1): string {
  const text = Math.abs(value).toFixed(digits)
  return Number(text) === 0 ? text : `${value > 0 ? "+" : "−"}${text}`
}

export function share(value: number, digits = 1): string {
  return `${signed(value * 100, digits)}%`
}
