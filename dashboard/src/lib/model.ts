import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"

export type ModelScorecard = Schemas["ModelScorecard"]
export type ModelMeasure = Schemas["ModelMeasure"]
export type ModelNight = Schemas["ModelNight"]
export type ModelGroup = Schemas["ModelGroup"]
export type ModelChanceBin = Schemas["ModelChanceBin"]
export type ModelNightDetail = Schemas["ModelNightDetail"]
export type ModelNightPlayer = Schemas["ModelNightPlayer"]

// ---------------------------------------------------------------- what is on screen

export type Window = "7" | "28" | "season"

export const WINDOWS: readonly { key: Window; label: string }[] = [
  { key: "7", label: "7d" },
  { key: "28", label: "28d" },
  { key: "season", label: "Season" },
]

export function parseWindow(raw: string | null): Window {
  return WINDOWS.some((option) => option.key === raw) ? (raw as Window) : "28"
}

/** How long before each night the lines were stored: `label` on the control, `lines` in a sentence. */
export type Ahead = "0" | "7" | "28"

export const AHEADS: readonly { key: Ahead; label: string; lines: string }[] = [
  { key: "0", label: "Same day", lines: "the lines stored that morning" },
  { key: "7", label: "1 week", lines: "the lines stored a week before" },
  { key: "28", label: "4 weeks", lines: "the lines stored four weeks before" },
]

export function parseAhead(raw: string | null): Ahead {
  return AHEADS.some((option) => option.key === raw) ? (raw as Ahead) : "0"
}

/** A `YYYY-MM-DD` from the URL, or null for anything else. */
export function parseNight(raw: string | null): string | null {
  if (!raw || !/^\d{4}-\d{2}-\d{2}$/.test(raw)) return null
  const day = new Date(`${raw}T00:00:00Z`)
  // Read back: "2026-02-30" parses, as March 2
  return !Number.isNaN(day.getTime()) && day.toISOString().startsWith(raw) ? raw : null
}

// ---------------------------------------------------------------- numbers

const MINUS = "\u2212"

export function formatNumber(value: number | null | undefined, digits = 1): string {
  return value == null ? "—" : value.toFixed(digits).replace("-", MINUS)
}

/** "+1.2", "−0.4"; a value that rounds to nothing has no sign. */
export function formatSigned(value: number | null | undefined, digits = 1): string {
  if (value == null) return "—"
  const text = Math.abs(value).toFixed(digits)
  if (Number(text) === 0) return text
  return `${value > 0 ? "+" : MINUS}${text}`
}

/** "+1.2 ± 0.2": a lean and how far luck alone could move it. */
export function formatLean(measure: Pick<ModelMeasure, "lean" | "noise"> | null | undefined, digits = 1): string {
  if (!measure) return "—"
  const noise = measure.noise == null ? "" : ` ± ${measure.noise.toFixed(digits)}`
  return `${formatSigned(measure.lean, digits)}${noise}`
}

/** Which way a clear lean goes, or that there is none. */
export function leanWord(measure: Pick<ModelMeasure, "lean" | "clear">): string {
  if (!measure.clear) return "no clear lean"
  return measure.lean > 0 ? "runs high" : "runs low"
}

export function leanTone(measure: Pick<ModelMeasure, "clear"> | null | undefined): Tone | undefined {
  return measure?.clear ? "warn" : undefined
}

// ---------------------------------------------------------------- names

const STATS: Record<string, string> = {
  pts: "Points scored", reb: "Rebounds", ast: "Assists", stl: "Steals", blk: "Blocks", tov: "Turnovers",
  fgm: "Field goals made", fga: "Field goals tried", fg3m: "Threes made", fg3a: "Threes tried",
  ftm: "Free throws made", fta: "Free throws tried",
}
const STAT_ORDER = Object.keys(STATS)

export function statLabel(key: string): string {
  return STATS[key] ?? key
}

/** The stats in the box score's order; one this page has no name for goes last. */
export function orderedStats(stats: readonly ModelMeasure[]): ModelMeasure[] {
  const at = (key: string) => (STAT_ORDER.includes(key) ? STAT_ORDER.indexOf(key) : STAT_ORDER.length)
  return [...stats].sort((a, b) => at(a.key) - at(b.key))
}

const GROUPS: Record<string, { label: string; keys: Record<string, string> }> = {
  minutes: {
    label: "Minutes we said",
    keys: { "30_up": "30 or more", "20_to_30": "20 to 30", "10_to_20": "10 to 20", under_10: "Under 10" },
  },
  age: {
    label: "Age",
    keys: { "22_under": "22 and under", "23_to_24": "23 and 24", "25_to_29": "25 to 29", "30_up": "30 and over" },
  },
  games: {
    label: "Games played before",
    keys: { under_5: "Under 5", "5_to_19": "5 to 19", "20_up": "20 or more" },
  },
  missed: {
    label: "Coming in",
    keys: { none: "Played his team's last game", "1_to_4": "Had missed 1 to 4 in a row", "5_up": "Had missed 5 or more" },
  },
}

export interface GroupSection {
  by: string
  label: string
  rows: { key: string; label: string; group: ModelGroup }[]
}

/** The groups under their headings, in the order they came. */
export function groupSections(groups: readonly ModelGroup[]): GroupSection[] {
  const sections: GroupSection[] = []
  for (const group of groups) {
    const known = GROUPS[group.by]
    let section = sections.find((s) => s.by === group.by)
    if (!section) {
      section = { by: group.by, label: known?.label ?? group.by, rows: [] }
      sections.push(section)
    }
    section.rows.push({ key: group.key, label: known?.keys[group.key] ?? group.key, group })
  }
  return sections
}

/** "97 to 100%" for a bin of the chance to play. */
export function binLabel(bin: Pick<ModelChanceBin, "from_chance" | "to_chance">): string {
  const percent = (share: number) => Math.round(share * 100)
  return `${percent(bin.from_chance)} to ${percent(bin.to_chance)}%`
}

// ---------------------------------------------------------------- the chart's scale

/** A clean top for an axis that runs as far below zero as above: 1, 2, 3, 4, 5, 6, 8, 10, then tens. */
export function symmetricTop(values: readonly (number | null | undefined)[]): number {
  const widest = Math.max(0, ...values.map((value) => Math.abs(value ?? 0)))
  return [1, 2, 3, 4, 5, 6, 8, 10].find((top) => widest <= top) ?? Math.ceil(widest / 10) * 10
}

// ---------------------------------------------------------------- one night

/** Players shown before "Show all". */
export const NIGHT_ROWS = 12

export function missOf(player: Pick<ModelNightPlayer, "points" | "had_points">): number | null {
  return player.had_points == null ? null : player.points - player.had_points
}
