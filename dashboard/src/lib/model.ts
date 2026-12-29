import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"
import { matchesQuery } from "@/lib/projections"
import { formatClockCentral, parseUtc } from "@/lib/time"

export type ModelScorecard = Schemas["ModelScorecard"]
export type ModelMeasure = Schemas["ModelMeasure"]
export type ModelNight = Schemas["ModelNight"]
export type ModelGroup = Schemas["ModelGroup"]
export type ModelChanceBin = Schemas["ModelChanceBin"]
export type ModelNightDetail = Schemas["ModelNightDetail"]
export type ModelNightPlayer = Schemas["ModelNightPlayer"]
export type ModelPrice = Schemas["ModelPrice"]
export type ModelStatusChances = Schemas["ModelStatusChances"]
export type ModelStatusRole = Schemas["ModelStatusRole"]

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

const MINUTES = { "30_up": "30 or more", "20_to_30": "20 to 30", "10_to_20": "10 to 20", under_10: "Under 10" }

const GROUPS: Record<string, { label: string; keys: Record<string, string> }> = {
  minutes: { label: "Minutes we said", keys: MINUTES },
  // the Ideas page's: what he has played, where two models can't differ on it
  average_minutes: { label: "Minutes he averages", keys: MINUTES },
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

/** A group's heading and its own name, as the page has them. */
export function groupLabel(by: string, key: string): { heading: string; label: string } {
  const known = GROUPS[by]
  return { heading: known?.label ?? by, label: known?.keys[key] ?? key }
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
    const { heading, label } = groupLabel(group.by, group.key)
    let section = sections.find((s) => s.by === group.by)
    if (!section) {
      section = { by: group.by, label: heading, rows: [] }
      sections.push(section)
    }
    section.rows.push({ key: group.key, label, group })
  }
  return sections
}

/** "97 to 100%" for a bin of the chance to play. */
export function binLabel(bin: Pick<ModelChanceBin, "from_chance" | "to_chance">): string {
  const percent = (share: number) => Math.round(share * 100)
  return `${percent(bin.from_chance)} to ${percent(bin.to_chance)}%`
}

// ---------------------------------------------------------------- the chart's scale

// ---------------------------------------------------------------- by injury status

const STATUS_LABELS: Record<string, string> = {
  out: "Out",
  doubtful: "Doubtful",
  questionable: "Questionable",
  day_to_day: "Day-to-day",
  probable: "Probable",
}

export function statusLabel(status: string): string {
  return STATUS_LABELS[status] ?? status
}

/** "111 of 194", or "—" when nobody had the status. */
export function formatPlayed(role: Pick<ModelStatusRole, "players" | "played">): string {
  return role.players === 0 ? "—" : `${role.played.toLocaleString()} of ${role.players.toLocaleString()}`
}

// ---------------------------------------------------------------- one night

/** Players shown before "Show all". */
export const NIGHT_ROWS = 12

/** A price less what he had: above zero when we said too much. Null when he sat. */
export function missOf(price: Pick<ModelPrice, "points">, player: Pick<ModelNightPlayer, "had_points">): number | null {
  return player.had_points == null ? null : price.points - player.had_points
}

/** Whether the day's prices were kept for this night, or only the morning's stored lines. */
export function keptPrices(players: readonly Pick<ModelNightPlayer, "prices">[]): boolean {
  return players.some((player) => player.prices.some((price) => price.at != null))
}

/**
 * When a price was made: "Morning" for the day's first, "4:12 PM" (Central) for the rest. A first
 * price made after noon says its time, since nothing was kept of that morning.
 */
export function priceLabel(price: Pick<ModelPrice, "at">, index: number): string {
  const at = parseUtc(price.at)
  if (!at) return "Morning"
  const clock = formatClockCentral(at.getTime())
  return index === 0 && /AM/i.test(clock) ? "Morning" : clock
}

/** A price's row in words, for a screen reader. */
export function describePrice(price: ModelPrice, index: number, player: Pick<ModelNightPlayer, "had_points">): string {
  const miss = missOf(price, player)
  const off = miss == null ? "" : `, ${formatNumber(Math.abs(miss))} too ${miss < 0 ? "low" : "high"}`
  return `${priceLabel(price, index)}: said ${formatNumber(price.points)} points in ${formatNumber(price.minutes, 0)} minutes, ${Math.round(price.chance * 100)}% to play${off}`
}

/** What he did, in words. */
export function describeGame(player: Pick<ModelNightPlayer, "had_points" | "had_minutes">): string {
  return player.had_points == null
    ? "Sat"
    : `Did: ${formatNumber(player.had_points, 0)} points in ${formatNumber(player.had_minutes, 0)} minutes`
}

/** How a night's players are ordered. Each goes by the last price before his game. */
export type NightOrder = "miss" | "high" | "low" | "said" | "did" | "minutes" | "chance" | "name"

export const NIGHT_ORDERS: readonly { key: NightOrder; label: string }[] = [
  { key: "miss", label: "Widest miss" },
  { key: "high", label: "Too high" },
  { key: "low", label: "Too low" },
  { key: "said", label: "Said" },
  { key: "did", label: "Did" },
  { key: "minutes", label: "Minutes" },
  { key: "chance", label: "Chance" },
  { key: "name", label: "Name" },
]

export function parseNightOrder(raw: string | null): NightOrder {
  return NIGHT_ORDERS.some((option) => option.key === raw) ? (raw as NightOrder) : "miss"
}

/** What an order reads off a player, the largest first. Null (he sat, so no miss) goes last. */
const NIGHT_VALUES: Record<Exclude<NightOrder, "miss" | "name">, (player: ModelNightPlayer) => number | null> = {
  high: (player) => missOf(lastPrice(player), player),
  low: (player) => {
    const miss = missOf(lastPrice(player), player)
    return miss == null ? null : -miss
  },
  said: (player) => lastPrice(player).points,
  did: (player) => player.had_points,
  minutes: (player) => lastPrice(player).minutes,
  chance: (player) => lastPrice(player).chance,
}

function lastPrice(player: ModelNightPlayer): Pick<ModelPrice, "points" | "minutes" | "chance"> {
  return player.prices.at(-1) ?? player
}

/**
 * A night's players whose name or team matches, in the order asked for. The
 * API sends the widest miss first, then those who sat, the surest to play
 * first: that is the default order, and what breaks a tie in the others.
 */
export function nightPlayers(players: readonly ModelNightPlayer[], query: string, order: NightOrder): ModelNightPlayer[] {
  const found = players.filter((player) => matchesQuery(player, query))
  if (order === "miss") return found
  if (order === "name") return found.sort((a, b) => a.name.localeCompare(b.name))
  const value = NIGHT_VALUES[order]
  return found.sort((a, b) => {
    const [x, y] = [value(a), value(b)]
    if (x == null || y == null) return Number(x == null) - Number(y == null)
    return y - x
  })
}

/** The points a full-width bar stands for: the most anyone was said to have or had that night. */
export function nightTop(players: readonly Pick<ModelNightPlayer, "prices" | "had_points">[]): number {
  return Math.max(1, ...players.flatMap((player) => [player.had_points ?? 0, ...player.prices.map((price) => price.points)]))
}

/** A bar's width in percent. A night below zero (turnovers) has no bar; its number says so. */
export function barWidth(points: number, top: number): number {
  return Math.round((Math.max(0, points) / top) * 1000) / 10
}
