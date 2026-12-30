import type { Tone } from "@/components/blocks"
import type { Schemas } from "@/lib/api"
import { formatMs } from "@/lib/latency"
import { formatDay } from "@/lib/time"

export type WebsiteOverview = Schemas["WebsiteOverview"]
export type WebsiteDay = Schemas["WebsiteDay"]
export type WebsiteCount = Schemas["WebsiteCount"]
export type WebsiteSource = Schemas["WebsiteSource"]
export type Vital = Schemas["WebsiteVital"]["vital"]

/** What each web vital says, and where good ends and poor starts (https://web.dev/articles/vitals). */
export const VITALS: Record<Vital, { label: string; about: string; good: number; poor: number }> = {
  ttfb: { label: "First answer", about: "The server's first byte (TTFB)", good: 800, poor: 1800 },
  fcp: { label: "Something shows", about: "The first text or picture (FCP)", good: 1800, poor: 3000 },
  lcp: { label: "Main part shows", about: "The largest text or picture (LCP)", good: 2500, poor: 4000 },
  inp: { label: "Answers a press", about: "From a click or a key to the screen changing (INP)", good: 200, poor: 500 },
  cls: { label: "Holds still", about: "How much of the page jumped, and how far (CLS)", good: 0.1, poor: 0.25 },
}

export interface Rating {
  tone: Tone
  word: string
}

/** A shift is judged by its two digits, which are all that is shown of it: 0.10 is good, whether it was 0.096 or 0.104. */
export function rate(vital: Vital, value: number | null | undefined): Rating | null {
  if (value == null) return null
  const { good, poor } = VITALS[vital]
  const judged = vital === "cls" ? Math.round(value * 100) / 100 : value
  if (judged <= good) return { tone: "up", word: "good" }
  return judged <= poor ? { tone: "warn", word: "could be better" } : { tone: "down", word: "poor" }
}

export function formatVital(vital: Vital, value: number | null | undefined): string {
  if (value == null) return "—"
  return vital === "cls" ? value.toFixed(2) : formatMs(value)
}

const REGIONS = new Intl.DisplayNames(["en"], { type: "region", fallback: "code" })

/** A country's name for its two letters. */
export function countryName(code: string): string {
  return code ? (REGIONS.of(code) ?? code) : "not known"
}

export function total(lines: readonly WebsiteCount[]): number {
  return lines.reduce((sum, line) => sum + line.count, 0)
}

const counted = (n: number, one: string, many: string) => `${n.toLocaleString("en-US")} ${n === 1 ? one : many}`

export function describeVisits({ day, visitors, views }: WebsiteDay): string {
  const said = visitors === 0 ? "nobody" : `${counted(visitors, "visitor", "visitors")} opened ${counted(views, "page", "pages")}`
  return `${formatDay(day)} · ${said}`
}

export function describePeople({ day, users, guests }: WebsiteDay): string {
  const said = [users > 0 && `${users.toLocaleString("en-US")} signed in`, guests > 0 && counted(guests, "guest", "guests")].filter(Boolean)
  return `${formatDay(day)} · ${said.length > 0 ? said.join(" · ") : "nobody"}`
}

/**
 * A number a day, over the whole days since there has been anything to count: the ones before it all began say nothing, and
 * the last one is today, which isn't over. Null without a whole day.
 */
export function aDay(days: readonly WebsiteDay[], of: (day: WebsiteDay) => number): number | null {
  const over = days.slice(0, -1)
  const first = over.findIndex((day) => of(day) > 0)
  return first === -1 ? null : over.slice(first).reduce((sum, day) => sum + of(day), 0) / (over.length - first)
}
