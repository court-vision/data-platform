import type { Total } from "typestry/metrics"

import type { Tone } from "@/components/blocks"
import { ApiError } from "@/lib/api"
import { formatMs } from "@/lib/latency"
import { DAYS, type MetricsWindow } from "@/lib/metrics"
import { firstOf, readTotals } from "@/lib/moxie"
import { formatDay } from "@/lib/time"

/** One UTC day. */
export interface WebsiteDay {
  day: string
  /** Everybody who opened a page, signed in or not. */
  visitors: number
  views: number
  /** Who used the app signed in, the terminal included. */
  users: number
  /** Who looked at their league without an account. */
  guests: number
}

export interface WebsiteCount {
  name: string
  count: number
}

/** A site that led people here, or the word for many of them: another site, another search. */
export interface WebsiteSource extends WebsiteCount {
  /**
   * Behind such a word: the sites by their own names, since `points_since`, the ones that led the most people here. Fewer people
   * than the word has when a site had no name to keep.
   */
  sites: WebsiteCount[]
}

export interface WebsitePage {
  /** Its address, with ?demo on sample data; a draft room's has no number. */
  page: string
  views: number
  /** p75 in ms, since `points_since`, and that of cls. */
  lcp?: number
  cls?: number
}

export type Vital = "ttfb" | "fcp" | "lcp" | "inp" | "cls"
type Device = "phone" | "tablet" | "computer"

/** One of the web vitals: what three in four visits were at or under, which is how they are judged. In ms, but for cls. */
export interface WebsiteVital extends Partial<Record<Device, number>> {
  vital: Vital
  measured: number
  p75?: number
}

export interface WebsiteDesk {
  /** cv is the command line. */
  desk: string
  users: number
  guests: number
}

export interface WebsiteOverview {
  window: MetricsWindow
  since: string
  until: string
  /** Countries, speeds and the names of sites reach back to here: only the daily totals are kept for good. */
  points_since: string
  /** Every day of the window, the oldest first. */
  days: WebsiteDay[]
  /** Each list has the most first, but for the steps, which are in the order that they come. */
  pages: WebsitePage[]
  sources: WebsiteSource[]
  devices: WebsiteCount[]
  countries: WebsiteCount[]
  vitals: WebsiteVital[]
  steps: WebsiteCount[]
  desks: WebsiteDesk[]
}

/** What each web vital says, and where good ends and poor starts (https://web.dev/articles/vitals). */
export const VITALS: Record<Vital, { label: string; about: string; good: number; poor: number }> = {
  ttfb: { label: "First answer", about: "The server's first byte (TTFB)", good: 800, poor: 1800 },
  fcp: { label: "Something shows", about: "The first text or picture (FCP)", good: 1800, poor: 3000 },
  lcp: { label: "Main part shows", about: "The largest text or picture (LCP)", good: 2500, poor: 4000 },
  inp: { label: "Answers a press", about: "From a click or a key to the screen changing (INP)", good: 200, poor: 500 },
  cls: { label: "Holds still", about: "How much of the page jumped, and how far (CLS)", good: 0.1, poor: 0.25 },
}

/** As the backend's services/signup_steps.py names them, in the order that they come. */
const STEPS = ["opened a league as a guest", "signed in from being a guest", "made an account", "added a team", "connected ESPN", "sent a move"]
const SITES_NAMED = 20 // under each word that stands for many
const POINTS_KEPT = 30 // days
const A_DAY = 86_400 // seconds

/**
 * Who opens the website, what they open, how fast it is for them and how far they get, from what the backend measures (its
 * services/page_metrics.py, signup_steps.py and request_metrics.py). Somebody who comes on two days counts on both, so a window's
 * people are its days added up.
 */
export async function askWebsite(window: MetricsWindow): Promise<WebsiteOverview> {
  const since = firstOf(DAYS[window])
  const kept = firstOf(Math.min(DAYS[window], POINTS_KEPT))
  const ofBackend = (...metrics: string[]) => ({ services: ["backend"], metrics })
  const [visits, people, counts, countries, sites, everybody, byDevice, byPage, shifts] = await Promise.all([
    // Every name on every day of a quarter of a year would be more totals than moxie gives at once
    readTotals({ ...ofBackend("page.view", "visitor.seen"), since, by: ["metric"], slice: A_DAY }),
    readTotals({ ...ofBackend("person.seen"), since, by: ["subject"], slice: A_DAY }),
    readTotals({ ...ofBackend("page.view", "visitor.seen", "desk.used", "signup.step"), since, by: ["metric", "subject"] }),
    readTotals({ ...ofBackend("visitor.seen"), since: kept, by_labels: ["country"] }),
    // Anybody can send us made-up names. With more of them than moxie tells apart, the page goes without
    readTotals({ ...ofBackend("visitor.seen"), since: kept, by: ["subject"], by_labels: ["site"] }).catch(noneOfTooMany),
    readTotals({ ...ofBackend("page.speed", "page.shift"), since: kept, by: ["metric"], by_labels: ["of"] }),
    readTotals({ ...ofBackend("page.speed", "page.shift"), since: kept, by: ["metric"], by_labels: ["of", "device"] }),
    readTotals({ ...ofBackend("page.speed"), since: kept, by_labels: ["of", "page"] }),
    readTotals({ ...ofBackend("page.shift"), since: kept, by: ["subject"] }),
  ])
  const pointsSince = [countries, everybody, byDevice, byPage, shifts].map((answer) => answer.since).sort().at(-1) ?? kept
  return {
    window,
    since: dayOf(since),
    until: dayOf(visits.until),
    points_since: dayOf(pointsSince),
    days: daysOf(visits.totals, people.totals, DAYS[window], Date.parse(visits.until)),
    ...countsOf(counts.totals, sites?.totals ?? []),
    countries: mostFirst(countries.totals.map(({ labels, ok }) => [labels?.country ?? "", ok])),
    vitals: vitalsOf(everybody.totals, byDevice.totals),
    pages: pagesOf(counts.totals, byPage.totals, shifts.totals),
  }
}

function noneOfTooMany(error: unknown): null {
  if (error instanceof ApiError && error.status === 422) return null
  throw error
}

const dayOf = (at: string) => at.slice(0, 10)
/** A visitor's subject is what led them here and the device: "google phone". */
const sourceOf = (subject = "") => subject.slice(0, subject.lastIndexOf(" "))

/** The counts of each name added up, the most first. */
function mostFirst(counts: readonly (readonly [string, number])[]): WebsiteCount[] {
  const found = new Map<string, number>()
  for (const [name, count] of counts) found.set(name, (found.get(name) ?? 0) + count)
  return [...found].map(([name, count]) => ({ name, count })).sort((a, b) => b.count - a.count || a.name.localeCompare(b.name))
}

/** The chart's days. A total of `visits` is of a metric on one day, and one of `people` of who they are, "user" or "guest". */
function daysOf(visits: readonly Total[], people: readonly Total[], days: number, until: number): WebsiteDay[] {
  const counts = new Map([...visits, ...people].map(({ metric, subject, at = "", ok }) => [`${dayOf(at)} ${metric ?? subject}`, ok]))
  return Array.from({ length: days }, (_, i) => {
    const day = dayOf(firstOf(days - i, until))
    const of = (name: string) => counts.get(`${day} ${name}`) ?? 0
    return { day, visitors: of("visitor.seen"), views: of("page.view"), users: of("user"), guests: of("guest") }
  })
}

/** What is counted by subject over the window. `sites` are the visitors by the name of the site that led them here. */
function countsOf(totals: readonly Total[], sites: readonly Total[]): Pick<WebsiteOverview, "sources" | "devices" | "steps" | "desks"> {
  const of = (metric: string) => totals.filter((total) => total.metric === metric)
  const bySubject = (metric: string, name: (subject: string) => string = (subject) => subject) =>
    mostFirst(of(metric).map(({ subject = "", ok }) => [name(subject), ok]))
  const steps = new Map(bySubject("signup.step").map(({ name, count }) => [name, count]))
  const used = new Map(bySubject("desk.used").map(({ name, count }) => [name, count])) // "week", and "week guest" for a guest's
  return {
    sources: bySubject("visitor.seen", sourceOf).map((source) => {
      const behind = sites.filter(({ subject, labels }) => labels?.site && sourceOf(subject) === source.name)
      return { ...source, sites: mostFirst(behind.map(({ labels, ok }) => [labels?.site ?? "", ok])).slice(0, SITES_NAMED) }
    }),
    devices: bySubject("visitor.seen", (subject) => subject.slice(subject.lastIndexOf(" ") + 1)),
    steps: [...new Set([...STEPS, ...[...steps.keys()].sort()])].map((name) => ({ name, count: steps.get(name) ?? 0 })),
    desks: [...new Set([...used.keys()].map((subject) => subject.replace(/ guest$/, "")))]
      .map((desk) => ({ desk, users: used.get(desk) ?? 0, guests: used.get(`${desk} guest`) ?? 0 }))
      .sort((a, b) => b.users + b.guests - (a.users + a.guests) || a.desk.localeCompare(b.desk)),
  }
}

/** A speed says in a label which vital it is of. A shift is a metric of its own. Both say from what device they came. */
export function vitalsOf(everybody: readonly Total[], byDevice: readonly Total[]): WebsiteVital[] {
  return (Object.keys(VITALS) as Vital[]).map((vital) => {
    const ofIt = ({ metric, labels }: Total) => (metric === "page.shift" ? "cls" : labels?.of) === vital
    const all = everybody.find(ofIt)
    const devices = byDevice.filter(ofIt).map(({ labels, p75 }) => [labels?.device, p75])
    return { vital, measured: all?.ok ?? 0, p75: all?.p75, ...Object.fromEntries(devices) }
  })
}

/** How often each page was opened, with how fast it was. `shifts` have the page as their subject. */
export function pagesOf(counts: readonly Total[], speeds: readonly Total[], shifts: readonly Total[]): WebsitePage[] {
  const lcp = new Map(speeds.filter(({ labels }) => labels?.of === "lcp").map(({ labels, p75 }) => [labels?.page, p75]))
  const cls = new Map(shifts.map(({ subject, p75 }) => [subject, p75]))
  return mostFirst(counts.filter(({ metric }) => metric === "page.view").map(({ subject = "", ok }) => [subject, ok])).map(({ name, count }) => ({
    page: name,
    views: count,
    lcp: lcp.get(name),
    cls: cls.get(name),
  }))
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
