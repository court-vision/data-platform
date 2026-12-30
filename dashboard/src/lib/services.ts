import type { Kept, Lately, Now } from "typestry/metrics"

import { formatMs } from "@/lib/latency"
import { formatValue } from "@/lib/metrics"
import { hoursAgo, pointsOf, readNow, readPoints } from "@/lib/moxie"
import { relativeTime } from "@/lib/time"

/** The last answer of one service to whoever asks it whether it is up. */
export interface ServiceUp {
  /** As the watcher names it. */
  service: string
  /** unknown: nobody has said for a while, so it is the asking that stopped. */
  state: "up" | "down" | "unknown"
  at: string
  /** How long the answer took. */
  ms?: number
  why?: string
}

export interface MetricsNow extends Now {
  up: ServiceUp[]
}

// gofer's watcher says how each service is every ten minutes, and at once when that changes. After two that didn't come we
// don't know: the watcher or moxie is silent, not the service.
const UP_FOR_MS = 25 * 60_000

/** From the newest point of each subject: gofer's watcher's of every service, and our own of the database. */
export function whoIsUp(points: readonly Kept[], until: string): ServiceUp[] {
  const said = points.flatMap(({ service, metric, subject, at, outcome, value: ms, why }): ServiceUp[] => {
    const about = service === "watcher" ? subject : service === "data-platform" && metric === "health" && subject === "database" ? "postgres" : null
    if (about === null) return []
    const silent = Date.parse(until) - Date.parse(at) > UP_FOR_MS
    return [{ service: about, state: silent ? "unknown" : outcome === "ok" ? "up" : "down", at, ms, why }]
  })
  return said.sort((a, b) => a.service.localeCompare(b.service))
}

/** The last 24 hours of every service: whether it is up, what it measured, and what is wrong now. */
export async function askNow(): Promise<MetricsNow> {
  const [now, last] = await Promise.all([
    readNow(),
    readPoints({ metrics: ["service.up", "health"], each: true, since: hoursAgo(24), limit: 1000 }),
  ])
  return { ...now, up: whoIsUp(last.points, now.until) }
}

/** Whether a service answers, as far as we know. `asleep`: one that sleeps when idle, so nobody asks it. */
export type State = ServiceUp["state"] | "asleep"

export interface Figure {
  /** Under the number, a word or two. */
  label: string
  metric: string
  /** What of the metric: how many points, how many failed, or a size of its value. */
  show: "count" | "failed" | "p50" | "p95" | "longest"
}

export interface Service {
  /** The name it measures under. */
  key: string
  label: string
  /** What it is, in the few words its card has room for. */
  role: string
  figures: readonly Figure[]
  /** Its name for the watcher, where that is another one. */
  watched?: readonly string[]
  sleeps?: boolean
}

export interface Placed extends Service {
  /** Column and row on the map. */
  at: readonly [number, number]
}

const count = (label: string, metric: string): Figure => ({ label, metric, show: "count" })
const p50 = (label: string, metric: string): Figure => ({ label, metric, show: "p50" })
const p95 = (label: string, metric: string): Figure => ({ label, metric, show: "p95" })
const REQUESTS: readonly Figure[] = [count("requests", "api.request"), p50("p50", "api.request"), p95("p95", "api.request")]

export const COLUMNS = 5
export const ROWS = 3

/** The services that ask one another something, and where the map draws them. The order is the grid's, on a screen too narrow for the map. */
export const SERVICES: readonly Placed[] = [
  { key: "website", at: [0, 1], label: "website", role: "The desks, on Vercel", watched: ["website", "frontend", "www"], figures: [count("views", "page.view"), count("signed in", "person.seen"), p50("round trip", "browser.trip")] },
  { key: "backend", at: [1, 1], label: "backend", role: "The API, and Dime", watched: ["api", "backend"], figures: REQUESTS },
  { key: "features", at: [2, 1], label: "features", role: "Prices, lineups and trades", figures: REQUESTS },
  { key: "data-platform", at: [3, 1], label: "data platform", role: "NBA, ESPN and news come in", figures: [count("pipelines", "pipeline.run"), count("checks", "quality.check"), p50("p50", "api.request")] },
  { key: "clock", at: [3, 0], label: "clock", role: "Starts work when it is time", figures: [count("runs", "job.run"), { label: "failed", metric: "job.run", show: "failed" }, p50("p50", "job.run")] },
  { key: "flows", at: [4, 1], label: "flows", role: "Work done step by step", figures: [count("runs", "job.run"), { label: "failed", metric: "job.run", show: "failed" }, p50("p50", "job.run")] },
  { key: "live-wire", at: [0, 0], label: "live wire", role: "Live stats to open tabs", figures: [count("streams", "wire.stream"), count("pushes", "wire.push"), p50("age", "wire.push")] },
  { key: "fantasy-writer", at: [0, 2], label: "fantasy writer", role: "Sends moves to ESPN", figures: REQUESTS },
  { key: "sqlmate", at: [1, 2], label: "sqlmate", role: "Queries on the database", sleeps: true, figures: REQUESTS },
  { key: "restate", at: [4, 2], label: "restate", role: "Remembers the flows' steps", figures: [] },
]

/** What stands behind all of them. */
export const BEHIND: readonly Service[] = [
  { key: "postgres", label: "postgres", role: "Every table", figures: [] },
  { key: "moxie", label: "moxie", role: "Keeps these numbers", figures: [] },
  { key: "notifier", label: "notifier", role: "Pushes and emails", figures: [count("sent", "api.request")] },
  { key: "watcher", label: "watcher", role: "Asks who is up", figures: [count("answers", "service.up")] },
  { key: "backboard", label: "backboard", role: "The list of our work", figures: [] },
]

const KNOWN = new Map<string, Service>([...SERVICES, ...BEHIND].map((service) => [service.key, service]))

/** The browser has no way to moxie, so what a page measures comes by the backend. */
const FROM_A_PAGE = /^(browser|page|visitor|person|desk|signup)\./

/** The service a metric is about: the one that sends it, but for what one service says of another. */
export function homeOf({ service, name }: { service: string; name: string }): string {
  if (service === "backend" && FROM_A_PAGE.test(name)) return "website"
  // Postgres can't say what it takes: data-platform asks it
  if (service === "data-platform" && name.startsWith("database.")) return "postgres"
  return service
}

/** A service's name on the page. One the map doesn't know goes by its own. */
export function labelOf(key: string): string {
  return KNOWN.get(key)?.label ?? key
}

/** What a service's container takes. Every service says it every five minutes, whether it has work or not, so neither counts as something it did. */
export const MEMORY = ["service.memory", "database.memory"]
export const CPU = ["service.cpu", "database.cpu"]

export const isWork = ({ name }: { name: string }): boolean => !MEMORY.includes(name) && !CPU.includes(name)

export interface Reading {
  service: Service
  state: State
  up: ServiceUp | null
  memory: Lately | null
  cpu: Lately | null
  /** What it did: all of its metrics but the two above. */
  metrics: Lately[]
  /** Every point of those, hour by hour, oldest first. */
  hours: number[]
  failedHours: number[]
  failed: number
  alerts: number
}

/** Every service with its last 24 hours: the ones the map knows, in its order, then any other that measures something or is asked whether it is up. */
export function readings(now: MetricsNow): Map<string, Reading> {
  const found = new Map<string, Reading>()
  const ofService = (key: string): Reading => {
    const there = found.get(key)
    if (there) return there
    const service = KNOWN.get(key) ?? { key, label: key, role: "Not on the map yet", figures: REQUESTS }
    const up = now.up.find((one) => one.service === key || service.watched?.includes(one.service)) ?? null
    const made: Reading = {
      service,
      state: up?.state ?? (service.sleeps ? "asleep" : key === "watcher" ? watching(now) : "unknown"),
      up,
      memory: null,
      cpu: null,
      metrics: [],
      hours: Array<number>(24).fill(0),
      failedHours: Array<number>(24).fill(0),
      failed: 0,
      alerts: 0,
    }
    found.set(key, made)
    return made
  }
  for (const key of KNOWN.keys()) ofService(key)
  for (const key of now.services) ofService(key)
  // One the watcher has under a name that no card goes by: a card of its own says so
  const heard = new Set([...found.values()].map(({ up }) => up?.service))
  for (const { service } of now.up) if (!heard.has(service)) ofService(service)
  for (const metric of now.metrics) {
    const of = ofService(homeOf(metric))
    if (MEMORY.includes(metric.name)) of.memory = metric
    if (CPU.includes(metric.name)) of.cpu = metric
    if (!isWork(metric)) continue
    of.metrics.push(metric)
    of.failed += metric.failed
    metric.hours.forEach((n, hour) => (of.hours[hour] += n))
    metric.failed_hours.forEach((n, hour) => (of.failedHours[hour] += n))
  }
  for (const alert of now.alerts) ofService(homeOf({ service: alert.service, name: alert.metric })).alerts += 1
  return found
}

/** Nobody asks the watcher: it is up as long as what it says arrives. */
function watching(now: MetricsNow): State {
  const said = now.up.filter((one) => one.service !== "postgres")
  return said.some((one) => one.state !== "unknown") ? "up" : "unknown"
}

/** How a service is, in a sentence. */
export function describeState({ state, up }: Reading, until: string): string {
  const asked = up ? relativeTime(up.at, Date.parse(until)) : ""
  if (state === "up") return up ? `Up: it answered ${asked}${up.ms == null ? "" : `, in ${formatMs(up.ms)}`}` : "Up: what it says arrives"
  if (state === "down") return `Down: ${up?.why ?? "it doesn't answer"}`
  if (state === "asleep") return "Nobody asks it whether it is up, since that would wake it"
  return up ? `Nobody has said how it is since ${asked}: the watcher or moxie is silent` : "Nobody has said how it is yet"
}

/** 1,204 as it is, then 12.3k and 1.2M: a card and a line have little room. */
export function short(n: number): string {
  if (n < 10_000) return n.toLocaleString("en-US")
  const [value, unit] = n < 999_500 ? [n / 1000, "k"] : [n / 1_000_000, "M"]
  return `${value < 100 ? Number(value.toFixed(1)) : Math.round(value)}${unit}`
}

/** A figure of a card, or null when its metric had nothing in the last 24 hours. */
export function figureOf(metrics: readonly Lately[], { metric: name, show }: Figure): string | null {
  const metric = metrics.find((one) => one.name === name)
  if (!metric) return null
  if (show === "count") return short(pointsOf(metric))
  if (show === "failed") return short(metric.failed)
  return metric[show] == null ? null : formatValue(metric[show], metric.unit)
}

/** 436 MB, then 1.2 GB, a thousand to one as Railway counts them. */
export function formatMemory(mb: number): string {
  return mb < 999.5 ? `${Math.round(mb)} MB` : `${(mb / 1000).toFixed(1)} GB`
}

/** Of one core: 1.6%, 42%. */
export function formatCpu(percent: number): string {
  return `${percent < 9.95 ? percent.toFixed(1) : Math.round(percent)}%`
}

/** What its container took through the last 24 hours, the middle of its readings. Null for one that says nothing of that. */
export function describeTakes({ memory, cpu }: Pick<Reading, "memory" | "cpu">): string | null {
  const said = [memory?.p50 != null && formatMemory(memory.p50), cpu?.p50 != null && `${formatCpu(cpu.p50)} of a core`]
  return said.filter(Boolean).join(" · ") || null
}

/* ---------------------------------------------------------------- the lines */

export interface Line {
  from: string
  to: string
  /** What goes along it, in a few words. */
  what: string
  /** The metric that measures it, by the service it is about, and what the line's label shows of it. */
  metric?: { of: string; name: string; show: Figure["show"]; unit?: string }
  /** For a line between cards that share no row or column by way of the gap under the middle row: where along each card's edge it leaves and arrives. */
  under?: { out: number; in: number }
}

export const LINES: readonly Line[] = [
  { from: "website", to: "backend", what: "What the desks ask", metric: { of: "website", name: "browser.trip", show: "p50" } },
  { from: "live-wire", to: "website", what: "Live stats, pushed to every open tab", metric: { of: "live-wire", name: "wire.push", show: "count", unit: "pushes" } },
  { from: "clock", to: "live-wire", what: "The night's stats, each time they change", metric: { of: "live-wire", name: "api.request", show: "count", unit: "requests" } },
  { from: "clock", to: "data-platform", what: "The jobs it starts, and the flows' calls to outside sources", metric: { of: "clock", name: "job.run", show: "count", unit: "runs" } },
  { from: "clock", to: "flows", what: "What it saw, for the flows to act on" },
  { from: "backend", to: "features", what: "What the backend asks the engine", metric: { of: "backend", name: "features.answer", show: "p50" } },
  { from: "data-platform", to: "features", what: "Each morning's prices, and the reruns", metric: { of: "features", name: "engine.build", show: "p50" } },
  { from: "flows", to: "data-platform", what: "A flow's steps" },
  { from: "flows", to: "backend", what: "A flow's steps", under: { out: 0.25, in: 0.8 } },
  { from: "flows", to: "restate", what: "Each step's outcome, and the timers" },
  { from: "backend", to: "fantasy-writer", what: "Moves for ESPN", metric: { of: "backend", name: "espn.move", show: "count", unit: "moves" }, under: { out: 0.2, in: 0.5 } },
  { from: "backend", to: "sqlmate", what: "Queries from the desks", metric: { of: "sqlmate", name: "api.request", show: "p50" } },
]

export function metricOf(now: MetricsNow, { metric }: Line): Lately | null {
  return (metric && now.metrics.find((one) => homeOf(one) === metric.of && one.name === metric.name)) || null
}

export function lineLabel(metric: Lately | null, line: Line): string | null {
  if (!metric || !line.metric) return null
  const said = figureOf([metric], { label: "", metric: metric.name, show: line.metric.show })
  return said && line.metric.unit ? `${said} ${line.metric.unit}` : said
}

export function describeLine(metric: Lately | null, line: Line): string {
  const said = [`${labelOf(line.from)} to ${labelOf(line.to)}`, line.what]
  if (metric) {
    const failed = metric.failed > 0 ? `, ${metric.failed.toLocaleString("en-US")} failed` : ""
    said.push(`${metric.name}: ${pointsOf(metric).toLocaleString("en-US")} in 24 hours${failed}`)
    if (metric.p50 != null && metric.unit === "ms") said.push(`half took up to ${formatMs(metric.p50)}, 95% up to ${formatMs(metric.p95)}`)
  } else said.push(line.metric ? "nothing in the last 24 hours" : "nothing measures it yet")
  return said.join(" · ")
}

/** A line moves while its metric had a point in the last two minutes, by the server's clock. */
const MOVING_MS = 2 * 60_000

export function moving(metric: Lately | null, now: MetricsNow): boolean {
  return metric !== null && Date.parse(now.until) - Date.parse(metric.last_at) < MOVING_MS
}

/* ---------------------------------------------------------------- where they are */

export const CARD_HEIGHT = 137
const GAP = { narrow: 62, wide: 92 }
const ROW_GAPS = [48, 66]
const WIDEST = 250
const BEND = 7

/** The narrowest the map can be drawn. Under it the cards stand in a grid, without lines. */
export const MAP_MIN = 1020

export interface Layout {
  width: number
  height: number
  card: number
  gap: number
}

export function layout(width: number): Layout {
  const gap = Math.round(Math.min(GAP.wide, GAP.narrow + Math.max(0, width - MAP_MIN) * 0.08))
  const card = Math.min(WIDEST, (width - gap * (COLUMNS - 1)) / COLUMNS)
  // The cards stop growing before the page does: what is left goes between them
  return { width, card, gap: (width - card * COLUMNS) / (COLUMNS - 1), height: CARD_HEIGHT * ROWS + ROW_GAPS[0] + ROW_GAPS[1] }
}

export function corner([column, row]: Placed["at"], { card, gap }: Layout): { x: number; y: number } {
  return { x: column * (card + gap), y: ROW_GAPS.slice(0, row).reduce((y, between) => y + CARD_HEIGHT + between, 0) }
}

type Point = readonly [number, number]

export interface Drawn {
  path: string
  /** Where its label sits, and which side of the point it is on. */
  label: { x: number; y: number; side: "above" | "beside" }
  /** The arrow's tip and the way it points, in degrees. */
  tip: { x: number; y: number; turn: number }
}

const placeOf = new Map(SERVICES.map((service) => [service.key, service.at]))

/** A line from card to card: straight along a row or a column, else round one corner, or by the gap under the middle row. */
export function draw(line: Line, room: Layout): Drawn {
  const [from, to] = [placeOf.get(line.from)!, placeOf.get(line.to)!]
  const [a, b] = [corner(from, room), corner(to, room)]
  const { card } = room
  if (line.under) {
    const [x1, x2] = [a.x + card * line.under.out, b.x + card * line.under.in]
    const bottom = a.y + CARD_HEIGHT
    const y = bottom + ROW_GAPS[1] / 2
    const end = to[1] > from[1] ? b.y : b.y + CARD_HEIGHT
    return drawn([[x1, bottom], [x1, y], [x2, y], [x2, end]], { x: between(from[0], to[0], room), y, side: "above" })
  }
  if (from[1] === to[1]) {
    const y = a.y + CARD_HEIGHT / 2
    const right = to[0] > from[0]
    const [x1, x2] = right ? [a.x + card, b.x] : [a.x, b.x + card]
    return drawn([[x1, y], [x2, y]], { x: (x1 + x2) / 2, y, side: "above" })
  }
  if (from[0] === to[0]) {
    const x = a.x + card / 2
    const [y1, y2] = to[1] > from[1] ? [a.y + CARD_HEIGHT, b.y] : [a.y, b.y + CARD_HEIGHT]
    return drawn([[x, y1], [x, y2]], { x, y: (y1 + y2) / 2, side: "beside" })
  }
  const [y, x] = [a.y + CARD_HEIGHT / 2, b.x + card / 2]
  return drawn([[a.x + (to[0] > from[0] ? card : 0), y], [x, y], [x, b.y]], { x, y, side: "above" })
}

/** The middle of the gap beside the column a line under the row starts from. */
function between(from: number, to: number, { card, gap }: Layout): number {
  const left = to > from ? from : from - 1
  return left * (card + gap) + card + gap / 2
}

function drawn(points: readonly Point[], label: Drawn["label"]): Drawn {
  const [before, tip] = points.slice(-2)
  const turn = (Math.atan2(tip[1] - before[1], tip[0] - before[0]) * 180) / Math.PI
  return { path: rounded(points), label, tip: { x: tip[0], y: tip[1], turn } }
}

/** The points joined, each corner rounded. */
function rounded(points: readonly Point[]): string {
  const said = [`M${at(points[0])}`]
  points.slice(1, -1).forEach((corner, i) => {
    said.push(`L${at(towards(corner, points[i]))}`, `Q${at(corner)} ${at(towards(corner, points[i + 2]))}`)
  })
  return [...said, `L${at(points[points.length - 1])}`].join(" ")
}

function towards([x, y]: Point, [to, down]: Point): Point {
  const far = Math.hypot(to - x, down - y)
  const step = Math.min(BEND, far / 2) / (far || 1)
  return [x + (to - x) * step, y + (down - y) * step]
}

const at = ([x, y]: Point) => `${Number(x.toFixed(1))} ${Number(y.toFixed(1))}`
