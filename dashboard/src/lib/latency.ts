import type { Schemas } from "@/lib/api"
import { formatClockCentral, formatDay, formatDayClockCentral } from "@/lib/time"

export type LatencyOverview = Schemas["LatencyOverview"]
export type RouteLatency = Schemas["RouteLatency"]
export type RouteLatencyDetail = Schemas["RouteLatencyDetail"]
export type LatencyBin = Schemas["LatencyBin"]
export type SlowRequest = Schemas["SlowRequest"]
export type LatencyStats = Schemas["LatencyStats"]
export type ServiceLatency = Schemas["ServiceLatency"]
export type TimedMetric = Schemas["TimedMetric"]

export type LatencyWindow = "1h" | "24h" | "7d" | "30d"

export const WINDOWS: readonly { key: LatencyWindow; label: string }[] = [
  { key: "1h", label: "1h" },
  { key: "24h", label: "24h" },
  { key: "7d", label: "7d" },
  { key: "30d", label: "30d" },
]

export function parseWindow(raw: string | null): LatencyWindow {
  return WINDOWS.some((option) => option.key === raw) ? (raw as LatencyWindow) : "24h"
}

/** Every service at once: what the page opens on. */
export const ALL = "all"

/** The only service so far that says where a request's time went, and that asks the features service. */
export const BACKEND = "backend"

/** Whether any of the routes says where its time went. One that says only how long it took has nothing to split. */
export function hasSplit(routes: Pick<RouteLatency, "parts">[]): boolean {
  return routes.some((route) => Object.keys(route.parts).length > 0)
}

/** A column the route table can be ordered by: its head is the control. */
export type Sort = "tag" | "service" | "route" | "requests" | "people" | "time" | "p50" | "p95" | "p99" | "errors" | "outside"
export type Direction = "asc" | "desc"

const SORT_KEYS: readonly Sort[] = ["tag", "service", "route", "requests", "people", "time", "p50", "p95", "p99", "errors", "outside"]

/** The order "time" (the default) and "p95"/"requests" (from before the heads) addresses keep working. */
export function parseSort(raw: string | null): Sort {
  return SORT_KEYS.includes(raw as Sort) ? (raw as Sort) : "time"
}

/** A column's first order when its head is clicked: tags in their order, names A to Z, numbers biggest first. */
export function defaultDirection(sort: Sort): Direction {
  return sort === "route" || sort === "service" || sort === "tag" ? "asc" : "desc"
}

export function parseDirection(raw: string | null, sort: Sort): Direction {
  return raw === "asc" || raw === "desc" ? raw : defaultDirection(sort)
}

/** The time a route cost the service over the window: every request's time, added up. */
export function totalTime(route: RouteLatency): number | null {
  return route.mean_ms == null ? null : route.requests * route.mean_ms
}

function sortValue(route: RouteLatency, sort: Exclude<Sort, "route" | "service">): number | null {
  switch (sort) {
    case "tag":
      return hasSplit([route]) ? ROUTE_TAGS.indexOf(routeTag(route.parts)) : null
    case "requests":
      return route.requests
    case "people":
      return route.people
    case "time":
      return totalTime(route)
    case "p50":
      return route.p50_ms
    case "p95":
      return route.p95_ms
    case "p99":
      return route.p99_ms
    case "errors":
      return route.errors
    case "outside":
      return externalShare(route.parts)
  }
}

const byName = (a: RouteLatency, b: RouteLatency) => a.route.localeCompare(b.route) || a.method.localeCompare(b.method) || a.service.localeCompare(b.service)

/** Within one tag or service, the costliest route first. */
const byCost = (a: RouteLatency, b: RouteLatency) => (totalTime(b) ?? 0) - (totalTime(a) ?? 0) || byName(a, b)

/**
 * Routes in a column's order. A route with no value there goes last either
 * way; ties go A to Z, except under one tag or service, where the costliest goes first.
 */
export function sortRoutes(routes: RouteLatency[], sort: Sort, direction: Direction = defaultDirection(sort)): RouteLatency[] {
  const sign = direction === "asc" ? 1 : -1
  if (sort === "route") return [...routes].sort((a, b) => sign * byName(a, b))
  if (sort === "service") return [...routes].sort((a, b) => sign * a.service.localeCompare(b.service) || byCost(a, b))
  const tie = sort === "tag" ? byCost : byName
  return [...routes].sort((a, b) => {
    const x = sortValue(a, sort)
    const y = sortValue(b, sort)
    if (x == null || y == null) return x == null && y == null ? tie(a, b) : x == null ? 1 : -1
    return sign * (x - y) || tie(a, b)
  })
}

/**
 * What a route is, at a glance, from what its requests call: AI when any of
 * them reach Claude, else ESPN, else the NBA, else Other for any other outside
 * call (Yahoo, or plain HTTP), else SVC when one calls our own services
 * (features, sqlmate, fantasy-writer), else DB, a route that only touches
 * Postgres and Redis. Clerk counts as ours and says nothing: any signed-in
 * route can fetch Clerk's keys when their cache runs out. `group` is the
 * anatomy colour the tag is drawn in. Keep the order: it is the column's.
 */
export interface RouteTag {
  key: "ai" | "espn" | "nba" | "svc" | "db" | "other"
  label: string
  group: string
  note: string
}

export const ROUTE_TAGS: readonly RouteTag[] = [
  { key: "ai", label: "AI", group: "claude", note: "calls Claude" },
  { key: "espn", label: "ESPN", group: "espn", note: "calls ESPN" },
  { key: "nba", label: "NBA", group: "nba", note: "calls the NBA" },
  { key: "svc", label: "SVC", group: "services", note: "calls our own services: features, sqlmate or fantasy-writer" },
  { key: "db", label: "DB", group: "postgres", note: "only Postgres and Redis" },
  { key: "other", label: "Other", group: "other", note: "calls Yahoo or another outside service" },
]

const TAG_OF = new Map(ROUTE_TAGS.map((tag) => [tag.key, tag]))

/** Buckets that are ours, for tagging: our code, its queues, its stores, its services, and sign-in. */
const OURS = new Set(["app", "wait", "postgres", "redis", "features", "sqlmate", "fantasy_writer", "clerk"])
const SERVICES = new Set(["features", "sqlmate", "fantasy_writer"])

/**
 * A bucket's key is the evidence of a call, not its value: the backend keeps a
 * key whenever the window's total for it is above zero, then rounds the mean
 * per request to 0.1 ms, so one ESPN call among 10,000 requests reads 0.0.
 */
export function routeTag(parts: Record<string, number>): RouteTag {
  const touched = Object.keys(parts)
  const key: RouteTag["key"] = touched.includes("claude")
    ? "ai"
    : touched.includes("espn")
      ? "espn"
      : touched.includes("nba")
        ? "nba"
        : touched.some((bucket) => !OURS.has(bucket))
          ? "other"
          : touched.some((bucket) => SERVICES.has(bucket))
            ? "svc"
            : "db"
  return TAG_OF.get(key) as RouteTag
}

/** A tag's hover text: what it means, and everything the route waits on, biggest first. */
export function routeTagTitle(parts: Record<string, number>): string {
  const tag = routeTag(parts)
  const waits = Object.entries(parts)
    .filter(([bucket]) => bucket !== "app" && bucket !== "wait")
    .sort((a, b) => b[1] - a[1])
    .map(([bucket]) => bucketLabel(bucket))
  return `${tag.label}: ${tag.note}. ${waits.length ? `Waits on ${waits.join(", ")}.` : "Only our own code."}`
}

/**
 * The colour groups a request's time is drawn in. The backend's buckets
 * (backend/core/request_timing.py) are finer; the groups keep the chart to
 * eight hues and fold the small ones (Yahoo, Clerk, Redis, any other HTTP)
 * into Other, which is grey. The order is the palette's slot order, validated
 * so that neighbours in a stack stay apart for colour-blind readers: keep it.
 * Network (ours) took Yahoo's slot and hue when Yahoo, rarely called, joined
 * Other: its buckets are the page's own (`drawnParts`), not the backend's.
 */
export interface Group {
  key: string
  label: string
  buckets: readonly string[]
  /** What the group's time is, for the key and the table. */
  note: string
}

export const GROUPS: readonly Group[] = [
  { key: "espn", label: "ESPN", buckets: ["espn"], note: "ESPN's fantasy API" },
  {
    key: "postgres",
    label: "Postgres",
    buckets: ["postgres"],
    note: "queries, from checkout to the last row read, less their time on the wire",
  },
  { key: "app", label: "Our code", buckets: ["app"], note: "the backend's own Python, between calls" },
  { key: "wait", label: "Queued", buckets: ["wait"], note: "waiting for a free DB, CPU or provider slot" },
  { key: "nba", label: "NBA", buckets: ["nba"], note: "the NBA's stats API and CDN" },
  {
    key: "network",
    label: "Network (ours)",
    buckets: ["browser", "wire.postgres", "wire.redis", "wire.features", "wire.sqlmate", "wire.fantasy_writer"],
    note: "data in transit between our own pieces: the browser and the api, and the api and Postgres, Redis and our services",
  },
  {
    key: "services",
    label: "Our services",
    buckets: ["features", "sqlmate", "fantasy_writer"],
    note: "features, sqlmate, fantasy-writer, less their time on the wire",
  },
  { key: "claude", label: "Claude", buckets: ["claude"], note: "the Claude API" },
  { key: "other", label: "Other", buckets: ["yahoo", "clerk", "redis", "other_http"], note: "Yahoo, Clerk, Redis, any other HTTP" },
]

const GROUP_OF = new Map(GROUPS.flatMap((group) => group.buckets.map((bucket) => [bucket, group.key] as const)))

/** The page's bucket for the trip between the browser and the api, in Network (ours). */
export const BROWSER = "browser"
/** The page's prefix for one of our own pieces' time on the wire: "wire.postgres". */
const WIRE = "wire."

/** A bucket's colour group; a bucket the page does not know yet is Other. */
export function groupOf(bucket: string): string {
  if (bucket.startsWith(WIRE)) return "network"
  return GROUP_OF.get(bucket) ?? "other"
}

/** The trip between the browser and the api, as the server averages it. */
export type BrowserTrip = Record<string, number>

/**
 * Parts as the page draws them, with Network (ours): each of our own pieces'
 * time on the wire moved out of its bucket ("postgres") into its own
 * ("wire.postgres"), so the parts still add up to the server's time, and the
 * trip between the browser and the api ("browser": a new connection's setup
 * and the transit both ways) added on top, which no server sees. The
 * browser's own wait before sending is left out: it is a queue as much as a
 * trip, and the Network (ours) table shows it apart.
 */
export function drawnParts(
  parts: Record<string, number>,
  wire: Record<string, number> = {},
  browser: BrowserTrip = {},
): Record<string, number> {
  const drawn = { ...parts }
  for (const [bucket, ms] of Object.entries(wire)) {
    const part = drawn[bucket] ?? 0
    const moved = Math.min(part, ms)
    if (moved > 0) {
      drawn[bucket] = part - moved
      drawn[`${WIRE}${bucket}`] = moved
    }
  }
  const trip = (browser.setup ?? 0) + (browser.transit ?? 0)
  if (trip > 0) drawn[BROWSER] = trip
  return drawn
}

/** One line of a route's Network (ours) table: a hop, its time per request, and how it is measured. */
export interface OursRow {
  key: string
  label: string
  ms: number
  note: string
  /** False for the browser's wait before sending, which the bar leaves out. */
  inBar: boolean
  /** True for the trip between the browser and the api: averaged over the requests a page timed. */
  browser: boolean
}

const WIRE_NOTES: Record<string, string> = {
  postgres: "estimated: one measured round trip per query",
  redis: "estimated: one measured round trip per command",
  features: "the call less the time features reports for its own work",
}
const TRANSFERS = "connect, TLS, send and receive only: it reports no time of its own, so its wait for a reply stays in Our services"

/** A route's time on our own network, hop by hop, the trip between the browser and the api first. */
export function oursRows(wire: Record<string, number>, browser: BrowserTrip): OursRow[] {
  const trip: OursRow[] = [
    {
      key: "transit",
      label: "Browser to api and back",
      ms: browser.transit ?? 0,
      note: "the request leaving the browser to the reply's last byte, less the api's own time: through Railway's edge both ways",
      inBar: true,
      browser: true,
    },
    {
      key: "setup",
      label: "New connections",
      ms: browser.setup ?? 0,
      note: "the browser's DNS lookup, TCP and TLS handshakes, on a call that opened a connection",
      inBar: true,
      browser: true,
    },
    {
      key: "queued",
      label: "Before sending",
      ms: browser.queued ?? 0,
      note: "the browser's own queue and any CORS preflight before the request left: not in the bar",
      inBar: false,
      browser: true,
    },
  ]
  const hops: OursRow[] = Object.entries(wire)
    .filter(([, ms]) => ms > 0)
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([bucket, ms]) => ({
      key: `${WIRE}${bucket}`,
      label: bucketLabel(`${WIRE}${bucket}`),
      ms,
      note: WIRE_NOTES[bucket] ?? TRANSFERS,
      inBar: true,
      browser: false,
    }))
  return [...trip.filter((row) => row.ms > 0), ...hops]
}

export interface Segment {
  group: Group
  ms: number
}

/** Parts (ms by bucket) as the groups' segments, in group order, empty ones left out. */
export function segments(parts: Record<string, number>): Segment[] {
  const totals = new Map<string, number>()
  for (const [bucket, ms] of Object.entries(parts)) {
    if (ms > 0) totals.set(groupOf(bucket), (totals.get(groupOf(bucket)) ?? 0) + ms)
  }
  return GROUPS.filter((group) => totals.has(group.key)).map((group) => ({ group, ms: totals.get(group.key) ?? 0 }))
}

/** One line of a bar's tooltip: a group's time and share, and, for a group that folds several buckets, each one's. */
export interface PartRow {
  group: Group
  ms: number
  share: number
  /** Biggest first; empty for a group of one bucket, whose label already names it. */
  buckets: { bucket: string; label: string; ms: number; share: number }[]
  /** An outside call's time on the wire, in phase order: for a group of one bucket that recorded its phases. */
  phases: { phase: Phase; ms: number; share: number }[]
}

/** Phases on the wire by bucket (ms per request), as the backend records them for an outside HTTP call. */
export type Network = Record<string, Record<string, number>>

/**
 * What a bar's tooltip lists: its segments in the bar's order, each with its
 * share of the whole, and under a call's segment, its phases on the wire.
 */
export function partRows(parts: Record<string, number>, network: Network = {}): PartRow[] {
  const segs = segments(parts)
  const total = segs.reduce((sum, segment) => sum + segment.ms, 0)
  const share = (ms: number) => (total > 0 ? ms / total : 0)
  return segs.map(({ group, ms }) => ({
    group,
    ms,
    share: share(ms),
    buckets:
      group.buckets.length > 1
        ? Object.entries(parts)
            .filter(([bucket, bucketMs]) => bucketMs > 0 && groupOf(bucket) === group.key)
            .map(([bucket, bucketMs]) => ({ bucket, label: bucketLabel(bucket), ms: bucketMs, share: share(bucketMs) }))
            .sort((a, b) => b.ms - a.ms)
        : [],
    phases:
      group.buckets.length === 1 && network[group.buckets[0]]
        ? phaseParts(network[group.buckets[0]], ms).map((part) => ({ ...part, share: share(part.ms) }))
        : [],
  }))
}

/**
 * The phases an outside HTTP call's time is split into on the wire (the
 * backend's core/http_phases.py), in the order a call goes through them.
 * Connect and TLS happen only on a call that opens a new connection; a call
 * on a kept-alive one starts at Send.
 */
export interface Phase {
  key: string
  label: string
  note: string
}

export const PHASES: readonly Phase[] = [
  { key: "connect", label: "Connect", note: "the DNS lookup and TCP handshake of a new connection" },
  { key: "tls", label: "TLS", note: "the TLS handshake of a new connection" },
  { key: "send", label: "Send", note: "the request going out" },
  {
    key: "reply",
    label: "Wait for reply",
    note: "from the request sent to the first byte back: one round trip plus the other side's own time",
  },
  { key: "receive", label: "Receive", note: "the rest of the reply arriving; for Claude's streamed replies, Claude writing it" },
  { key: "shared", label: "Shared", note: "waiting on an identical read another request had already sent" },
  { key: "other", label: "Other", note: "in the call but in none of these: the HTTP client's own work, a retry's pause" },
]

const PHASE_OF = new Map(PHASES.map((phase) => [phase.key, phase]))

/** A phase by its key; one the page does not know yet is named by its key. */
export function phaseOf(key: string): Phase {
  return PHASE_OF.get(key) ?? { key, label: key, note: key }
}

/**
 * One bucket's phases, in phase order (unknown ones last), empty ones left
 * out. With `scaleTo`, they are scaled to add up to it: a route's phases are
 * averaged over the requests that recorded them, which a window that starts
 * before the backend recorded any leaves short of its part; their shares hold.
 */
export function phaseParts(phases: Record<string, number>, scaleTo?: number): { phase: Phase; ms: number }[] {
  const recorded = Object.values(phases).reduce((sum, ms) => sum + ms, 0)
  const factor = scaleTo != null && recorded > 0 ? scaleTo / recorded : 1
  const known = PHASES.map((phase) => phase.key)
  const order = (key: string) => (known.includes(key) ? known.indexOf(key) : known.length)
  return Object.entries(phases)
    .filter(([, ms]) => ms > 0)
    .sort(([a], [b]) => order(a) - order(b) || a.localeCompare(b))
    .map(([key, ms]) => ({ phase: phaseOf(key), ms: ms * factor }))
}

/** One outside call's row in a route's Network table: its time per request, split by phase. */
export interface NetworkRow {
  bucket: string
  group: Group
  /** The bucket's time per request, over the requests that recorded phases: its phases added up. */
  ms: number
  phases: Record<string, number>
  /** Connections it opened per request. */
  newConnections: number
  /** What opening one cost: Connect and TLS per new connection, worked out by the server from the window's totals. */
  openMs: number | null
}

/** A route's outside calls with their phases on the wire, the costliest first. */
export function networkRows(
  network: Network,
  newConnections: Record<string, number>,
  openMs: Record<string, number> = {},
): NetworkRow[] {
  const groups = new Map(GROUPS.map((group) => [group.key, group]))
  return Object.entries(network)
    .map(([bucket, phases]) => {
      const opened = newConnections[bucket] ?? 0
      return {
        bucket,
        group: groups.get(groupOf(bucket)) as Group,
        ms: Object.values(phases).reduce((sum, ms) => sum + ms, 0),
        phases,
        newConnections: opened,
        openMs: openMs[bucket] ?? null,
      }
    })
    .filter((row) => row.ms > 0)
    .sort((a, b) => b.ms - a.ms || a.bucket.localeCompare(b.bucket))
}

/** "0.33 per request", "2 per request": new connections a request opens. */
export function formatPerRequest(value: number): string {
  if (!(value > 0)) return "—"
  const rounded = value >= 10 ? Math.round(value) : value >= 1 ? Math.round(value * 10) / 10 : Math.round(value * 100) / 100
  return `${rounded > 0 ? rounded : "<0.01"} per request`
}

/** The groups any of these parts use, in group order: what a key has to name. */
export function groupsUsed(partsList: Record<string, number>[]): Group[] {
  const used = new Set(partsList.flatMap((parts) => segments(parts).map((segment) => segment.group.key)))
  return GROUPS.filter((group) => used.has(group.key))
}

/** Time outside our own code and queues: what the providers and services cost. */
export function externalShare(parts: Record<string, number>): number | null {
  const total = Object.values(parts).reduce((sum, ms) => sum + ms, 0)
  if (total <= 0) return null
  const own = (parts.app ?? 0) + (parts.wait ?? 0)
  return (total - own) / total
}

/** 4 ms, 86 ms, 1.24 s, 12.4 s. */
export function formatMs(ms: number | null | undefined): string {
  if (ms == null) return "—"
  if (ms < 10) return `${ms.toFixed(1)} ms`
  if (ms < 1000) return `${Math.round(ms)} ms`
  if (ms < 10_000) return `${(ms / 1000).toFixed(2)} s`
  return `${(ms / 1000).toFixed(1)} s`
}

/** A route's total time: as formatMs under a minute, then "4.2 min", "3.1 h", "142 h". */
export function formatTotal(ms: number | null | undefined): string {
  if (ms == null || ms < 60_000) return formatMs(ms)
  const [value, unit] = ms < 3_600_000 ? [ms / 60_000, "min"] : [ms / 3_600_000, "h"]
  return `${value < 100 ? value.toFixed(1) : Math.round(value)} ${unit}`
}

export function formatShare(share: number | null | undefined): string {
  if (share == null) return "—"
  if (share > 0 && share < 0.01) return "<1%"
  return `${Math.round(share * 100)}%`
}

/** "1.2 calls", "3 calls": a mean per request. */
export function formatCalls(calls: number | null | undefined): string {
  if (!calls) return "—"
  const rounded = calls >= 10 ? Math.round(calls) : Math.round(calls * 10) / 10
  return `${rounded} ${rounded === 1 ? "call" : "calls"}`
}

/** The route page's address for one route, keeping the window. */
export function routeHref(route: Pick<RouteLatency, "service" | "method" | "route">, window: LatencyWindow): string {
  const params = new URLSearchParams({ method: route.method, route: route.route })
  if (window !== "24h") params.set("window", window)
  if (route.service !== BACKEND) params.set("service", route.service)
  return `/latency/route?${params.toString()}`
}

/** The address of one service's timings, or of all of them. */
export function latencyHref(window: LatencyWindow, service: string): string {
  const params = new URLSearchParams()
  if (window !== "24h") params.set("window", window)
  if (service !== ALL) params.set("service", service)
  return params.size > 0 ? `/latency?${params.toString()}` : "/latency"
}

/** One row per bucket for a route's mean request: the table under the anatomy, biggest first. */
export function bucketRows(
  parts: Record<string, number>,
  calls: Record<string, number>,
): { bucket: string; group: Group; ms: number; share: number; calls: number }[] {
  const total = Object.values(parts).reduce((sum, ms) => sum + ms, 0)
  const groups = new Map(GROUPS.map((group) => [group.key, group]))
  return Object.entries(parts)
    .filter(([, ms]) => ms > 0)
    .map(([bucket, ms]) => ({
      bucket,
      group: groups.get(groupOf(bucket)) as Group,
      ms,
      share: total > 0 ? ms / total : 0,
      calls: calls[bucket] ?? 0,
    }))
    .sort((a, b) => b.ms - a.ms)
}

/** Names the backend's buckets as the table shows them. */
export const BUCKET_LABELS: Record<string, string> = {
  espn: "ESPN",
  yahoo: "Yahoo",
  nba: "NBA",
  claude: "Claude",
  clerk: "Clerk",
  other_http: "Other HTTP",
  features: "features",
  sqlmate: "sqlmate",
  fantasy_writer: "fantasy-writer",
  postgres: "Postgres",
  redis: "Redis",
  wait: "Queued",
  app: "Our code",
}

export function bucketLabel(bucket: string): string {
  if (bucket === BROWSER) return "Browser to api and back"
  if (bucket.startsWith(WIRE)) return `To ${bucketLabel(bucket.slice(WIRE.length))}`
  return BUCKET_LABELS[bucket] ?? bucket
}

/** A round top for a millisecond axis whose half is round too: 1, 2, 2.5 or 5 times a power of ten. */
export function niceMs(max: number): number {
  if (!(max > 0)) return 10
  const power = 10 ** Math.floor(Math.log10(max))
  const step = [1, 2, 2.5, 5, 10].find((m) => m * power >= max) ?? 10
  return step * power
}

/** Axis text for a millisecond tick: "0", "250ms", "1.5s". */
export function msTick(ms: number): string {
  if (ms === 0) return "0"
  if (ms < 1000) return `${Math.round(ms)}ms`
  const seconds = ms / 1000
  return Number.isInteger(seconds) ? `${seconds}s` : `${seconds.toFixed(1)}s`
}

/**
 * When a slice of the series starts, at its width's grain: a clock time in
 * Central for the hour's five-minute slices, a weekday and hour for hourly and
 * six-hourly ones (a day's ends share a clock time), and the date for daily
 * ones, which are UTC days.
 */
export function formatSlice(iso: string, binSeconds: number): string {
  if (binSeconds >= 86_400) return `${formatDay(iso.slice(0, 10))} UTC`
  const ms = Date.parse(iso)
  return binSeconds >= 3600 ? formatDayClockCentral(ms) : formatClockCentral(ms)
}
