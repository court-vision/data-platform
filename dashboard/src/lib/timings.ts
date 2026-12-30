/**
 * The Latency pages' numbers, from what moxie answers. A request is a point of `api.request` with its route as its subject. The
 * backend's also say where the time went, as maps of numbers that moxie adds up by name (backend/services/request_metrics.py):
 * `parts` (the whole split into buckets), `calls`, `network` ("espn.reply": the phases on the wire of an outside call),
 * `new_connections` and `wire` (a bucket's time in transit between our own pieces). The trip between the browser and the api is a
 * point of `browser.trip`, which the page that asked sends back. A window that is too much to read comes from the daily totals: they
 * don't know who asked or where the time went.
 */
import type { Added, Kept, Measured, Total, Totals } from "typestry/metrics"

import { ALL, BACKEND, type LatencyWindow } from "@/lib/latency"
import { firstOf, hoursAgo, pointsOf, readMetrics, readPoints, readTotals } from "@/lib/moxie"

type Numbers = Record<string, number>

export interface LatencyStats {
  requests: number
  /** Answered with a 5xx. */
  errors: number
  p50_ms: number | null
  p95_ms: number | null
  p99_ms: number | null
  mean_ms: number | null
  max_ms: number | null
}

/** Where the time of some requests went: means per request, by bucket. Each map is empty where nobody says. */
export interface Split {
  /** They add up to the mean. */
  parts: Numbers
  calls: Numbers
  /** The requests that recorded their phases on the wire, which the next three are means over. */
  network_requests: number
  /** By bucket, then by phase. */
  network: Record<string, Numbers>
  new_connections: Numbers
  /** What opening one connection cost: Connect and TLS over the connections that were opened. */
  open_ms: Numbers
  /** On our own network, a mean over the requests that recorded it: a share of the bucket's part, never added to it. */
  wire: Numbers
  wire_requests: number
}

/** Between the browser and the api, over the requests that a page timed. */
export interface Trip {
  browser: Numbers
  browser_requests: number
}

export interface RouteLatency extends LatencyStats, Split, Trip {
  service: string
  method: string
  route: string
  /** How many different people asked, where the service knows who does. */
  people: number
}

export interface ServiceLatency extends LatencyStats {
  service: string
}

/** Something else that a service times: a call to another, a job, a model's answer. */
export interface TimedMetric {
  service: string
  name: string
  about: string
  points: number
  failed: number
  p50_ms: number | null
  p95_ms: number | null
  max_ms: number | null
}

interface Asked {
  service: string
  window: LatencyWindow
  since: string
  until: string
  /** The numbers are the daily totals': percentiles within 5%, and not who asked or where the time went. */
  by_day: boolean
}

export interface LatencyOverview extends Asked {
  /** Every service that measures its requests. */
  services: string[]
  totals: LatencyStats
  /** The busiest first. */
  by_service: ServiceLatency[]
  /** The slowest first. */
  timed: TimedMetric[]
  /** The ones that cost their service the most time first. */
  routes: RouteLatency[]
}

export interface LatencyBin extends Pick<Split, "parts" | "wire">, Pick<Trip, "browser"> {
  at: string
  requests: number
  errors: number
  p50_ms: number | null
  p95_ms: number | null
}

export interface SlowRequest {
  started_at: string
  duration_ms: number
  /** As it was answered: 200, 503. */
  status: string
  parts: Numbers
  network: Record<string, Numbers>
  new_connections: Numbers
  wire: Numbers
  trace_id: string | null
  version: string | null
}

export interface RouteLatencyDetail extends Asked {
  /** Null when the route had no requests in the window. */
  route: RouteLatency | null
  bin_seconds: number
  /** Every slice of the window, also one without a request, the oldest first. */
  series: LatencyBin[]
  slowest: SlowRequest[]
}

/* ---------------------------------------------------------------- what is asked */

/** How wide one slice of a window is. */
const SLICES: Record<LatencyWindow, number> = { "1h": 300, "24h": 3600, "7d": 6 * 3600, "30d": 86_400 }
const DAYS: Partial<Record<LatencyWindow, number>> = { "7d": 7, "30d": 30 }
const REQUEST = "api.request"
const TRIP = "browser.trip"
const SPLIT = ["parts", "calls", "network", "new_connections", "wire"]
const SLOWEST = 20

/** Where a window starts: one of days with the first of them, as moxie counts them. */
export function startOf(window: LatencyWindow, now = Date.now()): string {
  const days = DAYS[window]
  return days ? firstOf(days, now) : hoursAgo(window === "1h" ? 1 : 24, now)
}

/** Every route of a service, or of all of them, over the window. */
export async function askLatency(window: LatencyWindow, service: string): Promise<LatencyOverview> {
  const since = startOf(window)
  const whose = service === ALL ? {} : { services: [service] }
  const requests = { ...whose, metrics: [REQUEST], since }
  const [declared, all, byService, routes, trips] = await Promise.all([
    readMetrics({ days: 1 }),
    readTotals(requests),
    service === ALL ? readTotals({ ...requests, by: ["service"] }) : null,
    readTotals({ ...requests, by: ["service", "subject"], maps: SPLIT, different: "user" }),
    service === ALL || service === BACKEND
      ? readTotals({ services: [BACKEND], metrics: [TRIP], since, by: ["subject"], maps: ["trip"] })
      : null,
  ])
  const measured = declared.metrics.filter((metric) => !metric.gone_at)
  const others = measured.filter((metric) => metric.unit === "ms" && metric.name !== REQUEST && (service === ALL || metric.service === service))
  const timed =
    others.length === 0
      ? []
      : (await readTotals({ ...whose, metrics: [...new Set(others.map(({ name }) => name))], since, by: ["service", "metric"] })).totals
  const trip = new Map(trips?.totals.map((total) => [total.subject, total]))
  return {
    ...asked(routes, window, service),
    services: measured.filter(({ name }) => name === REQUEST).map((metric) => metric.service),
    totals: statsOf(all.totals[0]),
    by_service: (byService?.totals ?? []).map((total) => ({ service: total.service ?? "", ...statsOf(total) })),
    timed: timedOf(timed, others),
    routes: routes.totals
      .map((total) => routeOf(total, total.service === BACKEND ? trip.get(total.subject) : undefined))
      .sort((a, b) => b.requests * (b.mean_ms ?? 0) - a.requests * (a.mean_ms ?? 0)),
  }
}

/** One route over the window: slice by slice, and its slowest requests. */
export async function askRoute(method: string, route: string, window: LatencyWindow, service: string): Promise<RouteLatencyDetail> {
  const since = startOf(window)
  const one = { services: [service], subject: `${method} ${route}`, since }
  const requests = { ...one, metrics: [REQUEST] }
  const trip = { ...one, metrics: [TRIP], maps: ["trip"] }
  const slice = SLICES[window]
  const timedByPages = service === BACKEND
  const [whole, slices, slowest, trips, tripSlices] = await Promise.all([
    readTotals({ ...requests, by: ["service", "subject"], maps: SPLIT, different: "user" }),
    readTotals({ ...requests, slice, maps: SPLIT }),
    readPoints({ ...requests, order: "slowest", limit: SLOWEST }),
    timedByPages ? readTotals(trip) : null,
    timedByPages ? readTotals({ ...trip, slice }) : null,
  ])
  const width = slices.slice ?? slice
  return {
    ...asked(whole, window, service),
    route: whole.totals[0] ? routeOf(whole.totals[0], trips?.totals[0]) : null,
    bin_seconds: width,
    // Totals of days don't go into slices of hours
    series: seriesOf(slices, width, tripSlices?.slice === width ? tripSlices.totals : []),
    // By day they would be those of the newest days only
    slowest: whole.read === "days" ? [] : slowest.points.map(slowOf),
  }
}

const asked = ({ since, until, read }: Totals, window: LatencyWindow, service: string): Asked => ({ service, window, since, until, by_day: read === "days" })

/* ---------------------------------------------------------------- what is made of the answers */

export function statsOf(total: Total | undefined): LatencyStats {
  return {
    requests: total ? pointsOf(total) : 0,
    errors: total?.failed ?? 0,
    p50_ms: total?.p50 ?? null,
    p95_ms: total?.p95 ?? null,
    p99_ms: total?.p99 ?? null,
    mean_ms: total?.mean ?? null,
    max_ms: total?.longest ?? null,
  }
}

function routeOf(total: Total, trip: Total | undefined): RouteLatency {
  const [method = "", ...route] = (total.subject ?? "").split(" ")
  return {
    service: total.service ?? "",
    method,
    route: route.join(" "),
    people: total.different ?? 0,
    ...statsOf(total),
    ...splitOf(total),
    ...tripOf(trip),
  }
}

/** The sums as means over so many requests. One without the bucket counts as 0. */
function per(sums: Numbers | undefined, requests: number): Numbers {
  return Object.fromEntries(Object.entries(sums ?? {}).filter(([, sum]) => sum > 0 && requests > 0).map(([key, sum]) => [key, sum / requests]))
}

export function splitOf(total: Total): Split {
  const of = (name: string): Added | undefined => total.maps?.[name]
  const requests = pointsOf(total)
  const network = of("network")
  const opened = of("new_connections")?.sums
  const recorded = network?.points ?? 0
  const parts = per(of("parts")?.sums, requests)
  const wire = of("wire") // of the requests that recorded it: before December 22, 2026 none did
  return {
    parts,
    calls: per(of("calls")?.sums, requests),
    network_requests: recorded,
    network: nested(per(network?.sums, recorded)),
    new_connections: per(opened, recorded),
    open_ms: opening(network?.sums ?? {}, opened ?? {}),
    wire: within(per(wire?.sums, wire?.points ?? 0), parts),
    wire_requests: wire?.points ?? 0,
  }
}

/** {"espn.reply": 140} as {espn: {reply: 140}}. */
export function nested(flat: Numbers): Record<string, Numbers> {
  const found: Record<string, Numbers> = {}
  for (const [key, value] of Object.entries(flat)) {
    const [bucket, phase] = key.split(".")
    if (bucket && phase) (found[bucket] ??= {})[phase] = value
  }
  return found
}

/** From the window's sums: a mean per request would lose it on a busy route, which opens one connection in thousands of them. */
function opening(network: Numbers, opened: Numbers): Numbers {
  const cost = (bucket: string) => (network[`${bucket}.connect`] ?? 0) + (network[`${bucket}.tls`] ?? 0)
  return Object.fromEntries(Object.entries(opened).filter(([, n]) => n > 0).map(([bucket, n]) => [bucket, cost(bucket) / n]))
}

/** A bucket's time on the wire is no more than its part. */
function within(wire: Numbers, parts: Numbers): Numbers {
  return Object.fromEntries(Object.entries(wire).map(([bucket, ms]) => [bucket, Math.min(ms, parts[bucket] ?? 0)] as const).filter(([, ms]) => ms > 0))
}

/** The daily totals know the trip there and back, which is the point's value, and not its parts. */
export function tripOf(total: Total | undefined): Trip {
  if (!total) return { browser: {}, browser_requests: 0 }
  const trip = total.maps?.trip
  if (trip) return { browser: per(trip.sums, trip.points), browser_requests: trip.points }
  return { browser: total.mean == null ? {} : { transit: total.mean }, browser_requests: pointsOf(total) }
}

/** What isn't a request and is timed, the slowest first. */
function timedOf(totals: readonly Total[], declared: readonly Measured[]): TimedMetric[] {
  const about = new Map(declared.map((metric) => [`${metric.service} ${metric.name}`, metric.about]))
  return totals
    .filter(({ service, metric }) => about.has(`${service} ${metric}`)) // another service may measure one of that name in something else
    .map((total) => ({
      service: total.service ?? "",
      name: total.metric ?? "",
      about: about.get(`${total.service} ${total.metric}`) ?? "",
      points: pointsOf(total),
      failed: total.failed,
      p50_ms: total.p50 ?? null,
      p95_ms: total.p95 ?? null,
      max_ms: total.longest ?? null,
    }))
    .sort((a, b) => (b.p95_ms ?? 0) - (a.p95_ms ?? 0) || a.service.localeCompare(b.service) || a.name.localeCompare(b.name))
}

/** Every slice from the first to the last of the window, with the empty ones that moxie leaves out. */
export function seriesOf({ since, until, totals }: Pick<Totals, "since" | "until" | "totals">, seconds: number, trips: readonly Total[] = []): LatencyBin[] {
  const width = seconds * 1000
  const numberOf = (at: string | undefined) => Math.floor(Date.parse(at ?? "") / width)
  const slices = new Map(totals.map((total) => [numberOf(total.at), total]))
  const tripOfSlice = new Map(trips.map((total) => [numberOf(total.at), total]))
  const [first, last] = [numberOf(since), numberOf(until)]
  return Array.from({ length: last - first + 1 }, (_, i) => {
    const total = slices.get(first + i)
    const { requests, errors, p50_ms, p95_ms } = statsOf(total)
    const { parts, wire } = total ? splitOf(total) : { parts: {}, wire: {} }
    return { at: new Date((first + i) * width).toISOString(), requests, errors, p50_ms, p95_ms, parts, wire, browser: tripOf(tripOfSlice.get(first + i)).browser }
  })
}

/** What a request of the backend's says of itself, beside how long it took. Another service's says nothing. */
interface Said {
  parts?: Numbers
  network?: Numbers
  new_connections?: Numbers
  wire?: Numbers
  trace_id?: string
  version?: string
}

function slowOf({ at, value, labels, detail }: Kept): SlowRequest {
  const said = (detail ?? {}) as Said
  const parts = said.parts ?? {}
  return {
    started_at: at,
    duration_ms: value ?? 0,
    status: labels?.status ?? "—",
    parts,
    network: nested(said.network ?? {}),
    new_connections: said.new_connections ?? {},
    wire: within(said.wire ?? {}, parts),
    trace_id: said.trace_id ?? null,
    version: said.version ?? null,
  }
}
