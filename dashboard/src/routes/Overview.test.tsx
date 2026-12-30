import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { latencyQuery } from "@/hooks/useLatency"
import { hardwareQuery, metricsNowQuery, metricsQuery } from "@/hooks/useMetrics"
import type { Hardware } from "@/lib/hardware"
import type { LatencyOverview, RouteLatency } from "@/lib/latency"
import type { MetricAlert, MetricsOverview, MetricSummary } from "@/lib/metrics"
import type { MetricNow, MetricsNow } from "@/lib/services"
import { Overview } from "@/routes/Overview"
import { pressed } from "@/test-helpers"

// No DOM and no network: the page renders to markup from a query cache filled
// by hand, and is read as text. With no width to measure, the services stand
// in their grid, as on a phone; the map's lines are lib/services.test.ts's.

const UNTIL = "2026-12-25T18:00:00Z"
const hours = (n: number) => Array.from({ length: 24 }, (_, hour) => (hour === 23 ? n : 0))

function measured(service: string, name: string, more: Partial<MetricNow> = {}): MetricNow {
  const ok = more.ok ?? 10
  return {
    service, name, unit: "ms", ok, refused: 0, failed: 0, p50: 20, p95: 90, longest: 400, last_at: "2026-12-25T17:59:30Z",
    hours: hours(ok + (more.failed ?? 0)), failed_hours: hours(more.failed ?? 0), ...more,
  }
}

const OPEN: MetricAlert = {
  id: 7, kind: "in_a_row", service: "backend", metric: "espn.move", subject: "", level: "critical", title: "ESPN isn't taking our moves",
  what_to_do: "Check one move by hand.", why: "ESPN answered 404", failures: 4, quiet: false,
  opened_at: "2026-12-25T09:11:40Z", last_at: "2026-12-25T09:12:40Z", told_open_at: "2026-12-25T09:11:41Z", closed_at: null, closed_by: null,
}
const CLOSED: MetricAlert = {
  ...OPEN, id: 6, level: "warning", title: "Moves don't show", subject: "auto",
  opened_at: "2026-12-22T09:00:00Z", closed_at: "2026-12-22T09:30:00Z", closed_by: "well",
}

function now(overrides: Partial<MetricsNow> = {}): MetricsNow {
  return {
    since: "2026-12-24T18:00:00Z", until: UNTIL, available: true, services: ["backend", "data-platform", "live-wire"], alerts: [],
    up: [
      { service: "api", state: "up", at: "2026-12-25T17:55:00Z", ms: 12, why: null },
      { service: "flows", state: "down", at: "2026-12-25T17:58:00Z", ms: null, why: "answered 503" },
    ],
    metrics: [
      measured("backend", "api.request", { ok: 1200, failed: 4, p50: 28 }),
      measured("backend", "browser.trip", { ok: 300 }),
      measured("live-wire", "wire.push", { ok: 2410 }),
    ],
    ...overrides,
  }
}

const MOVES: MetricSummary = {
  service: "backend", name: "espn.move", about: "A move we sent to ESPN", unit: "ms", subject: "source", rules: [],
  days: [
    { day: "2026-12-24", ok: 20, refused: 1, failed: 0 },
    { day: "2026-12-25", ok: 1200, refused: 0, failed: 4 },
  ],
  ok: 1220, refused: 1, failed: 4, p50: 535, p95: 1070, longest: 1800, last_day: "2026-12-25", gone_at: null,
}
const QUIET: MetricSummary = {
  service: "features", name: "old.one", about: "What we used to measure", unit: "", subject: "", rules: [],
  days: [{ day: "2026-12-24", ok: 0, refused: 0, failed: 0 }, { day: "2026-12-25", ok: 0, refused: 0, failed: 0 }],
  ok: 0, refused: 0, failed: 0, p50: null, p95: null, longest: null, last_day: null, gone_at: "2026-12-20T08:00:00Z",
}
const PUSHES: MetricSummary = { ...MOVES, service: "live-wire", name: "wire.push", about: "A change sent to the open tabs" }

function days(overrides: Partial<MetricsOverview> = {}): MetricsOverview {
  return { window: "30d", since: "2026-11-26", until: "2026-12-25", available: true, alerts: [], closed_alerts: 0, metrics: [MOVES, PUSHES, QUIET], ...overrides }
}

function route(path: string, p95: number): RouteLatency {
  return {
    service: "backend", method: "GET", route: path, requests: 1500, errors: 0, people: 0, p50_ms: 5, p95_ms: p95, p99_ms: p95, mean_ms: 8, max_ms: p95,
    parts: {}, calls: {}, network_requests: 0, network: {}, new_connections: {}, open_ms: {}, wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
  }
}

function routesOf(service: string, routes: RouteLatency[]): LatencyOverview {
  return {
    service, services: ["backend"], window: "24h", since: "2026-12-24T18:00:00Z", until: UNTIL, available: true, by_day: false, by_service: [], timed: [], routes,
    totals: { requests: 0, errors: 0, p50_ms: null, p95_ms: null, p99_ms: null, mean_ms: null, max_ms: null },
  }
}

interface Shown {
  lately?: MetricsNow | Error
  /** Its last refresh failed: what it said before is still in hand. */
  stale?: Error
  month?: MetricsOverview
  search?: string
  routes?: LatencyOverview
  hardware?: Hardware
  /** The window that is still loading, while `hardware` stands in for it. */
  loading?: Hardware["window"]
  /** Why the chart's newest read failed. */
  staleHardware?: Error
}

function render({ lately = now(), stale, month = days(), search = "", routes, hardware, loading, staleHardware }: Shown = {}): string {
  const client = new QueryClient({ defaultOptions: { queries: { retryOnMount: false } } })
  if (lately instanceof Error) client.getQueryCache().build(client, { queryKey: metricsNowQuery.queryKey }).setState({ status: "error", error: lately })
  else client.setQueryData(metricsNowQuery.queryKey, lately)
  if (stale) client.getQueryCache().find({ queryKey: metricsNowQuery.queryKey })!.setState({ status: "error", error: stale })
  client.setQueryData(metricsQuery("30d").queryKey, month)
  client.setQueryData(["dashboard", "services"], { services: [{ key: "data_platform", name: "Data Platform", ok: true, version: "3f1c2ab", uptime_s: 18_540 }], fetched_at: UNTIL })
  if (hardware) client.setQueryData(hardwareQuery(loading ?? hardware.window).queryKey, hardware)
  if (staleHardware) client.getQueryCache().find({ queryKey: hardwareQuery("24h").queryKey })!.setState({ status: "error", error: staleHardware })
  if (routes) client.setQueryData(latencyQuery("24h", "backend").queryKey, routes)
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[`/${search}`]}>
        <Overview />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

const card = (html: string, name: string) => html.split('<button type="button" class="card"').find((part) => part.includes(`class="name">${name}<`))!
const row = (html: string, words: string) => html.split("<tr").find((part) => part.includes(words))!
const tile = (html: string, label: string) => html.split('<dt class="tileLabel">').find((part) => part.startsWith(`${label}<`))!

describe("Overview's services", () => {
  test("each has a card with what it measured, and says when it is down", () => {
    const html = render()
    const backend = card(html, "backend")
    expect(backend).toContain('data-state="up"')
    expect(backend).toContain('class="value">1,204<')
    expect(backend).toContain('class="value">28 ms<')
    expect(backend).toContain('aria-label="The last 24 hours, 4 failed"')
    expect(card(html, "flows")).toContain(">answered 503<")
    expect(card(html, "flows")).toContain('class="word">down<')
    // What a page measures comes by the backend, and is the website's
    expect(card(html, "website")).toContain('class="value">20 ms<')
    expect(card(html, "sqlmate")).toContain(">asleep<")
  })

  test("the tiles count who is up, what failed and what is wrong", () => {
    const html = render({ lately: now({ alerts: [OPEN] }) })
    expect(tile(html, "Services up")).toContain("down: flows")
    expect(tile(html, "Open alerts")).toContain('data-tone="down">1<')
    expect(tile(html, "Failed")).toContain('data-tone="warn">4<')
    expect(tile(html, "Requests")).toContain("half within 28 ms")
    expect(tile(render(), "Open alerts")).toContain("nothing is wrong")
  })

  test("the one in the URL is pressed, and the page shows only its metrics, right under the services", () => {
    const html = render({ search: "?service=live-wire" })
    expect(card(html, "live wire")).toContain('aria-pressed="true"')
    expect(html).toContain("What we measure of live wire")
    expect(html).toContain("A change sent to the open tabs")
    expect(html).not.toContain("A move we sent to ESPN")
    expect(html).toContain(">Every service</button>")
  })

  test("a name that no service has leaves the page as it is", () => {
    const html = render({ search: "?service=gone" })
    expect(html).toContain(">What we measure<")
    expect(html).not.toContain(">Every service</button>")
  })

  test("while the numbers can't be read, what each service says of itself still can", () => {
    const html = render({ lately: new Error("the database is down") })
    expect(html).toContain("Could not refresh: the database is down")
    expect(html).toContain('aria-label="Services"')
    expect(html).not.toContain("Showing the last good data")
    // The window's answer came: what is wrong and what is measured are in it
    expect(render({ lately: new Error("it timed out"), month: days({ alerts: [OPEN] }) })).toContain("Check one move by hand.")
    expect(html).toContain("A move we sent to ESPN")
  })

  test("with older numbers on screen, what each service says now stands beside them", () => {
    const html = render({ stale: new Error("the database is down") })
    expect(html).toContain("Showing the last good data.")
    expect(html).toContain(">Data Platform<")
    expect(card(html, "backend")).toContain('data-state="up"')
    expect(render()).not.toContain(">Data Platform<")
  })

  test("a screen reader hears it when one goes down", () => {
    expect(render()).toContain('<p role="status" class="srOnly">Down: flows</p>')
    expect(render({ lately: now({ up: [] }) })).toContain(">No service is down</p>")
  })
})

describe("the service that was picked", () => {
  const facts = (html: string) => [...html.matchAll(/<dt class="factKey">([^<]*)<\/dt><dd class="factVal">(.*?)<\/dd>/g)].map(([, name, said]) => `${name}: ${said}`)

  test("says how it is, what it measured, what is wrong with it and, where it tells, what it runs", () => {
    expect(facts(render({ search: "?service=backend", lately: now({ alerts: [{ ...OPEN, level: "warning" }] }) }))).toEqual([
      "How it is: Up: it answered 5m ago, in 12 ms", "Last 24 hours: 1,204 measured, 4 failed", "Open alerts: 1",
    ])
    expect(facts(render({ search: "?service=data-platform" }))).toEqual([
      "How it is: Nobody has said how it is yet", "Running: 3f1c2ab, up 5h 9m", "Last 24 hours: nothing measured", "Open alerts: none",
    ])
  })

  test("what its container takes is on its card and up close, and is nothing that it did", () => {
    const takes = [measured("backend", "service.memory", { unit: "MB", ok: 288, p50: 436, longest: 612 }), measured("backend", "service.cpu", { unit: "% of a core", ok: 288, p50: 1.6, longest: 38 })]
    const html = render({ search: "?service=backend", lately: now({ metrics: [...now().metrics, ...takes] }) })
    expect(card(html, "backend")).toContain(">436 MB · 1.6% of a core<")
    expect(card(html, "live wire")).not.toContain("of a core<")
    const text = facts(html).map((fact) => fact.replace(/<[^>]*>/g, ""))
    expect(text).toContain("Memory: 436 MB, 612 MB at most")
    expect(text).toContain("Processor: 1.6% of a core, 38% of a core at most")
    expect(text).toContain("Last 24 hours: 1,204 measured, 4 failed")
    expect(html).toContain('href="/metrics/backend/service.memory"')
    expect(tile(html, "Failed")).toBe(tile(render(), "Failed"))
  })

  test("only its own open alerts are there", () => {
    const lately = now({ alerts: [{ ...OPEN, level: "warning" }, { ...OPEN, id: 8, service: "data-platform", metric: "health", level: "warning", title: "Postgres is slow" }] })
    const html = render({ search: "?service=backend", lately })
    expect(html).toContain("ESPN isn&#x27;t taking our moves")
    expect(html).not.toContain("Postgres is slow")
    expect(render({ search: "?service=live-wire", lately })).not.toContain(">Open alerts<span")
  })

  test("its five slowest routes, and the way to all of them; none for one that answers no requests", () => {
    const routes = [40, 900, 10, 300, 20, 700].map((p95) => route(`/v1/takes/${p95}`, p95))
    const html = render({ search: "?service=backend", routes: routesOf("backend", routes) })
    expect([...html.matchAll(/>\/v1\/takes\/(\d+)</g)].map(([, p95]) => p95)).toEqual(["900", "700", "300", "40", "20"])
    expect(html).toContain('href="/latency?service=backend&amp;sort=p95"')
    expect(row(html, "/v1/takes/900")).toContain('href="/latency/route?method=GET&amp;route=%2Fv1%2Ftakes%2F900"')
    expect(render({ search: "?service=live-wire" })).not.toContain("Slowest routes")
  })

  test("another service's routes don't stand in while its own load", () => {
    const html = render({ search: "?service=backend", routes: routesOf("features", [route("/lineups/week", 90)]) })
    expect(html).toContain("Loading its routes")
    expect(html).not.toContain("/lineups/week")
  })
})

describe("all services together", () => {
  const taken = (more: Partial<Hardware> = {}): Hardware => ({
    window: "24h", available: true, slice_seconds: 900,
    slices: [
      { at: "2026-12-25T17:15:00Z", memory: null, cpu: null, services: 0 },
      { at: "2026-12-25T17:30:00Z", memory: 1580, cpu: 31, services: 8 },
      { at: "2026-12-25T17:45:00Z", memory: 1640, cpu: 24.4, services: 9 },
    ],
    ...more,
  })
  const block = (html: string) => html.split('<section class="block" aria-label="All services together">')[1]?.split("</section>")[0]

  test("the newest numbers stand beside the lines, with how many services they add up", () => {
    const said = block(render({ hardware: taken() }))!
    expect([...said.matchAll(/class="value">([^<]*)</g)].map(([, value]) => value)).toEqual(["1.64 GB", "24% of a core"])
    expect(said).toContain("The last 15 minutes · 9 services added up")
    expect(said).toMatch(pressed("24h"))
  })

  test("it says who the sum is without: not the website, nor one asleep", () => {
    const lately = now({ metrics: ["backend", "features"].map((service) => measured(service, "service.memory", { unit: "MB" })) })
    const said = block(render({ lately, hardware: taken() }))!
    expect(said).toMatch(/are without data platform, clock, .* and backboard, which haven&#x27;t said what they take in the last 24 hours\./)
    for (const name of ["website", "sqlmate", "backend", "features"]) expect(said.split("which")[0]).not.toContain(name)
    const one = now({ metrics: ["service.memory", "service.cpu"].map((metric) => measured("clock", metric)) })
    expect(block(render({ lately: { ...one, metrics: one.metrics.slice(1) }, hardware: taken() }))!.split("which")[0]).not.toContain("clock") // its processor alone counts too
  })

  test("before anybody said anything there is no line to draw", () => {
    const none = taken({ slices: taken().slices.slice(0, 1) })
    expect(block(render({ hardware: none }))).toContain("No service said what it takes in this time.")
    expect(block(render())).toContain("Adding them up")
  })

  test("a read that fails says so, and the last good lines stay", () => {
    const said = block(render({ hardware: taken(), staleHardware: new Error("It took over 5 seconds.") }))!
    expect(said).toContain("Could not refresh it: It took over 5 seconds. Showing the last good data.")
    expect(said).toContain("9 services added up")
    expect(block(render({ hardware: taken() }))).not.toContain("Could not refresh")
  })

  test("while another window loads, the lines on screen keep the name of theirs", () => {
    const said = block(render({ search: "?hardware=7d", loading: "7d", hardware: taken() }))!
    expect(said).toContain("the last 24h, while 7d loads")
    expect(said).toMatch(pressed("7d"))
    expect(block(render({ hardware: taken() }))).not.toContain("loads")
  })

  test("the window is its own, and a service that is picked takes its place", () => {
    expect(block(render({ search: "?hardware=7d", hardware: taken({ window: "7d", slice_seconds: 86_400 }) }))).toMatch(pressed("7d"))
    expect(block(render({ search: "?service=backend", hardware: taken() }))).toBeUndefined()
  })
})

describe("Overview's alerts", () => {
  test("an open alert says what to do and stands apart from those that closed", () => {
    const [open, closed] = render({ lately: now({ alerts: [OPEN] }), month: days({ alerts: [OPEN, CLOSED], closed_alerts: 1 }) }).split(">Closed<")
    expect(open).toContain("Check one move by hand.")
    expect(open).toContain("ESPN answered 404")
    expect(open).not.toContain("Moves don&#x27;t show")
    expect(closed).toContain("Moves don&#x27;t show (auto)")
    expect(row(closed, "Moves don&#x27;t show")).toContain("30m")
  })

  test("a critical one stands above the services, a warning under them", () => {
    const at = (html: string) => [html.indexOf('id="alerts"'), html.indexOf('aria-label="Services"')]
    const [critical, over] = at(render({ lately: now({ alerts: [OPEN] }) }))
    expect(critical).toBeLessThan(over)
    const [warning, under] = at(render({ lately: now({ alerts: [{ ...OPEN, level: "warning" }] }) }))
    expect(warning).toBeGreaterThan(under)
  })

  test("with nothing wrong it says so, and closed ones are counted past those it shows", () => {
    expect(render()).toContain("Nothing is wrong right now.")
    expect(render()).not.toContain(">Closed<")
    const html = render({ month: days({ alerts: [CLOSED], closed_alerts: 140 }) })
    expect(html).toContain(">140</span>")
    expect(html).toContain("in the last 30d, the latest 1 shown")
  })

  test("one that ended after the services were asked is closed, and counted nowhere as open", () => {
    const html = render({ lately: now({ alerts: [OPEN] }), month: days({ alerts: [{ ...OPEN, closed_at: "2026-12-25T18:00:10Z", closed_by: "well" }], closed_alerts: 1 }) })
    expect(html).toContain("Nothing is wrong right now.")
    expect(html.match(/ESPN isn&#x27;t taking our moves/g)).toHaveLength(1)
    expect(tile(html, "Open alerts")).toContain(">0<")
    expect(card(html, "backend")).not.toContain("open alert")
  })

  test("one the window still has as open is left out once the services' own answer no longer names it", () => {
    expect(render({ month: days({ alerts: [OPEN] }) })).toContain("Nothing is wrong right now.")
  })

  test("while another window loads, the ones on screen keep the name of theirs", () => {
    expect(render({ month: days({ window: "7d", alerts: [CLOSED], closed_alerts: 1 }) })).toContain("in the last 7d")
  })
})

describe("Overview's metrics", () => {
  test("each has its counts in its own unit and a link to its page; the quiet ones are folded away", () => {
    const html = render()
    const moves = row(html, "A move we sent to ESPN")
    expect(moves).toContain('href="/metrics/backend/espn.move"')
    expect(moves).toContain(">1,220</td>")
    expect(moves).toContain(">535 ms</td>")
    expect(moves).toContain('aria-label="2 days, 1 with a failure"')
    expect(html).not.toContain("What we used to measure")
    expect(html).toContain(">Show 1 with nothing in 30d</button>")
    expect(html).toMatch(pressed("30d"))
  })

  test("where nothing had a point, they are all there", () => {
    const old = row(render({ month: days({ metrics: [QUIET] }) }), "What we used to measure")
    expect(old).toContain(">gone<")
    expect(old).toContain(">never</td>")
  })

  test("before the tables exist it says why it is empty", () => {
    expect(render({ lately: now({ available: false, metrics: [], up: [] }), month: days({ available: false, metrics: [] }) })).toContain("No metrics yet.")
  })
})
