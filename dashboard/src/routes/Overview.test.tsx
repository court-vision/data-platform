import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { metricsNowQuery, metricsQuery } from "@/hooks/useMetrics"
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
  id: 7, service: "backend", metric: "espn.move", subject: "", level: "critical", title: "ESPN isn't taking our moves",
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

function render({ lately = now(), month = days(), search = "" }: { lately?: MetricsNow | Error; month?: MetricsOverview; search?: string } = {}): string {
  const client = new QueryClient({ defaultOptions: { queries: { retryOnMount: false } } })
  if (lately instanceof Error) client.getQueryCache().build(client, { queryKey: metricsNowQuery.queryKey }).setState({ status: "error", error: lately })
  else client.setQueryData(metricsNowQuery.queryKey, lately)
  client.setQueryData(metricsQuery("30d").queryKey, month)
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
    expect(html.indexOf("What we measure of live wire")).toBeLessThan(html.indexOf('id="alerts"'))
    expect(html).toContain(">Every service</button>")
  })

  test("while the numbers can't be read, what each service says of itself still can", () => {
    const html = render({ lately: new Error("the database is down") })
    expect(html).toContain("Could not refresh: the database is down")
    expect(html).toContain('aria-label="Services"')
    expect(html).not.toContain("Showing the last good data")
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
