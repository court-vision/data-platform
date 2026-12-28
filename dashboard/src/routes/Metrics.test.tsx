import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import type { ReactElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter, Route, Routes } from "react-router"

import { metricQuery, metricsQuery } from "@/hooks/useMetrics"
import type { MetricAlert, MetricDetail, MetricsOverview, MetricSummary } from "@/lib/metrics"
import { Metric, Points } from "@/routes/Metric"
import { Metrics } from "@/routes/Metrics"
import { pressed } from "@/test-helpers"

// No DOM and no network: each page renders to markup from a query cache filled
// by hand, and is read as text.

const MOVES: MetricSummary = {
  service: "backend", name: "espn.move", about: "A move we sent to ESPN", unit: "ms", subject: "source",
  rules: [{ kind: "in_a_row", count: 3, across: "team", subjects: [], level: "critical", title: "ESPN isn't taking our moves", do: "Check one move by hand." }],
  days: [
    { day: "2026-12-24", ok: 20, refused: 1, failed: 0 },
    { day: "2026-12-25", ok: 1200, refused: 0, failed: 4 },
  ],
  ok: 1220, refused: 1, failed: 4, p50: 535, p95: 1070, longest: 1800, last_day: "2026-12-25", gone_at: null,
}
const OLD: MetricSummary = {
  service: "features", name: "old.one", about: "What we used to measure", unit: "", subject: "", rules: [],
  days: [{ day: "2026-12-24", ok: 0, refused: 0, failed: 0 }, { day: "2026-12-25", ok: 0, refused: 0, failed: 0 }],
  ok: 0, refused: 0, failed: 0, p50: null, p95: null, longest: null, last_day: null, gone_at: "2026-12-20T08:00:00Z",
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

function overview(overrides: Partial<MetricsOverview> = {}): MetricsOverview {
  return { window: "30d", since: "2026-11-26", until: "2026-12-25", available: true, alerts: [OPEN, CLOSED], closed_alerts: 1, metrics: [MOVES, OLD], ...overrides }
}

function detail(overrides: Partial<MetricDetail> = {}): MetricDetail {
  return {
    window: "30d", since: "2026-11-26", until: "2026-12-25", available: true, metric: MOVES, alerts: [OPEN], closed_alerts: 0,
    subjects: [{ subject: "auto", ok: 1000, refused: 1, failed: 4, p50: 535, p95: 1070, longest: 1800, last_day: "2026-12-25" }],
    reasons: [{ outcome: "failed", why: "ESPN answered 404", points: 4, last_at: "2026-12-25T09:12:40Z" }],
    points: [
      {
        id: "b1", at: "2026-12-25T09:12:40Z", outcome: "failed", subject: "auto", value: 140, stands_for: 1,
        labels: { team: "21", kind: "lineup" }, why: "ESPN answered 404", detail: { expected: 3 },
      },
      { id: "a1", at: "2026-12-25T09:10:00Z", outcome: "ok", subject: "auto", value: 200, stands_for: 10, labels: {}, why: null, detail: null },
    ],
    ...overrides,
  }
}

function render(element: ReactElement, path: string, fill: (client: QueryClient) => void): string {
  const client = new QueryClient()
  fill(client)
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[path]}>{element}</MemoryRouter>
    </QueryClientProvider>,
  )
}

const list = (data: MetricsOverview) => render(<Metrics />, "/metrics", (client) => client.setQueryData(metricsQuery("30d").queryKey, data))

function one(data: MetricDetail, search = "", outcome: "all" | "failed" = "all"): string {
  return render(
    <Routes>
      <Route path="metrics/:service/:name" element={<Metric />} />
    </Routes>,
    `/metrics/backend/espn.move${search}`,
    (client) => client.setQueryData(metricQuery("backend", "espn.move", "30d", outcome).queryKey, data),
  )
}

const row = (html: string, words: string) => html.split("<tr").find((part) => part.includes(words))!

describe("Metrics", () => {
  test("an open alert says what to do and stands apart from those that closed", () => {
    const html = list(overview())
    const [open, closed] = html.split(">Closed<")
    expect(open).toContain("Check one move by hand.")
    expect(open).toContain("ESPN answered 404")
    expect(open).not.toContain("Moves don&#x27;t show")
    expect(closed).toContain("Moves don&#x27;t show (auto)")
    expect(row(closed, "Moves don&#x27;t show")).toContain("30m")
  })

  test("with nothing wrong it says so", () => {
    const html = list(overview({ alerts: [] }))
    expect(html).toContain("Nothing is wrong right now.")
    expect(html).not.toContain(">Closed<")
  })

  test("closed alerts are counted past the ones it shows", () => {
    expect(list(overview())).not.toContain("shown")
    const html = list(overview({ closed_alerts: 140 }))
    expect(html).toContain("140 closed in 30d")
    expect(html).toContain("in the last 30d, the latest 1 shown")
  })

  test("each metric has its counts in its own unit, and a link to its page", () => {
    const html = list(overview())
    const moves = row(html, "A move we sent to ESPN")
    expect(moves).toContain('href="/metrics/backend/espn.move"')
    expect(moves).toContain(">1,220</td>")
    expect(moves).toContain(">535 ms</td>")
    expect(moves).toContain('aria-label="2 days, 1 with a failure"')
    const old = row(html, "What we used to measure")
    expect(old).toContain(">gone<")
    expect(old).toContain(">never</td>")
    expect(html).toMatch(pressed("30d"))
  })

  test("before the tables exist it says why it is empty", () => {
    expect(list(overview({ available: false, alerts: [], metrics: [] }))).toContain("No metrics yet.")
  })
})

describe("Metric", () => {
  test("says its rule, how each subject did, and why points went wrong", () => {
    const html = one(detail())
    expect(html).toContain("Critical after 3 failures in a row, each from another team")
    expect(html).toContain(">By source<")
    expect(row(html, ">auto</th>")).toContain(">1,000</td>")
    expect(html).toContain(">Why not<")
    expect(html).toContain("team 21 · kind lineup")
    expect(html).toContain("{&quot;expected&quot;:3}")
  })

  test("a point that stands for others says for how many", () => {
    expect(one(detail())).toContain("×10")
  })

  test("the filter in the URL asks for only those points", () => {
    const html = one(detail({ points: [] }), "?show=failed", "failed")
    expect(html).toContain("None in this window that ended failed.")
    expect(html).toMatch(pressed("Failed"))
  })

  test("one nobody measures leads back to the list", () => {
    expect(one(detail({ metric: null }))).toContain("No metric espn.move from backend")
  })

  test("before the tables exist it says that, not that the metric is missing", () => {
    const html = one(detail({ available: false, metric: null, alerts: [] }))
    expect(html).toContain("No metrics yet.")
    expect(html).not.toContain("No metric espn.move from backend")
  })

  test("while a filter's points load, the last one's never read as its answer", () => {
    const points = (loading: boolean, of = detail().points) =>
      renderToStaticMarkup(<Points points={of} metric={MOVES} outcome="failed" loading={loading} onOutcome={() => {}} />)
    expect(points(true, [])).toContain("Loading the points.")
    expect(points(true, [])).not.toContain("None in this window")
    expect(points(true)).toContain('aria-busy="true"')
    expect(points(false)).toContain('aria-busy="false"')
  })
})
