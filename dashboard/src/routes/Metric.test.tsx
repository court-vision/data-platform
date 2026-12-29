import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import type { ReactElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter, Route, Routes } from "react-router"

import { metricQuery } from "@/hooks/useMetrics"
import type { MetricAlert, MetricDetail, MetricSummary } from "@/lib/metrics"
import { Metric, Points } from "@/routes/Metric"
import { pressed } from "@/test-helpers"

// No DOM and no network: the page renders to markup from a query cache filled
// by hand, and is read as text.

const MOVES: MetricSummary = {
  service: "backend", name: "espn.move", about: "A move we sent to ESPN", unit: "ms", subject: "source",
  rules: [{ kind: "in_a_row", count: 3, of: null, limit: null, hours: null, across: "team", subjects: [], level: "critical", title: "ESPN isn't taking our moves", do: "Check one move by hand." }],
  days: [
    { day: "2026-12-24", ok: 20, refused: 1, failed: 0 },
    { day: "2026-12-25", ok: 1200, refused: 0, failed: 4 },
  ],
  ok: 1220, refused: 1, failed: 4, p50: 535, p95: 1070, longest: 1800, last_day: "2026-12-25", gone_at: null,
}
const OPEN: MetricAlert = {
  id: 7, kind: "in_a_row", service: "backend", metric: "espn.move", subject: "", level: "critical", title: "ESPN isn't taking our moves",
  what_to_do: "Check one move by hand.", why: "ESPN answered 404", failures: 4, quiet: false,
  opened_at: "2026-12-25T09:11:40Z", last_at: "2026-12-25T09:12:40Z", told_open_at: "2026-12-25T09:11:41Z", closed_at: null, closed_by: null,
}
function detail(overrides: Partial<MetricDetail> = {}): MetricDetail {
  return {
    window: "30d", since: "2026-11-26", until: "2026-12-25", available: true, metric: MOVES, alerts: [OPEN], closed_alerts: 0,
    reasons_since: "2026-11-26", points_since: "2026-11-26",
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

  test("says how far back it looked when the window has too many points to read", () => {
    expect(one(detail())).not.toContain("too much to read at once")
    const html = one(detail({ reasons_since: "2026-12-20", points_since: "2026-12-23" }))
    expect(html).toContain("the most common first, since Dec 20 (more is too much to read at once)")
    expect(html).toContain("Central time, since Dec 23 (more is too much to read at once)")
  })

  test("the filter in the URL asks for only those points", () => {
    const html = one(detail({ points: [] }), "?show=failed", "failed")
    expect(html).toContain("None in this window that ended failed.")
    expect(html).toMatch(pressed("Failed"))
  })

  test("one nobody measures leads back to the list", () => {
    expect(one(detail({ metric: null }))).toContain("No metric espn.move from backend")
    expect(one(detail({ metric: null }))).toContain('href="/"')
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
