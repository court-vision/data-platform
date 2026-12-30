import { afterEach, describe, expect, test } from "bun:test"
import type { AskTotals, Total, Totals } from "typestry/metrics"

import { askLatency, askRoute, seriesOf, splitOf, startOf, tripOf } from "@/lib/timings"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const total = (more: Partial<Total>): Total => ({ ok: 0, refused: 0, failed: 0, last_day: "2026-12-28", ...more })
const DAY = 86_400_000

describe("where the time went", () => {
  const four = total({
    ok: 3,
    failed: 1,
    maps: {
      parts: { points: 4, sums: { espn: 800, postgres: 40, app: 0 } },
      calls: { points: 4, sums: { espn: 4 } },
      network: { points: 2, sums: { "espn.connect": 20, "espn.tls": 60, "espn.reply": 280 } },
      new_connections: { points: 2, sums: { espn: 1 } },
      wire: { points: 4, sums: { postgres: 60, espn: 8 } },
    },
  })

  test("is a mean per request, and a phase one over the requests that recorded any", () => {
    const split = splitOf(four)
    expect(split.parts).toEqual({ espn: 200, postgres: 10 })
    expect(split.calls).toEqual({ espn: 1 })
    expect(split.network).toEqual({ espn: { connect: 10, tls: 30, reply: 140 } })
    expect([split.network_requests, split.wire_requests]).toEqual([2, 4])
    expect(split.new_connections).toEqual({ espn: 0.5 })
  })

  test("what opening a connection cost is over the connections, not the requests", () => {
    expect(splitOf(four).open_ms).toEqual({ espn: 80 })
  })

  test("a bucket's time on the wire is never more than its part", () => {
    expect(splitOf(four).wire).toEqual({ postgres: 10, espn: 2 })
  })

  test("a request that recorded no time on the wire isn't one that took none", () => {
    const half = { ...four, maps: { ...four.maps, wire: { points: 2, sums: { postgres: 10, espn: 8 } } } }
    expect(splitOf(half).wire).toEqual({ postgres: 5, espn: 4 })
  })

  test("is empty for a service that says only how long it took", () => {
    const { network_requests, wire_requests, ...maps } = splitOf(total({ ok: 90 }))
    expect([network_requests, wire_requests]).toEqual([0, 0])
    for (const map of Object.values(maps)) expect(map).toEqual({})
  })
})

describe("the trip to the browser", () => {
  test("is over the requests that a page timed; the totals of days know only the way there and back", () => {
    expect(tripOf(total({ ok: 2, mean: 55, maps: { trip: { points: 2, sums: { setup: 12, transit: 110, queued: 0 } } } }))).toEqual({
      browser: { setup: 6, transit: 55 }, browser_requests: 2,
    })
    expect(tripOf(total({ ok: 700, mean: 55 }))).toEqual({ browser: { transit: 55 }, browser_requests: 700 })
    expect(tripOf(undefined)).toEqual({ browser: {}, browser_requests: 0 })
  })
})

describe("a route's slices", () => {
  test("are all there, the empty ones too, the first and the last cut off by the window", () => {
    const series = seriesOf(
      {
        since: "2026-12-28T09:20:00Z", until: "2026-12-28T12:05:00Z",
        totals: [total({ at: "2026-12-28T09:00:00Z", ok: 2, p50: 10, p95: 12 }), total({ at: "2026-12-28T11:00:00Z", ok: 1, failed: 1, p50: 30 })],
      },
      3600,
      [total({ at: "2026-12-28T11:00:00Z", ok: 1, mean: 40 })],
    )
    expect(series.map(({ at, requests, errors, p50_ms, browser }) => [at.slice(11, 16), requests, errors, p50_ms, browser])).toEqual([
      ["09:00", 2, 0, 10, {}],
      ["10:00", 0, 0, null, {}],
      ["11:00", 2, 1, 30, { transit: 40 }],
      ["12:00", 0, 0, null, {}],
    ])
  })
})

describe("what the Latency page asks", () => {
  const answer = (totals: Total[], more: Partial<Totals> = {}): Totals => ({ since: "2026-12-27T12:00:00Z", until: "2026-12-28T12:00:00Z", read: "points", totals, ...more })
  const measured = (service: string, name: string, more = {}) => ({ service, name, about: `about ${name}`, unit: "ms", days: [], ok: 0, refused: 0, failed: 0, ...more })
  const declared = {
    since: "2026-12-28", until: "2026-12-28", alerts: [], closed: 0,
    metrics: [measured("backend", "api.request"), measured("backend", "browser.trip"), measured("backend", "ai.spend", { unit: "usd" }), measured("features", "api.request"), measured("old", "api.request", { gone_at: "2026-12-01T00:00:00Z" })],
  }
  const totals = (what: AskTotals): Totals => {
    if (what.maps?.includes("trip")) return answer([total({ subject: "GET /v1/week", ok: 1, maps: { trip: { points: 1, sums: { transit: 50 } } } })])
    if (what.by?.includes("metric"))
      return answer([total({ service: "backend", metric: "browser.trip", ok: 9, p95: 90 }), total({ service: "features", metric: "browser.trip", ok: 1 })])
    if (what.by?.includes("subject"))
      return answer([
        total({ service: "backend", subject: "GET /v1/rankings", ok: 100, mean: 5 }),
        total({ service: "backend", subject: "GET /v1/week", ok: 10, mean: 400, different: 3 }),
        total({ service: "features", subject: "GET /v1/week", ok: 1, mean: 1 }),
      ])
    if (what.by?.includes("service")) return answer([total({ service: "backend", ok: 110 }), total({ service: "features", ok: 1 })])
    return answer([total({ ok: 111, p50: 6 })])
  }

  test("of all services: each one, every route with the costliest first, and what else is timed", async () => {
    playMoxie({ metrics: () => declared, totals })
    const data = await askLatency("24h", "all")
    expect(data.services).toEqual(["backend", "features"])
    expect([data.totals.requests, data.totals.p50_ms, data.by_day]).toEqual([111, 6, false])
    expect(data.by_service.map(({ service }) => service)).toEqual(["backend", "features"])
    expect(data.routes.map(({ service, method, route, people }) => [service, method, route, people])).toEqual([
      ["backend", "GET", "/v1/week", 3], ["backend", "GET", "/v1/rankings", 0], ["features", "GET", "/v1/week", 0],
    ])
    // The trip is the backend's: the same path of another service has none
    expect(data.routes.map(({ browser }) => browser)).toEqual([{ transit: 50 }, {}, {}])
    expect(data.timed.map(({ service, name, about, points }) => [service, name, about, points])).toEqual([["backend", "browser.trip", "about browser.trip", 9]])
  })

  test("of one service: only its own, and the browser's trips for the backend alone", async () => {
    const asked = playMoxie({ metrics: () => declared, totals })
    const data = await askLatency("7d", "features")
    expect(data.by_service).toEqual([])
    const whose = asked.filter(({ what }) => what === "totals").map(({ body }) => (body as AskTotals).services)
    expect(new Set(whose.flat())).toEqual(new Set(["features"]))
    expect(asked.some(({ body }) => (body as AskTotals).metrics?.includes("browser.trip"))).toBe(false)
  })

  test("a route that moxie read by day has slices of a day, and none of its slowest", async () => {
    const byDay = answer([total({ service: "backend", subject: "GET /v1/week", ok: 90_000, mean: 40 })], { read: "days", since: "2026-12-26T00:00:00Z" })
    playMoxie({
      totals: (what) => (what.slice ? { ...byDay, slice: 86_400, totals: [total({ at: "2026-12-27T00:00:00Z", ok: 90_000 })] } : byDay),
      points: () => ({ since: byDay.since, until: byDay.until, points: [{ id: "a", at: byDay.since, service: "backend", metric: "api.request", subject: "GET /v1/week", outcome: "ok", stands_for: 1, value: 9 }] }),
    })
    const data = await askRoute("GET", "/v1/week", "7d", "backend")
    expect([data.by_day, data.bin_seconds, data.slowest]).toEqual([true, 86_400, []])
    expect(data.series.map(({ requests }) => requests)).toEqual([0, 90_000, 0])
  })

  test("the slowest say how each was answered and where its time went", async () => {
    playMoxie({
      totals: () => answer([]),
      points: () => ({
        since: "2026-12-27T12:00:00Z", until: "2026-12-28T12:00:00Z",
        points: [{
          id: "a", at: "2026-12-28T10:00:00Z", service: "backend", metric: "api.request", subject: "GET /v1/week", outcome: "failed", stands_for: 1, value: 1500, labels: { status: "503" },
          detail: { parts: { postgres: 1400, app: 100 }, wire: { postgres: 3 }, network: { "espn.reply": 4 }, trace_id: "0af7" },
        }],
      }),
    })
    const data = await askRoute("GET", "/v1/week", "24h", "backend")
    expect(data.route).toBeNull()
    expect(data.slowest).toEqual([{
      started_at: "2026-12-28T10:00:00Z", duration_ms: 1500, status: "503", parts: { postgres: 1400, app: 100 }, wire: { postgres: 3 },
      network: { espn: { reply: 4 } }, new_connections: {}, trace_id: "0af7", version: null,
    }])
  })
})

test("a week starts with the first of its days in UTC, a day 24 hours ago", () => {
  const now = Date.parse("2026-12-28T15:30:00Z")
  expect((["1h", "24h", "7d"] as const).map((window) => startOf(window, now))).toEqual(["2026-12-28T14:30:00.000Z", "2026-12-27T15:30:00.000Z", "2026-12-22T00:00:00.000Z"])
  expect(Date.parse(startOf("30d", now)) % DAY).toBe(0)
})
