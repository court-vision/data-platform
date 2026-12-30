import { describe, expect, test } from "bun:test"

import {
  bucketRows,
  externalShare,
  formatCalls,
  formatMs,
  formatShare,
  formatTotal,
  formatSlice,
  bucketLabel,
  drawnParts,
  groupOf,
  oursRows,
  groupsUsed,
  latencyHref,
  msTick,
  niceMs,
  parseDirection,
  parseSort,
  parseWindow,
  networkRows,
  partRows,
  phaseParts,
  formatPerRequest,
  routeHref,
  routeTag,
  routeTagTitle,
  segments,
  sortRoutes,
} from "@/lib/latency"
import type { RouteLatency } from "@/lib/timings"

function route(overrides: Partial<RouteLatency>): RouteLatency {
  return {
    service: "backend", method: "GET", route: "/v1/x", requests: 1, people: 0, errors: 0,
    p50_ms: 10, p95_ms: 20, p99_ms: 30, mean_ms: 12, max_ms: 40, parts: {}, calls: {},
    network: {}, network_requests: 0, new_connections: {}, open_ms: {},
    wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
    ...overrides,
  }
}

describe("latency", () => {
  test("buckets fold into eight coloured groups and Other, in the palette's order", () => {
    expect(groupOf("fantasy_writer")).toBe("services")
    expect(groupOf("clerk")).toBe("other")
    expect(groupOf("a_bucket_from_next_month")).toBe("other")
    const segs = segments({ app: 40, espn: 200, redis: 1, clerk: 3, sqlmate: 5, postgres: 0 })
    expect(segs.map((s) => [s.group.key, s.ms])).toEqual([["espn", 200], ["app", 40], ["services", 5], ["other", 4]])
    expect(groupsUsed([{ app: 1 }, { espn: 2 }]).map((g) => g.key)).toEqual(["espn", "app"])
  })

  test("our own network takes its hops out of their colours and adds the browser's trip", () => {
    const drawn = drawnParts(
      { postgres: 20, redis: 1, features: 10, app: 30 },
      { postgres: 2.5, redis: 3, features: 4 },
      { setup: 6, transit: 54, queued: 3 },
    )
    // Redis's round trip outlasts the command: the whole part moves, never more.
    expect(drawn).toEqual({
      postgres: 17.5, "wire.postgres": 2.5, redis: 0, "wire.redis": 1, features: 6, "wire.features": 4,
      app: 30, browser: 60,
    })
    expect(segments(drawn).map((s) => [s.group.key, s.ms])).toEqual([
      ["postgres", 17.5], ["app", 30], ["network", 67.5], ["services", 6],
    ])
    expect(groupOf("wire.sqlmate")).toBe("network")
    expect(groupOf("yahoo")).toBe("other")
    expect(bucketLabel("wire.fantasy_writer")).toBe("To fantasy-writer")
    expect(bucketLabel("browser")).toBe("Browser to api and back")
    expect(drawnParts({ app: 5 })).toEqual({ app: 5 })
  })

  test("our own network's table puts the browser's trip first and leaves its queue out of the bar", () => {
    const rows = oursRows({ postgres: 2.5, sqlmate: 1, features: 4 }, { setup: 0, transit: 54, queued: 3 })
    expect(rows.map((row) => [row.label, row.ms, row.inBar])).toEqual([
      ["Browser to api and back", 54, true],
      ["Before sending", 3, false],
      ["To features", 4, true],
      ["To Postgres", 2.5, true],
      ["To sqlmate", 1, true],
    ])
    expect(rows[4].note).toContain("reports no time of its own")
    expect(oursRows({}, {})).toEqual([])
  })

  test("outside our code is everything but our own code and the queues", () => {
    expect(externalShare({ espn: 300, postgres: 50, wait: 25, app: 25 })).toBeCloseTo(0.875)
    expect(externalShare({})).toBeNull()
  })

  test("routes order by total time, p95 or requests", () => {
    const busy = route({ route: "/v1/rankings", requests: 1000, mean_ms: 20, p95_ms: 40 })
    const slow = route({ route: "/v1/matchups", requests: 50, mean_ms: 900, p95_ms: 2000 })
    const many = route({ route: "/v1/health-ish", requests: 5000, mean_ms: 1, p95_ms: 2 })
    expect(sortRoutes([busy, many, slow], "time").map((r) => r.route)).toEqual(["/v1/matchups", "/v1/rankings", "/v1/health-ish"])
    expect(sortRoutes([busy, many, slow], "requests")[0].route).toBe("/v1/health-ish")
    expect(sortRoutes([busy, many, slow], "p95")[0].route).toBe("/v1/matchups")
  })

  test("any column orders either way; routes go A to Z first, numbers biggest first", () => {
    const busy = route({ route: "/v1/rankings", requests: 1000, mean_ms: 20, p50_ms: 15, errors: 0, parts: { app: 20 } })
    const slow = route({ route: "/v1/matchups", requests: 50, mean_ms: 900, p50_ms: 700, errors: 3, parts: { espn: 800, app: 100 } })
    const quiet = route({ route: "/v1/health", requests: 5, mean_ms: 2, p50_ms: null, errors: 0, parts: {} })
    const names = (sort: Parameters<typeof sortRoutes>[1], direction?: "asc" | "desc") =>
      sortRoutes([busy, slow, quiet], sort, direction).map((r) => r.route)

    expect(names("route")).toEqual(["/v1/health", "/v1/matchups", "/v1/rankings"])
    expect(names("route", "desc")).toEqual(["/v1/rankings", "/v1/matchups", "/v1/health"])
    expect(names("time", "asc")).toEqual(["/v1/health", "/v1/rankings", "/v1/matchups"])
    // No p50 and no split: last, whichever way.
    expect(names("p50")).toEqual(["/v1/matchups", "/v1/rankings", "/v1/health"])
    expect(names("p50", "asc")).toEqual(["/v1/rankings", "/v1/matchups", "/v1/health"])
    expect(names("outside")).toEqual(["/v1/matchups", "/v1/rankings", "/v1/health"])
    // A tie goes A to Z in both directions.
    expect(names("errors")).toEqual(["/v1/matchups", "/v1/health", "/v1/rankings"])
    expect(names("errors", "asc")).toEqual(["/v1/health", "/v1/rankings", "/v1/matchups"])
  })

  test("a route's tag is what it calls: AI, then ESPN, then NBA, then Other, then SVC, else DB", () => {
    const tag = (parts: Record<string, number>) => routeTag(parts).label
    expect(tag({ claude: 4000, espn: 300, postgres: 20, app: 50 })).toBe("AI")
    expect(tag({ espn: 200, yahoo: 60, nba: 5, app: 30 })).toBe("ESPN")
    expect(tag({ nba: 30, other_http: 4, postgres: 9 })).toBe("NBA")
    expect(tag({ yahoo: 120, postgres: 10, app: 20 })).toBe("Other")
    expect(tag({ other_http: 40, app: 5 })).toBe("Other")
    expect(tag({ a_bucket_from_next_month: 3, app: 5 })).toBe("Other")
    // An outside call outranks our own services.
    expect(tag({ yahoo: 50, sqlmate: 300 })).toBe("Other")
    expect(tag({ sqlmate: 40, postgres: 6, app: 4 })).toBe("SVC")
    expect(tag({ features: 12 })).toBe("SVC")
    expect(tag({ fantasy_writer: 90, redis: 1 })).toBe("SVC")
    // Postgres, Redis and our own code are DB; Clerk (any signed-in route can fetch its keys) changes nothing.
    expect(tag({ postgres: 6, redis: 1, clerk: 80, wait: 3, app: 4 })).toBe("DB")
    expect(tag({ clerk: 80, sqlmate: 5 })).toBe("SVC")
    expect(tag({})).toBe("DB")
    // A key is a call even when its mean rounds to 0.0 ms (one ESPN call among 10,000 requests).
    expect(tag({ espn: 0, postgres: 3, app: 4 })).toBe("ESPN")
    expect(tag({ sqlmate: 0, postgres: 3 })).toBe("SVC")
    expect(routeTagTitle({ postgres: 3, espn: 0, app: 4 })).toBe("ESPN: calls ESPN. Waits on Postgres, ESPN.")

    expect(routeTagTitle({ espn: 200, postgres: 20, app: 35, wait: 6 })).toBe("ESPN: calls ESPN. Waits on ESPN, Postgres.")
    expect(routeTagTitle({ app: 4 })).toBe("DB: only Postgres and Redis. Only our own code.")
  })

  test("ordered by tag, routes group as AI, ESPN, NBA, SVC, DB, Other, the costliest first within each", () => {
    const chat = route({ route: "/v1/ai/chat", requests: 10, mean_ms: 5000, parts: { claude: 4800, app: 200 } })
    const lineup = route({ route: "/v1/lineup", requests: 100, mean_ms: 300, parts: { espn: 250, app: 50 } })
    const matchup = route({ route: "/v1/matchup", requests: 1000, mean_ms: 200, parts: { espn: 150, app: 50 } })
    const games = route({ route: "/v1/games", requests: 50, mean_ms: 40, parts: { nba: 30, app: 10 } })
    const rankings = route({ route: "/v1/rankings", requests: 900, mean_ms: 8, parts: { postgres: 3, app: 5 } })
    const yahoo = route({ route: "/v1/yahoo", requests: 3, mean_ms: 400, parts: { yahoo: 380, app: 20 } })
    const query = route({ route: "/v1/query", requests: 20, mean_ms: 90, parts: { sqlmate: 70, postgres: 10, app: 10 } })
    const all = [rankings, yahoo, query, games, matchup, chat, lineup]
    expect(sortRoutes(all, "tag").map((r) => r.route)).toEqual([
      "/v1/ai/chat", "/v1/matchup", "/v1/lineup", "/v1/games", "/v1/query", "/v1/rankings", "/v1/yahoo",
    ])
    expect(sortRoutes(all, "tag", "desc").map((r) => r.route)).toEqual([
      "/v1/yahoo", "/v1/rankings", "/v1/query", "/v1/games", "/v1/matchup", "/v1/lineup", "/v1/ai/chat",
    ])
  })

  test("by service, the costliest route of each first, and by tag the ones that don't say what they call last", () => {
    const query = route({ service: "sqlmate", route: "/query", requests: 9 })
    const rare = route({ route: "/v1/rare", parts: { espn: 9, app: 3 } })
    const busy = route({ route: "/v1/busy", requests: 50, parts: { postgres: 3, app: 9 } })
    const names = (routes: RouteLatency[]) => routes.map((r) => r.route)
    expect(names(sortRoutes([query, rare, busy], "service"))).toEqual(["/v1/busy", "/v1/rare", "/query"])
    expect(names(sortRoutes([query, rare, busy], "service", "desc"))).toEqual(["/query", "/v1/busy", "/v1/rare"])
    expect(names(sortRoutes([query, rare, busy], "tag"))).toEqual(["/v1/rare", "/v1/busy", "/query"])
    expect(names(sortRoutes([query, rare, busy], "tag", "desc"))).toEqual(["/v1/busy", "/v1/rare", "/query"])
  })

  test("formats milliseconds, shares and calls for reading", () => {
    expect([formatMs(4.25), formatMs(86.4), formatMs(1240), formatMs(12400), formatMs(null)]).toEqual(["4.3 ms", "86 ms", "1.24 s", "12.4 s", "—"])
    expect([formatShare(0.004), formatShare(0.42), formatShare(null)]).toEqual(["<1%", "42%", "—"])
    expect([formatCalls(1), formatCalls(2.25), formatCalls(0)]).toEqual(["1 call", "2.3 calls", "—"])
    expect([formatTotal(10_400), formatTotal(252_000), formatTotal(11_160_000), formatTotal(511_200_000), formatTotal(null)]).toEqual([
      "10.4 s", "4.2 min", "3.1 h", "142 h", "—",
    ])
  })

  test("an axis tops out at a round number whose half is round", () => {
    expect([niceMs(0), niceMs(87), niceMs(130), niceMs(240), niceMs(2600)]).toEqual([10, 100, 200, 250, 5000])
    expect([msTick(0), msTick(125), msTick(1500), msTick(2000)]).toEqual(["0", "125ms", "1.5s", "2s"])
  })

  test("the window and order come from the URL, unknown values fall back", () => {
    expect([parseWindow("7d"), parseWindow("2d"), parseWindow(null)]).toEqual(["7d", "24h", "24h"])
    // "time", "p95" and "requests" were the picker's: their addresses still work.
    expect([parseSort("p95"), parseSort("requests"), parseSort("service"), parseSort("vibes"), parseSort(null)]).toEqual([
      "p95", "requests", "service", "time", "time",
    ])
    expect([parseDirection(null, "time"), parseDirection(null, "route"), parseDirection(null, "tag"), parseDirection("asc", "p95"), parseDirection("up", "p95")]).toEqual([
      "desc", "asc", "asc", "asc", "desc",
    ])
    expect(routeHref({ service: "backend", method: "GET", route: "/v1/players/{player_id}/stats" }, "7d")).toBe(
      "/latency/route?method=GET&route=%2Fv1%2Fplayers%2F%7Bplayer_id%7D%2Fstats&window=7d",
    )
    expect(routeHref({ service: "backend", method: "POST", route: "/v1/x" }, "24h")).toBe("/latency/route?method=POST&route=%2Fv1%2Fx")
    expect(routeHref({ service: "sqlmate", method: "POST", route: "/query" }, "24h")).toBe("/latency/route?method=POST&route=%2Fquery&service=sqlmate")
    expect(latencyHref("24h", "all")).toBe("/latency")
    expect(latencyHref("24h", "backend")).toBe("/latency?service=backend")
    expect(latencyHref("1h", "sqlmate")).toBe("/latency?window=1h&service=sqlmate")
  })

  test("a bar's tooltip lists its groups in the bar's order, with the buckets a folded group holds", () => {
    const rows = partRows({ app: 40, espn: 150, clerk: 6, redis: 4, sqlmate: 0 })
    expect(rows.map((r) => [r.group.key, r.ms, Math.round(r.share * 100)])).toEqual([["espn", 150, 75], ["app", 40, 20], ["other", 10, 5]])
    // A group of one bucket needs no lines under it; Other names what it folded, biggest first.
    expect(rows[0].buckets).toEqual([])
    expect(rows[2].buckets.map((b) => [b.label, b.ms, Math.round(b.share * 100)])).toEqual([["Clerk", 6, 3], ["Redis", 4, 2]])
    expect(partRows({})).toEqual([])
  })

  test("under an outside call's segment, the tooltip lists its phases on the wire, scaled to the segment", () => {
    // Phases recorded on half the window's requests: their shares hold, scaled to ESPN's 150 ms.
    const network = { espn: { other: 1, reply: 60, tls: 10, connect: 4 }, sqlmate: { reply: 5 } }
    const rows = partRows({ app: 40, espn: 150, sqlmate: 10 }, network)
    expect(rows[0].phases.map((p) => [p.phase.label, p.ms, Math.round(p.share * 100)])).toEqual([
      ["Connect", 8, 4], ["TLS", 20, 10], ["Wait for reply", 120, 60], ["Other", 2, 1],
    ])
    // A folded group lists its buckets, not their phases; a group with none recorded lists nothing.
    expect(rows.find((r) => r.group.key === "services")?.phases).toEqual([])
    expect(partRows({ espn: 150 })[0].phases).toEqual([])
  })

  test("phases come in the order a call goes through them, unknown ones last by name, empty ones left out", () => {
    expect(phaseParts({ receive: 3, zeta: 1, connect: 2, alpha: 1, send: 0 }).map((p) => [p.phase.key, p.phase.label, p.ms])).toEqual([
      ["connect", "Connect", 2], ["receive", "Receive", 3], ["alpha", "alpha", 1], ["zeta", "zeta", 1],
    ])
  })

  test("the network table is the costliest call first, with what opening a connection cost", () => {
    const rows = networkRows(
      { features: { send: 1, reply: 59 }, espn: { connect: 12, tls: 28, reply: 140, receive: 20 }, yahoo: {} },
      { espn: 0.25 },
      { espn: 160, features: 9 },
    )
    // The opening cost is the server's, from the window's totals, shown whatever the rounded count per request.
    expect(rows.map((r) => [r.bucket, r.group.key, r.ms, r.newConnections, r.openMs])).toEqual([
      ["espn", "espn", 200, 0.25, 160],
      ["features", "services", 60, 0, 9],
    ])
    expect(networkRows({ espn: { connect: 1, reply: 9 } }, { espn: 0.5 }).map((r) => r.openMs)).toEqual([null])
    expect([formatPerRequest(0), formatPerRequest(0.25), formatPerRequest(0.004), formatPerRequest(1.25), formatPerRequest(12.4)]).toEqual([
      "—", "0.25 per request", "<0.01 per request", "1.3 per request", "12 per request",
    ])
  })

  test("the bucket table is biggest first, with each bucket's calls", () => {
    const rows = bucketRows({ app: 40, espn: 200, postgres: 10 }, { espn: 1, postgres: 3 })
    expect(rows.map((r) => [r.bucket, r.ms, Math.round(r.share * 100), r.calls])).toEqual([
      ["espn", 200, 80, 1],
      ["app", 40, 16, 0],
      ["postgres", 10, 4, 3],
    ])
  })
})

describe("formatSlice", () => {
  test("names a slice at its grain, so a day's two ends never read alike", () => {
    expect(formatSlice("2026-10-20T19:05:00Z", 300)).toBe("2:05 PM")
    expect(formatSlice("2026-10-20T06:00:00Z", 3600)).toBe("Tue 1 AM")
    expect(formatSlice("2026-10-19T06:00:00Z", 3600)).toBe("Mon 1 AM")
    expect(formatSlice("2026-10-20T00:00:00Z", 86400)).toBe("Oct 20 UTC")
  })
})
