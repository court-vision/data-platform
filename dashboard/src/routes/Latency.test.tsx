import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import type { ReactElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { ShadowBlocks } from "@/components/ShadowBlocks"
import { latencyQuery, routeLatencyQuery, shadowQuery } from "@/hooks/useLatency"
import type { LatencyBin, LatencyOverview, LatencyWindow, RouteLatency, RouteLatencyDetail } from "@/lib/latency"
import { Latency } from "@/routes/Latency"
import { LatencyRoute } from "@/routes/LatencyRoute"
import type { ShadowEndpoint, ShadowOverview } from "@/lib/shadow"
import { pressed } from "@/test-helpers"

// No DOM and no network: each page renders to markup from a query cache filled
// by hand, and is read as text.

const MATCHUP: RouteLatency = {
  method: "GET", route: "/v1/matchups/live/{team_id}", requests: 40, errors: 2,
  p50_ms: 180, p95_ms: 900, p99_ms: 1400, mean_ms: 260, max_ms: 1500,
  parts: { espn: 200, postgres: 20, app: 35, wait: 5 }, calls: { espn: 1, postgres: 3 },
  network: { espn: { connect: 10, tls: 30, send: 1, reply: 140, receive: 15, other: 4 } }, network_requests: 40,
  new_connections: { espn: 0.25 }, open_ms: { espn: 160 },
  wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
}
const RANKINGS: RouteLatency = {
  method: "GET", route: "/v1/rankings", requests: 1200, errors: 0,
  p50_ms: 7, p95_ms: 30, p99_ms: 45, mean_ms: 8, max_ms: 80,
  parts: { postgres: 3, app: 5 }, calls: { postgres: 2 }, network: {}, network_requests: 1200, new_connections: {},
  open_ms: {}, wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
}

function overview(overrides: Partial<LatencyOverview> = {}): LatencyOverview {
  return {
    service: "api", window: "24h", since: "2026-10-19T18:00:00Z", until: "2026-10-20T18:00:00Z", available: true,
    totals: { requests: 1240, errors: 2, p50_ms: 9, p95_ms: 400, p99_ms: 1100, mean_ms: 18, max_ms: 1500 },
    routes: [MATCHUP, RANKINGS],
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

function routeNames(html: string): string[] {
  return [...html.matchAll(/class="nameLink path"[^>]*>([^<]+)</g)].map((match) => match[1])
}

/** The head the table is ordered by, and which way: its label and its aria-sort. */
function sortedBy(html: string): [string, string] | null {
  const match = html.match(/aria-sort="(ascending|descending)"[^>]*><button[^>]*><span>([^<]+)<\/span>/)
  return match ? [match[2], match[1]] : null
}

describe("Latency", () => {
  test("lists the routes costliest first, each with its split and a link to its page", () => {
    const html = render(<Latency />, "/latency", (client) => client.setQueryData(latencyQuery("24h").queryKey, overview()))

    // 40 × 260 ms beats 1,200 × 8 ms.
    expect(routeNames(html)).toEqual(["/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(html).toContain('href="/latency/route?method=GET&amp;route=%2Fv1%2Fmatchups%2Flive%2F%7Bteam_id%7D"')
    expect(html).toContain("Average request: 260 ms · ESPN 200 ms · Postgres 20 ms · Our code 35 ms · Queued 5.0 ms")
    // ESPN and Postgres are outside our code: 220 of 260 ms.
    const matchup = html.split("<tr").find((row) => row.includes("matchups/live"))!
    expect(matchup).toContain(">85%</td>")
    expect(matchup).toContain(">2</td>")
    expect(html).toContain(">1,240</dd>")
    expect(html).toMatch(pressed("24h"))
    // Total time is a column of its own, and the one the table is ordered by.
    expect(matchup).toContain(">10.4 s</td>")
    expect(sortedBy(html)).toEqual(["Total time", "descending"])
    expect(html).not.toContain("Order by")
    // Each route's tag, in its anatomy colour, with what it waits on on hover.
    expect(matchup).toMatch(/data-group="espn" title="ESPN: calls ESPN. Waits on ESPN, Postgres.">ESPN</)
    const rankings = html.split("<tr").find((row) => row.includes("/v1/rankings"))!
    expect(rankings).toContain('data-group="postgres"')
    expect(rankings).toContain(">DB</span>")
  })

  test("ordered by tag, the routes group by what they call", () => {
    const chat: RouteLatency = { ...RANKINGS, route: "/v1/internal/ai/chat", method: "POST", requests: 3, mean_ms: 5000, parts: { claude: 4800, app: 200 } }
    const html = render(<Latency />, "/latency?sort=tag", (client) =>
      client.setQueryData(latencyQuery("24h").queryKey, overview({ routes: [RANKINGS, MATCHUP, chat] })),
    )
    expect(routeNames(html)).toEqual(["/v1/internal/ai/chat", "/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(html)).toEqual(["Tag", "ascending"])
  })

  test("the order and the window come from the URL", () => {
    const html = render(<Latency />, "/latency?window=7d&sort=requests", (client) =>
      client.setQueryData(latencyQuery("7d").queryKey, overview({ window: "7d" })),
    )
    expect(routeNames(html)).toEqual(["/v1/rankings", "/v1/matchups/live/{team_id}"])
    expect(sortedBy(html)).toEqual(["Requests", "descending"])
    expect(html).toMatch(pressed("7d"))
  })

  test("a column's head orders the table either way", () => {
    const fill = (client: QueryClient) => client.setQueryData(latencyQuery("24h").queryKey, overview())
    const fewest = render(<Latency />, "/latency?sort=requests&dir=asc", fill)
    expect(routeNames(fewest)).toEqual(["/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(fewest)).toEqual(["Requests", "ascending"])

    const byName = render(<Latency />, "/latency?sort=route", fill)
    expect(routeNames(byName)).toEqual(["/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(byName)).toEqual(["Route", "ascending"])

    // Every column but the bar's is a head that orders.
    expect(byName.match(/class="sortHead"/g)).toHaveLength(9)
    expect(byName).toContain('<th scope="col">Where the time goes</th>')
  })

  test("while another window loads, the text names the window of the numbers on screen", () => {
    // The 30d answer has not landed: the 24h one stands in for it.
    const html = render(<Latency />, "/latency?window=30d", (client) =>
      client.setQueryData(latencyQuery("30d").queryKey, overview({ window: "24h" })),
    )
    expect(html).toContain("in the last 24h")
    expect(html).not.toContain("in the last 30d")
    expect(html).toMatch(pressed("30d"))
  })

  test("before the backend writes any timings, the page says so", () => {
    const html = render(<Latency />, "/latency", (client) =>
      client.setQueryData(latencyQuery("24h").queryKey, overview({ available: false, routes: [] })),
    )
    expect(html).toContain("No request timings yet.")
    expect(routeNames(html)).toEqual([])
  })
})

const TIMES = { p50_ms: null, p95_ms: null, mean_ms: null }

function question(endpoint: string, overrides: Partial<ShadowEndpoint> = {}): ShadowEndpoint {
  return {
    endpoint, runs: 0, same: 0, tie: 0, mismatch: 0, failed: 0, skipped: 0, compared: 0,
    python: TIMES, rust: TIMES, service: TIMES, speedup: null, answered: {}, last_at: null, ...overrides,
  }
}

function shadow(overrides: Partial<ShadowOverview> = {}): ShadowOverview {
  return {
    window: "24h", since: "2026-10-19T18:00:00Z", until: "2026-10-20T18:00:00Z", available: true,
    endpoints: [
      question("stream_plan", {
        runs: 40, same: 38, tie: 2, compared: 40, python: { p50_ms: 410, p95_ms: 900, mean_ms: 450 },
        rust: { p50_ms: 60, p95_ms: 120, mean_ms: 70 }, speedup: 6.8, answered: { python: 40 },
        last_at: "2026-10-20T17:55:00Z",
      }),
      question("stream_line", {
        runs: 12, same: 9, mismatch: 1, failed: 1, skipped: 1, compared: 10,
        python: { p50_ms: 2400, p95_ms: 5800, mean_ms: 2600 }, rust: { p50_ms: 610, p95_ms: 1400, mean_ms: 700 },
        service: { p50_ms: 540, p95_ms: 1300, mean_ms: 600 }, speedup: 3.9, answered: { python: 12 },
        last_at: "2026-10-20T17:40:00Z",
      }),
      question("trades_find"),
    ],
    issues: [
      {
        at: "2026-10-20T17:40:00Z", endpoint: "stream_line", outcome: "mismatch", answered: "python", fields: ["base"],
        python_ms: 2500, rust_ms: 640, service_ms: 580, error: null, context: { league_id: 1234, window: "6-9" },
        detail: { python_lines: [41.2, 38.6], rust_lines: [41.2, 38.7] }, version: "abc1234def",
      },
      {
        at: "2026-10-20T16:10:00Z", endpoint: "trades_find", outcome: "failed", answered: "python", fields: [],
        python_ms: 900, rust_ms: null, service_ms: null, error: "ReadTimeout", context: { league_id: 1234, team_id: 7 },
        detail: { message: "timed out" }, version: null,
      },
    ],
    ...overrides,
  }
}

describe("Latency's Rust shadow", () => {
  function page(data: ShadowOverview | null, window: LatencyWindow = "24h"): string {
    return render(<Latency />, window === "24h" ? "/latency" : `/latency?window=${window}`, (client) => {
      client.setQueryData(latencyQuery(window).queryKey, overview({ window }))
      if (data) client.setQueryData(shadowQuery(window).queryKey, data)
    })
  }

  test("each question's verdicts, both sides' times and the speedup, above the routes", () => {
    const html = page(shadow())
    expect(html.indexOf("Rust shadow")).toBeLessThan(html.indexOf("aria-label=\"Routes\""))
    expect(html).toContain("1 mismatched")
    expect(html).toContain("50 compared in the last 24h")
    const line = html.split("<tr").find((row) => row.includes("Streaming line"))!
    expect(line).toContain("stream_line")
    expect(line).toContain(">2.40 s → 610 ms</td>")
    expect(line).toContain(">5.80 s → 1.40 s</td>")
    expect(line).toContain(">3.9×</td>")
    expect(line).toMatch(/class="num bad">1</)
    expect(line).toMatch(/class="num warn">1</)
    expect(line).toContain("The service&#x27;s own time: 540 ms at p50")
    expect(line).toContain("<td>Python</td>")
    const plan = html.split("<tr").find((row) => row.includes("Stream planner"))!
    expect(plan).toContain(">410 ms → 60 ms</td>")
    expect(plan).toContain(">6.8×</td>")
    // A question with no runs in the window keeps its row.
    const trades = html.split("<tr").find((row) => row.includes("Trade finder") && row.includes("trades_find"))!
    expect(trades).toContain(">0</td>")
  })

  test("the newest mismatches and failures, with what differed and where", () => {
    const html = page(shadow())
    expect(html).toContain("Shadow mismatches and failures")
    expect(html).toContain("differs: base · lines 41.2, 38.6 vs 41.2, 38.7 (Python vs Rust)")
    expect(html).toContain("league 1234 · matchups 6-9")
    expect(html).toContain("ReadTimeout: timed out")
    expect(html).toContain("league 1234 · team 7")
    expect(html).toContain(">Mismatch<")
    expect(html).toContain(">Failed<")
  })

  test("a quiet window says so in both blocks", () => {
    const quiet = [question("stream_plan"), question("stream_line"), question("trades_find")]
    const html = page(shadow({ window: "1h", endpoints: quiet, issues: [] }), "1h")
    expect(html).toContain("No shadow comparisons in the last 1h.")
    expect(html).toContain("None in the last 1h.")
    expect(html).not.toContain("0 mismatched")
  })

  test("before the backend keeps comparisons, and while they load", () => {
    expect(page(shadow({ available: false, endpoints: [], issues: [] }))).toContain("No shadow comparisons yet.")
    expect(page(null)).toContain("Loading the shadow")
  })

  test("a failed refresh says so even before the backend keeps comparisons", () => {
    const html = render(
      <ShadowBlocks data={shadow({ available: false, endpoints: [], issues: [] })} error={new Error("Bad gateway.")} window="24h" right={null} now={0} />,
      "/latency",
      () => {},
    )
    expect(html).toContain("Could not refresh the shadow: Bad gateway.")
    expect(html).toContain("No shadow comparisons yet.")
  })

  test("the shadow shows whatever the timings' state", () => {
    const withoutTimings = render(<Latency />, "/latency", (client) => {
      client.setQueryData(latencyQuery("24h").queryKey, overview({ available: false, routes: [] }))
      client.setQueryData(shadowQuery("24h").queryKey, shadow())
    })
    expect(withoutTimings).toContain("No request timings yet.")
    expect(withoutTimings).toContain("50 compared in the last 24h")
    expect(withoutTimings.indexOf("Rust shadow")).toBeLessThan(withoutTimings.indexOf("No request timings yet."))

    const timingsLoading = render(<Latency />, "/latency", (client) =>
      client.setQueryData(shadowQuery("24h").queryKey, shadow()),
    )
    expect(timingsLoading).toContain("Loading latency")
    expect(timingsLoading).toContain("50 compared in the last 24h")
  })
})

function bin(at: string, overrides: Partial<LatencyBin> = {}): LatencyBin {
  return { at, requests: 0, errors: 0, p50_ms: null, p95_ms: null, parts: {}, wire: {}, browser: {}, ...overrides }
}

function detail(window: LatencyWindow, overrides: Partial<RouteLatencyDetail> = {}): RouteLatencyDetail {
  return {
    service: "api", window, since: "2026-10-20T15:00:00Z", until: "2026-10-20T18:00:00Z", available: true,
    bin_seconds: 3600, route: MATCHUP,
    series: [
      bin("2026-10-20T15:00:00Z", { requests: 10, p50_ms: 150, p95_ms: 600, parts: { espn: 150, app: 30 } }),
      bin("2026-10-20T16:00:00Z"),
      bin("2026-10-20T17:00:00Z", { requests: 30, errors: 2, p50_ms: 190, p95_ms: 950, parts: { espn: 210, postgres: 20, app: 40 } }),
    ],
    slowest: [
      {
        started_at: "2026-10-20T17:12:00Z", duration_ms: 1500, status_code: 502,
        parts: { espn: 1400, app: 100 }, calls: { espn: 1 }, network: { espn: { connect: 300, tls: 600, reply: 500 } },
        new_connections: { espn: 1 }, wire: {}, browser: {}, trace_id: "0af7651916cd43dd8448eb211c80319c",
        version: "abc1234def",
      },
    ],
    ...overrides,
  }
}

describe("LatencyRoute", () => {
  const PATH = "/latency/route?method=GET&route=%2Fv1%2Fmatchups%2Flive%2F%7Bteam_id%7D"

  test("shows the route's times, its split per bucket and its slowest requests", () => {
    const html = render(<LatencyRoute />, PATH, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey, detail("24h")),
    )

    expect(html).toContain("/v1/matchups/live/{team_id}</h1>")
    expect(html).toMatch(/data-group="espn" title="ESPN: [^"]*">ESPN</)
    expect(html).toContain(">900 ms</dd>")
    // The bucket table: biggest first, with calls per request.
    const table = html.split('aria-label="Average request"')[1].split("</table>")[0]
    const rows = table.split("<tr").slice(2)
    expect(rows[0]).toContain(">ESPN</span>")
    expect(rows[0]).toContain(">77%</td>")
    expect(rows[0]).toContain(">1 call</td>")
    // The slowest request: its status, its split, its trace id and version.
    expect(html).toContain("0af7651916cd43dd8448eb211c80319c")
    expect(html).toContain(">abc1234</span>")
    expect(html).toContain("1.50 s · ESPN 1.40 s · Our code 100 ms")
    // Two lines on the percentile chart, and a stack per slice that had requests.
    expect(html.match(/class="line p(50|95)"/g)).toHaveLength(2)
    expect(html.match(/class="stack"/g)).toHaveLength(5)
  })

  test("splits the route's outside calls into their phases on the wire", () => {
    const html = render(<LatencyRoute />, PATH, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey, detail("24h")),
    )
    const block = html.split('aria-label="Calls on the wire"')[1].split("</section>")[0]
    expect(block).toContain("per request, over the last 24h")
    const heads = block.split("</thead>")[0].match(/<th[^>]*>([^<]+)<\/th>/g)?.map((th) => th.replace(/<[^>]+>/g, ""))
    expect(heads).toEqual(["Call", "Time", "Connect", "TLS", "Send", "Wait for reply", "Receive", "Shared", "Other", "New connections"])
    const [row] = block.split("<tbody>")[1].split("<tr").slice(1)
    expect(row).toContain(">ESPN</span>")
    expect(row).toContain(">200 ms<")
    expect(row).toContain('>140 ms<span class="under">70%</span>')
    expect(row).toContain('>0.25 per request<span class="under">160 ms to open</span>')
  })

  test("draws our own network as its own colour and lists it hop by hop", () => {
    const ours = {
      ...MATCHUP,
      parts: { espn: 200, postgres: 20, features: 10, app: 30 },
      wire: { postgres: 2.5, features: 4 },
      wire_requests: 40,
      browser: { setup: 6, transit: 54, queued: 3 },
      browser_requests: 30,
    }
    const html = render(<LatencyRoute />, PATH, (client) =>
      client.setQueryData(
        routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey,
        detail("24h", {
          route: ours,
          series: [bin("2026-10-20T17:00:00Z", { requests: 30, parts: { espn: 210, postgres: 20, app: 40 },
                                                  wire: { postgres: 2 }, browser: { setup: 0, transit: 50 } })],
        }),
      ),
    )
    // The average request: the api's 260 ms and the 60 ms trip, with each hop out of its own colour.
    const average = html.split('aria-label="Average request"')[1].split("</section>")[0]
    expect(average).toContain("320 ms")
    expect(average).toContain("260 ms in the api, 60 ms between it and the browser")
    expect(average).toContain(">Browser to api and back</span>")
    expect(average).toContain(">To Postgres</span>")
    const block = html.split('aria-label="Network (ours)"')[1].split("</section>")[0]
    expect(block).toContain("the browser&#x27;s rows over the 30 of 40 requests a page timed")
    const rows = block.split("<tbody>")[1].split("<tr").slice(1).map((row) => `<tr${row}`.replace(/<[^>]+>/g, "|"))
    expect(rows.map((row) => row.split("|").filter(Boolean).slice(0, 2))).toEqual([
      ["Browser to api and back", "54 ms"],
      ["New connections", "6.0 ms"],
      ["Before sending", "3.0 ms"],
      ["To features", "4.0 ms"],
      ["To Postgres", "2.5 ms"],
    ])
    expect(block).toContain("estimated: one measured round trip per query")
    // The slice's column carries Network (ours) too, and the key names it.
    expect(html).toContain('data-group="network"')
    expect(html).toContain("Network (ours)")
  })

  test("a route with nothing on our own network yet says when it will", () => {
    const html = render(<LatencyRoute />, PATH, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey, detail("24h")),
    )
    const block = html.split('aria-label="Network (ours)"')[1].split("</section>")[0]
    expect(block).toContain("Nothing recorded for this route yet")
  })

  test("a window that starts before phases were recorded says how many requests they cover", () => {
    const partly = { ...MATCHUP, network_requests: 12 }
    const html = render(<LatencyRoute />, PATH, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey, detail("24h", { route: partly })),
    )
    expect(html).toContain("over the 12 of 40 requests that recorded phases")
  })

  test("a route with no phases says why: none recorded yet, or none of its calls split", () => {
    const fill = (route: RouteLatency) => (client: QueryClient) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "24h").queryKey, detail("24h", { route }))
    expect(render(<LatencyRoute />, PATH, fill({ ...MATCHUP, network: {}, network_requests: 0 }))).toContain(
      "No phases recorded for this route yet",
    )
    expect(render(<LatencyRoute />, PATH, fill({ ...MATCHUP, network: {}, network_requests: 40 }))).toContain(
      "No outside call was split on the wire in the requests covered (Postgres, Redis, Clerk and the NBA stats library never are).",
    )
  })

  test("a route with no requests in the window says so, and keeps the window choice", () => {
    const html = render(<LatencyRoute />, `${PATH}&window=1h`, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "1h").queryKey, detail("1h", { route: null, series: [], slowest: [] })),
    )
    expect(html).toContain("No GET requests to this route in the last 1h.")
    expect(html).toMatch(pressed("1h"))
    expect(html).toContain('href="/latency?window=1h"')
  })

  test("without a route there is nothing to show", () => {
    const html = render(<LatencyRoute />, "/latency/route", () => {})
    expect(html).toContain("No route given")
  })
})
