import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import type { ReactElement } from "react"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { QuestionBlocks } from "@/components/QuestionBlocks"
import { latencyQuery as routesQuery, questionsQuery, routeLatencyQuery as routeQuery } from "@/hooks/useLatency"
import type { LatencyBin, LatencyOverview, LatencyWindow, RouteLatency, RouteLatencyDetail } from "@/lib/latency"
import { Latency } from "@/routes/Latency"
import { LatencyRoute } from "@/routes/LatencyRoute"
import type { Question, QuestionsOverview } from "@/lib/questions"
import { pressed } from "@/test-helpers"

const latencyQuery = (window: LatencyWindow, service = "backend") => routesQuery(window, service)
const routeLatencyQuery = (method: string, route: string, window: LatencyWindow, service = "backend") => routeQuery(method, route, window, service)

// No DOM and no network: each page renders to markup from a query cache filled
// by hand, and is read as text.

const MATCHUP: RouteLatency = {
  service: "backend", method: "GET", route: "/v1/matchups/live/{team_id}", requests: 40, people: 0, errors: 2,
  p50_ms: 180, p95_ms: 900, p99_ms: 1400, mean_ms: 260, max_ms: 1500,
  parts: { espn: 200, postgres: 20, app: 35, wait: 5 }, calls: { espn: 1, postgres: 3 },
  network: { espn: { connect: 10, tls: 30, send: 1, reply: 140, receive: 15, other: 4 } }, network_requests: 40,
  new_connections: { espn: 0.25 }, open_ms: { espn: 160 },
  wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
}
const RANKINGS: RouteLatency = {
  service: "backend", method: "GET", route: "/v1/rankings", requests: 1200, people: 0, errors: 0,
  p50_ms: 7, p95_ms: 30, p99_ms: 45, mean_ms: 8, max_ms: 80,
  parts: { postgres: 3, app: 5 }, calls: { postgres: 2 }, network: {}, network_requests: 1200, new_connections: {},
  open_ms: {}, wire: {}, wire_requests: 0, browser: {}, browser_requests: 0,
}

function overview(overrides: Partial<LatencyOverview> = {}): LatencyOverview {
  return {
    service: "backend", services: ["backend"], window: "24h", since: "2026-10-19T18:00:00Z", until: "2026-10-20T18:00:00Z", available: true, by_day: false,
    totals: { requests: 1240, errors: 2, p50_ms: 9, p95_ms: 400, p99_ms: 1100, mean_ms: 18, max_ms: 1500 },
    by_service: [], timed: [], routes: [MATCHUP, RANKINGS],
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
    const html = render(<Latency />, "/latency?service=backend", (client) => client.setQueryData(latencyQuery("24h").queryKey, overview()))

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
    const html = render(<Latency />, "/latency?service=backend&sort=tag", (client) =>
      client.setQueryData(latencyQuery("24h").queryKey, overview({ routes: [RANKINGS, MATCHUP, chat] })),
    )
    expect(routeNames(html)).toEqual(["/v1/internal/ai/chat", "/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(html)).toEqual(["Tag", "ascending"])
  })

  test("the order and the window come from the URL", () => {
    const html = render(<Latency />, "/latency?service=backend&window=7d&sort=requests", (client) =>
      client.setQueryData(latencyQuery("7d").queryKey, overview({ window: "7d" })),
    )
    expect(routeNames(html)).toEqual(["/v1/rankings", "/v1/matchups/live/{team_id}"])
    expect(sortedBy(html)).toEqual(["Requests", "descending"])
    expect(html).toMatch(pressed("7d"))
  })

  test("a column's head orders the table either way", () => {
    const fill = (client: QueryClient) => client.setQueryData(latencyQuery("24h").queryKey, overview())
    const fewest = render(<Latency />, "/latency?service=backend&sort=requests&dir=asc", fill)
    expect(routeNames(fewest)).toEqual(["/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(fewest)).toEqual(["Requests", "ascending"])

    const byName = render(<Latency />, "/latency?service=backend&sort=route", fill)
    expect(routeNames(byName)).toEqual(["/v1/matchups/live/{team_id}", "/v1/rankings"])
    expect(sortedBy(byName)).toEqual(["Route", "ascending"])

    // Every column but the bar's is a head that orders.
    expect(byName.match(/class="sortHead"/g)).toHaveLength(9)
    expect(byName).toContain('<th scope="col">Where the time goes</th>')
  })

  test("while another window loads, the text names the window of the numbers on screen", () => {
    // The 30d answer has not landed: the 24h one stands in for it.
    const html = render(<Latency />, "/latency?service=backend&window=30d", (client) =>
      client.setQueryData(latencyQuery("30d").queryKey, overview({ window: "24h" })),
    )
    expect(html).toContain("in the last 24h")
    expect(html).not.toContain("in the last 30d")
    expect(html).toMatch(pressed("30d"))
  })

  test("before the backend writes any timings, the page says so", () => {
    const html = render(<Latency />, "/latency?service=backend", (client) =>
      client.setQueryData(latencyQuery("24h").queryKey, overview({ available: false, routes: [] })),
    )
    expect(html).toContain("No request timings yet.")
    expect(routeNames(html)).toEqual([])
  })
})

describe("Latency's services", () => {
  const QUERY: RouteLatency = {
    ...RANKINGS, service: "sqlmate", method: "POST", route: "/query", requests: 90, errors: 3, mean_ms: 40, parts: {}, calls: {}, network_requests: 0,
  }

  test("the picker lists every service that times its requests, and the one in the URL is pressed", () => {
    const html = render(<Latency />, "/latency?service=sqlmate", (client) =>
      client.setQueryData(latencyQuery("24h", "sqlmate").queryKey, overview({ service: "sqlmate", services: ["backend", "sqlmate"], routes: [QUERY] })),
    )
    expect(html).toMatch(pressed("sqlmate"))
    expect(html).not.toMatch(pressed("backend"))
    expect(routeNames(html)).toEqual(["/query"])
    expect(html).toContain('href="/latency/route?method=POST&amp;route=%2Fquery&amp;service=sqlmate"')
  })

  test("one that says only how long it took has no tags, no bars and no questions", () => {
    const html = render(<Latency />, "/latency?service=sqlmate", (client) =>
      client.setQueryData(latencyQuery("24h", "sqlmate").queryKey, overview({ service: "sqlmate", services: ["backend", "sqlmate"], routes: [QUERY] })),
    )
    for (const gone of ["Where the time goes", "Outside our code", ">Tag<", "Questions to features", "ESPN, NBA, Other"]) expect(html).not.toContain(gone)
    expect(html).toContain(">3.60 s</td>")
  })

  test("the service in the URL can be left, whatever times its requests", () => {
    const html = render(<Latency />, "/latency?service=backend", (client) =>
      client.setQueryData(latencyQuery("24h").queryKey, overview({ services: ["data-platform"], routes: [] })))
    expect(html).toMatch(pressed("backend"))
    for (const other of ["All", "data platform"]) expect(html).toMatch(new RegExp(`<button[^>]*>(?:<[^>]*>)*${other}<`))
  })

  test("a shorter window can be picked while a long one still loads", () => {
    const loading = (path: string) => render(<Latency />, path, () => {})
    expect(loading("/latency?service=sqlmate&window=30d")).toMatch(/<button[^>]*>(?:<[^>]*>)*24h</)
    expect(loading("/latency?service=backend&window=30d").split(">Over<")).toHaveLength(2)
  })

  test("a window that can't be loaded keeps the way to a shorter one, and back to them all", () => {
    const html = render(<Latency />, "/latency?service=sqlmate&window=30d", (client) => {
      client.setDefaultOptions({ queries: { retryOnMount: false } })
      client.getQueryCache().build(client, { queryKey: latencyQuery("30d", "sqlmate").queryKey }).setState({ status: "error", error: new Error("timed out") })
    })
    expect(html).toContain("Could not load the timings: timed out")
    expect(html).toMatch(/<button[^>]*>(?:<[^>]*>)*24h</)
    expect(html).toMatch(/<button[^>]*>(?:<[^>]*>)*All</)
  })

  test("a month says that it is added up by day, and what 24h knows more", () => {
    const page = (by_day: boolean) =>
      render(<Latency />, "/latency?service=backend&window=30d", (client) =>
        client.setQueryData(latencyQuery("30d").queryKey, overview({ window: "30d", by_day, routes: [{ ...RANKINGS, parts: {} }] })))
    expect(page(true)).toContain("p50, p95 and p99 are within 5%. Pick 24h to see who asked")
    expect(page(false)).not.toContain("within 5%")
  })

  test("how many people used a route has its column once a service knows who asks", () => {
    const page = (routes: RouteLatency[]) =>
      render(<Latency />, "/latency?service=backend&sort=people", (client) => client.setQueryData(latencyQuery("24h").queryKey, overview({ routes })))
    const html = page([{ ...MATCHUP, people: 3 }, { ...RANKINGS, people: 21 }])
    expect(sortedBy(html)).toEqual(["People", "descending"])
    expect(routeNames(html)).toEqual(["/v1/rankings", "/v1/matchups/live/{team_id}"])
    expect(html).toContain(">21</td>")
    expect(page([MATCHUP, RANKINGS])).not.toContain(">People<")
  })
})

describe("Latency of all services", () => {
  const QUERY: RouteLatency = { ...RANKINGS, service: "sqlmate", method: "POST", route: "/query", requests: 90, errors: 3, parts: {}, calls: {} }
  const every = (overrides: Partial<LatencyOverview> = {}) =>
    overview({
      service: "all", services: ["backend", "sqlmate"], routes: [MATCHUP, QUERY],
      by_service: [
        { service: "backend", requests: 40, errors: 0, p50_ms: 180, p95_ms: 900, p99_ms: 1400, mean_ms: 260, max_ms: 1500 },
        { service: "sqlmate", requests: 90, errors: 3, p50_ms: 7, p95_ms: 30, p99_ms: 45, mean_ms: 8, max_ms: 80 },
      ],
      timed: [{ service: "backend", name: "browser.trip", about: "The way between a page and the backend", points: 1204, failed: 2, p50_ms: 52, p95_ms: 210, max_ms: 4100 }],
      ...overrides,
    })
  const page = (data: LatencyOverview, search = "") =>
    render(<Latency />, `/latency${search}`, (client) => client.setQueryData(latencyQuery(data.window, "all").queryKey, data))
  const row = (html: string, words: string) => html.split("<tr").find((part) => part.includes(words))!

  test("it is what the page opens on: each service beside the others, its name leading to its own", () => {
    const html = page(every())
    expect(html).toMatch(pressed("All"))
    const sqlmate = row(html.split('aria-label="Services"')[1], ">sqlmate<")
    expect(sqlmate).toContain('href="/latency?service=sqlmate"')
    expect(sqlmate).toContain(">7.0 ms</td>")
    expect(sqlmate).toMatch(/class="num bad">3</)
    expect(page(every({ window: "7d" }), "?window=7d")).toContain('href="/latency?window=7d&amp;service=sqlmate"')
  })

  test("a route says whose it is, and only one that says where its time went has a tag and a bar", () => {
    const html = page(every())
    expect(routeNames(html)).toEqual([MATCHUP.route, "/query"])
    const [matchup, query] = [row(html, MATCHUP.route), row(html, ">/query<")]
    expect(matchup).toContain(">backend</td>")
    expect(matchup).toContain('data-group="espn"')
    expect(query).toContain(">sqlmate</td>")
    expect(query).not.toContain("data-group=")
    expect(query).toContain('service=sqlmate"')
    expect(html).not.toContain("Questions to features")
  })

  test("of many routes the costliest are shown, with the way to the rest", () => {
    const routes = Array.from({ length: 40 }, (_, i) => ({ ...QUERY, route: `/q${i}`, requests: 1000 - i }))
    const html = page(every({ routes }))
    expect(routeNames(html)).toEqual(routes.slice(0, 25).map((r) => r.route))
    expect(html).toContain(">Show all 40</button>")
    // One service's own are all there
    expect(routeNames(render(<Latency />, "/latency?service=sqlmate", (client) =>
      client.setQueryData(latencyQuery("24h", "sqlmate").queryKey, overview({ service: "sqlmate", routes }))))).toHaveLength(40)
  })

  test("whatever else is timed is under them, by the service it is about", () => {
    const html = page(every())
    const trip = row(html.split('aria-label="Everything else we time"')[1], "browser.trip")
    expect(trip).toContain('href="/metrics/backend/browser.trip"')
    expect(trip).toContain(">website</td>")
    expect(trip).toContain(">52 ms</td>")
    expect(trip).toContain(">4.10 s</td>")
    expect(page(every({ timed: [] }))).not.toContain("Everything else we time")
  })
})

function asked(question: string, overrides: Partial<Question> = {}): Question {
  return {
    question, answered: 0, failed: 0, not_asked: 0, trip: { p50_ms: null, p95_ms: null }, service: { p50_ms: null, p95_ms: null },
    last_at: "2026-10-20T17:55:00Z", ...overrides,
  }
}

function questions(overrides: Partial<QuestionsOverview> = {}): QuestionsOverview {
  return {
    window: "24h", since: "2026-10-19T18:00:00Z", until: "2026-10-20T18:00:00Z", available: true,
    questions: [
      asked("stream_plan", { answered: 1240, trip: { p50_ms: 60, p95_ms: 120 }, service: { p50_ms: 41, p95_ms: 95 } }),
      asked("trades_find", { answered: 9, failed: 1, not_asked: 2, trip: { p50_ms: 900, p95_ms: 2400 } }),
    ],
    failures: [
      { at: "2026-10-20T16:10:00Z", question: "trades_find", why: "ReadTimeout", ms: 8000, detail: { league_id: 1234, team_id: 7, caller: "desk" } },
    ],
    ...overrides,
  }
}

describe("Latency's questions to features", () => {
  function page(data: QuestionsOverview | null, window: LatencyWindow = "24h"): string {
    return render(<Latency />, window === "24h" ? "/latency?service=backend" : `/latency?service=backend&window=${window}`, (client) => {
      client.setQueryData(latencyQuery(window).queryKey, overview({ window }))
      if (data) client.setQueryData(questionsQuery(window).queryKey, data)
    })
  }

  test("each question's counts and times, above the routes", () => {
    const html = page(questions())
    expect(html.indexOf("Questions to features")).toBeLessThan(html.indexOf('aria-label="Routes"'))
    expect(html).toContain("1 failed")
    expect(html).toContain("1,249 answered in the last 24h")
    const plan = html.split("<tr").find((row) => row.includes("Stream plan"))!
    expect(plan).toContain('>60 ms<span class="under">41 ms its own</span>')
    const trades = html.split("<tr").find((row) => row.includes("Trades find"))!
    expect(trades).toMatch(/class="num bad">1</)
    expect(trades).toContain(">2</td>")
    expect(trades).toContain(">900 ms</td>")
  })

  test("the newest failures, with why and what was asked for", () => {
    const html = page(questions())
    const failure = html.split('aria-label="Questions that failed"')[1].split("</section>")[0]
    expect(failure).toContain(">ReadTimeout</td>")
    expect(failure).toContain(">8.00 s</td>")
    expect(failure).toContain("league 1234 · team 7 · caller desk")
  })

  test("a quiet window says so, and has no block of failures", () => {
    const html = page(questions({ window: "1h", questions: [], failures: [] }), "1h")
    expect(html).toContain("Nothing was asked in the last 1h.")
    expect(html).not.toContain("Questions that failed")
    expect(html).not.toContain("0 failed")
  })

  test("before there are metrics, while they load, and when a refresh fails", () => {
    expect(page(questions({ available: false, questions: [], failures: [] }))).toContain("Nothing is measured yet.")
    expect(page(null)).toContain("Loading the questions")
    const failed = render(<QuestionBlocks data={questions()} error={new Error("Bad gateway.")} right={null} now={0} />, "/latency", () => {})
    expect(failed).toContain("Could not refresh the questions: Bad gateway.")
    expect(failed).toContain("Stream plan")
  })

  test("they show whatever the timings' state", () => {
    const html = render(<Latency />, "/latency?service=backend", (client) => client.setQueryData(questionsQuery("24h").queryKey, questions()))
    expect(html).toContain("Loading latency")
    expect(html).toContain("1,249 answered in the last 24h")
  })
})

function bin(at: string, overrides: Partial<LatencyBin> = {}): LatencyBin {
  return { at, requests: 0, errors: 0, p50_ms: null, p95_ms: null, parts: {}, wire: {}, browser: {}, ...overrides }
}

function detail(window: LatencyWindow, overrides: Partial<RouteLatencyDetail> = {}): RouteLatencyDetail {
  return {
    service: "backend", window, since: "2026-10-20T15:00:00Z", until: "2026-10-20T18:00:00Z", available: true, by_day: false, trips_left_out: false,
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

  test("one with too many requests to read says so, in place of its slowest", () => {
    const html = render(<LatencyRoute />, `${PATH}&window=30d`, (client) =>
      client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "30d").queryKey,
        detail("30d", { by_day: true, bin_seconds: 86400, route: { ...MATCHUP, parts: {}, network: {} }, slowest: [] })),
    )
    expect(html).toContain("This route had too many requests in the last 30d to read each of them")
    expect(html).toContain("Pick 24h to see its slowest requests and where the time went.")
    expect(html).not.toContain("No requests.")
    expect(html.match(/class="line p(50|95)"/g)).toHaveLength(2)
  })

  test("a window with too many of the browser's timings says that it goes without them", () => {
    const html = (trips_left_out: boolean) =>
      render(<LatencyRoute />, `${PATH}&window=30d`, (client) =>
        client.setQueryData(routeLatencyQuery("GET", MATCHUP.route, "30d").queryKey,
          detail("30d", { trips_left_out, route: { ...MATCHUP, wire: { postgres: 2.5 }, wire_requests: 40 } })))
    expect(html(true)).toContain("per request, over the last 30d · without the trip to the browser, which 24h has")
    expect(html(false)).not.toContain("without the trip to the browser")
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
    expect(html).toContain('href="/latency?window=1h&amp;service=backend"')
  })

  test("a route of a service that says only how long it took", () => {
    const plain: RouteLatency = { ...MATCHUP, method: "POST", route: "/query", parts: {}, calls: {}, network: {}, network_requests: 0 }
    const html = render(<LatencyRoute />, "/latency/route?method=POST&route=%2Fquery&service=sqlmate", (client) =>
      client.setQueryData(
        routeLatencyQuery("POST", "/query", "24h", "sqlmate").queryKey,
        detail("24h", {
          service: "sqlmate", route: plain,
          slowest: [{ started_at: "2026-10-20T17:12:00Z", duration_ms: 1500, status_code: 503, parts: {}, calls: {}, network: {},
                      new_connections: {}, wire: {}, browser: {}, trace_id: null, version: null }],
        }),
      ),
    )
    expect(html).toContain('aria-label="Response time"')
    expect(html).toContain(">503</td>")
    expect(html).toContain('href="/latency?service=sqlmate"')
    for (const gone of ["Where the time went", "Average request", "Network (ours)", "Calls on the wire", ">Trace<"]) expect(html).not.toContain(gone)
  })

  test("without a route there is nothing to show", () => {
    const html = render(<LatencyRoute />, "/latency/route", () => {})
    expect(html).toContain("No route given")
  })
})
