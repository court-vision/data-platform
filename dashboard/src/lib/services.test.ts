import { describe, expect, test } from "bun:test"
import type { Kept, Lately } from "typestry/metrics"

import {
  BEHIND,
  CARD_HEIGHT,
  corner,
  describeLine,
  describeTakes,
  draw,
  figureOf,
  formatCpu,
  formatMemory,
  homeOf,
  labelOf,
  layout,
  lineLabel,
  LINES,
  MAP_MIN,
  metricOf,
  moving,
  readings,
  SERVICES,
  short,
  type Line,
  type MetricsNow,
  whoIsUp,
} from "@/lib/services"

const UNTIL = "2026-12-25T18:00:00Z"

function metric(service: string, name: string, more: Partial<Lately> = {}): Lately {
  return {
    service, name, unit: "ms", ok: 10, refused: 0, failed: 0, p50: 20, p95: 90, longest: 400, last_at: "2026-12-25T17:59:30Z",
    hours: Array.from({ length: 24 }, () => 1), failed_hours: Array.from({ length: 24 }, () => 0), ...more,
  }
}

function now(more: Partial<MetricsNow> = {}): MetricsNow {
  return { since: "2026-12-24T18:00:00Z", until: UNTIL, services: [], up: [], metrics: [], alerts: [], ...more }
}

const up = (service: string, state: "up" | "down" | "unknown" = "up") => ({ service, state, at: UNTIL, ms: 10 })
const line = (from: string, to: string): Line => LINES.find((one) => one.from === from && one.to === to)!

describe("whose a metric is", () => {
  test("a page's go to the website, any other's to the service that sends it", () => {
    expect(homeOf({ service: "backend", name: "browser.trip" })).toBe("website")
    expect(homeOf({ service: "backend", name: "page.view" })).toBe("website")
    expect(homeOf({ service: "backend", name: "api.request" })).toBe("backend")
    expect(homeOf({ service: "clock", name: "job.run" })).toBe("clock")
  })

  test("a service the map doesn't know goes by its own name", () => {
    expect([labelOf("data-platform"), labelOf("something-new")]).toEqual(["data platform", "something-new"])
  })
})

describe("readings", () => {
  test("every service on the map has one, whatever is known of it", () => {
    const all = readings(now())
    expect([...all.keys()]).toEqual([...SERVICES, ...BEHIND].map((service) => service.key))
    expect(all.get("backend")).toMatchObject({ state: "unknown", failed: 0, alerts: 0 })
    expect(all.get("sqlmate")!.state).toBe("asleep")
  })

  test("the watcher's name for a service is not always ours", () => {
    const all = readings(now({ up: [up("api"), up("website", "down")] }))
    expect([all.get("backend")!.state, all.get("website")!.state]).toEqual(["up", "down"])
  })

  test("the watcher is up while what it says of the others arrives", () => {
    expect(readings(now({ up: [up("api")] })).get("watcher")!.state).toBe("up")
    expect(readings(now({ up: [up("api", "unknown"), up("postgres")] })).get("watcher")!.state).toBe("unknown")
  })

  test("its metrics add up hour by hour, and an open alert counts for the service it is about", () => {
    const failed = Array.from({ length: 24 }, (_, hour) => (hour === 3 ? 2 : 0))
    const alert = { service: "clock", metric: "job.run", level: "warning" } as MetricsNow["alerts"][number]
    const all = readings(now({ alerts: [alert], metrics: [metric("backend", "api.request", { failed: 2, failed_hours: failed }), metric("backend", "espn.move")] }))
    const backend = all.get("backend")!
    expect([backend.hours[3], backend.failedHours[3], backend.failed, backend.metrics.length]).toEqual([2, 2, 2, 2])
    expect([all.get("clock")!.alerts, all.get("data-platform")!.alerts]).toEqual([1, 0])
  })

  test("one that measures but isn't on the map comes last, not nowhere", () => {
    const all = readings(now({ services: ["something-new"], metrics: [metric("something-new", "api.request")] }))
    expect([...all.keys()].at(-1)).toBe("something-new")
    expect(all.get("something-new")!.service.figures.length).toBeGreaterThan(0)
  })

  test("so does one the watcher asks under a name that no card goes by", () => {
    const all = readings(now({ up: [up("api"), up("the-website", "down")] }))
    expect([...all.keys()].at(-1)).toBe("the-website")
    expect([all.get("the-website")!.state, all.has("api")]).toEqual(["down", false])
  })
})

describe("what a container takes", () => {
  const memory = metric("backend", "service.memory", { unit: "MB", p50: 436.4, longest: 612 })
  const cpu = metric("backend", "service.cpu", { unit: "% of a core", p50: 1.62 })

  test("stands apart from what the service did", () => {
    const backend = readings(now({ metrics: [memory, metric("backend", "api.request"), cpu] })).get("backend")!
    expect([backend.memory, backend.cpu, backend.metrics.length, backend.hours[0]]).toEqual([memory, cpu, 1, 1])
    expect(describeTakes(backend)).toBe("436 MB · 1.6% of a core")
  })

  test("the database's comes from the service that asked it, and is on the database's card", () => {
    const own = metric("data-platform", "service.memory", { unit: "MB", p50: 360 })
    const its = metric("data-platform", "database.memory", { unit: "MB", p50: 688 })
    const all = readings(now({ metrics: [own, its] }))
    expect([all.get("data-platform")!.memory, all.get("postgres")!.memory]).toEqual([own, its])
    expect(all.get("postgres")!.metrics).toEqual([])
  })

  test("half of it, or nothing, is said as it is", () => {
    expect(describeTakes({ memory, cpu: null })).toBe("436 MB")
    expect(describeTakes({ memory: null, cpu: null })).toBeNull()
    expect(describeTakes({ memory: { ...memory, p50: undefined }, cpu })).toBe("1.6% of a core")
  })

  test("in the size that reads best", () => {
    expect([8.6, 999.4, 999.6, 1240].map(formatMemory)).toEqual(["9 MB", "999 MB", "1.0 GB", "1.2 GB"])
    expect([0, 1.62, 9.96, 142.3].map(formatCpu)).toEqual(["0.0%", "1.6%", "10%", "142%"])
  })
})

describe("figures", () => {
  test("a count, the failures, or a size in the metric's unit; none for a metric with nothing", () => {
    const requests = metric("backend", "api.request", { ok: 29_480, failed: 5 })
    const figure = (show: "count" | "failed" | "p50") => figureOf([requests], { label: "", metric: "api.request", show })
    expect([figure("count"), figure("failed"), figure("p50")]).toEqual(["29.5k", "5", "20 ms"])
    expect(figureOf([], { label: "", metric: "api.request", show: "count" })).toBeNull()
    expect(figureOf([metric("backend", "x", { p50: undefined })], { label: "", metric: "x", show: "p50" })).toBeNull()
  })

  test("large counts are cut to what a card has room for", () => {
    expect([0, 9_999, 12_345, 123_456, 999_600, 1_240_000].map(short)).toEqual(["0", "9,999", "12.3k", "123k", "1M", "1.2M"])
  })
})

describe("lines", () => {
  test("each joins two services on the map, and what it measures is about a service there", () => {
    const known = new Set(SERVICES.map((service) => service.key))
    for (const { from, to, metric: of } of LINES) {
      expect(known.has(from) && known.has(to)).toBe(true)
      if (of) expect(known.has(of.of)).toBe(true)
    }
  })

  test("a line's label is its metric's, and in full when pointed at", () => {
    const trip = line("website", "backend")
    const said = metricOf(now({ metrics: [metric("backend", "browser.trip", { failed: 1 })] }), trip)
    expect(lineLabel(said, trip)).toBe("20 ms")
    expect(describeLine(said, trip)).toBe("website to backend · What the desks ask · browser.trip: 11 in 24 hours, 1 failed · half took up to 20 ms, 95% up to 90 ms")
    const pushes = line("live-wire", "website")
    expect(lineLabel(metric("live-wire", "wire.push"), pushes)).toBe("10 pushes")
  })

  test("one without a metric says so, and one whose metric was quiet too", () => {
    expect(describeLine(null, line("flows", "restate"))).toContain("nothing measures it yet")
    expect(describeLine(null, line("website", "backend"))).toContain("nothing in the last 24 hours")
    expect(lineLabel(null, line("website", "backend"))).toBeNull()
  })

  test("it moves while its metric had a point in the last two minutes of the server's clock", () => {
    const at = (last_at: string) => moving(metric("backend", "browser.trip", { last_at }), now())
    expect([at("2026-12-25T17:58:30Z"), at("2026-12-25T17:57:00Z"), moving(null, now())]).toEqual([true, false, false])
  })
})

describe("the map", () => {
  const widths = [MAP_MIN, 1280, 1440, 1920, 2560]

  test("five cards and their gaps fill the width, whatever it is", () => {
    for (const width of widths) {
      const room = layout(width)
      expect(room.card * 5 + room.gap * 4).toBeCloseTo(width)
      expect(room.gap).toBeGreaterThanOrEqual(62)
      expect(room.card).toBeGreaterThan(140)
    }
  })

  test("no two services share a place", () => {
    expect(new Set(SERVICES.map((service) => String(service.at))).size).toBe(SERVICES.length)
  })

  test("every line ends at the edge of the card it goes to, and crosses no other card", () => {
    for (const width of widths) {
      const room = layout(width)
      const boxes = SERVICES.map((service) => ({ key: service.key, ...corner(service.at, room) }))
      for (const each of LINES) {
        const { path, tip } = draw(each, room)
        const to = boxes.find((box) => box.key === each.to)!
        const off = [tip.x - to.x, tip.x - (to.x + room.card), tip.y - to.y, tip.y - (to.y + CARD_HEIGHT)].map(Math.abs)
        expect(Math.min(...off)).toBeLessThan(0.1)

        const points = [...path.matchAll(/(-?[\d.]+) (-?[\d.]+)/g)].map(([, x, y]) => [Number(x), Number(y)])
        for (let i = 1; i < points.length; i++) {
          for (let step = 1; step < 40; step++) {
            const [x, y] = [0, 1].map((axis) => points[i - 1][axis] + ((points[i][axis] - points[i - 1][axis]) * step) / 40)
            const inside = boxes.filter((box) => x > box.x + 1 && x < box.x + room.card - 1 && y > box.y + 1 && y < box.y + CARD_HEIGHT - 1)
            expect(inside.map((box) => `${each.from} to ${each.to} crosses ${box.key}`)).toEqual([])
          }
        }
      }
    }
  })
})

describe("who is up", () => {
  const said = (service: string, metric: string, subject: string, more: Partial<Kept> = {}): Kept => ({
    id: subject, service, metric, subject, at: "2026-12-25T17:55:00Z", outcome: "ok", stands_for: 1, ...more,
  })

  test("the watcher says it of each service, and we ourselves of the database", () => {
    const points = [
      said("watcher", "service.up", "flows", { outcome: "failed", why: "answered 503" }),
      said("watcher", "service.up", "api", { value: 12 }),
      said("data-platform", "health", "database", { value: 3 }),
      said("data-platform", "health", "nba_api"),
      said("backend", "health", "database"),
    ]
    expect(whoIsUp(points, UNTIL).map(({ service, state, ms, why }) => [service, state, ms, why])).toEqual([
      ["api", "up", 12, undefined],
      ["flows", "down", undefined, "answered 503"],
      ["postgres", "up", 3, undefined],
    ])
  })

  test("after two that didn't come nobody knows", () => {
    const at = (minutes: number) => new Date(Date.parse(UNTIL) - minutes * 60_000).toISOString()
    expect([24, 26].map((minutes) => whoIsUp([said("watcher", "service.up", "api", { at: at(minutes) })], UNTIL)[0].state)).toEqual(["up", "unknown"])
  })
})
