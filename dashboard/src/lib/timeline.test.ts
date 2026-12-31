import { describe, expect, test } from "bun:test"

import { axisTicks, buildLanes, columnsOf, jobRunOf, markerPosition, parseRange, rangeMs, RANGES, runTone, SLOTS, WINDOW_MS, type Column, type RunTone } from "@/lib/timeline"

const now = Date.parse("2026-09-24T18:00:00Z")
const COLUMN_MS = WINDOW_MS / SLOTS // 3 minutes 45 seconds

/** The column that a moment is in, with one run at that moment. */
function column(first: string, overrides: Partial<Column> = {}, ms = COLUMN_MS): Column {
  return { job: "post-game", at: Math.floor(Date.parse(first) / ms) * ms, runs: 1, failed: 0, retried: 0, first, last: first, ...overrides }
}

/** One job's marks in the window. */
const marks = (columns: Column[], at = now) => buildLanes(columns, COLUMN_MS, at).find((lane) => lane.job === "post-game")!.marks

test("a point of job.run as the page has it, one of a day when it didn't say how often it tried too", () => {
  const point = { id: "p1", at: "2026-09-24T17:00:00.123456Z", service: "clock", metric: "job.run", subject: "news", stands_for: 1 }
  expect(jobRunOf({ ...point, outcome: "failed", value: 31_000, labels: { status: "503" }, detail: { tries: 3, request: "3f1c" }, why: "answered 503" })).toEqual({
    id: "p1", job: "news", started_at: point.at, duration_seconds: 31, result: "failure", http_status: "503", attempts: 3, why: "answered 503", request: "3f1c",
  })
  expect(jobRunOf({ ...point, outcome: "ok" })).toEqual({
    id: "p1", job: "news", started_at: point.at, duration_seconds: null, result: "success", http_status: null, attempts: 1, why: null, request: null,
  })
})

test("a column's totals become one: the retried ones, and its two days when it holds a midnight", () => {
  const total = { subject: "live-stats", at: "2026-09-23T23:45:00Z", ok: 0, refused: 0, failed: 0, last_day: "2026-09-24" }
  const columns = columnsOf([
    { ...total, ok: 40, failed: 2, labels: { retried: "" }, first: "2026-09-24T00:00:00.5Z", last: "2026-09-24T01:29:55Z" },
    { ...total, ok: 3, failed: 1, labels: { retried: "yes" }, first: "2026-09-24T00:00:00Z", last: "2026-09-24T01:00:00Z" },
    { ...total, ok: 180, labels: { retried: "" }, first: "2026-09-23T23:45:01Z", last: "2026-09-23T23:59:56Z" },
    { ...total, subject: "news", ok: 1, labels: { retried: "" }, first: "2026-09-23T23:50:00Z", last: "2026-09-23T23:50:00Z" },
  ])
  expect(columns).toEqual([
    { job: "live-stats", at: Date.parse(total.at), runs: 226, failed: 3, retried: 3, first: "2026-09-23T23:45:01Z", last: "2026-09-24T01:29:55Z" },
    { job: "news", at: Date.parse(total.at), runs: 1, failed: 0, retried: 0, first: "2026-09-23T23:50:00Z", last: "2026-09-23T23:50:00Z" },
  ])
})

describe("markerPosition", () => {
  test("window start is 0, now is 100, halfway is 50", () => {
    expect(["12:00:00", "18:00:00", "15:00:00"].map((clock) => markerPosition(`2026-09-24T${clock}Z`, now))).toEqual([0, 100, 50])
  })

  test("outside the window is null, either side", () => {
    expect(["2026-09-24T11:59:59Z", "2026-09-24T18:00:01Z", "garbage"].map((at) => markerPosition(at, now))).toEqual([null, null, null])
  })
})

describe("runTone", () => {
  const cases: Array<["success" | "failure", number, RunTone]> = [
    ["success", 1, "success"],
    ["success", 3, "retried"],
    ["failure", 3, "failure"],
  ]
  test.each(cases)("%s after %p -> %s", (result, attempts, expected) => {
    expect(runTone({ result, attempts })).toBe(expected)
  })
})

describe("buildLanes", () => {
  test("the batch jobs always have a lane, in order; other known jobs only with runs; one this UI doesn't know last", () => {
    expect(buildLanes([], COLUMN_MS, now).map((lane) => lane.job)).toEqual(["pre-game", "live-stats", "post-game"])
    const more = ["alert-test", "playoffs"].map((job) => column("2026-09-24T15:00:00Z", { job }))
    expect(buildLanes(more, COLUMN_MS, now).map((lane) => lane.job)).toEqual(["pre-game", "live-stats", "post-game", "playoffs", "alert-test"])
  })

  test("a lone run keeps its own moment, and a group has its column's centre", () => {
    expect(marks([column("2026-09-24T15:00:30Z")])[0].position).toBeCloseTo((3 * 3600 + 30) / 216)
    const [group] = marks([column("2026-09-24T17:00:00Z", { runs: 3, last: "2026-09-24T17:02:00Z" })])
    expect(group.position).toBeCloseTo(((80 + 0.5) / 96) * 100)
    expect(group.width).toBeCloseTo(100 / 96)
  })

  test("a mark is in the worst tone among its runs, so one failure among many still shows", () => {
    const counts = [{ runs: 9, failed: 1, retried: 2 }, { runs: 9, retried: 1 }, { runs: 9 }]
    expect(counts.map((of) => marks([column("2026-09-24T17:00:00Z", of)])[0].tone)).toEqual(["failure", "retried", "success"])
  })

  test("marks come left to right, and a lane counts the runs of those in the window", () => {
    const lane = buildLanes(
      [column("2026-09-24T17:30:00Z", { runs: 4 }), column("2026-09-24T11:00:00Z", { runs: 5 }), column("2026-09-24T17:00:00Z", { runs: 2 })],
      COLUMN_MS, now,
    ).find(({ job }) => job === "post-game")!
    expect([lane.count, lane.marks.map((mark) => mark.runs)]).toEqual([6, [2, 4]])
  })

  test("the first and the last column are the part of them inside the window", () => {
    const half = now + COLUMN_MS / 2 // both ends cut a column in two
    const [first, last] = marks([column("2026-09-24T12:03:00Z", { runs: 2 }), column("2026-09-24T18:01:00Z", { runs: 2 })], half)
    for (const mark of [first, last]) expect(mark.width).toBeCloseTo(100 / 96 / 2)
    expect(first.position).toBeCloseTo(100 / 96 / 4)
    expect(last.position).toBeCloseTo(100 - 100 / 96 / 4)
  })

  test("runs before the window aren't drawn, one or several, though their column reaches into it", () => {
    expect(marks([column("2026-09-24T12:00:01Z")], now + 60_000)).toEqual([])
    expect(marks([column("2026-09-24T12:00:01Z", { runs: 2, last: "2026-09-24T12:00:59Z" })], now + 60_000)).toEqual([])
    expect(marks([column("2026-09-24T12:00:01Z", { runs: 2, last: "2026-09-24T12:01:00Z" })], now + 60_000)).toHaveLength(1)
  })
})

test("axisTicks spans the window in 30-minute steps, inclusive", () => {
  const ticks = axisTicks(now)
  expect(ticks).toHaveLength(13)
  expect([ticks[0], ticks.at(-1)]).toEqual([now - WINDOW_MS, now])
})

describe("ranges", () => {
  test("six hours unless the URL names another offered range", () => {
    expect([parseRange(null), parseRange("12h"), parseRange("")].map((range) => range.key)).toEqual(["6h", "6h", "6h"])
    expect(RANGES.map((range) => parseRange(range.key).hours)).toEqual([6, 24, 72, 168])
  })

  test("every range draws a readable number of ticks", () => {
    for (const range of RANGES) {
      const ticks = axisTicks(now, rangeMs(range), range.tickMs)
      // Clock labels fit thirteen across; the wider day-and-hour labels get fewer.
      expect(ticks.length).toBe(range.dayTicks ? (range.key === "3d" ? 7 : 8) : 13)
      expect(ticks.at(-1)).toBe(now)
    }
  })
})
