import { afterEach, describe, expect, test } from "bun:test"
import type { AskPoints, AskTotals, Kept, Total } from "typestry/metrics"

import {
  askPipelineRuns, askStandings, chartGeometry, columnPath, CUT_OFF, formatRate, niceMax, parseLimit, roveIndex, runOf, sentryHref, stackHeights, summarizeRuns, tickLabel,
  ticks,
} from "@/lib/runs"
import { aRun as run, playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const point = (overrides: Partial<Kept> = {}): Kept => ({
  id: "p", at: "2026-12-30T09:00:12.500Z", service: "data-platform", metric: "pipeline.run", subject: "news_feed", outcome: "ok", stands_for: 1, value: 12_500, ...overrides,
})

describe("runOf", () => {
  test("a point is made as its run ends, and names it as Sentry and the logs do", () => {
    expect(runOf(point({ detail: { run: "8f2c", records: 240 } }))).toEqual({
      id: "8f2c", started_at: "2026-12-30T09:00:00.000Z", completed_at: "2026-12-30T09:00:12.500Z", status: "success", duration_seconds: 12.5, records_processed: 240, why: null,
    })
    expect(runOf(point()).id).toBe("p") // the first ones have no run
  })

  test("a source that isn't in yet is no failure, and a run that was cut off is one", () => {
    const [early, cut, failed] = [
      point({ outcome: "refused", why: "its source isn't in yet" }),
      point({ outcome: "refused", why: CUT_OFF, value: undefined }),
      point({ outcome: "failed", why: "HTTPError" }),
    ].map(runOf)
    expect([early.status, cut.status, failed.status]).toEqual(["not_ready", "failed", "failed"])
    expect([cut.duration_seconds, cut.started_at, failed.why]).toEqual([null, "2026-12-30T09:00:12.500Z", "HTTPError"])
  })
})

/** Stands in for moxie with these points, the newest first, and these days. */
function play(points: Kept[], days: Partial<Total>[] = []) {
  const goes = (ask: AskPoints | AskTotals, { subject, outcome }: Partial<Kept & Total>) =>
    (!ask.subject || subject === ask.subject) && (!ask.outcomes || ask.outcomes.includes(outcome!))
  return playMoxie({
    points: (ask) => {
      const its = points.filter((one) => goes(ask, one))
      return { since: ask.since, until: "", points: (ask.each ? its.filter((one, i) => its.findIndex((other) => other.subject === one.subject) === i) : its).slice(0, ask.limit) }
    },
    totals: (ask) => ({
      read: "days", since: ask.since, until: "",
      totals: days.filter((one) => goes(ask, one) && one.last_day! >= ask.since.slice(0, 10)).map((one) => ({ ok: 0, refused: 0, failed: 0, last_day: "", ...one })),
    }),
  })
}

describe("askPipelineRuns", () => {
  test("its newest runs, and when it last went well", async () => {
    const asked = play([point({ id: "b", outcome: "failed", at: "2026-12-30T10:00:00Z" }), point({ id: "a" }), point({ id: "other", subject: "availability" })])
    const { runs, last_success_at } = await askPipelineRuns("news_feed", 50)
    expect(runs.map(({ id }) => id)).toEqual(["b", "a"])
    expect(last_success_at).toBe("2026-12-30T09:00:12.500Z")
    expect(asked).toHaveLength(1)
  })

  test("with none among them that went well, the last one that did is looked for, and then only its day is known", async () => {
    const failed = Array.from({ length: 3 }, (_, i) => point({ id: `f${i}`, outcome: "failed", at: "2026-12-30T10:00:00Z" }))
    play([...failed, point()])
    expect((await askPipelineRuns("news_feed", 2)).last_success_at).toBe("2026-12-30T09:00:12.500Z")
    play(failed, [{ subject: "news_feed", outcome: "ok", ok: 3, last_day: "2026-10-02" }])
    expect((await askPipelineRuns("news_feed", 2)).last_success_at).toBe("2026-10-02T12:00:00Z")
    play(failed)
    expect((await askPipelineRuns("news_feed", 2)).last_success_at).toBeNull()
  })
})

describe("askStandings", () => {
  test("each pipeline's newest run, when it last went well, and how often it failed since", async () => {
    const asked = play(
      [
        point({ subject: "odds", outcome: "failed", at: "2026-12-30T10:00:00Z", why: "HTTPError" }),
        point({ subject: "news_feed" }),
        point({ subject: "odds", at: "2026-12-29T10:00:00Z" }),
      ],
      [
        { subject: "news_feed", outcome: "ok", ok: 90, last_day: "2026-12-30" },
        { subject: "news_feed", outcome: "failed", failed: 4, last_day: "2026-12-30" },
        { subject: "odds", outcome: "ok", ok: 9, last_day: "2026-12-29" },
        { subject: "odds", outcome: "failed", failed: 2, last_day: "2026-12-30" },
      ],
    )
    const { news_feed: news, odds, ...others } = await askStandings()
    expect(others).toEqual({})
    expect([news.newest.status, news.last_success_at, news.error_streak]).toEqual(["success", "2026-12-30T09:00:12.500Z", 0])
    expect([odds.newest.why, odds.last_success_at, odds.error_streak]).toEqual(["HTTPError", "2026-12-29T10:00:00Z", 2])
    // Only of the one that isn't well: how often since
    const since = asked.filter(({ what }) => what === "totals").map(({ body }) => body as AskTotals).filter(({ subject }) => subject)
    expect(since.map((ask) => [ask.subject, ask.outcomes, ask.since])).toEqual([["odds", ["failed"], "2026-12-29T10:00:00Z"]])
  })

  test("failures are counted from the day after, when only the day is known on which it last went well", async () => {
    const asked = play([point({ subject: "odds", outcome: "failed" })], [{ subject: "odds", outcome: "ok", ok: 1, last_day: "2026-10-31" }])
    expect((await askStandings()).odds.last_success_at).toBe("2026-10-31T12:00:00Z")
    expect((asked.at(-1)?.body as AskTotals).since).toBe("2026-11-01T00:00:00.000Z")
  })

  test("one that last ran more than 30 days ago is known by the day", async () => {
    play([], [
      { subject: "playoffs", outcome: "ok", ok: 40, last_day: "2026-06-20" },
      { subject: "playoffs", outcome: "failed", failed: 1, last_day: "2026-06-21" },
      { subject: "awards", outcome: "refused", refused: 1, last_day: "2026-06-22" },
    ])
    const { playoffs, awards } = await askStandings()
    expect([playoffs.newest.status, playoffs.newest.started_at, playoffs.last_success_at]).toEqual(["failed", "2026-06-21T12:00:00Z", "2026-06-20T12:00:00Z"])
    expect([awards.newest.status, awards.last_success_at]).toEqual(["not_ready", null])
  })
})

describe("summarizeRuns", () => {
  test("the rate leaves out the runs whose source wasn't in, and the times are of those that went well", () => {
    const summary = summarizeRuns([
      run({ status: "not_ready", duration_seconds: 1 }), run({ status: "failed", duration_seconds: 400 }), run({ duration_seconds: 20 }),
      run({ duration_seconds: 10, started_at: "2026-03-03T07:00:00Z" }),
    ])
    expect(summary).toEqual({
      total: 4, failed: 1, not_ready: 1, success_rate: 2 / 3, median_duration_seconds: 15, max_duration_seconds: 20, oldest_started_at: "2026-03-03T07:00:00Z",
    })
  })

  test("no runs, or none that ended, have no rate and no times", () => {
    const nothing = { success_rate: null, median_duration_seconds: null, max_duration_seconds: null }
    expect(summarizeRuns([])).toMatchObject({ total: 0, oldest_started_at: null, ...nothing })
    expect(summarizeRuns([run({ status: "not_ready" })])).toMatchObject({ total: 1, ...nothing })
  })
})

describe("niceMax", () => {
  test.each([
    [0, 1],
    [0.4, 0.5],
    [3, 5],
    [12, 20],
    [50, 50],
    [51, 60],
    [60, 60],
    [61, 120],
    [570, 600],
    [730, 1200],
    [3600, 3600],
    [3601, 7200],
    [30 * 3600, 40 * 3600],
  ])("%p -> %p", (max, expected) => {
    expect(niceMax(max)).toBe(expected)
  })

  test("every tick label fits the axis, from a millisecond to a week", () => {
    // The axis is 44px with a 6px gap, and 10px mono is 6px a character: six
    // fit. A 570s run used to get a "16m 40s" ceiling, which lost its "1".
    for (let seconds = 0.001; seconds < 7 * 86_400; seconds *= 1.07) {
      const top = niceMax(seconds)
      expect(top).toBeGreaterThanOrEqual(seconds)
      for (const label of ticks(top).map(tickLabel)) {
        expect(label.length).toBeLessThanOrEqual(6)
      }
    }
  })

  test("past a minute the ticks are whole minutes, past an hour whole hours", () => {
    expect(ticks(niceMax(570)).map(tickLabel)).toEqual(["0s", "5m", "10m"])
    expect(ticks(niceMax(55)).map(tickLabel)).toEqual(["0s", "30s", "1m"])
    expect(ticks(niceMax(2000)).map(tickLabel)).toEqual(["0s", "30m", "1h"])
    expect(ticks(niceMax(7000)).map(tickLabel)).toEqual(["0s", "1h", "2h"])
    expect(ticks(niceMax(71 * 3600)).map(tickLabel)).toEqual(["0s", "50h", "100h"])
  })
})

test("ticks are 0, half, top", () => {
  expect(ticks(20)).toEqual([0, 10, 20])
})

test("a failed run opens Sentry on the errors tagged with its id", () => {
  expect(sentryHref(run({ id: "8f2c" }))).toEndWith("/issues/?query=run_id%3A8f2c&statsPeriod=30d")
})

describe("chartGeometry", () => {
  const runs = [
    run({ id: "newest", started_at: "2026-03-05T12:00:00", duration_seconds: 20 }),
    run({ id: "middle", started_at: "2026-03-04T12:00:00", duration_seconds: 5 }),
    run({ id: "oldest", started_at: "2026-03-03T12:00:00", duration_seconds: 10 }),
  ]

  test("oldest run on the left, newest on the right", () => {
    const { bars } = chartGeometry(runs, 300, 100)
    expect(bars.map((bar) => bar.run.id)).toEqual(["oldest", "middle", "newest"])
  })

  test("heights are proportional to a nice ceiling", () => {
    const { bars, top } = chartGeometry(runs, 300, 100)
    expect(top).toBe(20)
    expect(bars.map((bar) => bar.height)).toEqual([50, 25, 100])
    expect(bars[2].y).toBe(0)
  })

  test("bars stay 24px or thinner with a 2px gap and never overlap", () => {
    const { bars } = chartGeometry(runs, 300, 100)
    expect(bars.every((bar) => bar.width <= 24)).toBe(true)
    for (let i = 1; i < bars.length; i++) {
      expect(bars[i].x).toBeGreaterThanOrEqual(bars[i - 1].x + bars[i - 1].width + 2)
    }
    const many = chartGeometry(Array.from({ length: 200 }, (_, i) => run({ id: String(i) })), 800, 100)
    expect(many.bars[0].width).toBeGreaterThanOrEqual(1)
    expect(many.bars[1].x - many.bars[0].x).toBeCloseTo(4)
  })

  test("no runs is an empty chart with a unit ceiling", () => {
    expect(chartGeometry([], 300, 100)).toEqual({ bars: [], top: 1, plotHeight: 100, width: 300 })
  })

  const thirty = Array.from({ length: 5 }, (_, i) => run({ id: `ok${i}`, duration_seconds: 30 }))

  test("a failed run past the ceiling is drawn over it, and the rest keep their scale", () => {
    const hung = run({ id: "hung", status: "failed", duration_seconds: 10_800, why: "it failed" })
    const slow = run({ id: "slow", status: "failed", duration_seconds: 45, why: "HTTPError" })
    const { bars, top } = chartGeometry([hung, slow, ...thirty], 700, 100)
    expect(top).toBe(50)
    expect(bars.find((bar) => bar.run.id === "hung")).toMatchObject({ height: 100, over: true })
    expect(bars.find((bar) => bar.run.id === "slow")).toMatchObject({ height: 90, over: false })
  })

  test("with nothing but failures the axis is scaled to those", () => {
    const failures = [4, 8].map((seconds) => run({ id: String(seconds), status: "failed", duration_seconds: seconds }))
    const { bars, top } = chartGeometry(failures, 300, 100)
    expect(top).toBe(10)
    expect(bars.map((bar) => [bar.height, bar.over])).toEqual([[80, false], [40, false]])
  })

  test("a bar too short to see stands 2px above the baseline, not below it", () => {
    const fast = run({ id: "fast", status: "failed", duration_seconds: 0.05 })
    const none = run({ id: "none", status: "failed", duration_seconds: null })
    const { bars } = chartGeometry([fast, none, run({ id: "slow", duration_seconds: 60 })], 300, 120)
    for (const id of ["fast", "none"]) {
      const bar = bars.find((candidate) => candidate.run.id === id)!
      expect([bar.height, bar.y]).toEqual([2, 118])
      // The top edge is drawn at 118 and the path closes on the baseline.
      expect(columnPath(bar.x, bar.y, bar.width, bar.height, 120)).toBe(
        `M${bar.x},120 V120 Q${bar.x},118 ${bar.x + 2},118 H${bar.x + bar.width - 2} Q${bar.x + bar.width},118 ${bar.x + bar.width},120 V120 Z`,
      )
    }
  })
})

describe("stackHeights", () => {
  test("the gap comes out of the part above it", () => {
    expect(stackHeights([60, 40, 20], 2, 3)).toEqual([60, 38, 18])
  })

  test("a part too small to see is drawn, and the column stays as tall as its day", () => {
    const heights = stackHeights([119.8, 0.1, 0.1], 2, 3)
    expect(heights.slice(1)).toEqual([3, 3])
    expect(heights.reduce((sum, height) => sum + height, 0) + 2 * 2).toBeCloseTo(120)
  })

  test("a day of next to nothing still shows each part", () => {
    expect(stackHeights([0.1, 0.1], 2, 3)).toEqual([3, 3])
    expect(stackHeights([], 2, 3)).toEqual([])
  })
})

test("columnPath rounds the top only", () => {
  const path = columnPath(10, 20, 12, 30, 50)
  expect(path.startsWith("M10,50 V24 Q10,20 14,20 H18 Q22,20 22,24 V50 Z")).toBe(true)
  expect(columnPath(10, 50, 12, 0, 50)).toBe("")
})

test("tickLabel keeps whole seconds whole, turns to minutes past 60 and hours past 60 of those", () => {
  expect([0, 0.5, 25, 12.5, 60, 90].map(tickLabel)).toEqual(["0s", "500ms", "25s", "12.5s", "1m", "1m 30s"])
  expect([3600, 5400, 43_200].map(tickLabel)).toEqual(["1h", "1h 30m", "12h"])
})

describe("roveIndex", () => {
  test("the arrows step one run and stop at the ends", () => {
    expect(roveIndex("ArrowLeft", 3, 50)).toBe(2)
    expect(roveIndex("ArrowRight", 3, 50)).toBe(4)
    expect(roveIndex("ArrowLeft", 0, 50)).toBe(0)
    expect(roveIndex("ArrowRight", 49, 50)).toBe(49)
  })

  test("Home and End jump to the oldest and the newest", () => {
    expect(roveIndex("Home", 30, 50)).toBe(0)
    expect(roveIndex("End", 30, 50)).toBe(49)
  })

  test("any other key is not the chart's", () => {
    expect(roveIndex("Tab", 3, 50)).toBeNull()
    expect(roveIndex("a", 3, 50)).toBeNull()
  })
})

test("parseLimit accepts only the offered sizes", () => {
  expect(parseLimit("100")).toBe(100)
  expect(parseLimit("7")).toBe(50)
  expect(parseLimit(null)).toBe(50)
})

test("formatRate", () => {
  expect(formatRate(null)).toBe("—")
  expect(formatRate(2 / 3)).toBe("67%")
})
