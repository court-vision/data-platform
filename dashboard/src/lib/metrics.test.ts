import { describe, expect, test } from "bun:test"

import { countTop, describeCount, describeDay, describeRule, describeRules, formatValue, metricHref, parseOutcome, parseWindow, type MetricRule } from "./metrics"

const RULE: MetricRule = { kind: "in_a_row", count: 3, of: null, limit: null, hours: null, across: null, subjects: [], level: "warning", title: "Moves don't show", do: "Look." }

describe("the URL", () => {
  test("a window or a filter nobody knows reads as the default", () => {
    expect([parseWindow("7d"), parseWindow("1y"), parseWindow(null)]).toEqual(["7d", "30d", "30d"])
    expect([parseOutcome("failed"), parseOutcome("lost"), parseOutcome(null)]).toEqual(["failed", "all", "all"])
  })

  test("a metric's link keeps the window only when it isn't the default", () => {
    const metric = { service: "backend", name: "espn.move" }
    expect(metricHref(metric, "30d")).toBe("/metrics/backend/espn.move")
    expect(metricHref(metric, "7d")).toBe("/metrics/backend/espn.move?window=7d")
  })
})

describe("the scale of counts", () => {
  test("is round, holds the most, and halves to a whole number", () => {
    expect([0, 1, 2, 3, 5, 11, 34, 40, 41, 950].map(countTop)).toEqual([2, 2, 2, 4, 10, 20, 40, 40, 100, 1000])
  })
})

describe("a value", () => {
  test("wears its metric's unit", () => {
    expect(formatValue(535, "ms")).toBe("535 ms")
    expect(formatValue(1070, "ms")).toBe("1.07 s")
    expect(formatValue(0.034, "usd")).toBe("$0.03")
    expect(formatValue(1204.4, "rows")).toBe("1,204 rows")
    expect(formatValue(7, "")).toBe("7")
    expect(formatValue(null, "ms")).toBe("—")
  })
})

describe("a rule", () => {
  test("says when it is a problem", () => {
    expect(describeRule({ ...RULE, level: "critical", across: "team" }, "")).toBe("Critical after 3 failures in a row, each from another team")
    expect(describeRule(RULE, "source")).toBe("A warning after 3 failures in a row for one source")
    expect(describeRule({ ...RULE, count: 1 }, "")).toBe("A warning at the first failure")
  })

  test("for some subjects names them while they are few", () => {
    expect(describeRule({ ...RULE, subjects: ["live-stats"] }, "job")).toBe("A warning after 3 failures in a row for live-stats")
    expect(describeRule({ ...RULE, subjects: ["news", "playoffs"] }, "job")).toBe("A warning after 3 failures in a row for one of news, playoffs")
    expect(describeRule({ ...RULE, subjects: ["a", "b", "c", "d"] }, "job")).toBe("A warning after 3 failures in a row for one of 4 jobs")
  })

  test("beside one for some subjects is for the rest", () => {
    expect(describeRules([{ ...RULE, subjects: ["news"] }, { ...RULE, count: 1 }], "job")).toBe(
      "A warning after 3 failures in a row for news; A warning at the first failure for any other job",
    )
    expect(describeRules([{ ...RULE, subjects: ["news"] }, { ...RULE, count: 9, subjects: ["live-stats"] }, { ...RULE, count: 2 }], "job")).toBe(
      "A warning after 3 failures in a row for news, 9 for live-stats, 2 for any other job",
    )
    expect(describeRules([], "job")).toBe("never an alert")
  })

  test("about often, slow or silent says how much of what", () => {
    const often = { ...RULE, kind: "often", count: 10, of: 50 }
    const over = { ...RULE, kind: "over", count: 5, of: 10, limit: 2000 }
    expect(describeRule(often, "route")).toBe("A warning when 10 of the last 50 failed for one route")
    expect(describeRule(over, "source", false, "ms")).toBe("A warning when 5 of the last 10 were over 2.00 s for one source")
    expect(describeRule({ ...RULE, kind: "silent", count: 1, hours: 26 }, "check")).toBe("A warning after 26 hours of nothing")
    expect(describeRule({ ...RULE, kind: "silent", count: 1, hours: 2, subjects: ["news"] }, "job")).toBe("A warning after 2 hours of nothing for news")
    // Only a rule of the same kind takes subjects from another
    expect(describeRules([{ ...RULE, subjects: ["news"] }, often], "job")).toBe(
      "A warning after 3 failures in a row for news; A warning when 10 of the last 50 failed for one job",
    )
  })

  test("of a kind this page doesn't know yet is still named", () => {
    expect(describeRule({ ...RULE, kind: "share_failed" }, "")).toBe("A warning, by the rule share_failed")
  })
})

test("a day says only how its points ended", () => {
  expect(describeDay({ day: "2026-12-20", parts: { ok: 1200, refused: 0, failed: 2 } })).toBe("Dec 20 · 1,200 ok · 2 failed")
  expect(describeDay({ day: "2026-12-20", parts: { ok: 0, refused: 0, failed: 0 } })).toBe("Dec 20 · nothing")
})

test("an alert says what it counted", () => {
  expect(describeCount({ kind: "in_a_row", failures: 1 })).toBe("1 failure")
  expect(describeCount({ kind: "often", failures: 1200 })).toBe("1,200 failures")
  expect(describeCount({ kind: "over", failures: 7 })).toBe("7 over the limit")
  expect(describeCount({ kind: "silent", failures: 0 })).toBeNull()
})
