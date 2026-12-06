import { describe, expect, test } from "bun:test"

import {
  answeredLabel,
  formatPair,
  formatSpeedup,
  issueWhat,
  issueWhere,
  questionLabel,
  shadowTotals,
  type ShadowEndpoint,
  type ShadowIssue,
} from "@/lib/shadow"

function issue(overrides: Partial<ShadowIssue>): ShadowIssue {
  return {
    at: "2026-12-04T18:00:00Z", endpoint: "stream_line", outcome: "mismatch", answered: "python", fields: [],
    python_ms: 900, rust_ms: 200, service_ms: null, error: null, context: {}, detail: {}, version: null,
    ...overrides,
  }
}

function endpoint(overrides: Partial<ShadowEndpoint>): ShadowEndpoint {
  return {
    endpoint: "stream_plan", runs: 0, same: 0, tie: 0, mismatch: 0, failed: 0, skipped: 0, compared: 0,
    python: { p50_ms: null, p95_ms: null, mean_ms: null }, rust: { p50_ms: null, p95_ms: null, mean_ms: null },
    service: { p50_ms: null, p95_ms: null, mean_ms: null }, speedup: null, answered: {}, last_at: null,
    ...overrides,
  }
}

describe("shadow", () => {
  test("questions go by the names the screens use, an unknown one by its own", () => {
    expect(questionLabel("stream_plan")).toBe("Stream planner")
    expect(questionLabel("trades_find")).toBe("Trade finder")
    expect(questionLabel("engine_lines")).toBe("Pricing engine")
    expect(questionLabel("lineup_find")).toBe("lineup_find")
  })

  test("speedups and time pairs", () => {
    expect(formatSpeedup(null)).toBe("—")
    expect(formatSpeedup(4.456)).toBe("4.5×")
    expect(formatSpeedup(12.4)).toBe("12×")
    expect(formatSpeedup(0.8)).toBe("0.80×")
    expect(formatPair(900, 212)).toBe("900 ms → 212 ms")
    expect(formatPair(null, null)).toBe("—")
  })

  test("whose answer the user got: one side, or each side's share", () => {
    expect(answeredLabel({})).toBe("—")
    expect(answeredLabel({ python: 12 })).toBe("Python")
    expect(answeredLabel({ python: 1, rust: 199 })).toBe("Rust 100% · Python <1%")
    expect(answeredLabel({ python: 1, rust: 3 })).toBe("Rust 75% · Python 25%")
  })

  test("the totals add every question", () => {
    const totals = shadowTotals([
      endpoint({ runs: 5, same: 2, mismatch: 1, failed: 1, skipped: 1, compared: 3 }),
      endpoint({ endpoint: "stream_line", runs: 2, same: 1, tie: 1, compared: 2 }),
    ])
    expect(totals).toEqual({ runs: 7, compared: 5, same: 3, tie: 1, mismatch: 1, failed: 1, skipped: 1 })
  })

  test("a mismatch says what differed and both answers' numbers", () => {
    expect(issueWhat(issue({ fields: ["base"], detail: { python_lines: [12.34, 8], rust_lines: [12.34, 8.1] } })))
      .toBe("differs: base · lines 12.3, 8 vs 12.3, 8.1 (Python vs Rust)")
    expect(issueWhat(issue({ endpoint: "stream_plan", fields: ["adds"], detail: { python_value: 101.5, rust_value: 99 } })))
      .toBe("differs: adds · points 101.5 vs 99 (Python vs Rust)")
    expect(issueWhat(issue({ endpoint: "trades_find", fields: ["trades"], detail: { python_trades: 5, rust_trades: 4 } })))
      .toBe("differs: trades · trades 5 vs 4 (Python vs Rust)")
    expect(issueWhat(issue({ endpoint: "stream_line", fields: [], detail: { python_lines: [1], rust_lines: [null] } })))
      .toBe("differs · lines 1 vs — (Python vs Rust)")
    expect(issueWhat(issue({ endpoint: "engine_lines", fields: ["chance"],
      detail: { players: 40, mismatched: 2, examples: ["1641705: chance", "1630162: chance"] } })))
      .toBe("differs: chance · 2 of 40 players, e.g. player 1641705: chance")
  })

  test("a failure says its error and message", () => {
    expect(issueWhat(issue({ outcome: "failed", error: "ReadTimeout", detail: { message: "too slow" } }))).toBe(
      "ReadTimeout: too slow",
    )
    expect(issueWhat(issue({ outcome: "failed", error: null }))).toBe("Failed")
  })

  test("where a question came from", () => {
    expect(issueWhere(issue({ context: { league_id: 1234, team_id: 7 } }))).toBe("league 1234 · team 7")
    expect(issueWhere(issue({ context: { caller: "streaming_line", league_id: 1234, window: "6-9" } }))).toBe(
      "league 1234 · matchups 6-9",
    )
    expect(issueWhere(issue({ context: { caller: "stream_lanes" } }))).toBe("stream_lanes")
    expect(issueWhere(issue({ context: { today: "2026-12-07" } }))).toBe("priced from 2026-12-07")
    expect(issueWhere(issue({ context: {} }))).toBe("—")
  })
})
