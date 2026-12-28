import { describe, expect, test } from "bun:test"

import { askedFor, questionLabel, questionTotals, type Question } from "@/lib/questions"

const TIMES = { p50_ms: null, p95_ms: null }
const asked = (overrides: Partial<Question>): Question => ({
  question: "stream_plan", answered: 0, failed: 0, not_asked: 0, trip: TIMES, service: TIMES, last_at: "2026-12-28T07:00:00Z", ...overrides,
})

describe("the questions to features", () => {
  test("a question's name is read as words", () => {
    expect(questionLabel("stream_plan")).toBe("Stream plan")
    expect(questionLabel("lineups")).toBe("Lineups")
  })

  test("what a failed one was asked for is its plain facts, in order", () => {
    expect(askedFor({ team_id: 24, caller: "dime", players: 15, days: [1, 2], none: null })).toBe("team 24 · caller dime · players 15")
    expect(askedFor({})).toBe("—")
  })

  test("the totals are over every question", () => {
    expect(questionTotals([asked({ answered: 3, failed: 1 }), asked({ answered: 4, not_asked: 2 })])).toEqual({ answered: 7, failed: 1, notAsked: 2 })
  })
})
