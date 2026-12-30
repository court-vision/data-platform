import { afterEach, describe, expect, test } from "bun:test"
import type { Total } from "typestry/metrics"

import { askedFor, askQuestions, questionLabel, questionTotals, type Question } from "@/lib/questions"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const TIMES = { p50_ms: null, p95_ms: null }
const asked = (overrides: Partial<Question>): Question => ({
  question: "stream_plan", answered: 0, failed: 0, not_asked: 0, trip: TIMES, service: TIMES, last_at: "2026-12-28T07:00:00Z", ...overrides,
})

describe("the questions to features", () => {
  test("each has its counts, how long it took and the service's own part of that", async () => {
    const bounds = { since: "2026-12-28T00:00:00Z", until: "2026-12-28T12:00:00Z" }
    const of = (more: Partial<Total>): Total => ({ ok: 0, refused: 0, failed: 0, last_day: "2026-12-28", last: "2026-12-28T11:00:00Z", ...more })
    playMoxie({
      totals: ({ of: size }) => ({ ...bounds, read: "points", totals: size
        ? [of({ subject: "day_plan", ok: 4, p50: 30, p95: 60 }), of({ subject: "stream_plan", ok: 5 })]
        : [of({ subject: "stream_plan", ok: 5, p50: 1 }), of({ subject: "day_plan", ok: 4, failed: 1, refused: 2, p50: 40, p95: 80 })] }),
      points: () => ({ ...bounds, points: [] }),
    })
    const { questions } = await askQuestions("24h")
    expect(questions).toEqual([
      { question: "day_plan", answered: 4, failed: 1, not_asked: 2, trip: { p50_ms: 40, p95_ms: 80 }, service: { p50_ms: 30, p95_ms: 60 }, last_at: "2026-12-28T11:00:00Z" },
      { question: "stream_plan", answered: 5, failed: 0, not_asked: 0, trip: { p50_ms: 1, p95_ms: null }, service: TIMES, last_at: "2026-12-28T11:00:00Z" },
    ])
  })

  test("a window that is too much to read is counted whole, by day, and only the service's own time is the newest days'", async () => {
    const until = "2026-12-28T12:00:00Z"
    const of = (subject: string, ok: number, more: Partial<Total> = {}): Total => ({ subject, ok, refused: 0, failed: 0, last_day: "2026-12-28", ...more })
    const asked = playMoxie({
      totals: ({ of: size }) =>
        size
          ? { since: "2026-12-26T00:00:00Z", until, read: "points", totals: [of("stream_plan", 300, { p50: 40, p95: 90, last: "2026-12-28T11:00:00Z" })] }
          : { since: "2026-11-29T00:00:00Z", until, read: "days", totals: [
              of("trades_find", 0, { failed: 2, refused: 1, last_day: "2026-12-20", p50: 8000, p95: 8000 }), of("stream_plan", 5649, { failed: 3, p50: 60, p95: 120 }),
            ] },
      points: () => ({ since: "2026-11-29T00:00:00Z", until, points: [] }),
    })
    expect(await askQuestions("30d")).toEqual({
      window: "30d", own_since: "2026-12-26T00:00:00Z", failures: [],
      questions: [
        { question: "stream_plan", answered: 5649, failed: 3, not_asked: 0, trip: { p50_ms: 60, p95_ms: 120 }, service: { p50_ms: 40, p95_ms: 90 }, last_at: "2026-12-28T11:00:00Z" },
        // Not asked in the newest days: the day is all that is known of the last one
        { question: "trades_find", answered: 0, failed: 2, not_asked: 1, trip: { p50_ms: 8000, p95_ms: 8000 }, service: TIMES, last_at: "2026-12-20T00:00:00Z" },
      ],
    })
    // Told apart by outcome, or of some outcomes only, moxie can't count it from the daily totals
    expect(asked[0].body).toMatchObject({ by: ["subject"] })
    expect(asked[0].body).not.toHaveProperty("outcomes")
  })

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
