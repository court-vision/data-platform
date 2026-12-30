import { afterEach, describe, expect, test } from "bun:test"
import type { AskPoints, AskTotals } from "typestry/metrics"

import { askMetric } from "@/lib/metrics"
import { firstOf } from "@/lib/moxie"
import { askQuestions } from "@/lib/questions"
import { askNow } from "@/lib/services"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const BOUNDS = { since: "2026-12-20T00:00:00Z", until: "2026-12-28T12:00:00Z" }
const totals = (some: object[]) => ({ ...BOUNDS, read: "points" as const, totals: some.map((one) => ({ ok: 0, refused: 0, failed: 0, last_day: "2026-12-28", ...one })) })

test("so many days start at midnight in UTC, today's among them", () => {
  const now = Date.parse("2026-12-28T00:00:01Z")
  expect([1, 7].map((days) => firstOf(days, now))).toEqual(["2026-12-28T00:00:00.000Z", "2026-12-22T00:00:00.000Z"])
})

test("one metric: the subjects that failed most first, only reasons that say why, and how far back both reach", async () => {
  const asked = playMoxie({
    metrics: () => ({ since: "2026-11-29", until: "2026-12-28", metrics: [], alerts: [], closed: 2 }),
    totals: ({ by }) => (by?.includes("why") ? totals([{ outcome: "failed", failed: 3, why: "late", last: BOUNDS.until }, { outcome: "refused", refused: 2 }]) : totals([{ subject: "auto", ok: 90 }, { subject: "hand", ok: 9, failed: 1 }])),
    points: () => ({ ...BOUNDS, since: "2026-12-24T00:00:00Z", points: [] }),
  })
  const data = await askMetric("backend", "espn.move", "30d", "failed")
  expect([data.metric, data.closed, data.since]).toEqual([null, 2, "2026-11-29"])
  expect(data.subjects.map(({ subject }) => subject)).toEqual(["hand", "auto"])
  expect(data.reasons).toEqual([{ outcome: "failed", why: "late", times: 3, last: BOUNDS.until }])
  expect([data.reasons_since, data.points_since]).toEqual(["2026-12-20", "2026-12-24"])
  expect((asked.find(({ what }) => what === "points")?.body as AskPoints).outcomes).toEqual(["failed"])
})

describe("the questions to features", () => {
  test("one's answers are timed by those that came, and the service's own part by what it says", async () => {
    playMoxie({
      totals: (what: AskTotals) =>
        what.of
          ? totals([{ subject: "day_plan", ok: 4, p50: 30, p95: 60 }])
          : totals([
              { subject: "stream_plan", outcome: "ok", ok: 5, p50: 1 },
              { subject: "day_plan", outcome: "ok", ok: 4, p50: 40, p95: 80, last: "2026-12-28T10:00:00Z" },
              { subject: "day_plan", outcome: "failed", failed: 1, p50: 8000, last: "2026-12-28T11:00:00Z" },
              { subject: "day_plan", outcome: "refused", refused: 2 },
            ]),
      points: () => ({ ...BOUNDS, points: [] }),
    })
    const { questions } = await askQuestions("24h")
    expect(questions.map(({ question }) => question)).toEqual(["day_plan", "stream_plan"])
    expect(questions[0]).toEqual({
      question: "day_plan", answered: 4, failed: 1, not_asked: 2, trip: { p50_ms: 40, p95_ms: 80 }, service: { p50_ms: 30, p95_ms: 60 }, last_at: "2026-12-28T11:00:00Z",
    })
    expect(questions[1].service).toEqual({ p50_ms: null, p95_ms: null })
  })
})

test("the overview has who is up beside what was measured", async () => {
  playMoxie({
    now: () => ({ ...BOUNDS, services: ["backend"], metrics: [], alerts: [] }),
    points: () => ({ ...BOUNDS, points: [{ id: "a", at: "2026-12-28T11:59:00Z", service: "watcher", metric: "service.up", subject: "api", outcome: "ok", stands_for: 1, value: 9 }] }),
  })
  expect((await askNow()).up).toEqual([{ service: "api", state: "up", at: "2026-12-28T11:59:00Z", ms: 9, why: undefined }])
})
