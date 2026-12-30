import { afterEach, expect, test } from "bun:test"
import type { AskPoints } from "typestry/metrics"

import { askMetric } from "@/lib/metrics"
import { firstOf } from "@/lib/moxie"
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

test("the overview has who is up beside what was measured", async () => {
  playMoxie({
    now: () => ({ ...BOUNDS, services: ["backend"], metrics: [], alerts: [] }),
    points: () => ({ ...BOUNDS, points: [{ id: "a", at: "2026-12-28T11:59:00Z", service: "watcher", metric: "service.up", subject: "api", outcome: "ok", stands_for: 1, value: 9 }] }),
  })
  expect((await askNow()).up).toEqual([{ service: "api", state: "up", at: "2026-12-28T11:59:00Z", ms: 9, why: undefined }])
})
