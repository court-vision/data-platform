import { afterEach, describe, expect, test } from "bun:test"
import type { AskTotals, Total } from "typestry/metrics"

import { addedUp, askHardware, describeSlice, formatTotalMemory, linePath, MEASURES, newest, roundTop, sliceAt, timeOf, timeTicks, type HardwareSlice } from "@/lib/hardware"
import { ticks } from "@/lib/runs"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

const slice = (at: string, services = 9): HardwareSlice => ({ at, memory: services ? 1600 : null, cpu: services ? 20 : null, services })
const quarters = (from: string, count = 96) => Array.from({ length: count }, (_, nth) => slice(new Date(Date.parse(from) + nth * 900_000).toISOString()))
const days = (count: number) => Array.from({ length: count }, (_, nth) => slice(new Date(Date.parse("2026-12-28T00:00:00Z") - (count - 1 - nth) * 86_400_000).toISOString()))

describe("what all services took", () => {
  const at = "2026-12-28T17:45:00Z"
  const mean = (service: string, metric: string, value?: number, from = at): Total => ({ service, metric, at: from, mean: value, ok: 3, refused: 0, failed: 0, last_day: "2026-12-28" })

  test("counts each once, and Postgres beside the one that speaks for it", () => {
    const totals = [
      mean("backend", "service.memory", 500), mean("backend", "service.cpu", 3),
      mean("data-platform", "service.memory", 360), mean("data-platform", "database.memory", 700), mean("data-platform", "database.cpu", 20),
      mean("features", "service.memory"), // it spoke, and couldn't read it
      mean("clock", "service.cpu", 7, "2026-12-28T17:15:00Z"),
    ]
    expect(addedUp(totals, "2026-12-28T17:15:00Z", 900, 3)).toEqual([
      { at: "2026-12-28T17:15:00.000Z", memory: null, cpu: 7, services: 1 },
      { at: "2026-12-28T17:30:00.000Z", memory: null, cpu: null, services: 0 },
      { at: "2026-12-28T17:45:00.000Z", memory: 1560, cpu: 23, services: 3 },
    ])
  })

  test("is asked for by whole quarters up to the last one that is over, or by days up to today", async () => {
    const asked = playMoxie({ totals: ({ slice }: AskTotals) => ({ since: at, until: at, read: "points" as const, slice, totals: [mean("backend", "service.memory", 500), mean("backend", "service.memory", 400, "2026-12-28T00:00:00Z")] }) })
    const now = Date.parse("2026-12-28T18:07:31Z")
    const day = await askHardware("24h", now)
    const week = await askHardware("7d", now)
    expect(asked.map(({ body }) => body as AskTotals)).toEqual([
      { metrics: ["service.memory", "database.memory", "service.cpu", "database.cpu"], by: ["service", "metric"], slice: 900, since: "2026-12-27T18:00:00.000Z", until: "2026-12-28T18:00:00.000Z" },
      { metrics: ["service.memory", "database.memory", "service.cpu", "database.cpu"], by: ["service", "metric"], slice: 86_400, since: "2026-12-22T00:00:00.000Z" },
    ])
    expect([day.slices.length, day.slice_seconds, day.slices[95]]).toEqual([96, 900, { at: "2026-12-28T17:45:00.000Z", memory: 500, cpu: null, services: 1 }])
    expect([week.slices.length, week.slice_seconds, week.slices[6]]).toEqual([7, 86_400, { at: "2026-12-28T00:00:00.000Z", memory: 400, cpu: null, services: 1 }])
  })
})

describe("the axes", () => {
  test("end on a round number whose half is round too", () => {
    expect([1, 20, 21, 99, 1640, 2001, 0].map(roundTop)).toEqual([1, 20, 30, 100, 2000, 3000, 1])
  })

  test("say a small number without the noise of its arithmetic", () => {
    const [, cpu] = MEASURES
    expect([0.21, 0.55, 0.65, 0.021].map((most) => ticks(roundTop(most)).map(cpu.tick))).toEqual([
      ["0", "0.15%", "0.3%"],
      ["0", "0.3%", "0.6%"],
      ["0", "0.4%", "0.8%"],
      ["0", "0.015%", "0.03%"],
    ])
  })

  test("are read in the unit of each", () => {
    const [memory, cpu] = MEASURES
    expect([0, 750, 1500, 3000].map(memory.tick)).toEqual(["0", "750 MB", "1.5 GB", "3 GB"])
    expect([0, 15, 30].map(cpu.tick)).toEqual(["0", "15%", "30%"])
    expect([999.4, 1642].map(formatTotalMemory)).toEqual(["999 MB", "1.64 GB"])
  })
})

describe("the line", () => {
  test("goes through the middle of each slice, and breaks where nobody said anything", () => {
    expect(linePath([10, 5, null, 0], 10)).toBe("M12.50 0.00h0 L37.50 50.00 M87.50 100.00h0")
  })

  test("the newest slice is the last that somebody spoke in", () => {
    expect(newest([slice("a"), slice("b"), slice("c", 0)])).toBe(1)
    expect(newest([slice("a", 0)])).toBe(-1)
    expect(newest([slice("a"), { ...slice("b"), memory: null }])).toBe(1) // the processor alone is something too
  })
})

describe("the times", () => {
  test("of a day are every four hours by the clock in Central", () => {
    const found = timeTicks({ slices: quarters("2026-12-28T01:46:00Z"), slice_seconds: 900 })
    expect(found.map(({ label }) => label)).toEqual(["8 PM", "12 AM", "4 AM", "8 AM", "12 PM", "4 PM"])
    expect(found[0].at).toBeCloseTo((14 / 1440) * 100)
  })

  test("of more than that are days, today's the last of them", () => {
    const labels = (count: number) => timeTicks({ slices: days(count), slice_seconds: 86_400 }).map(({ label }) => label)
    expect(labels(30)).toEqual(["Dec 3", "Dec 8", "Dec 13", "Dec 18", "Dec 23", "Dec 28"])
    expect(labels(7)).toEqual(["Dec 22", "Dec 24", "Dec 26", "Dec 28"])
  })

  test("a slice says when it was and how many it adds up", () => {
    const day = { slices: [...quarters("2026-12-28T21:45:00Z", 1), slice("2026-12-28T22:00:00Z", 0), slice("2026-12-28T22:15:00Z", 1)], slice_seconds: 900 }
    expect([0, 1, 2].map((nth) => describeSlice(day, nth))).toEqual(["3:45 PM · 9 services added up", "4:00 PM · nobody said", "4:15 PM · 1 service added up"])
    expect([0, 1].map((nth) => describeSlice({ slices: days(2), slice_seconds: 86_400 }, nth))).toEqual(["Dec 27 UTC · 9 services added up", "Today so far, UTC · 9 services added up"])
  })
})

describe("a picked time", () => {
  const from = (at: string) => ({ slices: quarters(at), slice_seconds: 900 })
  const before = from("2026-12-27T18:00:00Z")

  test("stays the same time while the slices move on with every read", () => {
    const picked = timeOf(before, 50)
    expect(new Date(picked).toISOString()).toBe("2026-12-28T06:37:30.000Z")
    expect(sliceAt(before, picked)).toBe(50)
    expect(sliceAt(from("2026-12-27T18:07:00Z"), picked)).toBe(50)
    expect(sliceAt(from("2026-12-27T18:16:00Z"), picked)).toBe(49)
  })

  test("is none once it has left the window, or before anything was picked", () => {
    expect(sliceAt(from("2026-12-27T18:16:00Z"), timeOf(before, 0))).toBeNull()
    expect(sliceAt(before, timeOf(from("2026-12-28T18:00:00Z"), 0))).toBeNull()
    expect([sliceAt(before, null), sliceAt({ slices: [], slice_seconds: 900 }, 0)]).toEqual([null, null])
  })

  test("is found in days as well", () => {
    const week = { slices: days(7), slice_seconds: 86_400 }
    expect(sliceAt(week, timeOf(week, 3))).toBe(3)
  })
})
