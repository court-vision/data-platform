import { afterEach, beforeEach, describe, expect, setSystemTime, test } from "bun:test"
import { QueryClient, QueryObserver } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import type { AskPoints, AskTotals } from "typestry/metrics"

import { SchedulerTimeline } from "@/components/SchedulerTimeline"
import { askScheduler, markRunsQuery, schedulerRunsQuery, schedulerWindow, type SchedulerRuns } from "@/hooks/useSchedulerRuns"
import { ApiError } from "@/lib/api"
import { buildLanes, parseRange, type Column } from "@/lib/timeline"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(() => {
  stopPlaying()
  setSystemTime()
})

const now = Date.parse("2026-09-24T18:00:00Z")
const HOUR_MS = 3_600_000

function answer(hours: number, first: string, runs: number): SchedulerRuns {
  const columnMs = (hours * HOUR_MS) / 96
  const column: Column = { job: "live-stats", at: Math.floor(Date.parse(first) / columnMs) * columnMs, runs, failed: 0, retried: 0, first, last: first }
  return { hours, columnMs, columns: [column] }
}
const DAY = answer(24, "2026-09-24T09:00:00Z", 12)
const WEEK = answer(168, "2026-09-23T20:00:00Z", 210)

/** The query as the page holds it just after the range button is pressed: the next range not yet answered. */
function pressed(from: SchedulerRuns, toHours: number) {
  const client = new QueryClient()
  client.setQueryData(schedulerRunsQuery(from.hours).queryKey, from)
  const observer = new QueryObserver(client, { ...schedulerRunsQuery(from.hours), enabled: false })
  observer.setOptions({ ...schedulerRunsQuery(toHours), enabled: false })
  return observer.getCurrentResult()
}

describe("askScheduler", () => {
  beforeEach(() => void setSystemTime(now))

  const totals = ({ since, until }: AskTotals) => ({
    read: "points" as const, since, until: until ?? "",
    totals: [{ subject: "news", at: since, ok: 1, refused: 0, failed: 0, last_day: since.slice(0, 10), first: since, last: since }],
  })
  const windows = (asked: { body: unknown }[]) => asked.map(({ body }) => [(body as AskTotals).since, (body as AskTotals).until])

  test("a day is one question, in columns of a 96th of it", async () => {
    const asked = playMoxie({ totals })
    const { columnMs, columns } = await askScheduler(new QueryClient(), 24)
    expect(asked.map(({ body }) => body)).toEqual([{ metrics: ["job.run"], by: ["subject"], by_labels: ["retried"], slice: 900, since: "2026-09-23T18:00:00.000Z" }])
    expect([columnMs, columns.length]).toEqual([900_000, 1])
  })

  test("several days are asked for one by one, the newest first, and one that is over only once", async () => {
    const asked = playMoxie({ totals })
    const client = new QueryClient()
    expect((await askScheduler(client, 72)).columns).toHaveLength(4)
    expect(windows(asked)).toEqual([
      ["2026-09-24T00:00:00.000Z", "2026-09-25T00:00:00.000Z"],
      ["2026-09-23T00:00:00.000Z", "2026-09-24T00:00:00.000Z"],
      ["2026-09-22T00:00:00.000Z", "2026-09-23T00:00:00.000Z"],
      ["2026-09-21T00:00:00.000Z", "2026-09-22T00:00:00.000Z"],
    ])
    asked.length = 0
    await askScheduler(client, 72)
    expect(windows(asked)).toEqual([["2026-09-24T00:00:00.000Z", "2026-09-25T00:00:00.000Z"]])
  })

  test("a day that was over just now is asked for until an hour has passed: its last runs can still come", async () => {
    const asked = playMoxie({ totals })
    const client = new QueryClient()
    const times: number[] = []
    for (const minutes of [30, 50, 61, 62]) {
      setSystemTime(Date.parse("2026-09-24T00:00:00Z") + minutes * 60_000)
      await askScheduler(client, 72)
      times.push(windows(asked).filter(([since]) => since === "2026-09-23T00:00:00.000Z").length)
    }
    expect(times).toEqual([1, 2, 3, 3])
  })
})

describe("the runs behind a mark", () => {
  const first = "2026-09-24T17:00:00.000001Z", last = "2026-09-24T17:02:00.123456Z"
  const mark = { ...buildLanes([{ job: "news", at: Date.parse(first), runs: 40, failed: 7, retried: 1, first, last }], 225_000, now).at(-1)!.marks[0] }
  const point = (id: string, at: string) => ({ id, at, service: "clock", metric: "job.run", subject: "news", outcome: "ok" as const, stands_for: 1 })
  const ask = (of: typeof mark) => new QueryClient().fetchQuery(markRunsQuery(of))

  test("are its newest, and the newest few that failed, then those that were retried", async () => {
    const asked = playMoxie({
      points: ({ outcomes, labels, limit, since, until }) => ({
        since, until: until ?? "",
        points: limit === 1 ? [point("latest", last)]
          : labels ? [{ ...point("retried", "2026-09-24T17:01:30Z"), detail: { tries: 2 } }]
          : Array.from({ length: 3 }, (_, i) => ({ ...point(`f${i}`, `2026-09-24T17:01:${55 - i * 10}Z`), outcome: outcomes![0] })),
      }),
    })
    const { latest, troubled } = await ask(mark)
    expect(latest?.id).toBe("latest")
    expect(troubled.map((run) => run.id)).toEqual(["f0", "f1", "f2", "retried"])
    for (const { body } of asked) expect(body).toMatchObject({ metrics: ["job.run"], subject: "news", since: first, until: "2026-09-24T17:02:00.124Z" })
  })

  test("one where all went well has one question", async () => {
    const asked = playMoxie({ points: ({ since }) => ({ since, until: last, points: [] }) })
    expect(await ask({ ...mark, failed: 0, retried: 0 })).toEqual({ latest: null, troubled: [] })
    expect(asked.map(({ body }) => (body as AskPoints).limit)).toEqual([1])
  })
})

describe("schedulerWindow", () => {
  test("widening the range draws none of the narrower answer, and says it is loading", () => {
    const query = pressed(DAY, 168)
    expect([query.isPlaceholderData, query.data?.hours]).toEqual([true, 24])

    const shown = schedulerWindow(parseRange("7d"), query)
    // The day's runs on the week's axis read as six days in which nothing ran.
    expect(shown).toEqual({ columns: [], columnMs: 0, loading: true, error: null })

    const html = renderToStaticMarkup(<SchedulerTimeline now={now} range={parseRange("7d")} {...shown} />)
    expect(html).toContain('aria-busy="true"')
    expect(html).toContain(">…</span>") // the count is not known yet
    expect(html.match(/loading…/g)).toHaveLength(2)
    expect(html).not.toContain("data-runs=")
  })

  test("narrowing draws the wider answer, which covers the window, until its own lands", () => {
    const shown = schedulerWindow(parseRange("3d"), pressed(WEEK, 72))
    expect(shown).toEqual({ columns: WEEK.columns, columnMs: WEEK.columnMs, loading: true, error: null })

    const html = renderToStaticMarkup(<SchedulerTimeline now={now} range={parseRange("3d")} {...shown} />)
    expect(html).toMatch(/data-runs="210" data-tone="success"/)
    expect(html).toContain('aria-busy="true"')
  })

  test("the range's own answer is drawn as it came", () => {
    const shown = schedulerWindow(parseRange("24h"), { data: DAY, error: null, isPlaceholderData: false })
    expect(shown).toEqual({ columns: DAY.columns, columnMs: DAY.columnMs, loading: false, error: null })
  })

  test("a range that has not answered is loading, and one that failed says why instead", () => {
    expect(schedulerWindow(parseRange("3d"), { data: undefined, error: null, isPlaceholderData: false }).loading).toBe(true)
    const failed = schedulerWindow(parseRange("3d"), { data: undefined, error: new ApiError(502, "Bad Gateway"), isPlaceholderData: false })
    expect([failed.loading, failed.error]).toEqual([false, "Bad Gateway"])
  })
})

test("schedulerRunsQuery gives up after two failures, and at once for a rejected token or a read that was cut off", () => {
  // The default is three retries with backoff: seven seconds of "loading…" before the error shows.
  const retry = schedulerRunsQuery(72).retry as (failures: number, error: Error) => boolean
  const down = new ApiError(502, "Bad Gateway")
  expect([retry(0, down), retry(1, down), retry(2, down)]).toEqual([true, true, false])
  expect([401, 504].map((status) => retry(0, new ApiError(status, "no")))).toEqual([false, false])
})
