import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"

import { MarkDetail, markSummary, SchedulerTimeline } from "@/components/SchedulerTimeline"
import { buildLanes, parseRange, rangeMs, RANGES, SLOTS, type Column, type JobRun, type TimelineRange } from "@/lib/timeline"
import { pressed } from "@/test-helpers"

const now = Date.parse("2026-09-24T18:00:00Z")

function run(overrides: Partial<JobRun> = {}): JobRun {
  return { id: "r1", job: "live-stats", started_at: "2026-09-24T17:02:00Z", duration_seconds: 0.4, result: "success", http_status: "200", attempts: 1, why: null, request: null, ...overrides }
}

const columnMs = (range: TimelineRange) => rangeMs(range) / SLOTS

function column(first: string, overrides: Partial<Column> = {}, range = RANGES[0]): Column {
  const ms = columnMs(range)
  return { job: "live-stats", at: Math.floor(Date.parse(first) / ms) * ms, runs: 1, failed: 0, retried: 0, first, last: first, ...overrides }
}

function render(columns: Column[], more: Partial<Parameters<typeof SchedulerTimeline>[0]> = {}): string {
  return renderToStaticMarkup(<SchedulerTimeline columns={columns} columnMs={columnMs(more.range ?? RANGES[0])} now={now} {...more} />)
}

const POLLS = column("2026-09-24T17:00:00Z", { runs: 45, failed: 8, last: "2026-09-24T17:02:00Z" })
const markOf = (of: Column) => buildLanes([of], columnMs(RANGES[0]), now).find((lane) => lane.job === of.job)!.marks[0]

describe("SchedulerTimeline", () => {
  test("a column is one mark that says what it holds, and the block counts every run", () => {
    const html = render([POLLS, column("2026-09-24T15:00:00Z", { job: "post-game" })])
    expect(html).toContain('aria-label="live-stats: 45 runs, 8 failed, from Sep 24, 12:00:00 PM CT to Sep 24, 12:02:00 PM CT"')
    expect(html).toMatch(/data-runs="45" data-tone="failure"/)
    expect(html).toContain(">46</span>")
    expect(html).toContain("last 6 hours")
    expect(html.match(/no runs in window/g)).toHaveLength(1) // pre-game's
  })

  test("a lone run is its own dot", () => {
    const html = render([column("2026-09-24T15:00:00Z", { job: "post-game" })])
    expect(html).toMatch(/aria-label="post-game: 1 run, succeeded, at Sep 24, 10:00:00 AM CT" data-runs="1" data-tone="success" class="mark" style="left:50%"/)
  })

  test("the range buttons mark the one in use, and a longer range reaches further back", () => {
    const yesterday = (range?: TimelineRange) => [column("2026-09-23T20:00:00Z", { job: "post-game" }, range)]
    const short = render(yesterday(), { onRangeChange: () => {} })
    expect(short).toMatch(pressed("6h"))
    expect(short).not.toContain("post-game: 1 run")
    const range = parseRange("3d")
    const long = render(yesterday(range), { range, onRangeChange: () => {} })
    expect(long).toMatch(pressed("3d"))
    expect(long).toContain("last 3 days")
    expect(long).toContain("post-game: 1 run, succeeded, at Sep 23, 3:00:00 PM")
    expect(long).toContain(">Thu 1 PM<") // day-and-hour ticks, ending at now
  })

  test("without a handler there is nothing to press", () => {
    expect(render([])).not.toContain("aria-pressed")
  })

  test("a range still loading or failed says so", () => {
    const loading = render([], { range: parseRange("7d"), loading: true })
    expect(loading).toContain("loading…")
    expect(loading).not.toContain("no runs in window")
    expect(render([], { range: parseRange("24h"), error: "HTTP 500" })).toContain("Could not load this range: HTTP 500")
  })

  test("on a narrow screen every range keeps its right-end label, and drops every other one before it", () => {
    for (const range of RANGES) {
      const html = render([], { range })
      // No DOM here, so this reads the markup: a label that waits for a wide screen is data-minor.
      const labels = [...html.matchAll(/<span class="tick"([^>]*) style="left:([\d.]+)%"/g)]
      const waits = labels.map(([, attributes]) => attributes.includes('data-minor="true"'))
      expect(labels.at(-1)?.[2]).toBe("100")
      // 7d has eight labels: counted from the left, the one at "now" was hidden.
      expect(waits.slice(-3)).toEqual([false, true, false])
    }
  })
})

describe("what a mark opens onto", () => {
  const open = (of: Column, more: Partial<Parameters<typeof MarkDetail>[0]> = {}) => renderToStaticMarkup(<MarkDetail mark={markOf(of)} {...more} />)

  test("a group: what it holds, its newest run, and the troubled ones it could list", () => {
    const failed = (id: string) => run({ id, result: "failure", http_status: "503", attempts: 3, duration_seconds: 31, why: "answered 503" })
    const html = open(POLLS, { runs: { latest: run({ request: "3f1c" }), troubled: ["a", "b", "c", "d", "e"].map(failed) } })
    expect(html).toContain(">45 runs, 8 failed<")
    const latest = html.slice(html.indexOf("Latest run"), html.indexOf("<ul"))
    expect(latest).toContain("Sep 24, 12:02:00 PM CT")
    expect(latest).toContain(">400ms<")
    expect(latest).toMatch(/HTTP<\/dt><dd[^>]*>200</)
    expect(latest).toMatch(/Request<\/dt><dd[^>]*>3f1c</)
    expect(latest).not.toContain("Why")
    expect(html.match(/failure after 3 attempts/g)).toHaveLength(5)
    expect(html).toContain("· 31.0s · HTTP 503")
    expect(html).toContain("and 3 more")
  })

  test("a lone run: when, how it went and why, once", () => {
    const lone = run({ result: "failure", http_status: null, why: "timed out" })
    const html = open(column(lone.started_at, { failed: 1 }), { runs: { latest: lone, troubled: [lone] } })
    expect(html).toContain("<dt>Time</dt>")
    expect(html).toMatch(/HTTP<\/dt><dd[^>]*>—</)
    expect(html.match(/timed out/g)).toHaveLength(1)
    expect(html).not.toContain("<dt>Runs</dt>")
  })

  test("while its runs load, and when they can't be read, it still says what it holds", () => {
    expect(open(POLLS)).toMatch(/45 runs, 8 failed[^]*Loading its runs…/)
    expect(open(POLLS)).not.toContain("more</li>")
    expect(open(POLLS, { error: "it took too long" })).toMatch(/45 runs, 8 failed[^]*Could not load its runs: it took too long/)
  })
})

test("markSummary counts what went wrong, or says nothing did", () => {
  expect([{ runs: 4, failed: 1, retried: 1 }, { runs: 2, failed: 0, retried: 0 }].map(markSummary)).toEqual(["4 runs, 1 failed, 1 retried", "2 runs, all succeeded"])
})
