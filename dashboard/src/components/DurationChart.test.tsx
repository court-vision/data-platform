import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"

import { DurationChart } from "@/components/DurationChart"
import type { PipelineRun } from "@/lib/runs"

// No DOM here: the chart is rendered to markup and read as text. What needs a
// browser (focus, the arrow keys) is in lib/runs.test.ts as far as it is pure.

function run(overrides: Partial<PipelineRun> = {}): PipelineRun {
  return {
    id: "r",
    started_at: "2026-03-05T12:00:00",
    completed_at: "2026-03-05T12:00:12",
    status: "success",
    duration_seconds: 12,
    records_processed: 240,
    why: null,
    ...overrides,
  }
}

/** Newest first, as the API sends them. */
function runs(count: number): PipelineRun[] {
  return Array.from({ length: count }, (_, i) => run({ id: `r${i}` }))
}

function render(list: PipelineRun[]): string {
  return renderToStaticMarkup(<DurationChart runs={list} />)
}

/** The markup of one run's bar group. */
function bar(html: string, id: string): string {
  const match = html.match(new RegExp(`<g data-run="${id}".*?</g>`))
  if (!match) throw new Error(`no bar for run ${id}`)
  return match[0]
}

describe("DurationChart", () => {
  test("is one tab stop however many runs it draws, on the newest run", () => {
    const html = render(runs(200))
    expect(html.match(/tabindex="0"/g)).toHaveLength(1)
    expect(html.match(/<g data-run=/g)).toHaveLength(200)
    expect(bar(html, "r0")).toContain('tabindex="0"')
    expect(bar(html, "r199")).toContain('tabindex="-1"')
  })

  test("names the chart as a group and each bar as an image of its run", () => {
    const html = render(runs(3))
    expect(html).toContain('role="group"')
    expect(html).toContain('aria-label="Duration of the last 3 runs, oldest first. Arrow keys move between runs."')
    expect(bar(html, "r1")).toContain('role="img"')
    // A <title> on the svg is a native tooltip over the whole chart, on top of the caption.
    expect(html).not.toContain("<title")
  })

  test("the tick labels are HTML at their own size, not text scaled with the svg", () => {
    const html = render([run({ duration_seconds: 570 })])
    expect(html).not.toContain("<text")
    const axis = html.slice(0, html.indexOf("<svg"))
    expect(axis).toContain('class="axisLabel"')
    expect([...axis.matchAll(/<span[^>]*>([^<]+)<\/span>/g)].map((match) => match[1])).toEqual(["0s", "5m", "10m"])
  })

  test("a run that failed in 50ms still shows its colour above the baseline", () => {
    const html = render([run({ id: "fast", status: "failed", duration_seconds: 0.05 }), run({ id: "slow", duration_seconds: 60 })])
    const fast = bar(html, "fast")
    expect(fast).toContain('data-status="failed"') // coloured by status: the loss colour
    expect(fast).toMatch(/ d="M[\d.]+,120 V120 Q[\d.]+,118 /)
  })

  test("a run whose source wasn't in is no failure, and the key names it only when there is one", () => {
    const early = run({ id: "early", status: "not_ready", duration_seconds: 2, why: "its source isn't in yet" })
    const html = render([run({ id: "ok" }), early])
    expect(bar(html, "early")).toContain('data-status="not_ready"')
    expect(bar(html, "early")).toContain("not ready · ")
    expect(html).toContain(">not ready</span>")
    expect(render(runs(3))).not.toContain("not ready")
  })

  test("a failed run past the axis is broken at the top and says so", () => {
    const hung = run({ id: "hung", status: "failed", duration_seconds: 10_800, why: "TimeoutError" })
    const html = render([hung, run({ id: "ok", duration_seconds: 30 })])
    expect(bar(html, "hung")).toContain('class="break"')
    expect(bar(html, "hung")).toContain("180m 0s (off the scale)")
    expect(bar(html, "hung")).toContain("TimeoutError")
    expect(bar(html, "ok")).not.toContain('class="break"')
  })

  test("a run that was cut off lasted nobody knows how long, not 0ms", () => {
    const cut = run({ id: "cut", status: "failed", duration_seconds: null, records_processed: null, why: "it was cut off" })
    expect(bar(render([cut, run({ id: "ok" })]), "cut")).toContain("failed · — · it was cut off")
  })

  test("no runs is a sentence, not an empty plot", () => {
    expect(render([])).toContain("No runs in the last 30 days.")
  })
})
