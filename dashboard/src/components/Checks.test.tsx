import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { CheckDefinition } from "@/components/CheckDefinition"
import { Checks } from "@/components/Checks"
import type { QualityCheckRow, QualityLimit, QualityOverview, QualityRun } from "@/lib/quality"
import { pressed } from "@/test-helpers"

// No DOM: the block is rendered to markup and read as text.

function run(id: string, overrides: Partial<QualityRun> = {}): QualityRun {
  return {
    run_id: id,
    status: "success",
    started_at: "2026-03-05T08:00:00",
    completed_at: "2026-03-05T08:00:48",
    duration_seconds: 48,
    total_checks: 2,
    passed_checks: 2,
    failed_checks: 0,
    triggered_by: "schedule",
    error_message: null,
    ...overrides,
  }
}

function check(name: string, results: Array<string | null>, overrides: Partial<QualityCheckRow> = {}): QualityCheckRow {
  return {
    name,
    severity: "critical",
    group: "structural",
    table: "nba.player_game_stats",
    against: [],
    pipelines: ["player_game_stats"],
    failure_message: "player_game_stats contains out-of-range values",
    sql: "SELECT COUNT(*)\nFROM nba.player_game_stats\nWHERE pts < 0",
    results,
    ...overrides,
  }
}

// Newest first, as the API sends them.
const RUNS = [
  run("new", { status: "failed", started_at: "2026-03-05T08:00:00", passed_checks: 0, failed_checks: 2, triggered_by: "dashboard" }),
  run("mid", { status: "failed", started_at: "2026-03-04T08:00:00", passed_checks: 1, failed_checks: 1 }),
  run("old", { started_at: "2026-03-03T08:00:00" }),
]

const DATA: QualityOverview = {
  runs: RUNS,
  checks: [
    check("ranges_valid", ["failed", "failed", "passed"]),
    check("ownership_ran_within_24h", ["error", "passed", null], {
      severity: "warning",
      group: "timing",
      table: "nba.pipeline_runs",
      pipelines: ["player_ownership"],
      failure_message: "Player Ownership has not run successfully in the last 24 hours",
    }),
  ],
  limit: 20,
  fetched_at: "2026-03-05T12:00:30Z",
}

type Failed = Parameters<typeof Checks>[0]["failed"]

function render(data: QualityOverview, { limit = 20, failed = [] }: { limit?: QualityLimit; failed?: Failed } = {}): string {
  return renderToStaticMarkup(
    <MemoryRouter initialEntries={["/data"]}>
      <Checks data={data} failed={failed} limit={limit} onLimit={() => {}} now={Date.parse("2026-03-05T12:00:30Z")} />
    </MemoryRouter>,
  )
}

/** One check's row in the matrix, as markup. */
function matrixRow(html: string, name: string): string {
  const row = html.split("<li").find((cells) => cells.includes(`title="${name}"`))
  if (!row) throw new Error(`no matrix row for ${name}`)
  return row
}

describe("Checks", () => {
  test("the matrix reads oldest to newest, one cell per run, each a link to that run", () => {
    const row = matrixRow(render(DATA), "ranges_valid")
    // React Router writes href after the element's own attributes.
    const cells = [...row.matchAll(/data-result="(\w+)"[^>]*href="\/quality\/runs\/(\w+)"/g)].map((m) => [m[2], m[1]])
    expect(cells).toEqual([
      ["old", "passed"],
      ["mid", "failed"],
      ["new", "failed"],
    ])
  })

  test("a cell says what it is in words, and is not a tab stop", () => {
    const row = matrixRow(render(DATA), "ownership_ran_within_24h")
    expect(row).toContain("could not run")
    expect(row).toContain("not in this run")
    expect(row).toContain('data-result="none"')
    expect(row).not.toContain('tabindex="0"')
    expect(row.match(/tabindex="-1"/g)).toHaveLength(3)
  })

  test("a failing check says for how many runs, toned by severity", () => {
    const html = render(DATA)
    expect(matrixRow(html, "ranges_valid")).toContain("critical · 2 runs")
    const warning = matrixRow(html, "ownership_ran_within_24h")
    expect(warning).toContain("warning · 1 run")
    expect(warning).toContain('data-tone="warn"')
  })

  test("a streak that fills a full window is at least that long, and says so", () => {
    const runs = Array.from({ length: 20 }, (_, i) => run(`r${i}`, { status: "failed", passed_checks: 0, failed_checks: 2 }))
    const full: QualityOverview = {
      ...DATA,
      runs,
      checks: [
        check("ranges_valid", runs.map(() => "failed")),
        check("minutes_valid", ["failed", "failed", ...runs.slice(2).map(() => "passed")]),
      ],
    }
    const html = render(full)
    expect(matrixRow(html, "ranges_valid")).toContain("critical · 20+ runs")
    // A pass ends a streak where it is, however full the window.
    expect(matrixRow(html, "minutes_valid")).toContain("critical · 2 runs")
    // Fewer runs than were asked for is the whole history, so that count is exact.
    expect(matrixRow(render({ ...full, limit: 50 }, { limit: 50 }), "ranges_valid")).toContain("critical · 20 runs")
  })

  test("on a narrow screen a name wraps in full with its streak beneath, not cut short to fit beside it", () => {
    const row = matrixRow(render(DATA), "ranges_valid")
    // No DOM here, so this reads the markup and the stylesheet: stacked and wrapping until md, one cut line from there.
    expect(row).toMatch(/<span class="matrixLabel"><button [^>]*class="matrixName" title="ranges_valid"[^>]*>ranges_valid<\/button><span class="streak"/)
    const css = readFileSync(join(import.meta.dir, "quality.module.css"), "utf8")
    const base = css.slice(0, css.indexOf("@media (min-width: 768px)"))
    const wide = css.slice(css.indexOf("@media (min-width: 768px)"))
    expect(base).toMatch(/\.matrixLabel \{[^}]*flex-direction: column/)
    expect(base).toMatch(/\.matrixName \{[^}]*word-break: break-all/)
    expect(base).not.toMatch(/\.matrixName \{[^}]*text-overflow/)
    expect(wide).toMatch(/\.matrixLabel \{[^}]*flex-direction: row/)
    expect(wide).toMatch(/\.matrixName \{[^}]*text-overflow: ellipsis/)
  })

  test("the head says how many pass, and what the latest run found is above the squares", () => {
    const html = render(DATA, {
      failed: [{ check_name: "ranges_valid", status: "failed", severity: "critical", failures: 3, message: "3 lines are out of range", duration_ms: 40 }],
    })
    expect(html).toContain(">0 of 2 pass</span>")
    expect(html).toContain("the last 3 runs")
    const failures = html.slice(html.indexOf('aria-label="Failed in the latest run"'), html.indexOf('class="matrix"'))
    expect(failures).toContain("critical · 3 rows")
    expect(failures).toContain("3 lines are out of range")
    expect(render(DATA)).not.toContain("Failed in the latest run")
  })

  test("one that passed in every run shown is folded away, and counted", () => {
    const html = render({ ...DATA, checks: [...DATA.checks, check("always_well", ["passed", "passed", null])] })
    expect(html).not.toContain("always_well")
    expect(html).toContain(">Show 1 that passed every time</button>")
    expect(html).toContain(">1 of 3 pass</span>")
    expect(render(DATA)).not.toContain("that passed every time")
  })

  test("a check's definition: its table, the pipelines that write it, and the SQL", () => {
    const html = renderToStaticMarkup(
      <MemoryRouter>
        <CheckDefinition definition={DATA.checks[0]} />
      </MemoryRouter>,
    )
    expect(html).toContain('href="/pipelines/player_game_stats"')
    expect(html).toContain("WHERE pts &lt; 0")
    expect(html).toContain("Fails when </span>player_game_stats contains out-of-range values")
  })

  test("the runs table links each run and marks its failures", () => {
    const html = render(DATA)
    const table = html.slice(html.indexOf("<table"), html.indexOf("</table>"))
    expect(table.match(/href="\/quality\/runs\/(new|mid|old)"/g)).toHaveLength(3)
    expect(table).toContain("Mar 5, 2:00:00 AM CT")
  })

  test("before the first run every check is named, with no squares and no runs", () => {
    const html = render({ ...DATA, runs: [], checks: DATA.checks.map((c) => ({ ...c, results: [] })) })
    expect(html).toContain("They have never run.")
    expect(html).toContain('title="ranges_valid"')
    expect(html).not.toContain("<table")
    expect(html).not.toContain("data-result")
    expect(html).not.toContain("How many runs")
  })

  test("how many runs are shown is the pressed button", () => {
    expect(render({ ...DATA, limit: 50 }, { limit: 50 })).toMatch(pressed("50"))
    expect(render(DATA)).toMatch(pressed("20"))
  })
})
