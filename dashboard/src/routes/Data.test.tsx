import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import type { DashboardStatus, PipelineHealth } from "@/hooks/useDashboardStatus"
import { qualityOverviewQuery } from "@/hooks/useQuality"
import { schedulerRunsQuery } from "@/hooks/useSchedulerRuns"
import type { FreshnessData, TableFreshness } from "@/lib/freshness"
import { pipelineGroups } from "@/lib/pipelineRows"
import type { QualityOverview } from "@/lib/quality"
import { Data } from "@/routes/Data"

// No DOM and no network: the page renders to markup from a query cache filled
// by hand, and is read as text.

function pipeline(name: string, more: Partial<PipelineHealth> = {}): PipelineHealth {
  return {
    name, display_name: name.replaceAll("_", " "), category: "post_game", trigger_endpoint: `/v1/internal/pipelines/${name}`,
    last_run_at: "2026-12-25T09:04:11", last_status: "success", last_duration_seconds: 12.5, last_records_processed: 240,
    last_success_at: "2026-12-25T09:04:23", is_running: false, error_streak: 0, accepts_date: true, force_on_run: false, ...more,
  }
}

function table(name: string, writers: string[], more: Partial<TableFreshness> = {}): TableFreshness {
  return {
    table: `nba.${name}`, pipelines: writers.map((writer) => ({ name: writer, display_name: writer })), category: "post_game",
    date_column: "game_date", latest_date: "2026-12-24", write_column: "updated_at", latest_written_at: "2026-12-25T09:04:00",
    rows_estimate: 24180, expected_date: "2026-12-24", state: "fresh", error: null, ...more,
  }
}

const BEHIND = { state: "stale", latest_date: "2026-12-22" } as const

describe("pipelineGroups", () => {
  const groups = pipelineGroups(
    [
      pipeline("game_stats"),
      pipeline("rankings", { last_run_at: "2026-12-25T10:00:00" }),
      pipeline("odds", { category: "pre_game", last_status: "failed" }),
      pipeline("live_stats", { category: "live", is_running: true }),
    ],
    [table("player_game_stats", ["game_stats"]), table("daily_rankings", ["rankings", "odds"], BEHIND)],
  )

  test("each pipeline has the tables it writes; one table can have two writers", () => {
    const rows = groups.flatMap((group) => group.rows)
    expect(rows.map((row) => [row.pipeline.name, row.tables.map((one) => one.table)])).toEqual([
      ["live_stats", []],
      ["odds", ["nba.daily_rankings"]],
      ["game_stats", ["nba.player_game_stats"]],
      ["rankings", ["nba.daily_rankings"]],
    ])
  })

  test("what failed needs a look, and what went well but left its table behind too", () => {
    expect(groups.map((group) => [group.label, group.trouble.map((row) => row.pipeline.name)])).toEqual([
      ["Live", []],
      ["Pre-game", ["odds"]],
      ["Post-game", ["rankings"]],
    ])
  })

  test("one whose source isn't in yet needs no look: it tries again", () => {
    const [group] = pipelineGroups([pipeline("odds", { last_status: "not_ready" })], [])
    expect(group.rows.map((row) => [row.state, row.trouble])).toEqual([["not_ready", false]])
  })

  test("a group last ran when the newest of its own did", () => {
    expect(groups.at(-1)!.lastRunAt).toBe("2026-12-25T10:00:00")
    expect(pipelineGroups([pipeline("new", { last_run_at: null, last_status: null })], [])[0].lastRunAt).toBeNull()
  })
})

const STATUS: DashboardStatus = {
  pipelines: [
    pipeline("game_stats"),
    pipeline("rankings"),
    pipeline("matchup_scores", { category: "pre_game", last_status: "failed", error_streak: 2, last_success_at: "2026-12-23T09:00:00" }),
  ],
  job_runs: [], recent_jobs: [], recent_quality_runs: [], quality_latest: null, quality_failed_checks: [],
}
const FRESHNESS: FreshnessData = {
  season: "2026-27", phase: "regular", settled_through: "2026-12-24", post_game_due: "2026-12-24", pre_game_due: "2026-12-24", next_game_date: "2026-12-25",
  today: "2026-12-25", fetched_at: "2026-12-25T12:00:00Z",
  tables: [table("player_game_stats", ["game_stats"]), table("daily_rankings", ["rankings"], BEHIND), table("odds", ["odds"], { state: "error", latest_date: null, error: "UndefinedColumn" })],
}
const QUALITY: QualityOverview = {
  runs: [{ run_id: "new", status: "success", started_at: "2026-12-25T12:00:00", completed_at: null, duration_seconds: 48, total_checks: 1, passed_checks: 1, failed_checks: 0, triggered_by: "schedule", error_message: null }],
  checks: [{ name: "ranges_valid", severity: "critical", group: "structural", table: "nba.player_game_stats", against: [], pipelines: ["game_stats"], failure_message: "out of range", sql: "SELECT 1", results: ["passed"] }],
  limit: 20, fetched_at: "2026-12-25T12:00:30Z",
}

function render({ status = STATUS, freshness = FRESHNESS, quality = QUALITY, search = "" }: { status?: DashboardStatus | Error | null; freshness?: FreshnessData | null; quality?: QualityOverview | null; search?: string } = {}): string {
  const client = new QueryClient({ defaultOptions: { queries: { retryOnMount: false } } })
  if (status instanceof Error) client.getQueryCache().build(client, { queryKey: ["dashboard", "status"] }).setState({ status: "error", error: status })
  else if (status) client.setQueryData(["dashboard", "status"], status)
  if (freshness) client.setQueryData(["dashboard", "freshness"], freshness)
  if (quality) client.setQueryData(qualityOverviewQuery(20).queryKey, quality)
  for (const hours of [6, 24]) client.setQueryData(schedulerRunsQuery(hours).queryKey, { hours, runs: [], buckets: null, bucket_seconds: null, truncated: hours === 24, fetched_at: "2026-12-25T12:00:00Z" })
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[`/data${search}`]}>
        <Data />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

const tile = (html: string, label: string) => html.split('<dt class="tileLabel">').find((part) => part.startsWith(`${label}<`))!.split("</div>")[0]
const row = (html: string, name: string) => html.split("<tr").find((part) => part.includes(`href="/pipelines/${name}"`))

describe("Data", () => {
  test("the tiles say how the pipelines, their tables and the checks are", () => {
    const html = render()
    expect(tile(html, "Pipelines")).toContain('data-tone="down">2 of 3<')
    expect(tile(html, "Tables")).toContain('data-tone="down">2 behind<')
    expect(tile(html, "Checks")).toContain('data-tone="up">1 of 1<')
    expect(tile(html, "Running now")).toContain(">0<")
    expect(html).toContain("Regular season 2026-27")
  })

  test("a group shows only what needs a look until it is opened", () => {
    const html = render()
    expect(row(html, "game_stats")).toBeUndefined()
    expect(row(html, "rankings")).toContain(" 2d behind")
    expect(row(html, "matchup_scores")).toContain("×2")
    expect(row(html, "matchup_scores")).toContain("went well ")
    expect(html).toContain(">1 to look at<")

    const open = render({ search: "?open=Post-game" })
    expect(row(open, "game_stats")).toContain("Dec 24")
    expect(open.match(/aria-expanded="true"/g)).toHaveLength(1)
    expect(render({ search: "?open=Post-game,Pre-game" })).toContain(">Close all</button>")
  })

  test("a table that can't be read says so where its last day would be", () => {
    const status = { ...STATUS, pipelines: [pipeline("odds")] }
    expect(row(render({ status }), "odds")).toMatch(/title="UndefinedColumn"[^]*>Error</)
  })

  test("the checks have an address of their own, for the links that knew them as a page", () => {
    expect(render()).toContain('<div id="checks"><section class="block" aria-label="Checks on the data">')
  })

  test("a part that hasn't come leaves the others standing", () => {
    const html = render({ freshness: null, quality: null })
    expect(row(html, "matchup_scores")).toContain(">Failed<")
    expect(row(html, "rankings")).toBeUndefined()
    expect(tile(html, "Tables")).toContain(">—<")
    expect(html).toContain('aria-label="Loading the checks"')
    expect(render({ status: null })).toContain("Checks on the data")
  })

  test("while the pipelines can't be read, their tables, the scheduler and the checks still are", () => {
    const html = render({ status: new Error("the status timed out") })
    expect(html).toContain("Could not refresh the pipelines: the status timed out")
    expect(tile(html, "Pipelines")).toContain(">—<")
    expect(tile(html, "Tables")).toContain('data-tone="down">2 behind<')
    const tables = html.split('aria-label="Tables"')[1].split("</section>")[0]
    expect([...tables.matchAll(/nba\.<\/span>(\w+)</g)].map(([, name]) => name)).toEqual(["daily_rankings", "odds", "player_game_stats"])
    expect(tables).toContain('href="/pipelines/rankings"')
    expect(html).toContain("no runs in window")
    expect(html).toContain("Checks on the data")
    expect(html).not.toContain("Loading")
  })

  test("the failures of an older run don't stand under a newer one", () => {
    const [run] = QUALITY.runs
    const failure = { check_name: "ranges_valid", status: "failed", severity: "critical", failures: 3, message: "3 rows out of range", duration_ms: 4 }
    const status = (run_id: string) => ({ ...STATUS, quality_latest: { ...run, run_id }, quality_failed_checks: [failure] })
    expect(render({ status: status("new") })).toContain("3 rows out of range")
    expect(render({ status: status("old") })).not.toContain("3 rows out of range")
  })
})
