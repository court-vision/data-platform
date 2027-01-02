import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import type { DashboardStatus } from "@/hooks/useDashboardStatus"
import { standingsQuery } from "@/hooks/usePipelineRuns"
import { qualityOverviewQuery, qualityRunQuery } from "@/hooks/useQuality"
import { schedulerRunsQuery } from "@/hooks/useSchedulerRuns"
import type { FreshnessData, TableFreshness } from "@/lib/freshness"
import { pipelineGroups } from "@/lib/pipelineRows"
import type { PipelineHealth } from "@/lib/pipelines"
import type { QualityOverview } from "@/lib/quality"
import type { Standing } from "@/lib/runs"
import { Data } from "@/routes/Data"
import { aPipeline, aRun } from "@/test-helpers"

// No DOM and no network: the page renders to markup from a query cache filled
// by hand, and is read as text.

/** Ran on Christmas morning, unless told how else it stands. */
function pipeline(name: string, more: Partial<PipelineHealth> = {}, standing: Partial<Standing> = {}): PipelineHealth {
  const newest = aRun({ started_at: "2026-12-25T09:04:11Z", completed_at: "2026-12-25T09:04:23Z" })
  return aPipeline(name, { standing: { newest, last_success_at: newest.completed_at, error_streak: 0, ...standing }, ...more })
}

const FAILED = { newest: aRun({ status: "failed" }) }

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
      pipeline("rankings", {}, { newest: aRun({ started_at: "2026-12-25T10:00:00Z" }) }),
      pipeline("odds", { category: "pre_game" }, FAILED),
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
    const [group] = pipelineGroups([pipeline("odds", {}, { newest: aRun({ status: "not_ready" }) })], [])
    expect(group.rows.map((row) => [row.state, row.trouble])).toEqual([["not_ready", false]])
  })

  test("a group last ran when the newest of its own did", () => {
    expect(groups.at(-1)!.lastRunAt).toBe("2026-12-25T10:00:00Z")
    expect(pipelineGroups([pipeline("new", { standing: null })], [])[0].lastRunAt).toBeNull()
  })
})

const PIPELINES = [
  pipeline("game_stats"),
  pipeline("rankings"),
  pipeline("matchup_scores", { category: "pre_game" }, { ...FAILED, error_streak: 2, last_success_at: "2026-12-23T09:00:00Z" }),
]
const FRESHNESS: FreshnessData = {
  season: "2026-27", phase: "regular", settled_through: "2026-12-24", post_game_due: "2026-12-24", pre_game_due: "2026-12-24", next_game_date: "2026-12-25",
  today: "2026-12-25", fetched_at: "2026-12-25T12:00:00Z",
  tables: [table("player_game_stats", ["game_stats"]), table("daily_rankings", ["rankings"], BEHIND), table("odds", ["odds"], { state: "error", latest_date: null, error: "UndefinedColumn" })],
}
const QUALITY: QualityOverview = {
  runs: [{ run_id: "new", status: "success", started_at: "2026-12-25T12:00:00Z", duration_seconds: 48, total_checks: 1, passed_checks: 1, failed_checks: 0, triggered_by: "schedule" }],
  checks: [{ name: "ranges_valid", severity: "critical", group: "structural", table: "nba.player_game_stats", against: [], pipelines: ["game_stats"], failure_message: "out of range", sql: "SELECT 1", results: ["passed"] }],
  limit: 20,
}

interface Page {
  pipelines?: PipelineHealth[]
  /** The answers that didn't come. */
  lost?: { status?: Error; standings?: Error }
  freshness?: FreshnessData | null
  quality?: QualityOverview | null
  search?: string
  more?: (client: QueryClient) => void
}

function render({ pipelines = PIPELINES, lost = {}, freshness = FRESHNESS, quality = QUALITY, search = "", more }: Page = {}) {
  const client = new QueryClient({ defaultOptions: { queries: { retryOnMount: false } } })
  const status: DashboardStatus = { pipelines }
  const answers = [
    [["dashboard", "status"], status, lost.status],
    [standingsQuery.queryKey, Object.fromEntries(pipelines.flatMap(({ name, standing }) => (standing ? [[name, standing]] : []))), lost.standings],
  ] as const
  for (const [queryKey, data, error] of answers) {
    if (error) client.getQueryCache().build(client, { queryKey }).setState({ status: "error", error })
    else client.setQueryData(queryKey, data)
  }
  if (freshness) client.setQueryData(["dashboard", "freshness"], freshness)
  if (quality) client.setQueryData(qualityOverviewQuery(20).queryKey, quality)
  client.setQueryData(schedulerRunsQuery(6).queryKey, { hours: 6, columnMs: 225_000, columns: [] })
  more?.(client)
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

  test("a past night is run again from beside the post-game pipelines, open or closed", () => {
    for (const search of ["", "?open=Post-game,Pre-game"]) {
      const withIt = render({ search }).split("<tbody").filter((group) => group.includes("Run a past night again"))
      expect(withIt).toHaveLength(1)
      expect(withIt[0]).toContain(">Post-game</span>")
    }
  })

  test("a table that can't be read says so where its last day would be", () => {
    expect(row(render({ pipelines: [pipeline("odds")] }), "odds")).toMatch(/title="UndefinedColumn"[^]*>Error</)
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
  })

  test("until moxie has said how the pipelines went, and while it is down, they are there with their Run buttons", () => {
    const search = "?open=Post-game"
    const waiting = render({ search, more: (client) => client.removeQueries({ queryKey: standingsQuery.queryKey }) })
    const down = render({ search, lost: { standings: new Error("moxie is gone") } })
    expect(down).toContain("Could not refresh how they went: moxie is gone")
    for (const html of [waiting, down]) {
      expect(row(html, "game_stats")).toContain(">Not known<")
      expect(row(html, "game_stats")).toMatch(/<button[^>]*>[^]*Run/)
      expect(row(html, "rankings")).toContain(" 2d behind")
      expect(html).not.toContain("All well")
      expect(html).not.toContain(" · last run ")
      expect(tile(html, "Pipelines")).toContain(">—<")
      expect(tile(html, "Running now")).toContain(">0<")
      expect(html).not.toContain("Loading")
    }
  })

  test("while the pipelines can't be read, their tables, the scheduler and the checks still are", () => {
    const html = render({ lost: { status: new Error("the status timed out") } })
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

  test("what the latest run of the checks found is said when it found something", () => {
    const [run] = QUALITY.runs
    const failure = { check_name: "ranges_valid", status: "failed" as const, severity: "critical", failures: 3, message: "3 rows out of range", sample: [], duration_ms: 4, definition: null }
    const pass = { ...failure, check_name: "no_orphans", status: "passed" as const, message: "not said" }
    const found = (failed_checks: number) =>
      render({
        quality: { ...QUALITY, runs: [{ ...run, failed_checks }] },
        more: (client) => client.setQueryData(qualityRunQuery("new").queryKey, { run, checks: [failure, pass], older_run_id: null, newer_run_id: null }),
      })
    expect(found(1)).toContain("3 rows out of range")
    expect(found(1)).not.toContain("not said")
    const lost = render({
      quality: { ...QUALITY, runs: [{ ...run, failed_checks: 1 }] },
      more: (client) => client.getQueryCache().build(client, { queryKey: qualityRunQuery("new").queryKey }).setState({ status: "error", error: new Error("moxie is gone") }),
    })
    expect(lost).toContain("Could not refresh what the checks found: moxie is gone")
    expect(lost).toContain('aria-label="Checks on the data"')
  })
})
