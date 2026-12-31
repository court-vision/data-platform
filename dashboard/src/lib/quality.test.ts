import { afterEach, describe, expect, test } from "bun:test"
import type { AskTotals, Kept, Total } from "typestry/metrics"

import { ApiError } from "@/lib/api"
import {
  askQualityOverview,
  askQualityRun,
  checksForPipeline,
  countOutcomes,
  failedThroughout,
  failingStreak,
  groupChecks,
  latestResult,
  parseQualityLimit,
  passedThroughout,
  resultLabel,
  sampleCell,
  summarizeLatest,
  type CheckResult,
  type QualityCheckRow,
  type QualityOutcome,
} from "@/lib/quality"
import { playMoxie, stopPlaying } from "@/test-helpers"

afterEach(stopPlaying)

function check(overrides: Partial<QualityCheckRow> = {}): QualityCheckRow {
  return {
    name: "player_game_stats_stat_ranges_valid",
    severity: "critical",
    group: "structural",
    table: "nba.player_game_stats",
    against: [],
    pipelines: ["player_game_stats"],
    failure_message: "out-of-range values",
    sql: "SELECT COUNT(*) FROM nba.player_game_stats WHERE pts < 0",
    results: ["passed"],
    ...overrides,
  }
}

function outcome(overrides: Partial<QualityOutcome> = {}): QualityOutcome {
  return {
    check_name: "c",
    status: "passed",
    severity: "critical",
    failures: 0,
    message: null,
    sample: [],
    duration_ms: 3,
    definition: null,
    ...overrides,
  }
}

describe("failingStreak", () => {
  test("counts back from the newest run until a pass", () => {
    expect(failingStreak(["failed", "error", "failed", "passed", "failed"])).toBe(3)
    expect(failingStreak(["passed", "failed"])).toBe(0)
    expect(failingStreak([])).toBe(0)
  })

  test("a run that left the check out neither counts nor breaks the streak", () => {
    expect(failingStreak([null, "failed", null, "failed", "passed"])).toBe(2)
    expect(failingStreak([null, null])).toBe(0)
  })
})

describe("failedThroughout", () => {
  test("a streak that reaches the oldest result has no pass to end it", () => {
    expect(failedThroughout(["failed", "error", "failed"])).toBe(true)
    expect(failedThroughout(["failed"])).toBe(true)
  })

  test("runs that left the check out do not end it either", () => {
    expect(failedThroughout([null, "failed", null, "failed", null])).toBe(true)
  })

  test("a pass anywhere in the window ends the streak there, or means there is none", () => {
    expect(failedThroughout(["failed", "failed", "passed"])).toBe(false)
    expect(failedThroughout(["failed", "passed", "failed"])).toBe(false)
    expect(failedThroughout(["passed", "failed"])).toBe(false)
  })

  test("a check with no results is not failing", () => {
    expect(failedThroughout([null, null])).toBe(false)
    expect(failedThroughout([])).toBe(false)
  })
})

test("latestResult skips runs that left the check out", () => {
  expect(latestResult([null, "failed", "passed"])).toBe("failed")
  expect(latestResult([null, null])).toBeNull()
})

test("resultLabel says it in words", () => {
  expect((["passed", "failed", "error", null] as const).map(resultLabel)).toEqual(["passed", "failed", "could not run", "not in this run"])
})

describe("groupChecks", () => {
  test("structural, consistency, then timing, dropping an empty group", () => {
    const groups = groupChecks([check({ name: "t", group: "timing" }), check({ name: "c", group: "consistency" }), check({ name: "s" })])
    expect(groups.map((group) => [group.label, group.checks.map((c) => c.name)])).toEqual([
      ["Structural", ["s"]],
      ["Consistency", ["c"]],
      ["Timing", ["t"]],
    ])
    expect(groupChecks([check()]).map((group) => group.key)).toEqual(["structural"])
  })

  test("a group this UI does not know is still shown, last", () => {
    const groups = groupChecks([check({ name: "x", group: "volume" }), check({ name: "s" })])
    expect(groups.map((group) => group.label)).toEqual(["Structural", "volume"])
  })
})

test("summarizeLatest reads the newest run and splits failures by severity", () => {
  expect(
    summarizeLatest([
      check({ results: ["passed", "failed"] }),
      check({ results: ["failed"] }),
      check({ severity: "warning", results: ["error"] }),
      check({ results: [null, "failed"] }), // not in the newest run
    ]),
  ).toEqual({ total: 3, passed: 1, criticalFailing: 1, warningFailing: 1 })
})

test("countOutcomes splits one run's failures by severity", () => {
  expect(
    countOutcomes([outcome(), outcome({ status: "failed" }), outcome({ status: "error", severity: "warning" })]),
  ).toEqual({ total: 3, passed: 1, criticalFailing: 1, warningFailing: 1 })
})

test("a sampled cell is shown as text, a missing one as a dash", () => {
  expect([sampleCell("PHX"), sampleCell(-1), sampleCell(0), sampleCell(null), sampleCell(undefined)]).toEqual(["PHX", "-1", "0", "—", "—"])
})

/** Three runs, of two checks but the last, which was of one. */
const RUNS = [
  { id: "new", at: "2026-12-30T12:00:00Z", by: "dashboard", went: { ranges: "failed", orphans: "broke" } },
  { id: "mid", at: "2026-12-30T09:00:00Z", by: "schedule", went: { ranges: "ok", orphans: "ok" } },
  { id: "old", at: "2026-12-29T09:00:00Z", by: "schedule", went: { ranges: "ok" } },
]

/** Stands in for moxie with the points of those, and for our API with the checks' definitions. */
function play(points: Partial<Kept>[] = [], names: Record<string, string> = {}, path = "") {
  const totals = (ask: AskTotals): Partial<Total>[] =>
    ask.by_labels!.includes("by")
      ? RUNS.map(({ id, at, by, went }) => {
          const checks = Object.values(went)
          const ok = checks.filter((one) => one === "ok").length
          return { labels: { run: id, by }, ok, failed: checks.length - ok, first: at, last: at, mean: 2000 }
        }).reverse()
      : RUNS.filter(({ at }) => at >= ask.since && (!ask.until || at < ask.until)).flatMap(({ id, went }) =>
          Object.entries(went).map(([subject, one]) => ({ subject, labels: { run: id, broke: one === "broke" ? "yes" : "" }, ok: one === "ok" ? 1 : 0, failed: one === "ok" ? 0 : 1 })),
        )
  return playMoxie(
    {
      totals: (ask) => ({ read: "points", since: ask.since, until: "", totals: totals(ask).map((one) => ({ ok: 0, refused: 0, failed: 0, last_day: "", ...one })) }),
      points: (ask) => ({
        since: ask.since, until: "",
        points: points.map((one) => ({ id: "p", at: ask.since, service: "data-platform", metric: "quality.check", subject: "ranges", outcome: "ok", stands_for: 1, value: 0, ...one })),
      }),
    },
    { "/v1/dashboard/quality": [check({ name: "ranges", severity: "critical" }), check({ name: "orphans", severity: "warning" }), check({ name: "added" })], [`/v1/dashboard/players?${path}`]: names },
  )
}

describe("askQualityOverview", () => {
  test("every check as defined, with its result in each of the newest runs", async () => {
    play()
    const { runs, checks } = await askQualityOverview(20)
    expect(checks.map(({ name, results }) => [name, results])).toEqual([
      ["ranges", ["failed", "passed", "passed"]],
      ["orphans", ["error", "passed", null]],
      ["added", [null, null, null]],
    ])
    expect(runs[0]).toEqual({
      run_id: "new", status: "failed", started_at: "2026-12-30T12:00:00Z", duration_seconds: 4, total_checks: 2, passed_checks: 0, failed_checks: 2, triggered_by: "dashboard",
    })
    expect(runs.map((run) => [run.run_id, run.status])).toEqual([["new", "failed"], ["mid", "success"], ["old", "success"]])
  })

  test("only the runs asked for are looked at", async () => {
    const asked = play()
    expect((await askQualityOverview(2)).runs).toHaveLength(2)
    expect(asked.map(({ body }) => (body as AskTotals).since).at(-1)).toBe("2026-12-30T09:00:00Z")
  })
})

describe("askQualityRun", () => {
  test("what needs a look comes first, with the names of the players in the rows it found", async () => {
    const rows = [{ season_gp: 63, player_id: 1641705 }, { season_gp: 0, player_id: 7 }]
    const asked = play(
      [
        { subject: "gone", detail: { ms: 3 } },
        { subject: "ranges", outcome: "failed", value: 24, why: "out of range", detail: { ms: 12, sample: rows } },
        { subject: "orphans", outcome: "failed", value: undefined, why: "the check itself broke: OperationalError", labels: { broke: "yes" } },
        { subject: "added", outcome: "ok" },
      ],
      { 1641705: "Victor Wembanyama" },
      "ids=1641705&ids=7",
    )
    const { run, checks, older_run_id, newer_run_id } = await askQualityRun("mid")
    expect([run.run_id, older_run_id, newer_run_id]).toEqual(["mid", "old", "new"])
    expect(checks.map((one) => [one.check_name, one.status, one.severity, one.failures, one.duration_ms])).toEqual([
      ["orphans", "error", "warning", 1, null],
      ["ranges", "failed", "critical", 24, 12],
      ["added", "passed", "critical", 0, null],
      ["gone", "passed", "warning", 0, 3],
    ])
    expect(checks[1].sample).toEqual([{ player_id: 1641705, player: "Victor Wembanyama", season_gp: 63 }, { player_id: 7, player: null, season_gp: 0 }])
    expect([checks[1].definition?.name, checks[3].definition]).toEqual(["ranges", null])
    expect(asked.at(-1)?.body).toMatchObject({ labels: { run: "mid" }, since: "2026-12-30T09:00:00Z", until: "2026-12-30T09:01:04.000Z" })
  })

  test("when the names can't be looked up, the ids still say who", async () => {
    play([{ outcome: "failed", value: 1, detail: { sample: [{ player_id: 7 }] } }], {}, "ids=8")
    expect((await askQualityRun("mid")).checks[0].sample).toEqual([{ player_id: 7, player: null }])
  })

  test("a run that isn't there any more is a 404", async () => {
    play()
    const error = await askQualityRun("long-gone").catch((error: unknown) => error)
    expect(error).toBeInstanceOf(ApiError)
    expect((error as ApiError).status).toBe(404)
  })
})

test("checksForPipeline keeps the checks that judge that pipeline's output", () => {
  const checks = [
    check({ name: "season_vs_log", group: "consistency", pipelines: ["player_season_stats", "player_game_stats"] }),
    check({ name: "ranges", pipelines: ["player_game_stats"] }),
    check({ name: "team_ran", group: "timing", pipelines: ["team_stats"] }),
  ]
  expect(checksForPipeline(checks, "player_game_stats").map((c) => c.name)).toEqual(["season_vs_log", "ranges"])
  expect(checksForPipeline(checks, "player_season_stats").map((c) => c.name)).toEqual(["season_vs_log"])
  expect(checksForPipeline(checks, "lineup_alerts")).toEqual([])
})

test("a check passed throughout when every run it was in had it pass, and it was in one", () => {
  const rows: CheckResult[][] = [["passed", null, "passed"], ["passed", "failed"], ["error", "passed"], [null, null], []]
  expect(rows.map(passedThroughout)).toEqual([true, false, false, false, false])
})

test("parseQualityLimit accepts only the offered sizes", () => {
  expect([parseQualityLimit("50"), parseQualityLimit("7"), parseQualityLimit(null)]).toEqual([50, 20, 20])
})
