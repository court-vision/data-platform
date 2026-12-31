import type { Kept, Total } from "typestry/metrics"

import { ApiError, apiFetch, type Schemas } from "@/lib/api"
import { firstOf, pointsOf, readPoints, readTotals } from "@/lib/moxie"

/** A check as it is defined in the code. */
export type QualityCheckInfo = Schemas["QualityCheckInfo"]

/** A check's result in one run; null when that run did not include it. */
export type CheckResult = "passed" | "failed" | "error" | null

/** A run of the checks: its points of the metric `quality.check`, one for each check. They are kept for 30 days. */
export interface QualityRun {
  run_id: string
  status: "success" | "failed"
  started_at: string
  duration_seconds: number
  total_checks: number
  passed_checks: number
  failed_checks: number
  triggered_by: string
}

export interface QualityCheckRow extends QualityCheckInfo {
  /** In each of the runs, in their order. */
  results: CheckResult[]
}

/** Every check in the newest runs, the newest first. */
export interface QualityOverview {
  runs: QualityRun[]
  checks: QualityCheckRow[]
  /** How many runs were asked for. */
  limit: number
}

/** How a check went in one run. */
export interface QualityOutcome {
  check_name: string
  /** error: it could not run. */
  status: "passed" | "failed" | "error"
  severity: string
  failures: number
  message: string | null
  /** A few of the rows that are wrong. */
  sample: Record<string, unknown>[]
  duration_ms: number | null
  /** Null for a check that is no longer in the code. */
  definition: QualityCheckInfo | null
}

export interface QualityRunDetail {
  run: QualityRun
  checks: QualityOutcome[]
  older_run_id: string | null
  newer_run_id: string | null
}

const CHECKED = { services: ["data-platform"], metrics: ["quality.check"] }
const DAYS = 30

const askDefinitions = async () => (await apiFetch<Schemas["QualityChecksResponse"]>("/v1/dashboard/quality")).data

/** Every run there is, the newest first. */
async function askRuns(): Promise<QualityRun[]> {
  const { totals } = await readTotals({ ...CHECKED, by_labels: ["run", "by"], of: "ms", since: firstOf(DAYS) })
  return totals.filter(({ labels }) => labels?.run).map(runOf).sort((a, b) => Date.parse(b.started_at) - Date.parse(a.started_at))
}

/** `total`: of one run's points. The checks run one after another, so together they took as long as the run. */
function runOf(total: Total): QualityRun {
  const { labels, ok, failed, first = "", mean = 0 } = total
  const checks = pointsOf(total)
  return {
    run_id: labels?.run ?? "",
    status: failed > 0 ? "failed" : "success",
    started_at: first,
    duration_seconds: (mean * checks) / 1000,
    total_checks: checks,
    passed_checks: ok,
    failed_checks: checks - ok,
    triggered_by: labels?.by || "unknown",
  }
}

/** moxie gives so many totals at once, and there is one for each check of each run. */
const RUNS_AT_ONCE = 50

/** How each check went in each of these runs, by `check run`. */
async function askResults(runs: readonly QualityRun[]): Promise<Map<string, CheckResult>> {
  const results = new Map<string, CheckResult>()
  for (let i = 0; i < runs.length; i += RUNS_AT_ONCE) {
    const oldest = runs.slice(i, i + RUNS_AT_ONCE).at(-1)
    const { totals } = await readTotals({
      ...CHECKED, by: ["subject"], by_labels: ["run", "broke"], since: oldest?.started_at ?? "", until: runs[i - 1]?.started_at,
    })
    for (const { subject, labels, ok } of totals) results.set(`${subject} ${labels?.run}`, ok > 0 ? "passed" : labels?.broke ? "error" : "failed")
  }
  return results
}

export async function askQualityOverview(limit: number): Promise<QualityOverview> {
  const [definitions, all] = await Promise.all([askDefinitions(), askRuns()])
  const runs = all.slice(0, limit)
  const results = await askResults(runs)
  const checks = definitions.map((check) => ({ ...check, results: runs.map((run) => results.get(`${check.name} ${run.run_id}`) ?? null) }))
  return { runs, checks, limit }
}

export async function askQualityRun(runId: string): Promise<QualityRunDetail> {
  const [definitions, all] = await Promise.all([askDefinitions(), askRuns()])
  const at = all.findIndex((run) => run.run_id === runId)
  if (at === -1) throw new ApiError(404, "There is no such run in the last 30 days")
  const run = all[at]
  const end = Date.parse(run.started_at) + run.duration_seconds * 1000
  const { points } = await readPoints({
    ...CHECKED, labels: { run: runId }, limit: 1000,
    since: run.started_at, until: new Date(end + 60_000).toISOString(), // the time between two checks is nobody's
  })
  const outcomes = points.reverse().map((point) => outcomeOf(point, definitions.find(({ name }) => name === point.subject) ?? null))
  return {
    run,
    checks: inOrder(await withNames(outcomes)),
    older_run_id: all[at + 1]?.run_id ?? null,
    newer_run_id: all[at - 1]?.run_id ?? null,
  }
}

function outcomeOf({ subject, outcome, value, why, labels, detail }: Kept, definition: QualityCheckInfo | null): QualityOutcome {
  const { ms = null, sample } = (detail ?? {}) as { ms?: number; sample?: unknown }
  return {
    check_name: subject,
    status: outcome === "ok" ? "passed" : labels?.broke ? "error" : "failed",
    severity: definition?.severity ?? "warning",
    failures: value ?? 1, // one that could not run counted nothing
    message: why ?? null,
    sample: Array.isArray(sample) ? sample.filter((row): row is Record<string, unknown> => typeof row === "object" && row !== null && !Array.isArray(row)) : [],
    duration_ms: ms,
    definition,
  }
}

/** A point holds ids only: the names of the players in the samples, each beside his id. Without them the ids still say who. */
async function withNames(outcomes: QualityOutcome[]): Promise<QualityOutcome[]> {
  const ids = new Set(outcomes.flatMap(({ sample }) => sample.map((row) => row.player_id)).filter((id) => typeof id === "number"))
  if (ids.size === 0) return outcomes
  const asked = new URLSearchParams([...ids].slice(0, 100).map((id) => ["ids", String(id)]))
  const { data: names } = await apiFetch<Schemas["PlayerNamesResponse"]>(`/v1/dashboard/players?${asked}`).catch(() => ({ data: {} as Record<string, string> }))
  return outcomes.map((outcome) => ({
    ...outcome,
    sample: outcome.sample.map(({ player_id: id, ...rest }) => (id === undefined ? rest : { player_id: id, player: names[String(id)] ?? null, ...rest })),
  }))
}

/** What needs a look first: what could not run, then what failed, the critical ones first. The passes come as they ran. */
function inOrder(outcomes: readonly QualityOutcome[]): QualityOutcome[] {
  const rank = ({ status, severity }: QualityOutcome) => (status === "error" ? 0 : status === "passed" ? 3 : severity === "critical" ? 1 : 2)
  return [...outcomes].sort((a, b) => rank(a) - rank(b))
}

export const QUALITY_LIMITS = [20, 50, 100] as const
export type QualityLimit = (typeof QUALITY_LIMITS)[number]

export function parseQualityLimit(raw: string | null): QualityLimit {
  const n = Number(raw)
  return (QUALITY_LIMITS as readonly number[]).includes(n) ? (n as QualityLimit) : 20
}

/** What a cell says in words: the matrix never leaves it to colour alone. */
export function resultLabel(result: CheckResult): string {
  if (result === "passed") return "passed"
  if (result === "failed") return "failed"
  return result === "error" ? "could not run" : "not in this run"
}

/**
 * How many runs in a row, counting back from the newest, a check has not
 * passed. A run that left the check out says nothing about it, so it neither
 * counts nor breaks the streak. `results` is newest first.
 */
export function failingStreak(results: readonly CheckResult[]): number {
  let streak = 0
  for (const result of results) {
    if (result === null) continue
    if (result === "passed") break
    streak += 1
  }
  return streak
}

/**
 * Whether that streak reaches the oldest of `results` without meeting a pass.
 * When those are a full window, the streak is at least what it shows and
 * maybe longer: the runs before the window are not on the page.
 */
export function failedThroughout(results: readonly CheckResult[]): boolean {
  return failingStreak(results) > 0 && !results.includes("passed")
}

/** Whether every run it was in had it pass. One that was in none of them hasn't passed yet. */
export function passedThroughout(results: readonly CheckResult[]): boolean {
  return results.includes("passed") && results.every((result) => result === null || result === "passed")
}

/** The newest result a check actually has, skipping runs that left it out. */
export function latestResult(results: readonly CheckResult[]): CheckResult {
  return results.find((result) => result !== null) ?? null
}

export interface CheckGroup {
  key: string
  label: string
  description: string
  checks: QualityCheckRow[]
}

const GROUPS: ReadonlyArray<Omit<CheckGroup, "checks">> = [
  { key: "structural", label: "Structural", description: "Integrity of the rows: required fields, references, ranges" },
  { key: "consistency", label: "Consistency", description: "One table held to account against another, over the last week of game nights that are due: season totals against the game log, team records and scores against the schedule, live against settled" },
  { key: "timing", label: "Timing", description: "Each scheduled pipeline has succeeded in the last 24 hours. Expected to fail on off-days" },
]

/** Structural, consistency, then timing; a group this UI does not know goes last under its own name. */
export function groupChecks(checks: QualityCheckRow[]): CheckGroup[] {
  const known = new Set(GROUPS.map((group) => group.key))
  const groups: CheckGroup[] = GROUPS.map((group) => ({ ...group, checks: checks.filter((check) => check.group === group.key) }))
  for (const key of new Set(checks.map((check) => check.group))) {
    if (!known.has(key)) groups.push({ key, label: key, description: "", checks: checks.filter((check) => check.group === key) })
  }
  return groups.filter((group) => group.checks.length > 0)
}

export interface LatestSummary {
  /** The checks that the run included. */
  total: number
  passed: number
  criticalFailing: number
  warningFailing: number
}

/** The newest run, column 0 of the matrix, split by severity. */
export function summarizeLatest(checks: QualityCheckRow[]): LatestSummary {
  const summary: LatestSummary = { total: 0, passed: 0, criticalFailing: 0, warningFailing: 0 }
  for (const check of checks) {
    const result = check.results[0] ?? null
    if (result === null) continue
    summary.total += 1
    if (result === "passed") summary.passed += 1
    else if (check.severity === "critical") summary.criticalFailing += 1
    else summary.warningFailing += 1
  }
  return summary
}

/** The same split for one run's own outcomes. */
export function countOutcomes(outcomes: QualityOutcome[]): LatestSummary {
  const counts: LatestSummary = { total: outcomes.length, passed: 0, criticalFailing: 0, warningFailing: 0 }
  for (const outcome of outcomes) {
    if (outcome.status === "passed") counts.passed += 1
    else if (outcome.severity === "critical") counts.criticalFailing += 1
    else counts.warningFailing += 1
  }
  return counts
}

/** A sampled cell as text; null is a blank the reader can see. */
export function sampleCell(value: unknown): string {
  if (value === null || value === undefined) return "—"
  return typeof value === "string" ? value : String(value)
}

/** The checks that judge a pipeline's output (or, for a timing check, its runs). */
export function checksForPipeline(checks: QualityCheckRow[], pipeline: string): QualityCheckRow[] {
  return checks.filter((check) => check.pipelines.includes(pipeline))
}
