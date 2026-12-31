import type { AskPoints, Kept, Total } from "typestry/metrics"

import { firstOf, readPoints, readTotals } from "@/lib/moxie"

/**
 * A run of a pipeline that ended: a point of the metric `pipeline.run`. One that is still going has none, and one that a deploy or a
 * crash cut off gets its own later. A point is kept for 30 days; after that only how many there were each day is known.
 */
export interface PipelineRun {
  /** What Sentry and the logs know it by. */
  id: string
  started_at: string
  completed_at: string
  /** not_ready: its source hadn't come out yet, and it tries again. */
  status: "success" | "failed" | "not_ready"
  duration_seconds: number | null
  records_processed: number | null
  why: string | null
}

const RUNS = { services: ["data-platform"], metrics: ["pipeline.run"] }

/** For how many days the points are there, and the daily totals. */
const DAYS = 30
const DAYS_OF_TOTALS = 400

/** The most that moxie gives at once: with the newest of each pipeline, room for all of them. */
const ALL = 1000

/** What a run that a deploy or a crash ended says for its why (services/checks/ops_checks.py). It raised nothing, so Sentry has nothing. */
export const CUT_OFF = "it was cut off"

export function runOf({ id, at, outcome, value, why, detail }: Kept): PipelineRun {
  const { run = id, records = null } = (detail ?? {}) as { run?: string; records?: number }
  return {
    id: run,
    started_at: new Date(Date.parse(at) - (value ?? 0)).toISOString(), // a point is made as its run ends
    completed_at: at,
    status: outcome === "ok" ? "success" : outcome === "refused" && why !== CUT_OFF ? "not_ready" : "failed",
    duration_seconds: value == null ? null : value / 1000,
    records_processed: records,
    why: why ?? null,
  }
}

const askRuns = async (what: Omit<AskPoints, "since">) => (await readPoints({ ...RUNS, since: firstOf(DAYS), ...what })).points

/** A day's total has no hour. */
const noon = (day: string) => `${day}T12:00:00Z`
/** From when on to count what came after a day: the totals count a day whole, so what went before its last good run too. */
const midnightAfter = (day: string) => new Date(Date.parse(day) + 86_400_000).toISOString()

/** The last day that any of them has. */
const lastDay = (totals: readonly Total[]) => totals.reduce<string | null>((last, { last_day: day }) => (last && last > day ? last : day), null)

/** One pipeline's newest runs. */
export interface PipelineRuns {
  runs: PipelineRun[]
  last_success_at: string | null
}

export async function askPipelineRuns(pipeline: string, limit: number): Promise<PipelineRuns> {
  const runs = (await askRuns({ subject: pipeline, limit })).map(runOf)
  const known = runs.find((run) => run.status === "success")
  return { runs, last_success_at: known ? known.completed_at : await lastSuccess(pipeline) }
}

async function lastSuccess(pipeline: string): Promise<string | null> {
  const [point] = await askRuns({ subject: pipeline, outcomes: ["ok"], limit: 1 })
  if (point) return point.at
  const { totals } = await readTotals({ ...RUNS, subject: pipeline, by: ["outcome"], outcomes: ["ok"], since: firstOf(DAYS_OF_TOTALS) })
  const day = lastDay(totals)
  return day && noon(day)
}

/** How a pipeline stands. */
export interface Standing {
  newest: PipelineRun
  last_success_at: string | null
  /** How many runs failed since. One that found its source not ready didn't, nor one that was cut off. Not counted for one that hasn't
   *  run for 30 days. */
  error_streak: number
}

/** How each pipeline stands, by its name. One that hasn't run for more than a year isn't in it. */
export async function askStandings(): Promise<Record<string, Standing>> {
  const [newest, worked, { totals }] = await Promise.all([
    askRuns({ each: true, limit: ALL }),
    askRuns({ each: true, limit: ALL, outcomes: ["ok"] }),
    readTotals({ ...RUNS, by: ["subject", "outcome"], since: firstOf(DAYS_OF_TOTALS) }),
  ])
  const names = new Set([...newest, ...totals].map(({ subject = "" }) => subject))
  const standings = [...names].map(async (name): Promise<[string, Standing]> => {
    const days = totals.filter(({ subject }) => subject === name)
    const point = newest.find(({ subject }) => subject === name)
    const good = worked.find(({ subject }) => subject === name)
    const goodDay = lastDay(days.filter(({ outcome }) => outcome === "ok"))
    const success = good ? good.at : goodDay && noon(goodDay)
    return [name, {
      newest: point ? runOf(point) : olderRun(name, days),
      last_success_at: success,
      error_streak: point && point.outcome !== "ok" ? await failedSince(name, good ? good.at : goodDay && midnightAfter(goodDay)) : 0,
    }]
  })
  return Object.fromEntries(await Promise.all(standings))
}

/** The last run of a pipeline that hasn't run for more than 30 days, as far as the daily totals know it: its day, and how it went. */
function olderRun(pipeline: string, days: readonly Total[]): PipelineRun {
  const day = lastDay(days) ?? ""
  const went = (outcome: string) => days.some((total) => total.outcome === outcome && total.last_day === day)
  const status = went("ok") ? "success" : went("failed") ? "failed" : "not_ready"
  return { id: `${pipeline} ${day}`, started_at: noon(day), completed_at: noon(day), status, duration_seconds: null, records_processed: null, why: null }
}

async function failedSince(pipeline: string, since: string | null): Promise<number> {
  const { totals } = await readTotals({ ...RUNS, subject: pipeline, by: ["outcome"], outcomes: ["failed"], since: since ?? firstOf(DAYS_OF_TOTALS) })
  return totals.reduce((sum, { failed }) => sum + failed, 0)
}

export interface RunsSummary {
  total: number
  failed: number
  not_ready: number
  /** Of the runs that worked or failed: a source that isn't out yet is nobody's failure. */
  success_rate: number | null
  /** Of the runs that worked. */
  median_duration_seconds: number | null
  max_duration_seconds: number | null
  oldest_started_at: string | null
}

function median(sizes: readonly number[]): number | null {
  if (sizes.length === 0) return null
  const inOrder = [...sizes].sort((a, b) => a - b)
  const middle = (sizes.length - 1) / 2
  return (inOrder[Math.floor(middle)] + inOrder[Math.ceil(middle)]) / 2
}

export function summarizeRuns(runs: readonly PipelineRun[]): RunsSummary {
  const count = (status: PipelineRun["status"]) => runs.filter((run) => run.status === status).length
  const [succeeded, failed] = [count("success"), count("failed")]
  const took = runs.filter((run) => run.status === "success").flatMap((run) => run.duration_seconds ?? [])
  return {
    total: runs.length,
    failed,
    not_ready: count("not_ready"),
    success_rate: succeeded + failed > 0 ? succeeded / (succeeded + failed) : null,
    median_duration_seconds: median(took),
    max_duration_seconds: took.length > 0 ? Math.max(...took) : null,
    oldest_started_at: runs.at(-1)?.started_at ?? null,
  }
}

export const LIMITS = [50, 100, 200] as const
export type Limit = (typeof LIMITS)[number]

export function parseLimit(raw: string | null): Limit {
  const n = Number(raw)
  return (LIMITS as readonly number[]).includes(n) ? (n as Limit) : 50
}

const MINUTE = 60
const HOUR = 3600
// Ceilings past a minute, in the unit the tick is read in. Each is even in
// that unit or halves to a round one, so the middle tick reads "5m" or "3h":
// a ceiling picked in seconds gave "8m 20s" and "16m 40s", wider than the axis.
const MINUTE_STEPS = [1, 2, 4, 6, 10, 20, 30, 60]
const HOUR_STEPS = [2, 4, 6, 12, 24]

/** 1, 2 or 5 times a power of ten, at or above `max`. */
function decimalCeiling(max: number): number {
  const power = 10 ** Math.floor(Math.log10(max))
  for (const step of [1, 2, 5, 10]) {
    if (step * power >= max) return step * power
  }
  return 10 * power
}

/**
 * A round ceiling for an axis, at or above `max`, whose half is round too in
 * the unit it is read in: seconds up to 50, then minutes, then hours.
 */
export function niceMax(max: number): number {
  if (!(max > 0)) return 1
  const decimal = decimalCeiling(max)
  if (decimal < MINUTE) return decimal
  const minutes = MINUTE_STEPS.find((step) => step * MINUTE >= max)
  if (minutes != null) return minutes * MINUTE
  const hours = HOUR_STEPS.find((step) => step * HOUR >= max)
  return (hours ?? 2 * decimalCeiling(max / (2 * HOUR))) * HOUR
}

/** Three gridline values: 0, half, top. */
export function ticks(top: number): [number, number, number] {
  return [0, top / 2, top]
}

export interface Bar {
  run: PipelineRun
  x: number
  width: number
  y: number
  height: number
  /** Drawn to the top of the plot rather than to scale: a failed run that went on past the axis. */
  over: boolean
}

export interface ChartGeometry {
  bars: Bar[]        // oldest first, left to right
  top: number        // axis ceiling in seconds
  plotHeight: number
  width: number
}

export const BAR_MAX_WIDTH = 24
export const BAR_GAP = 2
/** The shortest a bar is drawn, so a run that failed in 50ms still shows its colour. */
export const BAR_MIN_HEIGHT = 2

/**
 * Lay the runs out as columns, oldest on the left. Every run gets a slot so a
 * gap in time is not drawn as a gap in the chart: the x axis is run order.
 */
export function chartGeometry(runs: PipelineRun[], width: number, plotHeight: number): ChartGeometry {
  const ordered = [...runs].reverse()
  const seconds = ordered.map((run) => run.duration_seconds ?? 0)
  const top = niceMax(longest(ordered, seconds))
  const slot = ordered.length > 0 ? width / ordered.length : width
  const barWidth = Math.max(1, Math.min(BAR_MAX_WIDTH, slot - BAR_GAP))
  const bars = ordered.map((run, i) => {
    const over = seconds[i] > top
    const height = over ? plotHeight : Math.max(BAR_MIN_HEIGHT, (seconds[i] / top) * plotHeight)
    return {
      run,
      x: i * slot + (slot - barWidth) / 2,
      width: barWidth,
      y: plotHeight - height,
      height,
      over,
    }
  })
  return { bars, top, plotHeight, width }
}

/**
 * The longest run the axis has to reach: of the runs that worked. One that
 * hung for an hour before it failed would flatten every other bar for as long
 * as it stayed in the window; it is drawn `over` instead. With no run that
 * worked, the others are all there is to scale to.
 */
function longest(runs: PipelineRun[], seconds: number[]): number {
  const worked = seconds.filter((_, i) => runs[i].status === "success")
  return Math.max(0, ...worked) || Math.max(0, ...seconds)
}

export function statusWord(status: PipelineRun["status"]): string {
  return status === "not_ready" ? "not ready" : status
}

/**
 * Where Sentry has a failed run's error, whole: it is tagged with the run's id. Sentry fills in the organization itself. It
 * looks back 14 days unless told, and the runs here go back 30.
 */
export function sentryHref(run: PipelineRun): string {
  return `https://sentry.io/orgredirect/organizations/:orgslug/issues/?query=${encodeURIComponent(`run_id:${run.id}`)}&statsPeriod=30d`
}

/**
 * Where a key moves the chart's one tab stop, from bar `index` of `count`;
 * null for a key that is not the chart's.
 */
export function roveIndex(key: string, index: number, count: number): number | null {
  switch (key) {
    case "ArrowLeft":
      return Math.max(0, index - 1)
    case "ArrowRight":
      return Math.min(count - 1, index + 1)
    case "Home":
      return 0
    case "End":
      return count - 1
    default:
      return null
  }
}

/** Axis tick text: whole seconds stay whole ("25s"), minutes past 60, hours past 60 of those. */
export function tickLabel(seconds: number): string {
  if (seconds === 0) return "0s"
  if (seconds < 1) return `${Math.round(seconds * 1000)}ms`
  if (seconds < MINUTE) return Number.isInteger(seconds) ? `${seconds}s` : `${seconds.toFixed(1)}s`
  if (seconds < HOUR) {
    const minutes = Math.floor(seconds / MINUTE)
    const rest = Math.round(seconds % MINUTE)
    return rest === 0 ? `${minutes}m` : `${minutes}m ${rest}s`
  }
  const hours = Math.floor(seconds / HOUR)
  const rest = Math.round((seconds % HOUR) / MINUTE)
  return rest === 0 ? `${hours}h` : `${hours}h ${rest}m`
}

/** Percent as the tiles show it, or a dash when nothing has finished. */
export function formatRate(rate: number | null | undefined): string {
  return rate == null ? "—" : `${Math.round(rate * 100)}%`
}

/**
 * How tall each part of a stacked column is, from the bottom up. A gap comes out of the part above it, and a part is
 * never less than `least`: what that takes comes out of the tallest one, so the column keeps its height.
 */
export function stackHeights(sizes: readonly number[], gap: number, least: number): number[] {
  const heights = sizes.map((size, i) => Math.max(size - (i > 0 ? gap : 0), least))
  const sum = (of: readonly number[]) => of.reduce((total, one) => total + one, 0)
  const over = sum(heights) + gap * (heights.length - 1) - sum(sizes)
  const tallest = heights.indexOf(Math.max(...heights))
  return heights.map((height, i) => (i === tallest ? Math.max(height - over, least) : height))
}

/** SVG path for a column with a 4px rounded top and a square base. */
export function columnPath(x: number, y: number, width: number, height: number, baseline: number, radius = 4): string {
  const r = Math.min(radius, width / 2, height)
  const right = x + width
  if (height <= 0) return ""
  return [
    `M${x},${baseline}`,
    `V${y + r}`,
    `Q${x},${y} ${x + r},${y}`,
    `H${right - r}`,
    `Q${right},${y} ${right},${y + r}`,
    `V${baseline}`,
    "Z",
  ].join(" ")
}
