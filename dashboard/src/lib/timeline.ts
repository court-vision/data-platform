import type { Kept, Total } from "typestry/metrics"

import { pointsOf } from "@/lib/moxie"
import { parseUtc } from "@/lib/time"

/** One run of a job: a point of gofer's metric `job.run`. */
export interface JobRun {
  id: string
  job: string
  started_at: string
  duration_seconds: number | null
  result: "success" | "failure"
  /** Of the last answer. None when there was no answer. */
  http_status: string | null
  attempts: number
  why: string | null
  /** The id that its service's logs know it by. */
  request: string | null
}

export function jobRunOf({ id, subject, at, value, outcome, labels, detail, why }: Kept): JobRun {
  const { tries = 1, request = null } = (detail ?? {}) as { tries?: number; request?: string }
  return {
    id,
    job: subject,
    started_at: at,
    duration_seconds: value == null ? null : value / 1000,
    result: outcome === "failed" ? "failure" : "success",
    http_status: labels?.status ?? null,
    attempts: tries,
    why: why ?? null,
    request,
  }
}

/** One job's runs that share a column of the timeline: a game night is ten thousand of them, so they are counted, not listed. */
export interface Column {
  job: string
  /** When it begins. Columns are cut from the epoch and not from now, so a run stays in its own from one look to the next. */
  at: number
  runs: number
  failed: number
  /** The ones that went well, and not at the first try. */
  retried: number
  /** When the first and the last of them started. */
  first: string
  last: string
}

/** The columns, of totals by job and slice of time. Those with the label `retried` are apart, and so are a column's two days. */
export function columnsOf(totals: readonly Total[]): Column[] {
  const columns = new Map<string, Column>()
  for (const total of totals) {
    const { subject: job = "", at = "", failed, labels, first = at, last = at } = total
    const retried = labels?.retried ? total.ok : 0
    const known = columns.get(`${job} ${at}`)
    if (known) {
      known.runs += pointsOf(total)
      known.failed += failed
      known.retried += retried
      if (Date.parse(first) < Date.parse(known.first)) known.first = first
      if (Date.parse(last) > Date.parse(known.last)) known.last = last
    } else {
      columns.set(`${job} ${at}`, { job, at: Date.parse(at), runs: pointsOf(total), failed, retried, first, last })
    }
  }
  return [...columns.values()]
}

const HOUR_MS = 60 * 60 * 1000

export const WINDOW_MS = 6 * HOUR_MS
export const TICK_MS = 30 * 60 * 1000

/** How far back the timeline looks. */
export interface TimelineRange {
  key: string
  hours: number
  /** "last …", for the card's description. */
  words: string
  tickMs: number
  /** Ticks name the day as well as the hour. */
  dayTicks: boolean
}

export const RANGES: readonly TimelineRange[] = [
  { key: "6h", hours: 6, words: "6 hours", tickMs: TICK_MS, dayTicks: false },
  { key: "24h", hours: 24, words: "24 hours", tickMs: 2 * HOUR_MS, dayTicks: false },
  // A day-and-hour label is wider than a clock: fewer ticks, so they do not collide.
  { key: "3d", hours: 72, words: "3 days", tickMs: 12 * HOUR_MS, dayTicks: true },
  { key: "7d", hours: 168, words: "7 days", tickMs: 24 * HOUR_MS, dayTicks: true },
]

export const DEFAULT_RANGE = RANGES[0]

export function parseRange(raw: string | null): TimelineRange {
  return RANGES.find((range) => range.key === raw) ?? DEFAULT_RANGE
}

export function rangeMs(range: TimelineRange): number {
  return range.hours * HOUR_MS
}

/** gofer's jobs in display order. The two every game night needs always get a lane;
 * the rest appear when they have fired inside the window. */
export const LANES = [
  "live-stats", "post-game", "live-games", "day-turn", "daily-rankings", "engine-rerun", "night-prices", "data-quality",
  "availability", "late-scratch", "news", "news-claims", "came-in", "team-looks", "scheduled-pickups", "stream-lanes",
  "dime-checkins", "dime-asks",
  "player-profiles", "schedule-sync", "playoffs", "preseason-market", "metrics-morning", "metrics-clean-up",
] as const
export const ALWAYS_SHOWN: ReadonlySet<string> = new Set(["live-stats", "post-game"])

export type RunTone = "success" | "failure" | "retried"

/** A retried success is worth a different colour: something was wrong for a while. */
export function runTone(run: Pick<JobRun, "result" | "attempts">): RunTone {
  if (run.result === "failure") return "failure"
  return run.attempts > 1 ? "retried" : "success"
}

/** Percent along the window (0 = window start, 100 = now), or null when outside it. */
export function markerPosition(at: string, now: number, windowMs = WINDOW_MS): number | null {
  const ms = parseUtc(at)?.getTime()
  const start = now - windowMs
  if (ms == null || ms < start || ms > now) return null
  return ((ms - start) / windowMs) * 100
}

/** A column as it is drawn: in the worst tone among its runs, so a failure shows at any range. */
export interface Mark extends Column {
  /** Percent along the window: a lone run's own moment, a group's centre. */
  position: number
  /** Percent of the window that a group's mark spans. */
  width: number
  tone: RunTone
}

export interface Lane {
  job: string
  marks: Mark[]
  /** How many runs they hold. */
  count: number
}

/** The jobs with a mark in the window, and the two that always have a lane. `columnMs` is how wide a column is. */
export function buildLanes(columns: readonly Column[], columnMs: number, now: number, windowMs = WINDOW_MS): Lane[] {
  const byJob = new Map<string, Lane>()
  for (const column of columns) {
    const mark = markOf(column, columnMs, now, windowMs)
    if (!mark) continue
    const lane = byJob.get(column.job) ?? { job: column.job, marks: [], count: 0 }
    byJob.set(column.job, lane)
    lane.marks.push(mark)
    lane.count += column.runs
  }
  for (const { marks } of byJob.values()) marks.sort((a, b) => a.at - b.at)

  const lanes: Lane[] = []
  for (const job of LANES) {
    const lane = byJob.get(job)
    if (lane || ALWAYS_SHOWN.has(job)) lanes.push(lane ?? { job, marks: [], count: 0 })
    byJob.delete(job)
  }
  // A job this UI does not know still gets a lane, after the known ones.
  return [...lanes, ...byJob.values()]
}

/**
 * The part of a column that is inside the window; null when none of it is. The first and the last column reach past the lane, and each
 * is drawn as the part inside it: moved in whole instead, the newest one would sit on top of the one before it and hide its failures.
 */
function markOf(column: Column, columnMs: number, now: number, windowMs: number): Mark | null {
  const start = now - windowMs
  const left = Math.max(column.at, start)
  const right = Math.min(column.at + columnMs, now)
  if (right <= left || Date.parse(column.last) < start) return null
  const position = column.runs === 1 ? markerPosition(column.first, now, windowMs) : ((left + right) / 2 - start) / windowMs * 100
  if (position === null) return null
  const tone = column.failed > 0 ? "failure" : column.retried > 0 ? "retried" : "success"
  return { ...column, position, width: ((right - left) / windowMs) * 100, tone }
}

/** Tick timestamps from window start to now, every `tickMs`. */
export function axisTicks(now: number, windowMs = WINDOW_MS, tickMs = TICK_MS): number[] {
  const ticks: number[] = []
  for (let at = now - windowMs; at <= now; at += tickMs) ticks.push(at)
  return ticks
}

/** How many columns a lane is cut into. */
export const SLOTS = 96
