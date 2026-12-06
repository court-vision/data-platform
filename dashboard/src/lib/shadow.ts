import type { Schemas } from "@/lib/api"
import { formatMs, formatShare } from "@/lib/latency"

export type ShadowOverview = Schemas["ShadowOverview"]
export type ShadowEndpoint = Schemas["ShadowEndpoint"]
export type ShadowIssue = Schemas["ShadowIssue"]

/** Each question the shadow asks Rust, as the app's screens name it, and where it is asked from. */
export const QUESTIONS: Record<string, { label: string; where: string }> = {
  stream_plan: { label: "Stream planner", where: "Week desk stream lanes and Dime's plan_streams" },
  stream_line: { label: "Streaming line", where: "Team desk streaming line" },
  trades_find: { label: "Trade finder", where: "Team desk trade finder" },
  engine_lines: { label: "Pricing engine", where: "Live price reads (Week desk decisions), one a minute" },
}

export function questionLabel(endpoint: string): string {
  return QUESTIONS[endpoint]?.label ?? endpoint
}

export function questionWhere(endpoint: string): string {
  return QUESTIONS[endpoint]?.where ?? ""
}

/** 4.5×, 12×, 0.80×: how many times faster Rust answered, per comparison, at the median. */
export function formatSpeedup(speedup: number | null | undefined): string {
  if (speedup == null) return "—"
  if (speedup >= 10) return `${Math.round(speedup)}×`
  if (speedup >= 1) return `${speedup.toFixed(1)}×`
  return `${speedup.toFixed(2)}×`
}

/** Python's time and Rust's, side by side: "900 ms → 200 ms". */
export function formatPair(python: number | null | undefined, rust: number | null | undefined): string {
  if (python == null && rust == null) return "—"
  return `${formatMs(python)} → ${formatMs(rust)}`
}

const SIDES: Record<string, string> = { python: "Python", rust: "Rust" }

/** Whose answer the user got: "Python", "Rust", or each side's share when both answered in the window. */
export function answeredLabel(answered: Record<string, number>): string {
  const sides = Object.entries(answered).filter(([, count]) => count > 0)
  const total = sides.reduce((sum, [, count]) => sum + count, 0)
  if (total === 0) return "—"
  if (sides.length === 1) return SIDES[sides[0][0]] ?? sides[0][0]
  return sides
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([side, count]) => `${SIDES[side] ?? side} ${formatShare(count / total)}`)
    .join(" · ")
}

/** The window's totals over every question: what the block's head counts. */
export function shadowTotals(endpoints: ShadowEndpoint[]) {
  const sum = (pick: (e: ShadowEndpoint) => number) => endpoints.reduce((total, e) => total + pick(e), 0)
  return {
    runs: sum((e) => e.runs),
    compared: sum((e) => e.compared),
    same: sum((e) => e.same),
    tie: sum((e) => e.tie),
    mismatch: sum((e) => e.mismatch),
    failed: sum((e) => e.failed),
    skipped: sum((e) => e.skipped),
  }
}

const num = (value: unknown): number | null => (typeof value === "number" && Number.isFinite(value) ? value : null)

function round1(value: unknown): string {
  const n = num(value)
  return n == null ? "—" : (Math.round(n * 10) / 10).toString()
}

/**
 * What a mismatch or a failure was: the fields that differed and both answers'
 * headline numbers (a plan's points, each matchup's line, the trades found), or
 * the error and its message.
 */
export function issueWhat(issue: ShadowIssue): string {
  if (issue.outcome === "failed") {
    const message = typeof issue.detail.message === "string" ? issue.detail.message : ""
    return [issue.error ?? "Failed", message].filter(Boolean).join(": ")
  }
  const differs = issue.fields.length > 0 ? `differs: ${issue.fields.join(", ")}` : "differs"
  const d = issue.detail
  let answers = ""
  if (issue.endpoint === "stream_plan" && (d.python_value != null || d.rust_value != null)) {
    answers = `points ${round1(d.python_value)} vs ${round1(d.rust_value)}`
  } else if (issue.endpoint === "stream_line" && Array.isArray(d.python_lines) && Array.isArray(d.rust_lines)) {
    answers = `lines ${d.python_lines.map(round1).join(", ")} vs ${d.rust_lines.map(round1).join(", ")}`
  } else if (issue.endpoint === "trades_find" && (d.python_trades != null || d.rust_trades != null)) {
    answers = `trades ${round1(d.python_trades)} vs ${round1(d.rust_trades)}`
  } else if (issue.endpoint === "engine_lines" && d.mismatched != null) {
    const first = Array.isArray(d.examples) && typeof d.examples[0] === "string" ? `, e.g. player ${d.examples[0]}` : ""
    return `${differs} · ${round1(d.mismatched)} of ${round1(d.players)} players${first}`
  }
  return answers ? `${differs} · ${answers} (Python vs Rust)` : differs
}

/** Where the question came from: league, team, the window's matchups, the caller. */
export function issueWhere(issue: ShadowIssue): string {
  const c = issue.context
  const parts: string[] = []
  if (c.league_id != null) parts.push(`league ${String(c.league_id)}`)
  if (c.team_id != null) parts.push(`team ${String(c.team_id)}`)
  if (typeof c.window === "string") parts.push(`matchups ${c.window}`)
  if (typeof c.caller === "string" && parts.length === 0) parts.push(c.caller)
  if (typeof c.today === "string" && parts.length === 0) parts.push(`priced from ${c.today}`)
  return parts.length > 0 ? parts.join(" · ") : "—"
}
