import type { Alert, Day, Kept, Measured, MetricsMeasured, Outcome, Rule, Total } from "typestry/metrics"

import { formatMs } from "@/lib/latency"
import { firstOf, pointsOf, readMetrics, readPoints, readTotals } from "@/lib/moxie"
import type { Part, StackedDay } from "@/components/StackedDays"
import { formatDay } from "@/lib/time"

export type MetricsWindow = "7d" | "30d" | "90d"
export const DAYS: Record<MetricsWindow, number> = { "7d": 7, "30d": 30, "90d": 90 }

/** Every metric over the window, and the alerts that were open in it. */
export interface MetricsOverview extends MetricsMeasured {
  window: MetricsWindow
}

export async function askOverview(window: MetricsWindow): Promise<MetricsOverview> {
  return { window, ...(await readMetrics({ days: DAYS[window] })) }
}

/** Why points were refused or failed, and how many times each. */
export interface Reason {
  outcome: Outcome
  why: string
  times: number
  last?: string
}

/** One metric over the window. */
export interface MetricDetail extends Omit<MetricsOverview, "metrics"> {
  /** Null when no service measures it. */
  metric: Measured | null
  /** The ones with the most failures first. */
  subjects: Total[]
  /** The most common first. */
  reasons: Reason[]
  /** The first day they are of: later than `since` when there were too many points to read. */
  reasons_since: string
  points: Kept[]
  points_since: string
}

const REASONS = 20
const LATEST = 100

export async function askMetric(service: string, name: string, window: MetricsWindow, outcome: OutcomeChoice): Promise<MetricDetail> {
  const one = { services: [service], metrics: [name] }
  const these = { ...one, since: firstOf(DAYS[window]) }
  const [{ metrics, ...measured }, subjects, reasons, latest] = await Promise.all([
    readMetrics({ days: DAYS[window], ...one }),
    readTotals({ ...these, by: ["subject"] }),
    readTotals({ ...these, by: ["outcome", "why"], outcomes: ["refused", "failed"] }),
    readPoints({ ...these, limit: LATEST, ...(outcome !== "all" && { outcomes: [outcome] }) }),
  ])
  return {
    window,
    ...measured,
    metric: metrics[0] ?? null,
    subjects: [...subjects.totals].sort((a, b) => b.failed - a.failed), // moxie has the ones with the most points first
    reasons: reasons.totals
      .flatMap((total): Reason[] => (total.outcome && total.why ? [{ outcome: total.outcome, why: total.why, times: pointsOf(total), last: total.last }] : []))
      .slice(0, REASONS),
    reasons_since: dayOf(reasons.since),
    points: latest.points,
    points_since: dayOf(latest.since),
  }
}

const dayOf = (at: string) => at.slice(0, 10)

export const WINDOWS: readonly { key: MetricsWindow; label: string }[] = [
  { key: "7d", label: "7d" },
  { key: "30d", label: "30d" },
  { key: "90d", label: "90d" },
]

export function parseWindow(value: string | null): MetricsWindow {
  return WINDOWS.find((window) => window.key === value)?.key ?? "30d"
}

/** How a point ended, from the bottom of a column up: a failure sits on top, where it is seen. */
export const OUTCOMES: readonly Part<Outcome>[] = [
  { key: "ok", label: "ok", note: "It went as it should", fill: "var(--up)" },
  { key: "refused", label: "refused", note: "A normal no, which no rule counts", fill: "var(--text-3)" },
  { key: "failed", label: "failed", note: "It went wrong. Enough of these open an alert", fill: "var(--down)" },
]

export type OutcomeChoice = Outcome | "all"
export const OUTCOME_CHOICES: readonly { key: OutcomeChoice; label: string }[] = [
  { key: "all", label: "All" },
  { key: "failed", label: "Failed" },
  { key: "refused", label: "Refused" },
  { key: "ok", label: "Ok" },
]

export function parseOutcome(value: string | null): OutcomeChoice {
  return OUTCOME_CHOICES.find((choice) => choice.key === value)?.key ?? "all"
}

export function stacked(days: readonly Day[]): StackedDay<Outcome>[] {
  return days.map(({ day, ok, refused, failed }) => ({ day, parts: { ok, refused, failed } }))
}

export function describeDay({ day, parts }: StackedDay<Outcome>): string {
  const said = OUTCOMES.filter(({ key }) => (parts[key] ?? 0) > 0).map(({ key, label }) => `${parts[key]?.toLocaleString("en-US")} ${label}`)
  return `${formatDay(day)} · ${said.length > 0 ? said.join(" · ") : "nothing"}`
}

/** A round top for a scale of counts, whose half is a whole number too. */
export function countTop(most: number): number {
  let power = 1
  for (;;) {
    for (const step of [2, 4, 10]) if (most <= step * power) return step * power
    power *= 10
  }
}

/** A value in its metric's own unit. */
export function formatValue(value: number | null | undefined, unit = ""): string {
  if (value == null) return "—"
  if (unit === "ms") return formatMs(value)
  const number = value.toLocaleString("en-US", { maximumFractionDigits: Math.abs(value) < 10 ? 2 : 0 })
  if (unit === "usd") return `$${number}`
  return unit ? `${number} ${unit}` : number
}

const NAMED = 3

/** Whose failures a rule counts. One that names nobody, beside others that do, is for the rest. */
function whose({ subjects = [] }: Rule, subject: string, others: boolean): string {
  if (!subject) return ""
  if (subjects.length === 0) return others ? ` for any other ${subject}` : ` for one ${subject}`
  if (subjects.length === 1) return ` for ${subjects[0]}`
  return subjects.length <= NAMED ? ` for one of ${subjects.join(", ")}` : ` for one of ${subjects.length} ${subject}s`
}

/** When it is a problem, as a sentence. `unit` is what the metric's values are in. */
export function describeRule(rule: Rule, subject: string, others = false, unit = ""): string {
  const level = rule.level === "critical" ? "Critical" : "A warning"
  const of = whose(rule, subject, others)
  switch (rule.kind) {
    case "in_a_row":
      if (rule.across) return `${level} after ${rule.count} failures in a row, each from another ${rule.across}`
      return `${level} ${rule.count === 1 ? "at the first failure" : `after ${rule.count} failures in a row`}${of}`
    case "often":
      return `${level} when ${rule.count} of the last ${rule.of} failed${of}`
    case "over":
      return `${level} when ${rule.count} of the last ${rule.of} were over ${formatValue(rule.limit, unit)}${of}`
    case "silent": // one that names nobody is about all of them together
      return `${level} after ${rule.hours} ${rule.hours === 1 ? "hour" : "hours"} of nothing${rule.subjects?.length ? of : ""}`
    default:
      return `${level}, by the rule ${rule.kind}`
  }
}

const plain = (rule: Rule) => rule.kind === "in_a_row" && !rule.across && rule.count > 1

/** All of a metric's rules. One that differs from the last only in how many and whose says only those. */
export function describeRules(rules: readonly Rule[], subject: string, unit = ""): string {
  if (rules.length === 0) return "never an alert"
  const named = new Set(rules.filter((rule) => rule.subjects?.length).map((rule) => rule.kind))
  return rules.reduce((said, rule, i) => {
    const last = rules[i - 1]
    const others = named.has(rule.kind)
    if (!last) return describeRule(rule, subject, others, unit)
    if (plain(last) && plain(rule) && last.level === rule.level) return `${said}, ${rule.count}${whose(rule, subject, others)}`
    return `${said}; ${describeRule(rule, subject, others, unit)}`
  }, "")
}

/** How much an alert counted: failures, or what was over a limit. Silence counts nothing, and its reason says how long. */
export function describeCount({ kind, failures }: Pick<Alert, "kind" | "failures">): string | null {
  if (kind === "silent") return null
  if (kind === "over") return `${failures.toLocaleString("en-US")} over the limit`
  return `${failures.toLocaleString("en-US")} ${failures === 1 ? "failure" : "failures"}`
}

export function metricHref({ service, name }: { service: string; name: string }, window: MetricsWindow): string {
  const path = `/metrics/${encodeURIComponent(service)}/${encodeURIComponent(name)}`
  return window === "30d" ? path : `${path}?window=${window}`
}

/** The alerts of several answers, each once. One that has ended in any of them has ended: a problem that comes back is another alert. */
export function eachOnce(alerts: readonly Alert[]): Alert[] {
  const found = new Map<number, Alert>()
  for (const alert of alerts) if (!found.has(alert.id) || alert.closed_at != null) found.set(alert.id, alert)
  return [...found.values()]
}

export function openAlerts(alerts: readonly Alert[]): Alert[] {
  return alerts.filter((alert) => alert.closed_at == null)
}
