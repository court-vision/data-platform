import type { Kept, Total } from "typestry/metrics"

import type { LatencyWindow } from "@/lib/latency"
import { readPoints, readTotals } from "@/lib/moxie"
import { startOf } from "@/lib/timings"

/** One question that the backend asks the features service (stream_plan, day_plan, ...), over the window. */
export interface Question {
  question: string
  answered: number
  /** Asked, and got no answer that could be used. */
  failed: number
  /** Not asked, because the service had just been too slow. */
  not_asked: number
  /** As the backend saw the answers, the way there and back included. */
  trip: Times
  /** The service's own time, where it says it. */
  service: Times
  last_at: string | null
}

/** Of the questions that failed too, where they were waited for. */
interface Times {
  p50_ms: number | null
  p95_ms: number | null
}

export interface QuestionsOverview {
  window: LatencyWindow
  /** How far back the service's own times are from: later than the window's start when there were too many to read. */
  own_since: string
  /** The one asked most first. */
  questions: Question[]
  /** The newest first. */
  failures: Kept[]
}

const FAILURES = 20

/**
 * What the backend asked the features service over the window: a point of `features.answer` each. The daily totals count them, and
 * how long they took, when a window is too much to read. They don't know the service's own time, which is then the newest days'.
 */
export async function askQuestions(window: LatencyWindow): Promise<QuestionsOverview> {
  const answers = { services: ["backend"], metrics: ["features.answer"], since: startOf(window) }
  const [asked, own, failures] = await Promise.all([
    readTotals({ ...answers, by: ["subject"] }),
    readTotals({ ...answers, by: ["subject"], of: "service_ms" }),
    readPoints({ ...answers, outcomes: ["failed"], limit: FAILURES }),
  ])
  return { window, own_since: own.since, questions: questionsOf(asked.totals, own.totals), failures: failures.points }
}

const timesOf = (total: Total | undefined): Times => ({ p50_ms: total?.p50 ?? null, p95_ms: total?.p95 ?? null })

/** `asked`: how each question went. `own`: the same with the service's own time for a size, as far back as could be read. */
export function questionsOf(asked: readonly Total[], own: readonly Total[]): Question[] {
  const service = new Map(own.map((total) => [total.subject, total]))
  return asked
    .map((total): Question => {
      const { subject = "", ok, failed, refused, last, last_day } = total
      const newest = service.get(subject)
      return {
        question: subject,
        answered: ok,
        failed,
        not_asked: refused,
        trip: timesOf(total),
        service: timesOf(newest),
        last_at: last ?? newest?.last ?? `${last_day}T00:00:00Z`, // the daily totals know the day only
      }
    })
    .sort((a, b) => b.answered + b.failed + b.not_asked - (a.answered + a.failed + a.not_asked) || a.question.localeCompare(b.question))
}

/** stream_plan as a person reads it: Stream plan. */
export function questionLabel(question: string): string {
  const words = question.replaceAll("_", " ")
  return words.charAt(0).toUpperCase() + words.slice(1)
}

/** What a question that failed was asked for: "team 24 · caller dime · players 15". Lists and objects are left out. */
export function askedFor(detail: unknown): string {
  const said = Object.entries(detail ?? {})
    .filter(([, value]) => ["string", "number", "boolean"].includes(typeof value))
    .map(([key, value]) => `${key.replace(/_id$/, "").replaceAll("_", " ")} ${String(value)}`)
  return said.join(" · ") || "—"
}

/** Over every question: what the block's head counts. */
export function questionTotals(questions: Question[]) {
  const sum = (pick: (question: Question) => number) => questions.reduce((total, question) => total + pick(question), 0)
  return { answered: sum((q) => q.answered), failed: sum((q) => q.failed), notAsked: sum((q) => q.not_asked) }
}
