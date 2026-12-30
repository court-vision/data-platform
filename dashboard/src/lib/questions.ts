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

interface Times {
  p50_ms: number | null
  p95_ms: number | null
}

export interface QuestionsOverview {
  window: LatencyWindow
  /** How far back they are from: later than the window's start when there were too many to read. */
  since: string
  /** The one asked most first. */
  questions: Question[]
  /** The newest first. */
  failures: Kept[]
}

const FAILURES = 20

/** What the backend asked the features service over the window: a point of `features.answer` each. */
export async function askQuestions(window: LatencyWindow): Promise<QuestionsOverview> {
  const answers = { services: ["backend"], metrics: ["features.answer"], since: startOf(window) }
  const [ended, own, failures] = await Promise.all([
    readTotals({ ...answers, by: ["subject", "outcome"] }),
    readTotals({ ...answers, by: ["subject"], outcomes: ["ok"], of: "service_ms" }),
    readPoints({ ...answers, outcomes: ["failed"], limit: FAILURES }),
  ])
  return { window, since: ended.since, questions: questionsOf(ended.totals, own.totals), failures: failures.points }
}

const timesOf = (total: Total | undefined): Times => ({ p50_ms: total?.p50 ?? null, p95_ms: total?.p95 ?? null })

/** `ended`: how each question's answers went, a total per outcome. `own`: what the service said of its own time. */
export function questionsOf(ended: readonly Total[], own: readonly Total[]): Question[] {
  const service = new Map(own.map((total) => [total.subject, total]))
  return [...new Set(ended.map(({ subject }) => subject ?? ""))]
    .map((question): Question => {
      const mine = ended.filter(({ subject }) => (subject ?? "") === question)
      const sum = (of: "ok" | "failed" | "refused") => mine.reduce((total, one) => total + one[of], 0)
      return {
        question,
        answered: sum("ok"),
        failed: sum("failed"),
        not_asked: sum("refused"),
        trip: timesOf(mine.find(({ outcome }) => outcome === "ok")),
        service: timesOf(service.get(question)),
        last_at: mine.map(({ last }) => last ?? "").sort().at(-1) || null,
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
