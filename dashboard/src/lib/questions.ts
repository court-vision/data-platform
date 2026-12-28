import type { Schemas } from "@/lib/api"

export type QuestionsOverview = Schemas["QuestionsOverview"]
export type Question = Schemas["Question"]
export type FailedQuestion = Schemas["FailedQuestion"]

/** stream_plan as a person reads it: Stream plan. */
export function questionLabel(question: string): string {
  const words = question.replaceAll("_", " ")
  return words.charAt(0).toUpperCase() + words.slice(1)
}

/** What a question that failed was asked for: "team 24 · caller dime · players 15". Lists and objects are left out. */
export function askedFor(detail: FailedQuestion["detail"]): string {
  const said = Object.entries(detail)
    .filter(([, value]) => ["string", "number", "boolean"].includes(typeof value))
    .map(([key, value]) => `${key.replace(/_id$/, "").replaceAll("_", " ")} ${String(value)}`)
  return said.join(" · ") || "—"
}

/** Over every question: what the block's head counts. */
export function questionTotals(questions: Question[]) {
  const sum = (pick: (question: Question) => number) => questions.reduce((total, question) => total + pick(question), 0)
  return { answered: sum((q) => q.answered), failed: sum((q) => q.failed), notAsked: sum((q) => q.not_asked) }
}
