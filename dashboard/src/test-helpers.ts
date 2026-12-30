import type { AskMetrics, AskPoints, AskTotals, MetricsMeasured, Now, PointsKept, Totals } from "typestry/metrics"

import { ApiError } from "@/lib/api"

/**
 * Reading rendered markup in tests (no DOM here). A desk rail's label sits in
 * spans inside its button, after the pill, so "the pressed one says 6h" is
 * the button's aria-pressed, then any tags, then the label.
 */
export function pressed(label: string): RegExp {
  return new RegExp(`aria-pressed="true"[^>]*>(?:<[^>]*>)*${label.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}<`)
}

interface Moxie {
  now: () => Now
  metrics: (what: AskMetrics) => MetricsMeasured
  totals: (what: AskTotals) => Totals
  points: (what: AskPoints) => PointsKept
}

const realFetch = globalThis.fetch

/** Stands in for our API's way to moxie with these answers, and gives back the list of what it is asked. An answer that throws an
 *  ApiError is refused with it. `stopPlaying` ends it. */
export function playMoxie(answers: Partial<Moxie>): { what: string; body: unknown }[] {
  const asked: { what: string; body: unknown }[] = []
  globalThis.fetch = (async (path: string, init?: RequestInit) => {
    const what = path.replace("/v1/dashboard/read/", "") as keyof Moxie
    const body: unknown = JSON.parse(String(init?.body))
    asked.push({ what, body })
    const answer = answers[what] as ((what: unknown) => unknown) | undefined
    if (init?.method !== "POST" || !answer) return new Response("", { status: 404 })
    try {
      return Response.json(answer(body))
    } catch (error) {
      if (error instanceof ApiError) return Response.json({ detail: error.message }, { status: error.status })
      throw error
    }
  }) as unknown as typeof fetch
  return asked
}

export function stopPlaying(): void {
  globalThis.fetch = realFetch
}
