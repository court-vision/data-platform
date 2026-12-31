import type { AskMetrics, AskPoints, AskTotals, MetricsMeasured, Now, PointsKept, Totals } from "typestry/metrics"

import { ApiError } from "@/lib/api"
import type { PipelineHealth } from "@/lib/pipelines"
import type { PipelineRun } from "@/lib/runs"

/**
 * Reading rendered markup in tests (no DOM here). A desk rail's label sits in
 * spans inside its button, after the pill, so "the pressed one says 6h" is
 * the button's aria-pressed, then any tags, then the label.
 */
export function pressed(label: string): RegExp {
  return new RegExp(`aria-pressed="true"[^>]*>(?:<[^>]*>)*${label.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}<`)
}

export function aRun(overrides: Partial<PipelineRun> = {}): PipelineRun {
  return {
    id: "r", started_at: "2026-03-05T12:00:00Z", completed_at: "2026-03-05T12:00:12Z", status: "success", duration_seconds: 12, records_processed: 240,
    why: null, ...overrides,
  }
}

/** A pipeline that last ran a while ago, and well. */
export function aPipeline(name: string, overrides: Partial<PipelineHealth> = {}): PipelineHealth {
  const newest = aRun()
  return {
    name, display_name: name.replaceAll("_", " "), description: "", category: "post_game", target_table: `nba.${name}`, trigger_endpoint: `/v1/internal/pipelines/${name}`,
    accepts_date: true, force_on_run: false, cron_job: null, depends_on: [], allow_concurrent: false, espn_gated: false, earliest_run_time_cst: null,
    pre_game_window_minutes: null, is_running: false, standing: { newest, last_success_at: newest.completed_at, error_streak: 0 }, ...overrides,
  }
}

interface Moxie {
  now: () => Now
  metrics: (what: AskMetrics) => MetricsMeasured
  totals: (what: AskTotals) => Totals
  points: (what: AskPoints) => PointsKept
}

const realFetch = globalThis.fetch

/** Stands in for our API's way to moxie with these answers, and gives back the list of what it is asked. An answer that throws an
 *  ApiError is refused with it. `ours`: what our API has itself, by path. `stopPlaying` ends it. */
export function playMoxie(answers: Partial<Moxie>, ours: Record<string, unknown> = {}): { what: string; body: unknown }[] {
  const asked: { what: string; body: unknown }[] = []
  globalThis.fetch = (async (path: string, init?: RequestInit) => {
    if (path in ours) return Response.json({ status: "success", message: "", data: ours[path] })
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
