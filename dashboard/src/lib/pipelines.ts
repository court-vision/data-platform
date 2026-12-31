import type { Schemas } from "@/lib/api"
import type { Standing } from "@/lib/runs"

/** A pipeline as the registry has it, and whether it runs right now. */
export type PipelineInfo = Schemas["PipelineInfo"]

/** And how it stands: null when it never ran, and undefined while moxie hasn't said. */
export interface PipelineHealth extends PipelineInfo {
  standing: Standing | null | undefined
}

export type PipelineState = "running" | "failed" | "not_ready" | "success" | "never" | "unknown"

/** What it takes to run a pipeline from a button. */
export type Runnable = Pick<
  PipelineInfo,
  "name" | "display_name" | "is_running" | "trigger_endpoint" | "accepts_date" | "force_on_run"
>

/**
 * Where the Run button posts: the pipeline's run, with `?date=` for a backfill,
 * and `?force=true` where the route skips a cron tick with nothing to do
 * (scheduled pickups) — an operator's Run should still run.
 */
export function runUrl(pipeline: Runnable, date?: string): string {
  const params = new URLSearchParams()
  if (date) params.set("date", date)
  if (pipeline.force_on_run) params.set("force", "true")
  const query = params.toString()
  return `/v1/dashboard/pipelines/${encodeURIComponent(pipeline.name)}/run${query && `?${query}`}`
}

/**
 * One word for a pipeline's health; `running` wins over whatever ran last.
 * `not_ready` is no failure: its source hadn't come out yet, and it tries again.
 */
export function pipelineState(pipeline: PipelineHealth): PipelineState {
  if (pipeline.is_running) return "running"
  if (pipeline.standing === undefined) return "unknown"
  return pipeline.standing?.newest.status ?? "never"
}

export type CategoryKey = "live" | "pre_game" | "post_game" | "scheduled"

export interface Category {
  key: CategoryKey
  label: string
  description: string
}

/** Display order: what is time-critical tonight first. Mirrors PipelineCategory. */
export const CATEGORIES: readonly Category[] = [
  { key: "live", label: "Live", description: "Every 5 s while games are on" },
  { key: "pre_game", label: "Pre-game", description: "Timed against first tip-off" },
  { key: "post_game", label: "Post-game", description: "After the night's games and ESPN's flip" },
  { key: "scheduled", label: "Scheduled", description: "Fixed schedule, own cron job" },
]

export interface CategoryGroup extends Category {
  pipelines: PipelineHealth[]
}

/** Group by category in display order; a category the UI does not know goes last. */
export function groupByCategory(pipelines: PipelineHealth[]): CategoryGroup[] {
  const known = new Set<string>(CATEGORIES.map((category) => category.key))
  const groups: CategoryGroup[] = CATEGORIES.map((category) => ({
    ...category,
    pipelines: pipelines.filter((pipeline) => pipeline.category === category.key),
  }))
  const unknown = pipelines.filter((pipeline) => !known.has(pipeline.category))
  if (unknown.length > 0) {
    groups.push({
      key: "scheduled",
      label: "Other",
      description: "Category this dashboard does not know yet",
      pipelines: unknown,
    })
  }
  return groups.filter((group) => group.pipelines.length > 0)
}

export interface HealthSummary {
  total: number
  healthy: number
  failing: number
  running: number
  neverRun: number
}

export function summarize(pipelines: PipelineHealth[]): HealthSummary {
  const summary: HealthSummary = { total: pipelines.length, healthy: 0, failing: 0, running: 0, neverRun: 0 }
  for (const pipeline of pipelines) {
    const state = pipelineState(pipeline)
    if (state === "running") summary.running += 1
    else if (state === "failed") summary.failing += 1
    else if (state === "success") summary.healthy += 1
    else if (state === "never") summary.neverRun += 1
  }
  return summary
}
