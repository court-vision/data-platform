import { needsALook, type TableFreshness } from "@/lib/freshness"
import { groupByCategory, pipelineState, type Category, type PipelineHealth, type PipelineState } from "@/lib/pipelines"

/** A pipeline with the tables it writes. */
export interface PipelineRow {
  pipeline: PipelineHealth
  state: PipelineState
  tables: TableFreshness[]
  /** It failed, or what it writes is behind. */
  trouble: boolean
}

export interface PipelineGroup extends Category {
  rows: PipelineRow[]
  trouble: PipelineRow[]
  /** How all of its pipelines went is known. */
  known: boolean
  /** The newest run of any of them. */
  lastRunAt: string | null
}

/** Every pipeline by category, each with its tables. `tables` is empty until they have been read. */
export function pipelineGroups(pipelines: PipelineHealth[], tables: readonly TableFreshness[]): PipelineGroup[] {
  return groupByCategory(pipelines).map(({ pipelines: of, ...category }) => {
    const rows = of.map((pipeline) => {
      const state = pipelineState(pipeline)
      const written = tables.filter((table) => table.pipelines.some((writer) => writer.name === pipeline.name))
      return { pipeline, state, tables: written, trouble: state === "failed" || written.some(needsALook) }
    })
    const lastRunAt = of.reduce<string | null>((newest, { standing }) => {
      const at = standing?.newest.started_at
      return at && (!newest || at > newest) ? at : newest
    }, null)
    return { ...category, rows, trouble: rows.filter((row) => row.trouble), known: of.every(({ standing }) => standing !== undefined), lastRunAt }
  })
}
