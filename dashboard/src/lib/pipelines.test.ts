import { describe, expect, test } from "bun:test"

import { groupByCategory, pipelineState, summarize, type PipelineHealth } from "@/lib/pipelines"
import type { PipelineRun } from "@/lib/runs"
import { aPipeline, aRun } from "@/test-helpers"

function pipeline(overrides: Partial<PipelineHealth> = {}): PipelineHealth {
  return aPipeline("player_game_stats", overrides)
}

const after = (status: PipelineRun["status"]) => pipeline({ standing: { ...aPipeline("any").standing!, newest: aRun({ status }) } })

describe("pipelineState", () => {
  test("running wins over the previous run's failure", () => {
    expect(pipelineState({ ...after("failed"), is_running: true })).toBe("running")
  })

  test("failed and success follow the newest run", () => {
    expect(pipelineState(after("failed"))).toBe("failed")
    expect(pipelineState(pipeline())).toBe("success")
  })

  test("a source that isn't in yet is its own state, not a failure", () => {
    expect(pipelineState(after("not_ready"))).toBe("not_ready")
  })

  test("no run at all is `never`, not a failure, and while nobody has said it is `unknown`", () => {
    expect(pipelineState(pipeline({ standing: null }))).toBe("never")
    expect(pipelineState(pipeline({ standing: undefined }))).toBe("unknown")
    expect(pipelineState(pipeline({ standing: undefined, is_running: true }))).toBe("running")
  })
})

describe("groupByCategory", () => {
  test("orders live, pre-game, post-game, scheduled and drops empty groups", () => {
    const groups = groupByCategory([
      pipeline({ name: "a", category: "scheduled" }),
      pipeline({ name: "b", category: "post_game" }),
      pipeline({ name: "c", category: "live" }),
    ])
    expect(groups.map((group) => group.label)).toEqual(["Live", "Post-game", "Scheduled"])
  })

  test("a category the UI does not know is still shown", () => {
    const groups = groupByCategory([pipeline({ name: "x", category: "weekly" })])
    expect(groups.map((group) => group.label)).toEqual(["Other"])
    expect(groups[0].pipelines).toHaveLength(1)
  })
})

test("summarize counts each pipeline once, and one that is not ready as neither healthy nor failing", () => {
  const summary = summarize([
    pipeline(),
    after("failed"),
    pipeline({ is_running: true }),
    pipeline({ standing: null }),
    after("not_ready"),
  ])
  expect(summary).toEqual({ total: 5, healthy: 1, failing: 1, running: 1, neverRun: 1 })
})
