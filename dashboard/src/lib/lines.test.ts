import { describe, expect, test } from "bun:test"

import {
  averageOf,
  decimalsOf,
  FIGURES,
  findPlayers,
  ladderFor,
  ladderOf,
  nightsOver,
  overshoot,
  parseFigure,
  parsePlayerSort,
  parseSpan,
  scale,
  share,
  signed,
  sortPlayers,
  ticksOver,
  trendOf,
} from "@/lib/lines"
import { CASTLE, JOKIC, night, STEP_KEYS, STEPS, WEMBY } from "@/lib/lines.fixture"

describe("what the URL asks for", () => {
  test("a figure, a span and an order, and the first of each for anything else", () => {
    expect(parseFigure("reb").label).toBe("REB")
    expect(parseFigure("dunks")).toBe(FIGURES[0])
    expect([parseSpan("14"), parseSpan("90"), parseSpan(null)]).toEqual(["14", "season", "season"])
    expect([parsePlayerSort("over"), parsePlayerSort("x")]).toEqual(["over", "miss"])
  })

  test("a span ends on the newest night and counts days, not nights", () => {
    const nights = ["2026-11-30", "2026-12-10", "2026-12-23"].map((day) => night(day))
    expect(nightsOver(nights, "14").map((one) => one.game_date)).toEqual(["2026-12-10", "2026-12-23"])
    expect(nightsOver(nights, "28")).toHaveLength(3)
    expect(nightsOver(nights, "season")).toHaveLength(3)
    expect(nightsOver([], "14")).toEqual([])
  })
})

describe("nights added up", () => {
  test("a night counts by how many played", () => {
    const small = night("2026-12-02", { lines: 100, projected: [3000, 2400], actual: [3000, 2500] })
    const average = averageOf([night("2026-12-01"), small], 0)!
    expect(average.lines).toBe(400)
    expect(average.projected).toBeCloseTo((22 * 300 + 3000) / 400)
    expect(average.actual).toBeCloseTo((20 * 300 + 3000) / 400)
    expect(averageOf([], 0)).toBeNull()
  })

  test("how far over is a share of what happened", () => {
    expect(overshoot({ lines: 1, projected: 22, actual: 20 })).toBeCloseTo(0.1)
    expect(overshoot({ lines: 1, projected: 1, actual: 0 })).toBeNull()
    expect(overshoot(null)).toBeNull()
  })
})

describe("the steps", () => {
  test("they add up to the projection, with what they leave", () => {
    const ladder = ladderOf([night("2026-12-01"), night("2026-12-02")], STEPS, 0)!
    expect(ladder.rungs.map((rung) => rung.after)).toEqual([20, 21, 21.5])
    expect(ladder.rungs.map((rung) => rung.moved)).toEqual([20, 1, 0.5])
    expect([ladder.projected, ladder.actual, ladder.rest]).toEqual([22, 20, 0.5])
    // the typical miss went from ten to nine with the second, and stayed there
    expect(ladder.rungs.map((rung) => rung.closer && Number(rung.closer.toFixed(3)))).toEqual([null, 0.1, 0])
  })

  test("a night without them is left out, and one night is too few to say what helped", () => {
    const without = night("2026-12-02", { steps: null })
    const ladder = ladderOf([night("2026-12-01"), without], STEPS, 0)!
    expect(ladder.rungs.map((rung) => rung.closer)).toEqual([null, null, null])
    expect(ladder.projected).toBe(22)
    expect(ladderOf([without], STEPS, 0)).toBeNull()
  })

  test("one player's", () => {
    const ladder = ladderFor(WEMBY, STEP_KEYS, STEPS, 0)!
    expect(ladder.rungs.map((rung) => rung.moved)).toEqual([58, 2.5, -1])
    expect([ladder.projected, ladder.actual, ladder.rest]).toEqual([60, 50, 0.5])
    expect(ladderFor(CASTLE, STEP_KEYS, STEPS, 0)!.actual).toBeNull()
    expect(ladderFor({ ...WEMBY, steps: null }, STEP_KEYS, STEPS, 0)).toBeNull()
  })

  test("a line told in another model's steps is not read as one of this one's", () => {
    expect(ladderFor(WEMBY, [...STEP_KEYS].reverse(), STEPS, 0)).toBeNull()
    expect(ladderFor({ ...WEMBY, steps: WEMBY.steps!.slice(0, 2) }, STEP_KEYS.slice(0, 2), STEPS, 0)).toBeNull()
  })

  test("whether the model earns its keep, over the four weeks to each night", () => {
    const nights = ["2026-11-01", "2026-12-01", "2026-12-02"].map((day) => night(day))
    const trend = trendOf(nights, nights, 0)
    expect(trend.map((one) => one.closer && Number(one.closer.toFixed(3)))).toEqual([null, null, 0.1])
    expect(trendOf(nights, [nights[0], nights[2]], 0)).toEqual([trend[0], trend[2]])
  })
})

describe("the players of a night", () => {
  test("in the order asked, and only those who played", () => {
    const players = [CASTLE, JOKIC, WEMBY]
    const names = (sort: Parameters<typeof sortPlayers>[2]) => sortPlayers(players, 0, sort).map((one) => one.name.split(" ")[0])
    expect(names("miss")).toEqual(["Victor", "Nikola"])
    expect(names("under")).toEqual(["Nikola", "Victor"])
    expect(names("projected")).toEqual(["Victor", "Nikola"])
    expect(names("actual")).toEqual(["Nikola", "Victor"])
  })

  test("found by any part of a name or a team, accents or not", () => {
    const found = (query: string) => findPlayers([WEMBY, JOKIC, CASTLE], query).map((one) => one.name.split(" ")[0])
    expect(found("jokic")).toEqual(["Nikola"])
    expect(found("sas vic")).toEqual(["Victor"])
    expect(found("sas")).toEqual(["Victor", "Stephon"])
    expect(found("nobody")).toEqual([])
  })
})

describe("numbers and scales", () => {
  test("a change shows its way, and one that rounds to nothing has none", () => {
    expect([signed(1.24), signed(-0.4), signed(-0.04), signed(0.123, 2)]).toEqual(["+1.2", "−0.4", "0.0", "+0.12"])
    expect(share(-0.0108)).toBe("−1.1%")
  })

  test("round ticks that cover every value", () => {
    expect(ticksOver([18.2, 24.9])).toEqual([18, 20, 22, 24, 26])
    expect(ticksOver([0.41, 0.58])).toEqual([0.4, 0.45, 0.5, 0.55, 0.6])
    for (const values of [[3], [0, 0], [-4, 61], [1e-3, 2e-3]]) {
      const ticks = ticksOver(values)
      expect(ticks[0]).toBeLessThanOrEqual(Math.min(...values))
      expect(ticks.at(-1)!).toBeGreaterThanOrEqual(Math.max(...values))
    }
    expect(ticksOver([])).toEqual([0, 1])
    expect([[0, 2, 4], [0.4, 0.45, 0.5], [0, 0.1]].map(decimalsOf)).toEqual([0, 2, 1])
    expect(decimalsOf(ticksOver([0, 0.1]))).toBe(3)
    // values a hair apart are drawn as one, on an axis whose labels still differ
    for (const values of [[0, 1e-6], [22, 22 + 1e-7], [0, 0.01]]) {
      const ticks = ticksOver(values)
      expect(new Set(ticks.map((tick) => tick.toFixed(decimalsOf(ticks)))).size).toBe(ticks.length)
      expect(decimalsOf(ticks)).toBeLessThanOrEqual(4)
    }
    expect(scale([0, 10], [100, 0])(2.5)).toBe(75)
  })
})
