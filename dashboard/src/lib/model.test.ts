import { describe, expect, test } from "bun:test"

import { modelScorecardPath } from "@/hooks/useModel"
import {
  binLabel,
  formatLean,
  formatNumber,
  formatSigned,
  groupSections,
  leanWord,
  missOf,
  orderedStats,
  parseAhead,
  parseNight,
  parseWindow,
  statLabel,
  symmetricTop,
  type ModelGroup,
  type ModelMeasure,
} from "@/lib/model"

const chance = { players: 10, said: 0.9, played: 0.8, lean: 0.1, noise: 0.02, clear: true, brier: 0.1 }
const group = (by: string, key: string): ModelGroup => ({ by, key, points: null, minutes: null, chance })

describe("what the URL asks for", () => {
  test("anything it does not know is the default", () => {
    expect([parseWindow("7"), parseWindow("season"), parseWindow("90"), parseWindow(null)]).toEqual(["7", "season", "28", "28"])
    expect([parseAhead("28"), parseAhead("3"), parseAhead(null)]).toEqual(["28", "0", "0"])
    expect([parseNight("2026-12-20"), parseNight("2026-13-40"), parseNight("tonight"), parseNight(null)]).toEqual([
      "2026-12-20", null, null, null,
    ])
  })

  test("the season is asked for with no window", () => {
    expect(modelScorecardPath("season", "0")).toBe("/v1/dashboard/model?ahead=0")
    expect(modelScorecardPath("28", "7")).toBe("/v1/dashboard/model?days=28&ahead=7")
  })
})

describe("numbers", () => {
  test("a signed number shows its way, and one that rounds to nothing has none", () => {
    expect([formatSigned(1.24), formatSigned(-0.36), formatSigned(-0.04), formatSigned(0), formatSigned(null)]).toEqual([
      "+1.2", "−0.4", "0.0", "0.0", "—",
    ])
    expect([formatNumber(-2, 0), formatNumber(9.486), formatNumber(undefined)]).toEqual(["−2", "9.5", "—"])
  })

  test("a lean comes with what luck could do to it", () => {
    expect(formatLean({ lean: 1.178, noise: 0.192 })).toBe("+1.2 ± 0.2")
    expect(formatLean({ lean: -1.178, noise: null })).toBe("−1.2")
    expect(formatLean(null)).toBe("—")
    expect([leanWord({ lean: 1, clear: true }), leanWord({ lean: -1, clear: true }), leanWord({ lean: 1, clear: false })]).toEqual([
      "runs high", "runs low", "no clear lean",
    ])
  })

  test("the chart's scale is the same above zero and below", () => {
    expect(symmetricTop([0.4, -1.2, null])).toBe(2)
    expect(symmetricTop([4.9, -5])).toBe(5)
    expect(symmetricTop([-23])).toBe(30)
    expect(symmetricTop([])).toBe(1)
  })
})

describe("names", () => {
  test("groups sit under their headings, one this page does not know as it came", () => {
    const sections = groupSections([group("minutes", "30_up"), group("minutes", "under_10"), group("age", "30_up"), group("height", "tall")])
    expect(sections.map((s) => [s.label, s.rows.map((row) => row.label)])).toEqual([
      ["Minutes we said", ["30 or more", "Under 10"]],
      ["Age", ["30 and over"]],
      ["height", ["tall"]],
    ])
  })

  test("stats read in the box score's order", () => {
    const stats = ["ast", "zzz", "pts", "fta"].map((key) => ({ key }) as ModelMeasure)
    expect(orderedStats(stats).map((stat) => statLabel(stat.key))).toEqual(["Points scored", "Assists", "Free throws tried", "zzz"])
  })

  test("a bin of chances is its two ends", () => {
    expect(binLabel({ from_chance: 0.97, to_chance: 1 })).toBe("97 to 100%")
  })
})

test("a player who sat has no miss", () => {
  expect(missOf({ points: 40.5, had_points: 51 })).toBe(-10.5)
  expect(missOf({ points: 40.5, had_points: null })).toBeNull()
})
