import { describe, expect, test } from "bun:test"

import { modelScorecardPath } from "@/hooks/useModel"
import {
  barWidth,
  binLabel,
  formatLean,
  formatNumber,
  formatSigned,
  groupSections,
  keptPrices,
  leanWord,
  missOf,
  NIGHT_ORDERS,
  nightPlayers,
  nightTop,
  orderedStats,
  parseAhead,
  parseNight,
  parseNightOrder,
  parseWindow,
  priceLabel,
  statLabel,
  symmetricTop,
  type ModelGroup,
  type ModelMeasure,
  type ModelNightPlayer,
} from "@/lib/model"

const chance = { players: 10, said: 0.9, played: 0.8, lean: 0.1, noise: 0.02, clear: true, brier: 0.1 }
const group = (by: string, key: string): ModelGroup => ({ by, key, points: null, minutes: null, chance })

describe("what the URL asks for", () => {
  test("anything it does not know is the default", () => {
    expect([parseWindow("7"), parseWindow("season"), parseWindow("90"), parseWindow(null)]).toEqual(["7", "season", "28", "28"])
    expect([parseAhead("28"), parseAhead("3"), parseAhead(null)]).toEqual(["28", "0", "0"])
    expect(["2026-12-20", "2026-02-30", "2026-13-40", "tonight", null].map(parseNight)).toEqual(["2026-12-20", null, null, null, null])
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

describe("one night's bars", () => {
  test("a player who sat has no miss", () => {
    expect(missOf({ points: 40.5 }, { had_points: 51 })).toBe(-10.5)
    expect(missOf({ points: 40.5 }, { had_points: null })).toBeNull()
  })

  test("the day's first price is the morning's, unless it was first made after noon", () => {
    const labels = (...times: (string | null)[]) => times.map((at, i) => priceLabel({ at }, i))
    expect(labels(null)).toEqual(["Morning"])
    expect(labels("2026-12-22T08:16:00Z", "2026-12-22T16:05:00Z", "2026-12-22T22:12:00Z")).toEqual(["Morning", "10:05 AM", "4:12 PM"])
    expect(labels("2026-12-22T21:00:00Z")).toEqual(["3:00 PM"])
  })

  test("the widest bar is the most anyone was said to have or had, and none is narrower than nothing", () => {
    const price = { at: null, chance: 1, minutes: 30 }
    expect(nightTop([{ prices: [{ ...price, points: 30 }, { ...price, points: 60 }], had_points: 12 }, { prices: [], had_points: 48 }])).toBe(60)
    expect(nightTop([])).toBe(1)
    expect([barWidth(15, 60), barWidth(-4, 60), barWidth(0, 1)]).toEqual([25, 0, 0])
  })

  test("a night's players are searched by name or team and ordered by the last price", () => {
    const player = (name: string, team: string, points: number, had: number | null, minutes: number, odds: number): ModelNightPlayer => {
      const last = { at: null, points, minutes, chance: odds }
      const first = { at: null, points: 99, minutes: 1, chance: 0.01 }
      return { player_id: points, name, team, points: 99, minutes: 1, chance: 0.01, had_points: had, had_minutes: had, prices: [first, last] }
    }
    // As the API sends them: the widest miss first, those who sat last
    const night = [
      player("Luka Dončić", "LAL", 50, 80, 36, 0.9),
      player("Victor Wembanyama", "SAS", 60, 40, 33, 0.97),
      player("Dylan Harper", "SAS", 30, 25, 28, 0.99),
      player("Austin Reaves", "LAL", 35, null, 34, 0.4),
    ]
    const names = (query: string, order: Parameters<typeof nightPlayers>[2]) =>
      nightPlayers(night, query, order).map((found) => found.name.split(" ")[1])
    expect(names("", "miss")).toEqual(["Dončić", "Wembanyama", "Harper", "Reaves"])
    expect(names("", "high")).toEqual(["Wembanyama", "Harper", "Dončić", "Reaves"])
    expect(names("", "low")).toEqual(["Dončić", "Harper", "Wembanyama", "Reaves"])
    expect(names("", "said")).toEqual(["Wembanyama", "Dončić", "Reaves", "Harper"])
    expect(names("", "did")).toEqual(["Dončić", "Wembanyama", "Harper", "Reaves"])
    expect(names("", "minutes")).toEqual(["Dončić", "Reaves", "Wembanyama", "Harper"])
    expect(names("", "chance")).toEqual(["Harper", "Wembanyama", "Dončić", "Reaves"])
    expect(names("", "name")).toEqual(["Reaves", "Harper", "Dončić", "Wembanyama"])
    expect(names("doncic", "miss")).toEqual(["Dončić"])
    expect(names("sas", "low")).toEqual(["Harper", "Wembanyama"])
    expect(names("nobody", "said")).toEqual([])
    expect(night[0].name).toBe("Luka Dončić") // the night itself is left as it came
  })

  test("an order nobody offers is the default one", () => {
    expect([...NIGHT_ORDERS.map((option) => option.key), "worst", null].map(parseNightOrder)).toEqual([
      ...NIGHT_ORDERS.map((option) => option.key), "miss", "miss",
    ])
  })

  test("a night's prices were kept when any has its time", () => {
    const price = { chance: 1, minutes: 30, points: 20 }
    expect(keptPrices([{ prices: [{ ...price, at: null }] }])).toBe(false)
    expect(keptPrices([{ prices: [{ ...price, at: null }] }, { prices: [{ ...price, at: "2026-12-22T08:16:00Z" }] }])).toBe(true)
  })
})
