import { describe, expect, test } from "bun:test"

import {
  decided,
  formatUsd,
  newsSourceLabel,
  parseReadingsShow,
  shownReadings,
  worthALook,
  type NewsClaimCall,
} from "@/lib/newsClaims"
import { formatChance } from "@/lib/statusChances"

function reading(overrides: Partial<NewsClaimCall>): NewsClaimCall {
  return {
    news_item_id: 1, player_id: 1628997, name: "Caleb Martin", team: "DAL", game_date: "2026-12-04",
    game_id: "0022600310", tip: "2026-12-05T01:30:00Z", source: "rotowire_rss", headline: "A note", url: null,
    written_at: "2026-12-04T00:32:00Z", read_at: "2026-12-04T00:35:20Z",
    states_status: 0.97, status: "out", chance: 0.9, claim: "out", resolver: "out", agreement: "same",
    played: false, grade: "right", resolver_grade: "right", report_at: null, lead_minutes: null,
    ...overrides,
  }
}

describe("news claims", () => {
  test("the rows shown fall back to the ones worth a look", () => {
    expect(parseReadingsShow("claims")).toBe("claims")
    expect(parseReadingsShow("all")).toBe("all")
    expect(parseReadingsShow("nope")).toBe("look")
    expect(parseReadingsShow(null)).toBe("look")
  })

  test("worth a look is a wrong reading, or one the two readers did not read alike", () => {
    expect(worthALook(reading({}))).toBe(false)
    expect(worthALook(reading({ claim: null, resolver: null, agreement: "neither", grade: null, resolver_grade: null }))).toBe(false)
    expect(worthALook(reading({ grade: "wrong", resolver_grade: "wrong", played: true }))).toBe(true)
    expect(worthALook(reading({ resolver: null, agreement: "jev_only", resolver_grade: null }))).toBe(true)
    expect(worthALook(reading({ claim: null, agreement: "resolver_only", grade: null }))).toBe(true)
    expect(worthALook(reading({ resolver: "doubtful", agreement: "differ" }))).toBe(true)
  })

  test("claims leaves out the readings Jev gave no status, and all keeps every one", () => {
    const calls = [
      reading({ news_item_id: 1 }),
      reading({ news_item_id: 2, claim: null, agreement: "resolver_only", grade: null }),
      reading({ news_item_id: 3, resolver: null, agreement: "jev_only", resolver_grade: null }),
    ]

    expect(shownReadings(calls, "look").map((call) => call.news_item_id)).toEqual([2, 3])
    expect(shownReadings(calls, "claims").map((call) => call.news_item_id)).toEqual([1, 3])
    expect(shownReadings(calls, "all")).toHaveLength(3)
  })

  test("a tally reads as right over the ones that could be right or wrong", () => {
    expect(decided({ read: 23, right: 12, wrong: 1, open: 4, pending: 6, accuracy: 12 / 13 })).toBe("12 of 13")
    expect(decided({ read: 0, right: 0, wrong: 0, open: 0, pending: 0, accuracy: null })).toBe("0 of 0")
  })

  test("probabilities keep two places and small costs four", () => {
    expect(formatChance(0.97)).toBe("0.97")
    expect(formatChance(1)).toBe("1.00")
    expect(formatChance(null)).toBe("—")
    expect(formatUsd(0.00131179)).toBe("$0.0013")
    expect(formatUsd(2)).toBe("$2.00")
    expect(formatUsd(0)).toBe("$0.00")
    expect(formatUsd(null)).toBe("—")
  })

  test("a news source the page has no name for keeps its own", () => {
    expect(newsSourceLabel("rotowire_rss")).toBe("Rotowire")
    expect(newsSourceLabel("espn_injuries")).toBe("ESPN injuries")
    expect(newsSourceLabel("bluesky")).toBe("bluesky")
  })
})
