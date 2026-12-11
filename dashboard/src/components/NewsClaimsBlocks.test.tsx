import { describe, expect, test } from "bun:test"
import type { ReactNode } from "react"
import { renderToStaticMarkup } from "react-dom/server"

import { NewsClaimsBlocks } from "@/components/NewsClaimsBlocks"
import type { Days } from "@/lib/availability"
import type { NewsClaimCall, NewsClaimsScorecard, NewsClaimsSummary, NewsClaimTally, ReadingsShow } from "@/lib/newsClaims"
import { pressed } from "@/test-helpers"

// No DOM and no network: the blocks render to markup from data made by hand, and are read as text.

const NONE: NewsClaimTally = { read: 0, right: 0, wrong: 0, open: 0, pending: 0, accuracy: null }

function tally(right: number, wrong: number, open = 0, pending = 0): NewsClaimTally {
  const decided = right + wrong
  return { read: decided + open + pending, right, wrong, open, pending, accuracy: decided ? right / decided : null }
}

const SUMMARY: NewsClaimsSummary = {
  readings: 40, claims: 23, no_claim: 17, refused: 0,
  jev: tally(12, 1, 4, 6), resolver: tally(10, 0, 4, 4),
  agreements: [
    { agreement: "same", readings: 18, jev: tally(10, 0, 4, 4), resolver: tally(10, 0, 4, 4) },
    { agreement: "differ", readings: 0, jev: NONE, resolver: NONE },
    { agreement: "jev_only", readings: 5, jev: tally(2, 1, 0, 2), resolver: NONE },
    { agreement: "resolver_only", readings: 0, jev: NONE, resolver: NONE },
    { agreement: "neither", readings: 17, jev: NONE, resolver: NONE },
  ],
  words: [
    { status: "out", claims: 17, graded: 11, played: 1, play_share: 1 / 11 },
    { status: "doubtful", claims: 0, graded: 0, played: 0, play_share: null },
    { status: "questionable", claims: 4, graded: 4, played: 3, play_share: 0.75 },
    { status: "probable", claims: 1, graded: 1, played: 1, play_share: 1 },
    { status: "available", claims: 1, graded: 1, played: 1, play_share: 1 },
  ],
  sources: [
    { source: "espn_injuries", readings: 31, jev: tally(11, 0, 3, 5), resolver: tally(10, 0, 3, 4) },
    { source: "rotowire_rss", readings: 9, jev: tally(1, 1, 1, 1), resolver: tally(0, 0, 1, 0) },
  ],
  floors: [
    { states_min: 0.5, current: false, claims: 25, right: 12, wrong: 2, accuracy: 12 / 14 },
    { states_min: 0.7, current: true, claims: 23, right: 12, wrong: 1, accuracy: 12 / 13 },
    { states_min: 0.9, current: false, claims: 19, right: 11, wrong: 0, accuracy: 1 },
  ],
  report_covered: 9, report_matched: 6, news_first: 4, report_first: 2, median_lead_minutes: 55,
  input_tokens: 31233, cost_usd: 0.00131179, month_spent_usd: 0.001312, month_cap_usd: 2,
  states_min: 0.7, status_min: 0.5, live: true,
}

function reading(overrides: Partial<NewsClaimCall>): NewsClaimCall {
  return {
    news_item_id: 4341, player_id: 1628997, name: "Caleb Martin", team: "DAL", game_date: "2026-12-04",
    game_id: "0022600310", tip: "2026-12-05T01:30:00Z", source: "espn_injuries",
    headline: "Martin (ankle) is out for Friday's game against the Spurs.", url: "https://example.com/martin",
    written_at: "2026-12-04T00:32:00Z", read_at: "2026-12-06T10:10:09Z",
    states_status: 0.99, status: "out", chance: 1, claim: "out", resolver: "out", agreement: "same",
    played: false, grade: "right", resolver_grade: "right", report_at: null, lead_minutes: null,
    ...overrides,
  }
}

function scorecard(overrides: Partial<NewsClaimsScorecard> = {}): NewsClaimsScorecard {
  return {
    days: 7, since: "2026-11-30", until: "2026-12-06", generated_at: "2026-12-06T11:00:00Z", available: true,
    summary: SUMMARY, calls_limit: 1000,
    calls: [
      reading({}),
      reading({
        news_item_id: 4361, player_id: 203897, name: "Zach LaVine", team: "SAC", game_date: "2026-12-06",
        headline: "LaVine is dealing with a sore back.", url: null, states_status: 0.8, resolver: null,
        agreement: "jev_only", played: true, grade: "wrong", resolver_grade: null,
        report_at: "2026-12-06T22:30:00Z", lead_minutes: -95,
      }),
      reading({
        news_item_id: 4375, player_id: 1627742, name: "Brandon Ingram", team: "TOR", source: "rotowire_rss",
        headline: "Brandon Ingram: Scores 30 in win", states_status: 0.31, status: "available", chance: 0.6,
        claim: null, resolver: null, agreement: "neither", played: true, grade: null, resolver_grade: null,
      }),
    ],
    ...overrides,
  }
}

function render(
  data: NewsClaimsScorecard | undefined,
  show: ReadingsShow = "look",
  error: Error | null = null,
  days: Days = "7",
  right?: ReactNode,
): string {
  return renderToStaticMarkup(
    <NewsClaimsBlocks data={data} days={days} error={error} show={show} onShow={() => {}} right={right} />,
  )
}

function readings(html: string): string[] {
  const body = html.split('aria-label="Readings"')[1] ?? ""
  return [...body.matchAll(/<th scope="row" class="nowrap">([^<]+)</g)].map((match) => match[1])
}

describe("NewsClaimsBlocks", () => {
  test("the tiles read both readers, what only Jev read, and the report's lead", () => {
    const html = render(scorecard())

    expect(html).toContain(">92%</dd>")
    expect(html).toContain("12 of 13 graded claims; 6 pending")
    expect(html).toContain(">100%</dd>")
    expect(html).toContain("10 of 10 graded statuses; 4 pending")
    expect(html).toContain("2 right, 1 wrong where our reader read nothing")
    expect(html).toContain(">4 of 6</dd>")
    expect(html).toContain("median lead +55m; 3 the report never matched")
    expect(html).toContain("in 40 readings · $0.0013 asked · $0.0013 of $2.00 this month")
    expect(html).toContain("at least 0.7 that the note gives the game a status, and at least 0.5 on which")
  })

  test("each way the readers stand, each word, floor and source has its row", () => {
    const html = render(scorecard())

    for (const label of ["Same word", "Different words", "Jev only", "Our reader only", "Neither"]) {
      expect(html).toContain(`<th scope="row">${label}</th>`)
    }
    const questionable = html.split("<tr").find((row) => row.includes(">questionable</th>"))!
    expect(questionable).toContain(">75%</td>")
    const doubtful = html.split("<tr").find((row) => row.includes(">doubtful</th>"))!
    expect(doubtful).toContain(">—</td>")
    const today = html.split("<tr").find((row) => row.includes("the reader&#x27;s floor today"))!
    expect(today).toContain(">0.70<")
    expect(today).toContain(">92%</td>")
    expect(html).toContain('<th scope="row">ESPN injuries</th>')
    expect(html).toContain('<th scope="row">Rotowire</th>')
  })

  test("the readings worth a look are shown by default, with how sure Jev was and the lead", () => {
    const html = render(scorecard())

    expect(readings(html)).toEqual(["Zach LaVine"])
    expect(html).toMatch(pressed("Worth a look"))
    const row = html.split('aria-label="Readings"')[1]
    expect(row).toContain("0.80 / 1.00")
    expect(row).toContain(">Wrong<")
    expect(row).toContain(">−1h 35m</td>")
    expect(row).toContain(">ESPN injuries</span>")
  })

  test("all shows every reading, a status below the floor under a dash, and a link where the note has one", () => {
    const html = render(scorecard(), "all")

    expect(readings(html)).toEqual(["Caleb Martin", "Zach LaVine", "Brandon Ingram"])
    expect(html).toMatch(pressed("All"))
    expect(html).toContain('href="https://example.com/martin"')
    expect(html).toContain("available · 0.31 / 0.60")
    expect(render(scorecard(), "claims")).not.toContain("Brandon Ingram")
  })

  test("a list cut to the newest readings says the counts cover them all", () => {
    const html = render(scorecard({ calls_limit: 3 }))

    expect(html).toContain("Only the newest 3 readings are listed; the counts above cover all of them.")
  })

  test("the block opens by saying whether its claims move verdicts", () => {
    const live = "Live: a claim about a game still ahead moves the player&#x27;s verdict, until the NBA&#x27;s report speaks."
    const shadow = "In shadow: nothing here moves a verdict."

    expect(render(scorecard())).toContain(live)
    expect(render(scorecard())).not.toContain(shadow)
    const off = render(scorecard({ summary: { ...SUMMARY, live: false } }))
    expect(off).toContain(shadow)
    expect(off).not.toContain("Live:")
  })

  test("before the reader stores anything, the block says so", () => {
    const html = render(scorecard({ available: false, calls: [], summary: { ...SUMMARY, readings: 0, claims: 0 } }))

    expect(html).toContain("No news readings about the last 7 days.")
    expect(readings(html)).toEqual([])
  })

  test("loading shows a skeleton and a failed load says why", () => {
    expect(render(undefined)).toContain("Loading the news claims")
    expect(render(undefined, "look", new Error("502 from the api"))).toContain("Could not load the news claims: 502 from the api")
    expect(render(scorecard(), "look", new Error("timeout"))).toContain("Could not refresh the news claims: timeout Showing the last good data.")
  })

  test("another window's scorecard, kept while the one asked for loads, says whose counts it shows", () => {
    expect(render(scorecard(), "look", null, "14")).toContain("the last 7 days, while the last 14 load · in 40 readings")
    expect(render(scorecard())).not.toContain("while the last")
  })

  test("the page's window choice goes on the block's head in every state, when it is given", () => {
    const choice = <button type="button">window choice</button>
    const empty = scorecard({ available: false, calls: [], summary: { ...SUMMARY, readings: 0, claims: 0 } })

    for (const data of [undefined, empty, scorecard()]) {
      expect(render(data, "look", null, "7", choice)).toContain(">window choice</button>")
    }
    expect(render(scorecard())).not.toContain("window choice")
  })
})
