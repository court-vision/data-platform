import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"

import { ChanceBlock, FindingsBlock, GroupsBlock, ModelTiles, NightBlock, StatsBlock } from "@/components/ModelBlocks"
import { describeNight, ModelChart } from "@/components/ModelChart"
import type { ModelMeasure, ModelNight, ModelNightDetail, ModelNightPlayer, ModelScorecard, NightOrder } from "@/lib/model"

// No DOM and no network: the blocks render to markup from data made by hand, and are read as text.

function measure(key: string, over: Partial<ModelMeasure> = {}): ModelMeasure {
  return { key, lines: 3776, said: 22.8, had: 21.6, miss: 9.49, lean: 1.18, noise: 0.19, clear: true, ...over }
}

const CHANCE = { players: 6058, said: 0.626, played: 0.623, lean: 0.003, noise: 0.007, clear: false, brier: 0.111 }

function night(day: number, over: Partial<ModelNight> = {}): ModelNight {
  return {
    game_date: `2026-12-${String(day).padStart(2, "0")}`, version: "live-1", lines: 150, points_miss: 9.5, points_lean: 1.4,
    minutes_lean: 0.2, trailing_lean: 1.1, new_weights: null, ...over,
  }
}

function card(over: Partial<ModelScorecard> = {}): ModelScorecard {
  return {
    available: true, season: "2026-27", days: 28, days_ahead: 0, generated_at: "2026-12-22T12:00:00Z", since: "2026-11-23",
    until: "2026-12-20", nights: 25, players: 6058, played: 3776, version: "live-1", scored_at: "2026-12-22T08:20:00Z",
    points: measure("points"), minutes: measure("minutes", { miss: 4.6, lean: 0.29, noise: 0.14 }),
    points_at_his_minutes: measure("points_at_his_minutes", { miss: 7.61 }),
    stats: [measure("reb", { lean: 0.15, noise: 0.04 }), measure("pts")],
    against_average: [{ key: "points", lines: 3645, typical: 12.06, average_typical: 12.18, lean: 1.1, average_lean: -0.5 }],
    chance: CHANCE,
    chance_bins: [{ from_chance: 0.9, to_chance: 0.97, players: 1183, said: 0.94, played: 0.861, noise: 0.013, clear: true }],
    groups: [
      { by: "missed", key: "none", points: measure("points", { lean: 0.94, noise: 0.2 }), minutes: null, chance: CHANCE },
      { by: "missed", key: "5_up", points: null, minutes: null, chance: { ...CHANCE, players: 12 } },
    ],
    by_night: [night(18), night(19, { points_lean: -0.6 }), night(20)],
    findings: [{ key: "points_high", title: "Lines ran 1.2 points high", detail: "3,776 lines over 25 nights." }],
    finding_days: 28,
    ...over,
  }
}

const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ")
const render = (node: React.ReactElement) => text(renderToStaticMarkup(node))

describe("what needs a look", () => {
  test("each finding is its sentence and what it rests on", () => {
    const html = render(<FindingsBlock data={card()} />)
    expect(html).toContain("over the last 4 weeks")
    expect(html).toContain("Lines ran 1.2 points high 3,776 lines over 25 nights.")
  })

  test("none says so", () => {
    expect(render(<FindingsBlock data={card({ findings: [] })} />)).toContain("Nothing that has lasted.")
  })
})

describe("the misses", () => {
  test("the tiles", () => {
    const html = render(<ModelTiles data={card()} />)
    expect(html).toContain("Average miss 9.5 points a line; 7.6 had we known his minutes")
    expect(html).toContain("Runs high or low +1.2 ± 0.2 points, runs high")
    expect(html).toContain("Minutes 4.6 average miss; +0.3 ± 0.1 on average")
    expect(html).toContain("Against season average −0.12 typical miss 12.06, the average&#x27;s 12.18")
  })

  test("a window with nobody to compare says so", () => {
    expect(render(<ModelTiles data={card({ against_average: [] })} />)).toContain("nobody with five games yet")
  })

  test("the groups and the stats, a group nobody of played in left blank", () => {
    const groups = render(<GroupsBlock data={card()} />)
    expect(groups).toContain("Coming in Played his team&#x27;s last game 3,776 9.5 +0.9 ± 0.2 — 62.6% 62.3%")
    expect(groups).toContain("Had missed 5 or more 0 — — — 62.6% 62.3%")
    expect(render(<StatsBlock data={card()} />)).toMatch(/Points scored .* Rebounds 22.80 21.60 \+0.15 ± 0.04/)
  })

  test("the chances said against how many played", () => {
    const html = render(<ChanceBlock data={card()} />)
    expect(html).toContain("Over everyone we said 62.6% and 62.3% played; the Brier score is 0.111")
    expect(html).toContain("90 to 97% 1,183 94.0% 86.1% +7.9")
    expect(renderToStaticMarkup(<ChanceBlock data={card({ chance: null })} />)).toBe("")
  })
})

describe("the chart", () => {
  const chart = (nights: ModelNight[], open: string | null = null) =>
    renderToStaticMarkup(<ModelChart nights={nights} open={open} onOpen={() => {}} />)

  test("every night is a button that says its numbers, the open one pressed", () => {
    const html = chart([night(18), night(19, { points_lean: -0.6 }), night(20)], "2026-12-19")
    expect(html.match(/role="button"/g)).toHaveLength(3)
    expect(html).toContain('aria-pressed="true" tabindex="0" aria-label="Dec 19 · −0.6 points a line · +1.1 over the four weeks to it')
    expect(html).not.toContain("New weights")
  })

  test("new weights are marked, in the key and in the night's own words", () => {
    const html = chart([night(18), night(19, { new_weights: ["positions-2026-12-10"] }), night(20, { new_weights: [] })])
    expect(html).toContain("New weights")
    expect(html.match(/class="change"/g)).toHaveLength(2)
    expect(html).toContain("150 lines · new weights positions-2026-12-10")
    // nothing is drawn before the first night shown
    expect(chart([night(18, { new_weights: ["live-2"] }), night(19)])).not.toContain('class="change"')
  })

  test("a night nobody played in has no column, and no nights no chart", () => {
    const empty = night(18, { lines: 0, points_lean: null, points_miss: null, trailing_lean: null })
    expect(describeNight(empty)).toBe("Dec 18 · nobody played")
    expect(chart([empty])).not.toContain("<path")
    expect(chart([])).toContain("No nights in this window.")
  })
})

describe("one night", () => {
  const morning = { at: null, chance: 0.99, minutes: 32, points: 71.9 }
  const players: ModelNightPlayer[] = Array.from({ length: 14 }, (_, i) => ({
    player_id: i, name: i === 0 ? "Victor Wembanyama" : `Player ${i}`, team: "SAS", chance: 0.99, minutes: 32, points: 71.9,
    had_minutes: i === 13 ? null : 34, had_points: i === 13 ? null : 49, prices: [morning],
  }))
  const detail: ModelNightDetail = { game_date: "2026-12-20", version: "live-1", previous: "2026-12-19", next: null, players }
  const block = (data: ModelNightDetail | undefined, error: Error | null = null, view: { search?: string; order?: NightOrder } = {}) =>
    renderToStaticMarkup(
      <NightBlock data={data} error={error} stale={false} search={view.search ?? ""} order={view.order ?? "miss"}
        onOpen={() => {}} onSearch={() => {}} onOrder={() => {}} />,
    )

  test("the morning's bar and what he did, the first dozen, with a way to the rest and the nights beside it", () => {
    const html = block(detail)
    expect(text(html)).toContain("13 played of 14")
    expect(text(html)).toContain("Later prices were not kept for this night.")
    expect(text(html)).toContain("Victor Wembanyama SAS Morning 71.9 +22.9 32 99% Did 49 34")
    expect(text(html)).toContain("Show all 14")
    expect(text(html)).not.toContain("Player 12")
    expect(html).toMatch(/<button type="button" class="btn">Earlier<\/button><button type="button" class="btn" disabled="">Later/)
  })

  test("a bar for each price of the day, on one scale with what he did", () => {
    const wemby = {
      ...players[0],
      prices: [
        { ...morning, at: "2026-12-20T08:16:00Z", points: 50, minutes: 33 },
        { ...morning, at: "2026-12-20T22:12:00Z", points: 24.5, minutes: 20, chance: 0.6 },
      ],
      had_points: 100,
    }
    const html = block({ ...detail, players: [wemby] })
    expect(text(html)).toContain("Morning 50.0 −50.0 33 99% 4:12 PM 24.5 −75.5 20 60% Did 100 34")
    expect(html.match(/width:[\d.]+%/g)).toEqual(["width:50%", "width:24.5%", "width:100%"])
    expect(html).toContain('aria-label="4:12 PM: said 24.5 points in 20 minutes, 60% to play, 75.5 too low"')
    expect(text(html)).not.toContain("Later prices were not kept")
  })

  test("a player who sat has our bars and none of his own", () => {
    const html = block({ ...detail, players: players.slice(13) })
    expect(text(html)).toContain("Player 13 SAS Morning 71.9 — 32 99% Sat — —")
    expect(html.match(/width:/g)).toHaveLength(1)
  })

  test("a search shows everyone it finds, past the first dozen", () => {
    const team = text(block(detail, null, { search: "sas" }))
    expect(team).toContain("14 of 14 players")
    expect(team).toContain("Player 13")
    expect(team).not.toContain("Show all")
    const wemby = text(block(detail, null, { search: "wemb" }))
    expect(wemby).toContain("1 of 14 players")
    expect(wemby).not.toContain("Player 1 ")
    expect(text(block(detail, null, { search: "nobody" }))).toContain("Nobody matches.")
  })

  test("the first dozen are the first of the order asked for", () => {
    const html = block({ ...detail, players: players.map((p) => ({ ...p, had_points: p.player_id })) }, null, { order: "did" })
    expect(html).toMatch(/aria-pressed="true"[^>]*>(<span[^>]*><\/span>)?<span[^>]*>Did</)
    expect(text(html)).toContain("Player 13")
    expect(text(html)).not.toContain("Victor Wembanyama")
  })

  test("a night that did not load says so", () => {
    expect(text(block(undefined, new Error("2026-12-09 has not been scored")))).toContain(
      "Could not load the night: 2026-12-09 has not been scored",
    )
  })
})
