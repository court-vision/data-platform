import { describe, expect, test } from "bun:test"
import { renderToStaticMarkup } from "react-dom/server"

import { EarlierBlock, IdeasBlock, WaitingBlock } from "@/components/IdeaBlocks"
import {
  changeText,
  earlierIdeas,
  heldDetail,
  ideaGroups,
  pickText,
  readsTone,
  seasonsText,
  triedIdeas,
  valuesText,
  verdictWord,
  type ModelIdea,
  type ModelIdeaMark,
  type ModelIdeaRun,
} from "@/lib/ideas"

// No DOM and no network: the blocks render to markup from ideas made by hand, and are read as text.

function mark(when: ModelIdeaMark["when"], figure: ModelIdeaMark["figure"], over: Partial<ModelIdeaMark> = {}): ModelIdeaMark {
  return { when, figure, without: 12.4, with_it: 12.376, gain: 0.0019, noise: 0.0003, better: 8, seasons: 8, reads: "better", ...over }
}

function run(over: Partial<ModelIdeaRun> = {}): ModelIdeaRun {
  return {
    on: "2026-12-23", current: true, seasons: ["2019-20", "2020-21", "2026-27"], nights: 1150, lines: 182707, variants: 9,
    values: { "minutes.near_memory": 2.5, "minutes.near_memory_half_life": 10 }, agreed: 2, verdict: "better",
    board: [
      mark("tonight", "points"),
      mark("tipoff", "points", { gain: 0.0004, reads: "maybe_better" }),
      mark("week", "points", { gain: -0.00004, reads: "same" }),
      mark("rest_of_season", "points", { gain: -0.0018, better: 1, reads: "worse" }),
      mark("tonight", "pickups", { without: 24.88, with_it: 25.36, gain: 0.019 }),
      mark("tonight", "close_calls", { without: 0.566, with_it: 0.558, gain: -0.014, reads: "worse" }),
      mark("tonight", "chance", { without: 0.1049, with_it: 0.1041, gain: 0.0074 }),
    ],
    groups: [{ ...mark("tonight", "points", { gain: 0.0074 }), by: "average_minutes", key: "10_to_20" }],
    ...over,
  }
}

function idea(over: Partial<ModelIdea> = {}): ModelIdea {
  return {
    id: "recent-minutes", name: "Lean minutes on his last few games", why: "His last games say more about tonight.", kind: "new",
    since: null, aim: "points", needs: null, runs: [run()], ...over,
  }
}

const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ")
const nothing = () => {}
const block = (ideas: ModelIdea[], open: string | null = null, kind: ModelIdea["kind"] = "new") =>
  renderToStaticMarkup(<IdeasBlock title="New ideas" text="How it reads." kind={kind} ideas={ideas} open={open} onOpen={nothing} />)

describe("a change", () => {
  test("a miss is a share of itself, a pickup its points and a call its share right", () => {
    expect(changeText("points", mark("tonight", "points"))).toBe("+0.19%")
    expect(changeText("pickups", mark("tonight", "pickups", { without: 24.88, with_it: 25.36 }))).toBe("+0.48")
    expect(changeText("close_calls", mark("tonight", "close_calls", { without: 0.566, with_it: 0.558 }))).toBe("−0.8%")
  })

  test("one that rounds to nothing has no sign", () => {
    expect(changeText("points", mark("week", "points", { gain: -0.00004 }))).toBe("0.00%")
  })

  test("a colour is only for what is told apart from luck", () => {
    expect(readsTone("better")).toBe("up")
    expect(readsTone("worse")).toBe("down")
    expect([readsTone("same"), readsTone("maybe_better"), readsTone("maybe_worse")]).toEqual([undefined, undefined, undefined])
  })

  test("says both sides in the figure's own unit", () => {
    expect(heldDetail("points", mark("tonight", "points"))).toBe(
      "12.40 without it, 12.38 with it. Better in 8 of 8 seasons; luck moves it 0.03%.",
    )
    expect(heldDetail("chance", mark("tonight", "chance", { without: 0.1049, with_it: 0.1041 }))).toContain("0.1049 without it, 0.1041 with it")
    expect(heldDetail("close_calls", mark("tonight", "close_calls", { without: 0.566, with_it: 0.558 }))).toContain("56.6% without it, 55.8% with it")
  })
})

describe("a run", () => {
  test("names its seasons, its values and how they were picked", () => {
    expect(seasonsText(run())).toBe("2019-20 to 2026-27")
    expect(seasonsText(run({ seasons: ["2026-27"] }))).toBe("2026-27")
    expect(valuesText(run().values)).toBe("near_memory 2.5, near_memory_half_life 10")
    expect(pickText(run())).toBe("9 sets of values tried; leaving each season out, 2 of 3 picked this one")
    expect(pickText(run({ variants: 1 }))).toBeNull()
  })

  test("one verdict reads as an idea's or as a live part's", () => {
    expect(verdictWord({ kind: "new" }, { verdict: "better" }).label).toBe("Better")
    expect(verdictWord({ kind: "live" }, { verdict: "better" }).label).toBe("Earns its place")
    expect(verdictWord({ kind: "live" }, { verdict: "worse" }).label).toBe("Hurts")
  })

  test("groups wear the scorecard's names", () => {
    const [section] = ideaGroups(run().groups)
    expect([section?.label, section?.rows[0]?.label]).toEqual(["Minutes he averages", "10 to 20"])
  })
})

describe("the table", () => {
  test("a row is what the idea aims for at each distance, and its verdict", () => {
    const html = block([idea()])
    const row = text(html)
    expect(row).toContain("Lean minutes on his last few games aims at points")
    expect(row).toContain("+0.19% better")
    expect(row).toContain("+0.48 better")
    expect(row).toContain("Better")
    expect(html).toContain('aria-expanded="false"')
    expect(row).not.toContain("His last games say more about tonight.")
  })

  test("a distance it was not run at has a dash", () => {
    expect(text(block([idea()]))).toContain("—")
  })

  test("a maybe has a question mark and no colour", () => {
    const html = block([idea({ runs: [run({ board: [mark("tonight", "points", { reads: "maybe_better" })] })] })])
    expect(text(html)).toContain("+0.19% ? maybe better")
    expect(html).not.toContain('data-tone="up" title')
  })

  test("the open one shows why, the whole scoreboard and who it helps", () => {
    const opened = text(block([idea()], "recent-minutes"))
    expect(opened).toContain("His last games say more about tonight.")
    expect(opened).toContain("1,150 nights and 182,707 lines, 2019-20 to 2026-27")
    expect(opened).toContain("The whole scoreboard")
    expect(opened).toContain("Chance to play")
    expect(opened).toContain("10 to 20 +0.74% better")
    expect(opened).not.toContain("held to an earlier model")
  })

  test("a run on a model that has changed since says so, and older runs are named", () => {
    const older = run({ on: "2026-12-20", verdict: "same" })
    const opened = text(block([idea({ runs: [run({ current: false }), older] })], "recent-minutes"))
    expect(opened).toContain("held to an earlier model")
    expect(opened).toContain("Before this: Dec 20, no difference")
  })

  test("a chance is judged over the rest of a season by the games he plays", () => {
    const board = [mark("rest_of_season", "games", { gain: 0.0111 })]
    expect(text(block([idea({ aim: "chance", runs: [run({ board })] })]))).toContain("+1.11%")
  })

  test("holds one kind, and only what was run", () => {
    const ideas = [idea(), idea({ id: "part", kind: "live", since: "2026-12-20" }), idea({ id: "later", needs: "Opponents.", runs: [] })]
    expect(triedIdeas(ideas, "new").map(({ idea }) => idea.id)).toEqual(["recent-minutes"])
    expect(text(block(ideas, null, "live"))).toContain("live since Dec 20")
    expect(text(block([], null))).toContain("None has been run yet.")
  })
})

describe("the rest of the list", () => {
  test("an idea not run says what has to come first", () => {
    const html = text(renderToStaticMarkup(<WaitingBlock ideas={[idea(), idea({ name: "Opponent", needs: "The engine does not know the opponent.", runs: [] })]} />))
    expect(html).toContain("Opponent")
    expect(html).toContain("First: The engine does not know the opponent.")
    expect(html).not.toContain("Lean minutes")
    expect(renderToStaticMarkup(<WaitingBlock ideas={[idea()]} />)).toBe("")
  })

  test("the earlier ones show what helped, largest first", () => {
    const earlier = [
      { group: "rest", name: "back to back", gain: 0.0001, low: -0.0001, high: 0.0003, helps: false },
      { group: "opponent", name: "defense", gain: 0.001, low: 0.0006, high: 0.0013, helps: true },
      { group: "level", name: "level", gain: 0.0024, low: 0.0018, high: 0.003, helps: true },
    ]
    expect(earlierIdeas(earlier, false).map((e) => e.name)).toEqual(["level", "defense"])
    expect(earlierIdeas(earlier, true)).toHaveLength(3)
    const html = text(renderToStaticMarkup(<EarlierBlock earlier={earlier} />))
    expect(html).toContain("Helped (2)")
    expect(html).toContain("+0.18% to +0.30%")
    expect(html).not.toContain("back to back")
  })
})
