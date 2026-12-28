import { describe, expect, test } from "bun:test"

import { REGISTRY } from "@/lib/messages.fixture"
import {
  between,
  buildPage,
  callers,
  callLabel,
  deprecations,
  driftIn,
  driftMet,
  driftSize,
  ends,
  firstSentence,
  holders,
  limitsOf,
  madeOf,
  mayBe,
  NOBODY,
  named,
  pinLabel,
  search,
  tokens,
  type Party,
} from "@/lib/messages"

const page = buildPage(REGISTRY)
const [flows, api, drafts] = page.contracts
const [worker, relay] = flows.programs
const who = (side: Party[]) => side.map((party) => party.name)

describe("a type in words", () => {
  test("each message in it is apart, and a word in quotes is only a word", () => {
    expect(tokens('{text: Player[]} | "Player"', new Set(["Player"]))).toEqual([{ text: "{text: " }, { text: "Player", type: "Player" }, { text: '[]} | "Player"' }])
  })

  test("another document's message says whose it is, and is none of this one's", () => {
    const text = "features/DeskView without ms | Player"
    expect(tokens(text, new Set(["Player", "DeskView"]))).toEqual([
      { text: "features/DeskView", type: "DeskView", of: "features" }, { text: " without ms | " }, { text: "Player", type: "Player" },
    ])
    expect(named(text, new Set(["Player", "DeskView"]))).toEqual(["Player"])
    expect(tokens('"SG/SF"', new Set())).toEqual([{ text: '"SG/SF"' }])
  })

  test("what a field may be, and what its value has to be", () => {
    expect(mayBe({ name: "a", type: "int", optional: true, null: true })).toBe("null, or left out")
    expect(mayBe({ name: "a", type: "int", null: true })).toBe("null")
    expect(mayBe({ name: "a", type: "int", optional: true, default: 5 })).toBe("left out: 5")
    expect(mayBe({ name: "a", type: "int" })).toBe("")
    expect(limitsOf({ minimum: 1, maximum: 50 })).toBe("at least 1, at most 50")
    expect(limitsOf({ minItems: 1, uniqueItems: true })).toBe("at least 1 item, no repeats")
    expect(limitsOf(undefined)).toBe("")
  })

  test("what a type is, in two words", () => {
    expect([...flows.types.values()].map(madeOf)).toEqual(["4 fields", "an id", "1 field", "2 fields", "2 words", "1 field", "one of 1", "1 field"])
  })

  test("a row says the first sentence, and a dot in a name doesn't end it", () => {
    expect(firstSentence("Reads nba.games, twice. Then rests.")).toBe("Reads nba.games, twice.")
    expect(firstSentence("a player in ESPN's numbering")).toBe("a player in ESPN's numbering")
    expect(firstSentence(undefined)).toBe("")
  })

  test("a call goes by its function's name, without the path FastAPI adds to it", () => {
    expect(api.catalog!.calls.map(callLabel)).toEqual(["get_player", "get_team"])
    expect(flows.catalog!.calls.map(callLabel)).toEqual(["Pickup/schedule", "write_pickup", "read_sheet"])
  })
})

describe("who sends and who reads", () => {
  test("a program meets what its calls carry and all that is inside of that", () => {
    expect([...worker.meets.keys()].sort()).toEqual(["Outcome", "PickupAnswer", "PickupResp", "PlayerId", "SchedulePickup"])
    expect(worker.meets.get("SchedulePickup")).toBeNull()
    expect(worker.meets.get("PlayerId")).toBe("SchedulePickup")
  })

  test("a command goes out from the service whose contract it is, and a route's body comes in", () => {
    const { sends, reads } = ends(flows, "SchedulePickup")
    expect(who(sends)).toEqual(["backend", "worker"])
    expect(who(reads)).toEqual(["backend", "worker"])
    expect(sends[0].calls.map((call) => call.name)).toEqual(["Pickup/schedule"])
    expect(sends[1].calls.map((call) => call.name)).toEqual(["write_pickup"])
    expect(between(flows, "SchedulePickup")).toEqual({ owner: "backend", others: [{ way: "⇄", names: ["worker"] }] })
  })

  test("a program that makes no call has it from another, on the side of what its code names", () => {
    const { sends, reads } = ends(flows, "PlayerId")
    expect(who(sends)).not.toContain("relay")
    expect(reads.find((party) => party.name === "relay")).toMatchObject({ calls: [] })
    expect(between(flows, "PlayerId").others).toEqual([{ way: "→", names: ["relay"] }, { way: "⇄", names: ["worker"] }])
  })

  test("a page that names what is in an answer makes the call", () => {
    const [frontend] = api.programs
    expect([...frontend.calls]).toEqual(["get_player_v1_players__id__get"])
    expect(between(api, "Player")).toEqual({ owner: "backend", others: [{ way: "→", names: ["frontend"] }] })
    expect(between(api, "TeamResp")).toEqual({ owner: "backend", others: [{ way: "→", names: [] }] })
  })

  test("what a call may ask for in its query is met too", () => {
    expect([...api.programs[0].meets.keys()].sort()).toEqual(["Player", "PlayerResp", "View"])
    expect(between(api, "View")).toEqual({ owner: "backend", others: [{ way: "←", names: ["frontend"] }] })
  })

  test("a call's callers, a type's holders, and what is going away", () => {
    expect(callers(flows, flows.catalog!.calls[0]).map((program) => program.name)).toEqual(["worker"])
    expect(callers(flows, flows.catalog!.calls[2])).toEqual([])
    expect(holders(flows, "PlayerId")).toEqual(["SchedulePickup", "PlayerRow"])
    expect(holders(flows, "PlayerRow")).toEqual(["Row"])
    expect(deprecations(flows)).toEqual([
      { label: "read_sheet", to: "/messages/flows/calls/read_sheet" },
      { label: "SchedulePickup.slot", to: "/messages/flows/SchedulePickup" },
    ])
  })
})

describe("how far behind a pin is", () => {
  test("wording, the order of keys and a framework's own types are no change; a field called title is", () => {
    expect(worker.drift).toEqual({ changed: ["Outcome", "SchedulePickup"], added: ["PlayerRow", "Row", "Sheet", "read_sheet"], gone: ["Dropped"] })
    expect(driftSize(worker.drift!)).toBe(7)
    expect(pinLabel(worker)).toBe("7 changes behind")
    expect(pinLabel(relay)).toBe("current")
    expect(pinLabel(api.programs[0])).toBe("its own file")
  })

  test("of the changes, the ones it meets, and what its code still names that is gone", () => {
    expect(driftMet(worker)).toEqual(["Outcome", "SchedulePickup", "Dropped"])
    expect(driftMet(relay)).toEqual([])
  })

  test("which fields and words of one message", () => {
    expect(driftIn(flows, worker, "SchedulePickup")).toEqual({ changed: [], added: ["drops"], gone: ["title"], isNew: false })
    expect(driftIn(flows, worker, "Outcome")).toMatchObject({ added: ["refused"] })
    expect(driftIn(flows, worker, "Sheet")).toMatchObject({ isNew: true })
    expect(driftIn(flows, worker, "PlayerId")).toBeNull()
    expect(driftIn(flows, relay, "SchedulePickup")).toBeNull()
  })

  test("a commit that can't be read says so, and is never called current", () => {
    const [lost] = buildPage({ ...REGISTRY, schemas: {} }).contracts[0].programs
    expect(lost.drift).toBeNull()
    expect(pinLabel(lost)).toBe("can't tell how far behind")
  })
})

describe("the search", () => {
  const names = (contract: typeof flows, q: string, one: string | null = null) => {
    const hits = search(contract, q, one)
    return [hits.types.map((type) => type.name), hits.calls.map((call) => call.name)]
  }

  test("every word has to be there, in a name, a field, a word or a route; a name's comes first", () => {
    expect(names(flows, "player")).toEqual([["PlayerId", "PlayerRow", "SchedulePickup"], []])
    expect(names(flows, "pickup write")).toEqual([[], ["write_pickup"]])
    expect(names(flows, "refused")).toEqual([["Outcome"], []])
  })

  test("one program's end: all of a service's own contract, and what a reader meets", () => {
    expect(names(flows, "", "backend")[0]).toHaveLength(8)
    expect(names(flows, "", "relay")).toEqual([["PlayerId", "Sheet", "Row", "PlayerRow"], []])
    expect(names(api, "", "relay")).toEqual([[], []])
  })

  test("nobody's: what no reader is known to use, and nothing while a reader hasn't reported", () => {
    expect(names(api, "", NOBODY)).toEqual([["TeamResp"], ["get_team_v1_teams__id__get"]])
    const silent = buildPage({ ...REGISTRY, uses: { ...REGISTRY.uses, gofer: null } }).contracts[0]
    expect(names(silent, "", NOBODY)).toEqual([[], []])
  })

  test("a contract nobody has published has nothing in it, and its reader is silent", () => {
    expect(names(drafts, "")).toEqual([[], []])
    expect(drafts.silent).toEqual(["writer"])
  })
})
