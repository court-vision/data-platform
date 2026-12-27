import { afterEach, describe, expect, test } from "bun:test"
import { MutationObserver, QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { modelVersionsQuery, moveVersionOptions, versionMovePath } from "@/hooks/useModel"
import { ApiError } from "@/lib/api"
import type { ModelIdeaMark } from "@/lib/ideas"
import { versionState, weightName, weightText, type ModelVersion, type ModelVersions as Versions, type ModelVersionTrial } from "@/lib/versions"
import { ModelVersions } from "@/routes/ModelVersions"

// No DOM and no network: the page renders to markup from a query cache filled by hand, and is read as text.

const FILE = "live-2026-12-23"

function mark(when: ModelIdeaMark["when"], figure: ModelIdeaMark["figure"], over: Partial<ModelIdeaMark> = {}): ModelIdeaMark {
  return { when, figure, without: 12.33, with_it: 12.31, gain: 0.0012, noise: 0.0002, better: 8, seasons: 8, reads: "better", ...over }
}

function version(id: number, over: Partial<ModelVersion> = {}): ModelVersion {
  return {
    id, created_at: "2026-12-24T18:00:00Z", held_to: null, of_this_file: true, in_force: false, adopted_at: null, adopted_by: null, dropped_at: null,
    on_trial: false, trial: null,
    seasons: ["2019-20", "2020-21", "2026-27"], nights: 1151, lines: 183048, verdict: "better", passes: true,
    board: [mark("tonight", "points"), mark("rest_of_season", "points", { gain: -0.0004, reads: "same" }), mark("tonight", "chance", { gain: 0.0125 })],
    groups: [{ ...mark("tonight", "points", { gain: 0.0079 }), by: "average_minutes", key: "10_to_20" }],
    moved: [
      { name: "minutes.near_rates.half_life_days", was: 7, now: 3.2134, steps: -1.1 },
      { name: "minutes.own_slope_ridge", was: 20000, now: 93040, steps: 0.9 },
    ],
    ...over,
  }
}

function trial(nights: number, over: Partial<ModelVersionTrial> = {}): ModelVersionTrial {
  return {
    nights: Array.from({ length: nights }, (_, n) => `2026-12-${24 + n}`), takes: 7, lines: 200 * nights,
    board: [mark("tonight", "points", { gain: 0.0031, noise: 0.004, reads: "same" }), mark("tonight", "chance")], outcome: "running", ...over,
  }
}

function page(
  data: Versions | null,
  { url = "/model/versions", pipelines = [] as object[], error = null as Error | null, noStatus = null as Error | null } = {},
): string {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const key = modelVersionsQuery().queryKey
  const failed = (queryKey: readonly unknown[], error: Error) =>
    client.getQueryCache().build(client, { queryKey }).setState({ status: "error", error, fetchStatus: "idle" })
  if (data) client.setQueryData(key, data)
  if (error) failed(key, error)
  if (noStatus) failed(["dashboard", "status"], noStatus)
  else client.setQueryData(["dashboard", "status"], { pipelines })
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[url]}>
        <ModelVersions />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").replaceAll("&#x27;", "'")
const listed = (versions: ModelVersion[], over: Partial<Versions> = {}): Versions => ({ file: FILE, in_force: null, before: null, versions, ...over })

describe("where a version stands", () => {
  test("one that passes can be adopted, and one that was in force before can be again", () => {
    expect(versionState(version(1))).toMatchObject({ label: "Passes", adoptable: true })
    expect(versionState(version(1, { adopted_at: "2026-12-24T19:00:00Z" }))).toMatchObject({ label: "Replaced", adoptable: true })
    const back = versionState(version(1, { adopted_at: "2026-12-24T19:00:00Z", dropped_at: "2026-12-26T19:00:00Z" }))
    expect(back).toMatchObject({ label: "Went back", adoptable: true })
    expect(back.why).toContain("Dec 26")
  })

  test("the one in force, one of an older model and one that does not pass can't", () => {
    expect(versionState(version(1, { in_force: true }))).toMatchObject({ label: "In force", adoptable: false })
    expect(versionState(version(1, { of_this_file: false }))).toMatchObject({ label: "Older model", adoptable: false })
    expect(versionState(version(1, { passes: false, verdict: "mixed" }))).toMatchObject({ label: "Does not pass", adoptable: false })
  })

  test("one on trial says how far it is, and one that did harm there can't be adopted", () => {
    expect(versionState(version(1, { on_trial: true }))).toMatchObject({ label: "On trial", adoptable: true })
    expect(versionState(version(1, { on_trial: true, trial: trial(3) }))).toMatchObject({ label: "On trial, 3 of 7", tone: "live" })
    expect(versionState(version(1, { trial: trial(7, { outcome: "harmed" }) }))).toMatchObject({ label: "Did harm", adoptable: false })
  })

  test("its numbers are read in words, with four figures whatever their size", () => {
    expect(weightName("minutes.near_rates.half_life_days")).toBe("minutes, near rates, half life days")
    expect([20000, 93043.21, 3.21345, 0.0012345].map(weightText)).toEqual(["20,000", "93,040", "3.213", "0.001235"])
  })
})

describe("the page", () => {
  test("with none adopted it is the engine's own numbers, and there is nothing to go back from", () => {
    const said = text(page(listed([version(1)])))
    expect(said).toContain("The numbers the engine was built with. No refit of them has been adopted.")
    expect(said).toContain(`built with ${FILE}`)
    expect(said).not.toContain("Go back ")
    expect(said).toContain("Version 1")
    expect(said).toContain("Dec 24, 12:00 PM CT · against the engine's own numbers")
    expect(said).toContain("+0.12%")
    expect(said).toContain("Adopt")
  })

  test("the one in force says when, and where Go back leads", () => {
    const html = page(listed([version(2, { in_force: true, adopted_at: "2026-12-24T19:00:00Z", held_to: 1 }), version(1)], { in_force: 2, before: 1 }))
    expect(text(html)).toContain("Version 2, fitted")
    expect(html).toContain('aria-label="Go back to version 1"')
    expect(html).toContain('aria-label="Adopt version 1"')
    expect(html).not.toContain('aria-label="Adopt version 2"')
    expect(text(html)).toContain("against version 1")
  })

  test("one that went live by itself says so", () => {
    const live = { in_force: true, adopted_at: "2027-01-01T09:00:00Z", trial: trial(7, { outcome: "held" }) }
    const said = (by: string) => text(page(listed([version(1, { ...live, adopted_by: by })], { in_force: 1 })))
    expect(said("trial")).toContain("It went live by itself Jan 1, 3:00 AM CT, after a week beside the numbers before it.")
    expect(said("dashboard")).toContain("and adopted Jan 1, 3:00 AM CT.")
  })

  test("one that is open says how it did on new games", () => {
    const said = text(page(listed([version(1, { on_trial: true, trial: trial(3) })]), { url: "/model/versions?version=1" }))
    expect(said).toContain("On trial, 3 of 7")
    expect(said).toContain("On new games, Dec 24 to Dec 26: 3 of 7 nights, 600 lines")
    expect(said).toContain("chance to play")
  })

  test("one that is open shows its whole scoreboard and what it moved", () => {
    const closed = text(page(listed([version(1)])))
    expect(closed).not.toContain("The whole scoreboard")
    const said = text(page(listed([version(1)]), { url: "/model/versions?version=1" }))
    expect(said).toContain("The whole scoreboard")
    expect(said).toContain("1,151 nights and 183,048 lines, 2019-20 to 2026-27")
    expect(said).toContain("+0.79%")
    expect(said).toContain("minutes, own slope ridge 20,000 to 93,040")
    expect(said).not.toContain("All 2")
  })

  test("only the furthest moved are shown until the rest are asked for", () => {
    const moved = Array.from({ length: 137 }, (_, n) => ({ name: `games.n${n}`, was: 1, now: 2, steps: 1 }))
    const said = text(page(listed([version(1, { moved })]), { url: "/model/versions?version=1" }))
    expect(said).toContain("games, n11 ")
    expect(said).not.toContain("games, n12 ")
    expect(said).toContain("All 137")
  })

  test("the button runs the refit pipeline, and is not there without one", () => {
    const refit = { name: "model_refit", display_name: "Model Refit", trigger_endpoint: "/v1/internal/pipelines/model-refit", is_running: false, accepts_date: false, force_on_run: false }
    expect(page(listed([]), { pipelines: [refit] })).toContain('aria-label="Run Model Refit"')
    expect(text(page(listed([]), { pipelines: [{ ...refit, is_running: true }] }))).toContain("Running")
    const without = page(listed([]))
    expect(without).not.toContain('aria-label="Run')
    expect(text(without)).toContain("has not been fitted again yet")
  })

  test("with no word on the pipelines it says why Refit is missing, and still lists the versions", () => {
    const said = text(page(listed([version(1)]), { noStatus: new ApiError(500, "The database is away") }))
    expect(said).toContain("Could not load the pipelines, so Refit can't be pressed: The database is away")
    expect(said).toContain("Version 1")
  })

  test("without the engine it says why", () => {
    expect(text(page(null, { error: new ApiError(503, "The pricing engine did not say which model it carries") }))).toContain(
      "Could not load the refits: The pricing engine did not say which model it carries",
    )
  })

  test("a press goes to the version's own route", () => {
    expect(versionMovePath(3, "adopt")).toBe("/v1/dashboard/model/versions/3/adopt")
  })
})

describe("a press on a version", () => {
  const { queryKey } = modelVersionsQuery()
  const before = listed([version(1)])
  const after = listed([version(1, { in_force: true })], { in_force: 1 })
  const realFetch = globalThis.fetch
  afterEach(() => {
    globalThis.fetch = realFetch
  })

  function press(client: QueryClient, answer: Response) {
    globalThis.fetch = (async () => answer) as unknown as typeof fetch
    return new MutationObserver(client, moveVersionOptions(client)).mutate({ id: 1, move: "adopt" })
  }
  const json = (status: number, body: object) => new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } })

  test("a read that set out before it can't bring the old list back", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    let land = (_: Versions) => {}
    const read = client.fetchQuery({ queryKey, queryFn: () => new Promise<Versions>((resolve) => (land = resolve)) }).catch(() => null)
    await press(client, json(200, { status: "success", message: "ok", data: after }))
    land(before)
    await read
    expect(client.getQueryData<Versions>(queryKey)).toEqual(after)
  })

  test("one that fails has the list read again", async () => {
    const client = new QueryClient()
    client.setQueryData(queryKey, before)
    await press(client, json(409, { detail: "Version 1 is not the one in force" })).catch(() => null)
    expect(client.getQueryState(queryKey)?.isInvalidated).toBe(true)
  })
})
