import { describe, expect, test } from "bun:test"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { lineNightQuery, linePlayerQuery, lineSeasonQuery } from "@/hooks/useLines"
import { ApiError } from "@/lib/api"
import type { LinePlayerDetail, LineSeason } from "@/lib/lines"
import { CASTLE, JOKIC, night, season, STEP_KEYS, WEMBY } from "@/lib/lines.fixture"
import { Model } from "@/routes/Model"

// No DOM and no network: the page renders to markup from a query cache filled by hand, and is read as text. A chart
// draws once it knows its width, so what is read here is all but the charts.

const NIGHTS = [night("2026-12-22"), night("2026-12-23", { changes: ["Last two or three games"] })]
const HIS: LinePlayerDetail = {
  player_id: WEMBY.player_id,
  name: WEMBY.name,
  team: WEMBY.team,
  nights: [
    { ...WEMBY, game_date: "2026-12-22", projected: [50, 32], actual: [56, 33] },
    { ...WEMBY, game_date: "2026-12-23" },
  ],
}

function page(data: LineSeason | null, { url = "/model", error = null as Error | null, away = [] as (readonly unknown[])[] } = {}): string {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  if (data) client.setQueryData(lineSeasonQuery().queryKey, data)
  if (error) client.getQueryCache().build(client, { queryKey: lineSeasonQuery().queryKey }).setState({ status: "error", error, fetchStatus: "idle" })
  for (const { game_date } of NIGHTS) client.setQueryData(lineNightQuery(game_date).queryKey, { game_date, steps: STEP_KEYS, players: [WEMBY, JOKIC, CASTLE] })
  client.setQueryData(linePlayerQuery(WEMBY.player_id).queryKey, HIS)
  for (const queryKey of away)
    client.getQueryCache().build(client, { queryKey: [...queryKey] }).setState({ status: "error", data: undefined, error: new ApiError(500, "The database is away"), fetchStatus: "idle" })
  return renderToStaticMarkup(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[url]}>
        <Model />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

const text = (html: string) => html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").replaceAll("&#x27;", "'")

describe("the Model page", () => {
  test("everyone, over the season, with the newest night open", () => {
    const said = text(page(season(NIGHTS)))
    expect(said).toContain("Fantasy points a player, night by night projected 22.0 actual 20.0 2.0 too high")
    expect(said).toContain("Who, on Dec 23")
    // what each step of that night's projections moved them by, and the ideas behind it
    expect(said).toContain("His usual line His season so far 20.0")
    expect(said).toContain("Last few games Last two or three games +1.0")
    expect(said).toContain("That day's model and news")
    expect(said).toContain("Projected 22.0")
  })

  test("another stat, and the steps over the whole span with what each is worth", () => {
    const said = text(page(season(NIGHTS), { url: "/model?stat=min&steps=span" }))
    expect(said).toContain("Minutes a player, night by night projected 24.0 actual 25.0 1.0 too low")
    // a fifth off the typical miss
    expect(said).toContain("+1.0 −20.0%")
  })

  test("a player: his nights and what his projection was made of", () => {
    const said = text(page(season(NIGHTS), { url: `/model?player=${WEMBY.player_id}&show=list` }))
    expect(said).toContain("Victor Wembanyama's fantasy points, night by night projected 55.0 actual 53.0 2.0 too high")
    expect(said).toContain("Why, for Victor Wembanyama")
    expect(said).toContain("Last few games Last two or three games +2.5")
  })

  test("a player whose nights are not in never has everyone's numbers under his name", () => {
    const loading = text(page(season(NIGHTS), { url: "/model?player=7" }))
    expect(loading).toContain("Player 7's fantasy points, night by night")
    expect(loading).toContain("Loading Player 7's nights")
    expect(loading).not.toContain("projected 22.0")
    const failed = text(page(season(NIGHTS), { url: `/model?player=${WEMBY.player_id}`, away: [linePlayerQuery(WEMBY.player_id).queryKey] }))
    expect(failed).toContain("Could not load Victor Wembanyama's nights: The database is away")
    expect(failed).not.toContain("projected 22.0")
  })

  test("a night that can't be read says why", () => {
    const said = text(page(season(NIGHTS), { url: `/model?player=${WEMBY.player_id}`, away: [lineNightQuery("2026-12-23").queryKey] }))
    expect(said).toContain("Could not load the players of Dec 23: The database is away")
    expect(said).toContain("Could not load Victor Wembanyama's projection: The database is away")
  })

  test("a night scored without its steps says so", () => {
    expect(text(page(season([night("2026-12-23", { steps: null })])))).toContain("The steps of this night's projections were not kept.")
  })

  test("what has been wrong for weeks comes first, and the other pages are a link away", () => {
    const html = page(season(NIGHTS, { findings: [{ key: "points_high", title: "Lines ran 1.2 points high", detail: "So." }] }))
    expect(text(html)).toContain("Off for 4 weeks: Lines ran 1.2 points high")
    for (const to of ["/model/chance", "/model/ideas", "/model/versions"]) expect(html).toContain(`href="${to}"`)
    expect(text(page(season(NIGHTS)))).not.toContain("Off for")
  })

  test("before the first night, and when it can't be read", () => {
    expect(text(page(null, { error: new ApiError(404, "No night has been scored yet") }))).toContain("No night has been scored yet. The next morning run")
    const failed = text(page(null, { error: new ApiError(500, "boom") }))
    expect(failed).toContain("Could not load the nights: boom")
  })
})
