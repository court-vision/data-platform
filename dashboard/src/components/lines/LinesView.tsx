import { ChevronRight, X } from "lucide-react"
import { useMemo, useState } from "react"

import { Rail } from "@/components/blocks"
import { FigurePicker } from "@/components/lines/FigurePicker"
import { PlayerBars } from "@/components/lines/PlayerBars"
import { PlayerMap } from "@/components/lines/PlayerMap"
import { SeasonChart, type ChartNight } from "@/components/lines/SeasonChart"
import { StepLadder } from "@/components/lines/StepLadder"
import { useLineNight, useLinePlayer } from "@/hooks/useLines"
import { useViewParams } from "@/hooks/useViewParams"
import {
  averageOf,
  FIGURES,
  findPlayers,
  ladderFor,
  ladderOf,
  nightsOver,
  parseFigure,
  parsePlayerSort,
  parseSpan,
  PLAYER_SORTS,
  signed,
  sortPlayers,
  SPANS,
  trendOf,
  type Average,
  type LinePlayerDetail,
  type LineSeason,
} from "@/lib/lines"
import { formatDay } from "@/lib/time"
import dk from "@/from-frontend/components/desk/desk.module.css"
import l from "./lines.module.css"

type Show = "map" | "list"
type Scope = "night" | "span"

const FOUND = 8

/** A player's own averages over his nights, as the picker reads them. */
function averagesOf(player: LinePlayerDetail, figures: readonly string[], nights: ReadonlySet<string>): Record<string, Average | null> {
  const played = player.nights.filter((night) => night.actual && nights.has(night.game_date))
  return Object.fromEntries(
    figures.map((key, at) => [
      key,
      played.length === 0
        ? null
        : {
            lines: played.length,
            projected: played.reduce((sum, night) => sum + night.projected[at], 0) / played.length,
            actual: played.reduce((sum, night) => sum + night.actual![at], 0) / played.length,
          },
    ]),
  )
}

function Numbers({ average }: { average: Average | null }) {
  if (!average) return null
  const over = average.projected - average.actual
  return (
    <span className={l.numbers}>
      <span>
        <span className={l.key} data-key="projected" aria-hidden />
        projected <b>{average.projected.toFixed(1)}</b>
      </span>
      <span>
        <span className={l.key} data-key="actual" aria-hidden />
        actual <b>{average.actual.toFixed(1)}</b>
      </span>
      <span>
        {signed(Math.abs(over)).replace("+", "")} too {over >= 0 ? "high" : "low"}
      </span>
    </span>
  )
}

/** In place of what is not in: that it is on its way, or why it can't be read. */
function NotIn({ what, error }: { what: string; error: Error | null }) {
  return (
    <p className={l.empty} role={error ? "alert" : "status"}>
      {error ? `Could not load ${what}: ${error.message}` : `Loading ${what}`}
    </p>
  )
}

/**
 * Projected against actual in one view: the season, a night of it, and a player, for the stat that is picked. What is
 * picked in one part moves the others, and all of it lives in the URL.
 */
export function LinesView({ season }: { season: LineSeason }) {
  const [params, update] = useViewParams()
  const [query, setQuery] = useState("")
  const figure = parseFigure(params.get("stat"))
  const at = season.figures.indexOf(figure.key)
  const span = parseSpan(params.get("over"))
  const show: Show = params.get("show") === "list" ? "list" : "map"
  const scope: Scope = params.get("steps") === "span" ? "span" : "night"
  const sort = parsePlayerSort(params.get("order"))
  const picked = Number(params.get("player")) || null

  const nights = useMemo(() => nightsOver(season.nights, span), [season.nights, span])
  const played = useMemo(() => nights.filter((night) => night.lines > 0), [nights])
  const dates = useMemo(() => new Set(nights.map((night) => night.game_date)), [nights])
  const asked = params.get("night")
  const open = asked && season.nights.some((night) => night.game_date === asked) ? asked : (season.nights.at(-1)?.game_date ?? null)

  const night = useLineNight(open)
  const player = useLinePlayer(picked)
  const him = picked != null && player.data?.player_id === picked ? player.data : null
  const name = him?.name ?? season.players.find((one) => one.player_id === picked)?.name ?? (picked == null ? null : `Player ${picked}`)
  // everyone's numbers never stand in for his: until his nights are in, the page says it has none
  const missing = picked != null && !him ? { what: `${name}'s nights`, error: player.error } : null

  const trend = useMemo(() => trendOf(season.nights, played, at), [season.nights, played, at])
  const averages = useMemo(
    () => {
      if (him) return averagesOf(him, season.figures, dates)
      return Object.fromEntries(FIGURES.map(({ key }) => [key, picked == null ? averageOf(nights, season.figures.indexOf(key)) : null]))
    },
    [him, picked, nights, season.figures, dates],
  )

  const changes = useMemo(() => new Map(season.nights.map((one) => [one.game_date, one.changes])), [season.nights])
  const drawn: ChartNight[] = him
    ? him.nights
        .filter((one) => dates.has(one.game_date))
        .map((one) => ({
          game_date: one.game_date,
          projected: one.projected[at],
          actual: one.actual?.[at] ?? null,
          changes: changes.get(one.game_date) ?? [],
          note: one.actual ? `${one.actual[1].toFixed(0)} minutes, projected ${one.projected[1].toFixed(0)}` : `${Math.round(one.chance * 100)}% to play`,
        }))
    : played.map((one) => ({
        game_date: one.game_date,
        projected: one.projected[at] / one.lines,
        actual: one.actual[at] / one.lines,
        changes: one.changes,
        note: `average of the ${one.lines} who played`,
      }))

  const everyone = night.data?.players ?? []
  const line = everyone.find((one) => one.player_id === picked) ?? null
  const openNight = season.nights.find((one) => one.game_date === open)
  const ladder =
    picked != null ? (line && night.data ? ladderFor(line, night.data.steps, season.steps, at) : null) : ladderOf(scope === "span" ? nights : openNight ? [openNight] : [], season.steps, at)

  const found = query.trim() ? findPlayers(season.players, query).slice(0, FOUND) : []
  const pick = (id: number | null) => {
    setQuery("")
    update("player", id == null ? null : String(id), "")
  }
  const day = open ? formatDay(open) : ""
  // the players on the page stay the last night's until the next one's are in, and are named for it
  const shown = night.data ? formatDay(night.data.game_date) : day

  return (
    <div className={l.view} data-stale={night.isPlaceholderData || undefined}>
      <div className={l.bar}>
        <nav className={l.crumbs} aria-label="Where you are">
          <button type="button" className={l.crumb} aria-current={picked == null} onClick={() => pick(null)}>
            Everyone
          </button>
          {name && (
            <>
              <ChevronRight size={13} aria-hidden />
              <button type="button" className={l.crumb} aria-current="true" onClick={() => pick(null)} title="Back to everyone">
                {name} <X size={12} aria-hidden />
              </button>
            </>
          )}
        </nav>
        <div className={l.right}>
          <div className={l.finder}>
            <input
              type="search"
              className={dk.input}
              aria-label="Find a player"
              placeholder="Find a player"
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter" && found[0]) pick(found[0].player_id)
                if (event.key === "Escape") setQuery("")
              }}
            />
            {found.length > 0 && (
              <ul className={l.found}>
                {found.map((one) => (
                  <li key={one.player_id}>
                    <button type="button" onClick={() => pick(one.player_id)}>
                      {one.name} <span>{one.team}</span>
                    </button>
                  </li>
                ))}
              </ul>
            )}
          </div>
          <Rail label="Nights shown" options={SPANS} value={span} onChange={(value) => update("over", value, "season")} />
        </div>
      </div>

      <FigurePicker averages={averages} value={figure.key} onChange={(key) => update("stat", key, FIGURES[0].key)} />

      <section className={`${l.panel} ${l.season}`} aria-label="Night by night">
        <div className={l.panelHead}>
          <h2 className={l.headline}>
            {name ? `${name}'s ${figure.words}` : `${figure.words[0].toUpperCase()}${figure.words.slice(1)} a player`}, night by night
          </h2>
          <Numbers average={averages[figure.key] ?? null} />
        </div>
        {missing ? (
          <NotIn {...missing} />
        ) : (
          <SeasonChart
            nights={drawn}
            trend={him ? null : trend}
            open={open}
            onOpen={(value) => update("night", value, "")}
            words={figure.words}
            label={`${figure.words} projected and actual on ${drawn.length} nights, oldest first. Arrow keys move between nights; Enter opens one.`}
          />
        )}
      </section>

      <div className={l.pair}>
        <section className={l.panel} aria-label={`Players on ${shown}`}>
          <div className={l.panelHead}>
            <h2 className={l.headline}>Who, on {shown}</h2>
            <span className={l.panelRight}>
              {show === "list" && (
                <select className={dk.input} aria-label="Order" value={sort} onChange={(event) => update("order", event.target.value, "miss")}>
                  {PLAYER_SORTS.map((one) => (
                    <option key={one.key} value={one.key}>
                      {one.label}
                    </option>
                  ))}
                </select>
              )}
              <Rail
                label="Show as"
                options={[
                  { key: "map" as Show, label: "Map" },
                  { key: "list" as Show, label: "List" },
                ]}
                value={show}
                onChange={(value) => update("show", value, "map")}
              />
            </span>
          </div>
          {!night.data && open ? (
            <NotIn what={`the players of ${day}`} error={night.error} />
          ) : show === "map" ? (
            <PlayerMap players={everyone} at={at} open={picked} onOpen={pick} words={figure.words} />
          ) : (
            <PlayerBars key={`${shown}-${sort}-${figure.key}`} players={sortPlayers(everyone, at, sort)} at={at} open={picked} onOpen={pick} />
          )}
        </section>

        <section className={l.panel} aria-label="What the projection is made of">
          <div className={l.panelHead}>
            <h2 className={l.headline}>Why{name ? `, for ${name} on ${shown}` : ""}</h2>
            <span className={l.panelRight}>
              {picked == null && (
                <Rail
                  label="Steps over"
                  options={[
                    { key: "night" as Scope, label: day },
                    { key: "span" as Scope, label: span === "season" ? "The season" : SPANS.find((one) => one.key === span)!.label },
                  ]}
                  value={scope}
                  onChange={(value) => update("steps", value, "night")}
                />
              )}
            </span>
          </div>
          {ladder ? (
            <StepLadder ladder={ladder} digits={ladder.projected < 4 ? 2 : 1} />
          ) : picked != null && !night.data ? (
            <NotIn what={`${name}'s projection`} error={night.error} />
          ) : (
            <p className={l.empty}>{name && !line ? `${name} had no projection on ${shown}. Pick one of his nights above.` : "The steps of this night's projections were not kept."}</p>
          )}
        </section>
      </div>
    </div>
  )
}
