import { useSearchParams } from "react-router"

import { Block, Choice, Head, Notice, Page, RefreshNote, Sep, SheetSkeleton } from "@/components/blocks"
import { ChanceBlock, GroupsBlock, ModelTiles, NightBlock, StatsBlock, StatusBlock } from "@/components/ModelBlocks"
import { usePageContext } from "@/components/shell/pageContext"
import { MODEL_REFETCH_MS, useModelNight, useModelScorecard, useModelStatusChances } from "@/hooks/useModel"
import { useNow } from "@/hooks/useNow"
import { AHEADS, parseAhead, parseNight, parseNightOrder, parseWindow, WINDOWS, type Ahead, type Window } from "@/lib/model"
import { formatCentral, formatDay } from "@/lib/time"
import s from "@/components/sheet.module.css"

/**
 * The chance to play that prices use for each injury status today, which no choice on the page
 * changes. Then how often players given each chance did, and the misses in tables: over the window,
 * by group and by stat, on lines stored that morning, a week or four weeks before, and one night
 * player by player with every price his game had that day. Projected against actual is the Model
 * page's. The window, how old the lines were, the night and how its players are searched and
 * ordered live in the URL.
 */
export function ModelChance() {
  usePageContext("Chance to play")
  const [params, setParams] = useSearchParams()
  const days = parseWindow(params.get("days"))
  const ahead = parseAhead(params.get("ahead"))
  const query = useModelScorecard(days, ahead)
  const data = query.data
  const picked = parseNight(params.get("night")) ?? data?.by_night.at(-1)?.game_date ?? null
  const night = useModelNight(picked)
  const statuses = useModelStatusChances()
  const now = useNow()

  function update(name: string, value: string, fallback: string | null) {
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (value === fallback) next.delete(name)
        else next.set(name, value)
        return next
      },
      { replace: true },
    )
  }

  const choices = (
    <>
      <Choice label="Over" options={WINDOWS} value={days} onChange={(value: Window) => update("days", value, "28")} />
      <Choice label="Lines' age" options={AHEADS} value={ahead} onChange={(value: Ahead) => update("ahead", value, "0")} />
    </>
  )
  const openNight = (value: string) => update("night", value, null)

  return (
    <Page>
      <Head
        back={{ to: "/model", label: "Model" }}
        title="Chance to play"
        sub="The chance to play that prices use for each injury status, and how often players given each chance did. Then the misses in tables: by group, by stat, and on lines a week or four weeks old. Points are Court Vision's standard fantasy points."
        meta={
          <>
            {data?.available && (
              <>
                <span>
                  {data.played.toLocaleString()} lines over {data.nights} {data.nights === 1 ? "night" : "nights"}
                </span>
                <Sep />
                <span>
                  {formatDay(data.since)} to {formatDay(data.until)}
                </span>
                <Sep />
                <span>scored {formatCentral(data.scored_at)}</span>
              </>
            )}
          </>
        }
        actions={<RefreshNote updatedAt={query.dataUpdatedAt} fetching={query.isFetching} now={now} intervalMs={MODEL_REFETCH_MS} />}
      />

      {query.error && (
        <Notice>
          Could not load the scores: {query.error.message}
          {data && " Showing the last good data."}
        </Notice>
      )}

      <StatusBlock data={statuses.data} error={statuses.error} />

      {!data ? (
        query.error ? null : <SheetSkeleton label="Loading the scores" />
      ) : (
        <>
          <Block title="Over these nights" right={choices} note={AHEADS.find((option) => option.key === String(data.days_ahead))?.lines}>
            {!data.available && (
              <p className={s.empty}>
                {data.days_ahead === 0
                  ? "No night has been scored yet. The next morning run scores every night the season has stored lines for."
                  : `No night yet has lines stored ${data.days_ahead} days before it.`}
              </p>
            )}
          </Block>
          {data.available && (
            <>
              <ChanceBlock data={data} />
              <ModelTiles data={data} />
              <GroupsBlock data={data} />
              <StatsBlock data={data} />
            </>
          )}
          {picked && (
            <NightBlock
              data={night.data}
              error={night.error}
              stale={night.isPlaceholderData}
              search={params.get("q") ?? ""}
              order={parseNightOrder(params.get("order"))}
              onOpen={openNight}
              onSearch={(value) => update("q", value, "")}
              onOrder={(value) => update("order", value, "miss")}
            />
          )}
        </>
      )}
    </Page>
  )
}
